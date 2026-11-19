#!/usr/bin/env python3
"""Operator-style self-test for per-client request shaping.

Runs in one process with real loopback UDP sockets, real threads and the
real web API (via FastAPI's TestClient), exercising:

  1. burst control     — a runaway burst is cut to the token-bucket allowance
  2. concurrency fairness — one client cannot occupy more than its own
     in-flight cap, so global slots remain for the others
  3. config interleaving — live reconfiguration via the web API while
     datagrams arrive; every datagram is judged by one complete parameter set
  4. restart           — counters are in-memory and reset to zero

    python tests/selftest_shaping.py

Exit code 0 means every scenario behaved as required.
"""

from __future__ import annotations

import os
import socket
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import ntp_proto, web
from app.clock import ClockState
from app.config import Settings
from app.ntp_server import NtpServer
from app.shaping import ClientShaper, ShapingConfig

results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, ok, detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))


def skip(name: str, why: str) -> None:
    print(f"[SKIP] {name} — {why}")


def send_burst(src_ip: str, port: int, count: int, reply_timeout: float = 0.4) -> tuple[int, int]:
    """Send ``count`` NTP requests from ``src_ip``; return (sent, replies)."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((src_ip, 0))
    sock.settimeout(reply_timeout)
    replies = 0
    try:
        for _ in range(count):
            nonce = int.from_bytes(os.urandom(8), "big")
            sock.sendto(ntp_proto.client_request_nonce(nonce), ("127.0.0.1", port))
        while True:
            try:
                sock.recvfrom(1024)
                replies += 1
            except (socket.timeout, TimeoutError):
                break
    finally:
        sock.close()
    return count, replies


def can_bind_alias(ip: str) -> bool:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.bind((ip, 0))
        s.close()
        return True
    except OSError:
        return False


def scenario_burst() -> None:
    print("\n— 场景 1：失控设备突发被令牌桶限制 —")
    clock = ClockState(holdover_seconds=30.0)
    shaper = ClientShaper(ShapingConfig(rate_per_sec=0.5, burst=5,
                                        max_concurrent_per_client=4,
                                        max_inflight_global=16))
    server = NtpServer(clock, host="127.0.0.1", port=0, shaper=shaper)
    server.start()
    try:
        sent, replies = send_burst("127.0.0.1", server.bound_port, 20)
        sh = server.describe()["shaping"]
        check("突发 20 个请求只放行突发额度 5 个", sent == 20 and replies == 5,
              f"sent={sent} replies={replies}")
        check("超限报文未进入工作线程",
              server.describe()["requests"] == 5 and sh["dropped_rate"] == 15,
              f"worker_requests={server.describe()['requests']} dropped_rate={sh['dropped_rate']}")
    finally:
        server.stop()


def scenario_concurrency_fairness() -> None:
    print("\n— 场景 2：并发公平（单客户端占不满全局名额）—")
    shaper = ClientShaper(ShapingConfig(rate_per_sec=10000, burst=10000,
                                        max_concurrent_per_client=2,
                                        max_inflight_global=6))
    stop = threading.Event()
    admitted: dict[str, int] = {}
    adm_lock = threading.Lock()

    def worker(name: str) -> None:
        got = 0
        while not stop.is_set():
            permit = shaper.admit(name)
            if permit is not None:
                got += 1
                time.sleep(0.005)  # synthetic slow handling, holds the slot
                permit.release()
        with adm_lock:
            admitted[name] = got

    threads = [threading.Thread(target=worker, args=("runaway",), daemon=True)
               for _ in range(6)]
    threads += [threading.Thread(target=worker, args=(f"polite-{i}",), daemon=True)
                for i in range(2)]
    for t in threads:
        t.start()

    max_runaway_inflight = 0
    max_global_inflight = 0
    deadline = time.monotonic() + 1.2
    while time.monotonic() < deadline:
        d = shaper.describe()
        max_global_inflight = max(max_global_inflight, d["inflight_global"])
        for c in d["clients"]:
            if c["address"] == "runaway":
                max_runaway_inflight = max(max_runaway_inflight, c["inflight"])
        time.sleep(0.005)
    stop.set()
    for t in threads:
        t.join(timeout=2)

    check("失控客户端在途从未超过自身并发上限 2",
          max_runaway_inflight <= 2, f"observed max={max_runaway_inflight}")
    check("全局在途从未超过上限 6", max_global_inflight <= 6,
          f"observed max={max_global_inflight}")
    polite = sum(v for k, v in admitted.items() if k.startswith("polite"))
    check("其他客户端在失控客户端压制下仍获得服务", polite > 0,
          f"polite admitted={polite} runaway admitted={admitted.get('runaway', 0)}")
    d = shaper.describe()
    conserved = d["requests"] == d["admitted"] + d["dropped"]
    check("计数守恒且全部在途已释放",
          conserved and d["inflight_global"] == 0,
          f"requests={d['requests']} admitted={d['admitted']} dropped={d['dropped']}")


def scenario_udp_fairness() -> None:
    print("\n— 场景 3：真实 UDP 泛洪下其他客户端仍被服务 —")
    if not can_bind_alias("127.0.0.2"):
        skip("真实 UDP 泛洪公平性", "本机无法绑定 127.0.0.2")
        return
    clock = ClockState(holdover_seconds=30.0)
    shaper = ClientShaper(ShapingConfig(rate_per_sec=30, burst=30,
                                        max_concurrent_per_client=2,
                                        max_inflight_global=8))
    server = NtpServer(clock, host="127.0.0.1", port=0, shaper=shaper)
    server.start()
    stop = threading.Event()

    def flood() -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(0.05)
        try:
            while not stop.is_set():
                nonce = int.from_bytes(os.urandom(8), "big")
                sock.sendto(ntp_proto.client_request_nonce(nonce),
                            ("127.0.0.1", server.bound_port))
                try:
                    sock.recvfrom(1024)
                except (socket.timeout, TimeoutError):
                    pass
        finally:
            sock.close()

    try:
        flooder = threading.Thread(target=flood, daemon=True)
        flooder.start()
        polite_sent = polite_replies = 0
        for _ in range(10):
            sent, got = send_burst("127.0.0.2", server.bound_port, 1, reply_timeout=0.5)
            polite_sent += sent
            polite_replies += got
            time.sleep(0.1)
        stop.set()
        flooder.join(timeout=2)
        check("泛洪期间 127.0.0.2 的 10 个请求全部得到应答",
              polite_replies == polite_sent == 10,
              f"sent={polite_sent} replies={polite_replies}")
        clients = {c["address"]: c for c in server.describe()["shaping"]["clients"]}
        b = clients.get("127.0.0.2", {})
        check("守规客户端零丢弃",
              b.get("dropped_rate", 1) == 0 and b.get("dropped_global", 1) == 0,
              f"127.0.0.2 dropped_rate={b.get('dropped_rate')} dropped_global={b.get('dropped_global')}")
    finally:
        stop.set()
        server.stop()


def scenario_config_interleaving() -> None:
    print("\n— 场景 4：网页改参与报文到达交错 —")
    settings = Settings(
        upstreams=[], sample_interval=60.0, sample_timeout=0.2,
        holdover_seconds=30.0, fresh_seconds=5.0, rollback_tolerance=0.25,
        ntp_host="127.0.0.1", ntp_port=0, http_port=8000, data_path="",
        probe_timeout=0.2,
    )
    state = web.AppState(settings)
    state.server.start()
    from fastapi.testclient import TestClient
    app = web.create_app(settings, state=state)
    stop = threading.Event()

    def flood() -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(0.02)
        try:
            while not stop.is_set():
                nonce = int.from_bytes(os.urandom(8), "big")
                sock.sendto(ntp_proto.client_request_nonce(nonce),
                            ("127.0.0.1", state.server.bound_port))
                try:
                    sock.recvfrom(1024)
                except (socket.timeout, TimeoutError):
                    pass
        finally:
            sock.close()

    try:
        with TestClient(app) as client:
            r = client.get("/")
            check("网页可操作且包含整形面板",
                  r.status_code == 200 and "请求整形" in r.text)

            flooder = threading.Thread(target=flood, daemon=True)
            flooder.start()
            sets = [
                {"rate_per_sec": 1000.0, "burst": 1000.0,
                 "max_concurrent_per_client": 2, "max_inflight_global": 4},
                {"rate_per_sec": 1000.0, "burst": 1000.0,
                 "max_concurrent_per_client": 3, "max_inflight_global": 6},
            ]
            updates_ok = True
            for i in range(30):
                r = client.post("/api/shaping", json=sets[i % 2])
                updates_ok = updates_ok and r.status_code == 200
                time.sleep(0.03)
            stop.set()
            flooder.join(timeout=2)
            check("泛洪期间 30 次网页改参全部成功", updates_ok)

            time.sleep(0.2)  # let in-flight workers finish
            sh = client.get("/api/status").json()["server"]["shaping"]
            conserved = sh["requests"] == sh["admitted"] + sh["dropped"]
            check("交错期间计数守恒、在途归零",
                  conserved and sh["inflight_global"] == 0,
                  f"requests={sh['requests']} admitted={sh['admitted']} "
                  f"dropped={sh['dropped']} inflight={sh['inflight_global']}")
            check("最终生效的是最后一组完整参数",
                  sh["config"]["max_concurrent_per_client"] == 3
                  and sh["config"]["max_inflight_global"] == 6,
                  f"config={sh['config']}")

            # The last posted set is what judges new datagrams: tighten to
            # burst=1 and a burst of 5 must yield exactly one reply.
            client.post("/api/shaping", json={
                "rate_per_sec": 0.001, "burst": 1,
                "max_concurrent_per_client": 2, "max_inflight_global": 4})
            sent, replies = send_burst("127.0.0.1", state.server.bound_port, 5)
            check("改参立即按新的一组完整参数判定", replies == 1,
                  f"sent={sent} replies={replies}")
    finally:
        stop.set()
        state.server.stop()


def scenario_restart_resets() -> None:
    print("\n— 场景 5：重启后计数清零 —")
    settings = Settings(
        upstreams=[], sample_interval=60.0, sample_timeout=0.2,
        holdover_seconds=30.0, fresh_seconds=5.0, rollback_tolerance=0.25,
        ntp_host="127.0.0.1", ntp_port=0, http_port=8000, data_path="",
        probe_timeout=0.2,
    )
    first = web.AppState(settings)
    first.shaper.admit("10.9.9.9")
    fresh = web.AppState(settings)  # simulated restart
    d = fresh.shaper.describe()
    check("新进程的请求/丢弃/在途计数全部为零",
          d["requests"] == 0 and d["dropped"] == 0 and d["inflight_global"] == 0
          and d["clients"] == [],
          f"requests={d['requests']} clients={len(d['clients'])}")


def main() -> int:
    scenario_burst()
    scenario_concurrency_fairness()
    scenario_udp_fairness()
    scenario_config_interleaving()
    scenario_restart_resets()
    failed = [r for r in results if not r[1]]
    print(f"\n{len(results) - len(failed)}/{len(results)} shaping scenarios passed")
    return 0 if not failed else 1


if __name__ == "__main__":
    raise SystemExit(main())
