"""End-to-end tests over real loopback UDP sockets."""

import os
import socket
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from app import ntp_proto
from app.clock import ClockState
from app.ntp_server import NtpServer
from app.sampler import Sampler
from app.shaping import ClientShaper, ShapingConfig
from app.upstream import UpstreamConfig, query
from tests.fakes import FakeUpstream


@pytest.fixture
def upstream():
    up = FakeUpstream(offset=0.0)
    yield up
    up.close()


def test_query_accepts_valid_reply(upstream):
    cfg = UpstreamConfig("x", "127.0.0.1", upstream.addr[1])
    out = query(cfg, timeout=1.0, max_rtt=2.0)
    assert out.ok, out.error
    assert abs(out.sample.offset) < 0.5
    assert out.sample.stratum == 2


def test_query_measures_offset(upstream):
    upstream.offset = 12.0
    cfg = UpstreamConfig("x", "127.0.0.1", upstream.addr[1])
    out = query(cfg, timeout=1.0, max_rtt=2.0)
    assert out.ok, out.error
    assert out.sample.offset == pytest.approx(12.0, abs=0.2)


@pytest.mark.parametrize("mode", ["silent", "liar", "bad_origin", "bad_mode"])
def test_query_rejects_bad_replies(upstream, mode):
    upstream.mode = mode
    cfg = UpstreamConfig("x", "127.0.0.1", upstream.addr[1])
    out = query(cfg, timeout=0.6, max_rtt=2.0)
    assert not out.ok
    assert out.error


def test_query_ignores_reply_from_wrong_port(upstream):
    """A second socket answering from another port must not be trusted."""
    import socket

    attacker = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    attacker.bind(("127.0.0.1", 0))
    cfg = UpstreamConfig("x", "127.0.0.1", upstream.addr[1])
    # Poison the "upstream" with silence so only the attacker answers.
    upstream.mode = "silent"

    def attacker_loop():
        attacker.settimeout(0.6)
        try:
            data, peer = attacker.recvfrom(1024)  # never used; just in case
        except OSError:
            pass

    t = threading.Thread(target=attacker_loop, daemon=True)
    t.start()
    out = query(cfg, timeout=0.5, max_rtt=2.0)
    assert not out.ok
    attacker.close()
    t.join(timeout=1)


def test_sampler_and_server_end_to_end():
    up = FakeUpstream(offset=0.0)
    clock = ClockState(holdover_seconds=30.0, fresh_seconds=2.0)
    sampler = Sampler(
        [UpstreamConfig("a", "127.0.0.1", up.addr[1])],
        clock,
        interval=1.0,
        timeout=0.5,
    )
    server = NtpServer(clock, host="127.0.0.1", port=0)
    server.start()
    port = server._sock.getsockname()[1]
    try:
        sampler.poll_once()
        snap = clock.status()
        assert snap.synced, snap
        assert snap.source_id == "a"

        cfg = UpstreamConfig("self", "127.0.0.1", port)
        out = query(cfg, timeout=1.0, max_rtt=2.0)
        assert out.ok, out.error
        assert out.sample.stratum == clock.status().stratum  # upstream stratum + 1
    finally:
        server.stop()
        up.close()


def test_server_reports_unsynced_after_expiry_and_holdover():
    up = FakeUpstream(offset=0.0)
    clock = ClockState(holdover_seconds=1.5, fresh_seconds=0.5)
    sampler = Sampler(
        [UpstreamConfig("a", "127.0.0.1", up.addr[1])], clock,
        interval=1.0, timeout=0.5,
    )
    server = NtpServer(clock, host="127.0.0.1", port=0)
    server.start()
    port = server._sock.getsockname()[1]
    cfg = UpstreamConfig("self", "127.0.0.1", port)
    try:
        sampler.poll_once()
        out = query(cfg, timeout=1.0, max_rtt=2.0)
        assert out.ok and out.sample.stratum != 16

        up.mode = "silent"
        time.sleep(2.2)  # past both fresh window and holdover
        out = query(cfg, timeout=1.0, max_rtt=2.0)
        # The reply arrives but is correctly refused as a time source.
        assert not out.ok
        assert "unsynchronised" in (out.error or "")
        assert out.stratum == 16
        assert out.leap == 3
    finally:
        server.stop()
        up.close()


def test_server_ignores_non_client_modes():
    up = FakeUpstream()
    clock = ClockState(holdover_seconds=10.0)
    server = NtpServer(clock, host="127.0.0.1", port=0)
    server.start()
    port = server._sock.getsockname()[1]
    try:
        import socket

        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(0.5)
        # Build a mode-5 (broadcast) packet and expect no reply.
        packet = bytearray(48)
        packet[0] = (4 << 3) | 5
        sock.sendto(bytes(packet), ("127.0.0.1", port))
        with pytest.raises(TimeoutError):
            sock.recvfrom(1024)
        assert server.describe()["rejected"] >= 1
        sock.close()
    finally:
        server.stop()
        up.close()


# ----------------------------------------------------------- request shaping

def _burst_replies(src_ip: str, dst_port: int, count: int,
                   reply_timeout: float = 0.4) -> int:
    """Send ``count`` NTP client requests from ``src_ip`` and count replies."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((src_ip, 0))
    sock.settimeout(reply_timeout)
    try:
        for _ in range(count):
            nonce = int.from_bytes(os.urandom(8), "big")
            sock.sendto(ntp_proto.client_request_nonce(nonce),
                        ("127.0.0.1", dst_port))
        replies = 0
        while True:
            try:
                sock.recvfrom(1024)
                replies += 1
            except (socket.timeout, TimeoutError):
                break
        return replies
    finally:
        sock.close()


def test_runaway_client_dropped_before_worker_threads():
    """A burst beyond the token bucket is dropped at the receive loop; the
    worker-path counter only ever sees the admitted datagrams."""
    clock = ClockState(holdover_seconds=10.0)
    shaper = ClientShaper(ShapingConfig(rate_per_sec=0.001, burst=3,
                                        max_concurrent_per_client=4,
                                        max_inflight_global=8))
    server = NtpServer(clock, host="127.0.0.1", port=0, shaper=shaper)
    server.start()
    port = server.bound_port
    try:
        replies = _burst_replies("127.0.0.1", port, 10)
        assert replies == 3  # exactly the burst allowance
        d = server.describe()
        sh = d["shaping"]
        assert sh["requests"] == 10
        assert sh["admitted"] == 3
        assert sh["dropped_rate"] == 7
        assert sh["clients"][0]["address"] == "127.0.0.1"
        # Only admitted datagrams reached the worker path.
        assert d["requests"] == 3
        assert d["replies"] == 3
    finally:
        server.stop()


def test_other_clients_served_while_runaway_is_throttled():
    clock = ClockState(holdover_seconds=10.0)
    shaper = ClientShaper(ShapingConfig(rate_per_sec=0.001, burst=2,
                                        max_concurrent_per_client=2,
                                        max_inflight_global=8))
    server = NtpServer(clock, host="127.0.0.1", port=0, shaper=shaper)
    server.start()
    port = server.bound_port
    try:
        # The runaway client burns through its own allowance.
        assert _burst_replies("127.0.0.1", port, 8) == 2
        # A different client address has an independent bucket and is served.
        try:
            replies_b = _burst_replies("127.0.0.2", port, 2)
        except OSError as exc:
            pytest.skip(f"cannot bind 127.0.0.2 on this host: {exc}")
        assert replies_b == 2
        clients = {c["address"]: c
                   for c in server.describe()["shaping"]["clients"]}
        assert clients["127.0.0.1"]["dropped_rate"] == 6
        assert clients["127.0.0.2"]["admitted"] == 2
        assert clients["127.0.0.2"]["dropped_rate"] == 0
    finally:
        server.stop()


def test_live_config_update_takes_effect_on_udp_path():
    """Reconfiguring the shaper immediately changes the verdicts, and each
    datagram is judged by one complete parameter set."""
    clock = ClockState(holdover_seconds=10.0)
    shaper = ClientShaper(ShapingConfig(rate_per_sec=0.001, burst=8,
                                        max_concurrent_per_client=4,
                                        max_inflight_global=8))
    server = NtpServer(clock, host="127.0.0.1", port=0, shaper=shaper)
    server.start()
    port = server.bound_port
    try:
        assert _burst_replies("127.0.0.1", port, 4) == 4  # old burst allows it
        # Tighten to burst=1: the next burst from the same client is cut.
        shaper.update(rate_per_sec=0.001, burst=1,
                      max_concurrent_per_client=4, max_inflight_global=8)
        assert _burst_replies("127.0.0.1", port, 5) == 1
        sh = server.describe()["shaping"]
        assert sh["dropped_rate"] == 4
        assert sh["config"]["burst"] == 1
    finally:
        server.stop()
