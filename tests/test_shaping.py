"""Unit tests for the per-client request shaper (deterministic fake clock)."""

import os
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from app.shaping import AdmitPermit, ClientShaper, ShapingConfig


class FakeClock:
    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t

    def advance(self, dt: float) -> None:
        self.t += dt


@pytest.fixture
def clock():
    return FakeClock()


def make_shaper(clock, **kwargs) -> ClientShaper:
    return ClientShaper(ShapingConfig(**kwargs), monotonic=clock)


def test_config_validation():
    with pytest.raises(ValueError):
        ShapingConfig(rate_per_sec=0)
    with pytest.raises(ValueError):
        ShapingConfig(burst=0)
    with pytest.raises(ValueError):
        ShapingConfig(max_concurrent_per_client=0)
    with pytest.raises(ValueError):
        ShapingConfig(max_inflight_global=0)
    with pytest.raises(ValueError):
        ShapingConfig(max_tracked_clients=0)


def test_burst_then_rate_limited(clock):
    shaper = make_shaper(clock, rate_per_sec=2, burst=3)
    permits = [shaper.admit("10.0.0.1") for _ in range(5)]
    assert [p is not None for p in permits] == [True, True, True, False, False]
    d = shaper.describe()
    assert d["requests"] == 5
    assert d["admitted"] == 3
    assert d["dropped_rate"] == 2
    for p in permits:
        if p:
            p.release()


def test_tokens_refill_at_configured_rate(clock):
    shaper = make_shaper(clock, rate_per_sec=2, burst=3,
                         max_concurrent_per_client=100)
    assert shaper.admit("c") is not None
    assert shaper.admit("c") is not None
    assert shaper.admit("c") is not None
    assert shaper.admit("c") is None
    clock.advance(1.0)  # +2 tokens
    assert shaper.admit("c") is not None
    assert shaper.admit("c") is not None
    assert shaper.admit("c") is None


def test_tokens_capped_at_burst(clock):
    shaper = make_shaper(clock, rate_per_sec=100, burst=4)
    clock.advance(60.0)  # would be 6000 tokens without the cap
    permits = [shaper.admit("c") for _ in range(5)]
    assert [p is not None for p in permits] == [True] * 4 + [False]


def test_per_client_concurrency_cap(clock):
    shaper = make_shaper(clock, rate_per_sec=1000, burst=1000,
                         max_concurrent_per_client=2, max_inflight_global=100)
    p1 = shaper.admit("c")
    p2 = shaper.admit("c")
    assert p1 is not None and p2 is not None
    assert shaper.admit("c") is None
    assert shaper.describe()["dropped_concurrency"] == 1
    p1.release()
    assert shaper.admit("c") is not None  # slot freed


def test_global_inflight_cap_shared_fairly(clock):
    shaper = make_shaper(clock, rate_per_sec=1000, burst=1000,
                         max_concurrent_per_client=10, max_inflight_global=2)
    assert shaper.admit("a") is not None
    assert shaper.admit("b") is not None
    # Global cap reached: a *third* client is dropped on the global limit.
    assert shaper.admit("c") is None
    d = shaper.describe()
    assert d["dropped_global"] == 1
    assert d["inflight_global"] == 2


def test_single_client_cannot_exhaust_global_slots(clock):
    """A runaway client is bounded by its own concurrency cap and bucket,
    leaving global slots for everyone else."""
    shaper = make_shaper(clock, rate_per_sec=1000, burst=1000,
                         max_concurrent_per_client=2, max_inflight_global=8)
    held_a = [shaper.admit("runaway") for _ in range(2)]
    assert all(held_a)
    # Third concurrent request from the same client: its own cap stops it,
    # not the global one — 6 global slots remain free.
    assert shaper.admit("runaway") is None
    assert shaper.describe()["dropped_concurrency"] == 1
    others = []
    for name in ("b1", "b2", "b3"):
        others.append(shaper.admit(name))
        others.append(shaper.admit(name))
    assert all(others)
    assert shaper.describe()["inflight_global"] == 8
    # Now the global cap is what stops the next client.
    assert shaper.admit("b4") is None
    assert shaper.describe()["dropped_global"] == 1
    # The runaway client still cannot get past its own cap even though it
    # has tokens: global slots freed by others are not its to take.
    for p in others:
        p.release()
    assert shaper.admit("runaway") is None
    assert shaper.describe()["dropped_concurrency"] == 2


def test_rate_limits_global_slot_recycling(clock):
    """Even with free global slots, a client only recycles its concurrency
    at its token rate: slow drip means it can never flood the workers."""
    shaper = make_shaper(clock, rate_per_sec=1, burst=2,
                         max_concurrent_per_client=2, max_inflight_global=100)
    for _ in range(50):  # hammering attempts, one per 10 ms
        permit = shaper.admit("runaway")
        if permit:
            permit.release()
        clock.advance(0.01)
    d = shaper.describe()
    # ~2 (initial burst) + 50*0.01s * 1/s ≈ 2.5 tokens → 4 admissions max.
    assert d["admitted"] <= 4
    assert d["dropped_rate"] >= 46


def test_clients_metered_independently(clock):
    shaper = make_shaper(clock, rate_per_sec=1, burst=2)
    assert shaper.admit("a") is not None
    assert shaper.admit("a") is not None
    assert shaper.admit("a") is None      # a exhausted its own bucket
    assert shaper.admit("b") is not None  # b has a fresh, independent bucket
    assert shaper.admit("b") is not None
    assert shaper.admit("b") is None


def test_config_update_applies_as_one_complete_set(clock):
    """Each datagram is judged by exactly one full parameter set."""
    shaper = make_shaper(clock, rate_per_sec=0.1, burst=2,
                         max_concurrent_per_client=1, max_inflight_global=10)
    p1 = shaper.admit("c")
    assert p1 is not None                      # tokens 2→1, inflight 1
    assert shaper.admit("c") is None           # own concurrency cap; token kept
    assert shaper.describe()["dropped_concurrency"] == 1
    # Update the whole set: concurrency 5.  The very next datagram is judged
    # by the new complete set — the retained token plus the new cap admit it.
    shaper.update(max_concurrent_per_client=5)
    p2 = shaper.admit("c")
    assert p2 is not None                      # tokens 1→0, inflight 2
    # Bucket now empty; rate 0.1/s means no new token for a long time.
    assert shaper.admit("c") is None
    assert shaper.describe()["dropped_rate"] == 1
    # New set: fast refill.  50 ms → ~5 tokens, capped at the burst of 2,
    # and the concurrency allowance of 5 from the *same* set still applies.
    shaper.update(rate_per_sec=100)
    clock.advance(0.05)
    assert shaper.admit("c") is not None
    assert shaper.admit("c") is not None
    assert shaper.admit("c") is None
    # Shrinking the burst caps existing tokens on the next refill.
    shaper.update(burst=1)
    clock.advance(10.0)  # would add 1000 tokens; capped at the new burst of 1
    assert shaper.admit("c") is not None
    assert shaper.admit("c") is None
    p1.release()
    p2.release()


def test_update_is_atomic_and_validated(clock):
    shaper = make_shaper(clock, rate_per_sec=5, burst=5)
    before = shaper.config
    with pytest.raises(ValueError):
        shaper.update(rate_per_sec=-1)
    assert shaper.config is before  # failed update changed nothing
    after = shaper.update(rate_per_sec=9)
    assert shaper.config is after
    assert shaper.config.rate_per_sec == 9
    assert shaper.config.burst == 5  # untouched fields preserved


def test_interleaved_updates_and_arrivals_never_tear(clock):
    """Hammer admit/release from several threads while another thread swaps
    the config back and forth.  Invariants must hold at every observation:
    per-client inflight never exceeds *either* set's concurrency cap, global
    inflight never exceeds either set's global cap, and counters conserve."""
    cfg_a = dict(rate_per_sec=1000, burst=1000, max_concurrent_per_client=2,
                 max_inflight_global=4)
    cfg_b = dict(rate_per_sec=1000, burst=1000, max_concurrent_per_client=3,
                 max_inflight_global=6)
    shaper = make_shaper(clock, **cfg_a)
    stop = threading.Event()
    violations: list[str] = []

    def worker(name: str) -> None:
        while not stop.is_set():
            permit = shaper.admit(name)
            if permit is not None:
                permit.release()

    def updater() -> None:
        toggle = False
        while not stop.is_set():
            if toggle:
                shaper.update(**cfg_a)
            else:
                shaper.update(**cfg_b)
            toggle = not toggle

    threads = [threading.Thread(target=worker, args=(f"c{i}",), daemon=True)
               for i in range(4)]
    threads.append(threading.Thread(target=updater, daemon=True))
    for t in threads:
        t.start()
    max_conc = max(cfg_a["max_concurrent_per_client"], cfg_b["max_concurrent_per_client"])
    max_glob = max(cfg_a["max_inflight_global"], cfg_b["max_inflight_global"])
    for _ in range(200):
        d = shaper.describe()
        if d["inflight_global"] > max_glob:
            violations.append(f"global inflight {d['inflight_global']} > {max_glob}")
        for c in d["clients"]:
            if c["inflight"] > max_conc:
                violations.append(f"{c['address']} inflight {c['inflight']} > {max_conc}")
        if d["requests"] != d["admitted"] + d["dropped"]:
            violations.append("counter conservation broken")
    stop.set()
    for t in threads:
        t.join(timeout=2)
    d = shaper.describe()
    assert d["inflight_global"] == 0  # every permit was released
    assert all(c["inflight"] == 0 for c in d["clients"])
    assert not violations, violations[:5]


def test_client_table_is_bounded_with_lru_eviction(clock):
    shaper = make_shaper(clock, rate_per_sec=1, burst=1, max_tracked_clients=3)
    for ip in ("10.0.0.1", "10.0.0.2", "10.0.0.3"):
        assert shaper.admit(ip) is not None
    clock.advance(0.01)
    shaper.admit("10.0.0.1")  # refresh recency (dropped on rate, still seen)
    shaper.admit("10.0.0.4")  # evicts 10.0.0.2, the least recently seen
    d = shaper.describe()
    assert d["tracked_clients"] == 3
    addresses = [c["address"] for c in d["clients"]]
    assert "10.0.0.2" not in addresses
    assert set(addresses) == {"10.0.0.1", "10.0.0.3", "10.0.0.4"}


def test_evicted_client_permit_still_releases_correctly(clock):
    shaper = make_shaper(clock, rate_per_sec=1000, burst=1000,
                         max_concurrent_per_client=5, max_inflight_global=10,
                         max_tracked_clients=2)
    permit = shaper.admit("old")
    assert permit is not None
    shaper.admit("x")
    shaper.admit("y")  # evicts "old" while its permit is still held
    assert shaper.describe()["inflight_global"] == 3
    permit.release()   # must still decrement the global counter
    d = shaper.describe()
    assert d["inflight_global"] == 2
    assert "old" not in [c["address"] for c in d["clients"]]


def test_permit_release_is_idempotent(clock):
    shaper = make_shaper(clock)
    permit = shaper.admit("c")
    assert permit is not None
    permit.release()
    permit.release()
    d = shaper.describe()
    assert d["inflight_global"] == 0
    assert d["clients"][0]["inflight"] == 0


def test_describe_is_bounded_and_counts_per_client(clock):
    shaper = make_shaper(clock, rate_per_sec=1, burst=1, max_tracked_clients=5)
    for i in range(7):
        shaper.admit(f"10.0.0.{i}")
        shaper.admit(f"10.0.0.{i}")  # second per client: dropped on rate
    d = shaper.describe()
    assert len(d["clients"]) <= 5
    assert d["requests"] == 14
    assert d["admitted"] + d["dropped"] == 14
    for c in d["clients"]:
        assert c["requests"] == c["admitted"] + (
            c["dropped_rate"] + c["dropped_concurrency"] + c["dropped_global"]
        )


def test_counters_start_at_zero(clock):
    """A fresh shaper (i.e. after a restart) reports all-zero counters."""
    d = make_shaper(clock).describe()
    for key in ("requests", "admitted", "dropped", "dropped_rate",
                "dropped_concurrency", "dropped_global", "inflight_global",
                "tracked_clients"):
        assert d[key] == 0, key
    assert d["clients"] == []


def test_admit_permit_context_manager(clock):
    shaper = make_shaper(clock, max_concurrent_per_client=1, rate_per_sec=100,
                         burst=100)
    with shaper.admit("c") as permit:
        assert isinstance(permit, AdmitPermit)
        assert shaper.describe()["inflight_global"] == 1
    assert shaper.describe()["inflight_global"] == 0
