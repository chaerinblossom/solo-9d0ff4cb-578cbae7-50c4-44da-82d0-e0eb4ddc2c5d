"""Per-client request shaping for the NTP responder.

A runaway device on the isolated network may spray NTP requests; this module
keeps such a client from starving the others.  Every datagram is judged in
the receive loop, *before* a worker thread is spawned, against one complete
immutable :class:`ShapingConfig` snapshot:

* per-client token bucket (sustained rate + burst allowance),
* per-client in-flight (concurrency) cap,
* global in-flight cap across all clients.

A client only consumes a global slot *after* passing its own bucket and its
own concurrency cap, so one client can never hold more than
``max_concurrent_per_client`` global slots, and can only refill them at the
pace its own token bucket allows.  Accounting is per client address and
bounded: at most ``max_tracked_clients`` entries are kept, evicting the
least-recently-seen one.  All counters live in memory only, so a restart
restarts them from zero.
"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from dataclasses import dataclass, replace
from typing import Callable


@dataclass(frozen=True)
class ShapingConfig:
    """One complete, immutable set of shaping parameters.

    The shaper swaps the whole object on reconfiguration, and the receive
    path reads the reference exactly once per datagram, so every datagram is
    judged by a single consistent parameter set — never a torn mix of old
    and new values when an update interleaves with arrivals.
    """

    rate_per_sec: float = 4.0          # token refill rate per client
    burst: float = 16.0                # token bucket capacity per client
    max_concurrent_per_client: int = 4  # in-flight cap per client
    max_inflight_global: int = 32      # in-flight cap across all clients
    max_tracked_clients: int = 256     # bound on the per-client stats table

    def __post_init__(self) -> None:
        if self.rate_per_sec <= 0:
            raise ValueError("rate_per_sec must be positive")
        if self.burst < 1:
            raise ValueError("burst must be at least 1")
        if self.max_concurrent_per_client < 1:
            raise ValueError("max_concurrent_per_client must be at least 1")
        if self.max_inflight_global < 1:
            raise ValueError("max_inflight_global must be at least 1")
        if self.max_tracked_clients < 1:
            raise ValueError("max_tracked_clients must be at least 1")


@dataclass
class _ClientState:
    """Mutable accounting for one client address."""

    tokens: float
    last_refill: float
    inflight: int = 0
    requests: int = 0
    admitted: int = 0
    dropped_rate: int = 0
    dropped_concurrency: int = 0
    dropped_global: int = 0
    last_seen: float = 0.0


class AdmitPermit:
    """Handle for one admitted datagram.

    Holds a direct reference to the client state (not the address key), so
    releasing still decrements the right counters even if the client row was
    evicted from the bounded table meanwhile.  Release is idempotent.
    """

    __slots__ = ("_shaper", "_state", "_released")

    def __init__(self, shaper: "ClientShaper", state: _ClientState) -> None:
        self._shaper = shaper
        self._state = state
        self._released = False

    def release(self) -> None:
        if self._released:
            return
        self._released = True
        self._shaper._release(self._state)

    def __enter__(self) -> "AdmitPermit":
        return self

    def __exit__(self, *exc) -> bool:
        self.release()
        return False


class ClientShaper:
    """Thread-safe per-client traffic shaper.

    All mutable state is guarded by one lock; a judgement is O(1).  The
    monotonic clock is injectable for deterministic tests.
    """

    def __init__(
        self,
        config: ShapingConfig | None = None,
        *,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._config = config or ShapingConfig()
        self._mono = monotonic
        self._lock = threading.Lock()
        self._clients: "OrderedDict[str, _ClientState]" = OrderedDict()
        self._inflight_global = 0
        self._requests = 0
        self._admitted = 0
        self._dropped_rate = 0
        self._dropped_concurrency = 0
        self._dropped_global = 0

    # ------------------------------------------------------------- config
    @property
    def config(self) -> ShapingConfig:
        # Reading one reference is atomic, and the object is immutable, so
        # any judgement made from it uses one complete parameter set.
        return self._config

    def update(self, **changes) -> ShapingConfig:
        """Atomically replace the whole config; returns the new snapshot."""
        with self._lock:
            self._config = replace(self._config, **changes)  # re-validates
            return self._config

    # ----------------------------------------------------------- judgement
    def admit(self, client: str) -> AdmitPermit | None:
        """Judge one datagram from ``client``; returns a permit or None.

        Order of checks: token bucket, per-client concurrency, global
        in-flight.  A failed check consumes nothing, so a client throttled
        on one dimension is not penalised on the others.
        """
        cfg = self._config  # one complete snapshot for this datagram
        now = self._mono()
        with self._lock:
            self._requests += 1
            state = self._clients.get(client)
            if state is None:
                if len(self._clients) >= cfg.max_tracked_clients:
                    # Evict the least-recently-seen client.  If it still has
                    # in-flight permits, they keep their state object alive
                    # and release correctly; the global count stays exact.
                    self._clients.popitem(last=False)
                state = _ClientState(tokens=cfg.burst, last_refill=now, last_seen=now)
                self._clients[client] = state
            else:
                self._clients.move_to_end(client)
            state.requests += 1
            state.last_seen = now

            elapsed = now - state.last_refill
            if elapsed > 0:
                state.tokens = min(cfg.burst, state.tokens + elapsed * cfg.rate_per_sec)
                state.last_refill = now

            if state.tokens < 1.0:
                state.dropped_rate += 1
                self._dropped_rate += 1
                return None
            if state.inflight >= cfg.max_concurrent_per_client:
                state.dropped_concurrency += 1
                self._dropped_concurrency += 1
                return None
            if self._inflight_global >= cfg.max_inflight_global:
                state.dropped_global += 1
                self._dropped_global += 1
                return None

            state.tokens -= 1.0
            state.inflight += 1
            state.admitted += 1
            self._inflight_global += 1
            self._admitted += 1
            return AdmitPermit(self, state)

    def _release(self, state: _ClientState) -> None:
        with self._lock:
            if state.inflight > 0:
                state.inflight -= 1
                self._inflight_global -= 1

    # ------------------------------------------------------------- report
    def describe(self) -> dict:
        """Bounded snapshot for the web UI; counters are since process start."""
        cfg = self._config
        with self._lock:
            now = self._mono()
            clients = [
                {
                    "address": addr,
                    "requests": st.requests,
                    "admitted": st.admitted,
                    "dropped_rate": st.dropped_rate,
                    "dropped_concurrency": st.dropped_concurrency,
                    "dropped_global": st.dropped_global,
                    "inflight": st.inflight,
                    "tokens": round(st.tokens, 2),
                    "last_seen_age": round(max(0.0, now - st.last_seen), 3),
                }
                for addr, st in self._clients.items()
            ]
            # Most recently active first; the list is bounded by
            # max_tracked_clients because the table itself is.
            clients.sort(key=lambda c: c["last_seen_age"])
            return {
                "config": {
                    "rate_per_sec": cfg.rate_per_sec,
                    "burst": cfg.burst,
                    "max_concurrent_per_client": cfg.max_concurrent_per_client,
                    "max_inflight_global": cfg.max_inflight_global,
                    "max_tracked_clients": cfg.max_tracked_clients,
                },
                "requests": self._requests,
                "admitted": self._admitted,
                "dropped": self._dropped_rate + self._dropped_concurrency + self._dropped_global,
                "dropped_rate": self._dropped_rate,
                "dropped_concurrency": self._dropped_concurrency,
                "dropped_global": self._dropped_global,
                "inflight_global": self._inflight_global,
                "tracked_clients": len(self._clients),
                "clients": clients,
            }
