"""Bounded forwarding slots, separate from the control-plane request path.

Forwarded GETs are the only requests that can be slow (an upstream may take a
while to answer).  They are admitted through this limiter, which:

* caps how many upstream calls may be in flight at once;
* lets a request wait for a free slot *before* it reads the routing table, so a
  queued request always uses the table that is current when it is dispatched;
* releases the slot on success, upstream failure, timeout, or cancellation;
* keeps counters (/status observability) that never require holding the slot.

Only coroutines are parked here -- no executor thread is blocked -- so the
event loop (and therefore subscription updates and ``/status``) stays free even
when every slot is occupied by a slow backend.

A hand-rolled semaphore is used instead of ``asyncio.Semaphore`` so the object
can be created at import time and survive the short-lived event loops a test
client creates; each waiter's future belongs to whichever loop queued it.
"""

from __future__ import annotations

import asyncio
import threading
from collections import deque
from dataclasses import dataclass, field


@dataclass
class _Waiter:
    """One queued request.

    ``granted`` flips to True only when ``release`` hands the slot over.  It
    tells the cancelled acquirer whether the slot it never got to use still
    needs to be given back.
    """

    future: asyncio.Future = field(repr=False)
    granted: bool = False


class ForwardLimiter:
    def __init__(self, capacity: int) -> None:
        if capacity < 1:
            raise ValueError("forward concurrency must be at least 1")
        self._capacity = capacity
        self._available = capacity
        self._waiters: deque[_Waiter] = deque()
        self._stats_lock = threading.Lock()
        self._in_flight = 0
        self._waiting = 0
        self._peak_in_flight = 0
        self._peak_waiting = 0
        self._acquired_total = 0

    @property
    def capacity(self) -> int:
        return self._capacity

    def stats(self) -> dict:
        with self._stats_lock:
            return {
                "max_concurrency": self._capacity,
                "in_flight": self._in_flight,
                "waiting": self._waiting,
                "peak_in_flight": self._peak_in_flight,
                "peak_waiting": self._peak_waiting,
                "acquired_total": self._acquired_total,
            }

    def discard_waiters(self) -> None:
        """Cancel any request still queued from a stopped event loop.

        Slots held by such requests were already given back by their
        ``finally`` blocks; only the queue entries are stale.
        """
        with self._stats_lock:
            while self._waiters:
                waiter = self._waiters.popleft()
                self._waiting -= 1
                if not waiter.future.done():
                    waiter.future.cancel()

    def reset_stats(self) -> None:
        """Clear historical high-water marks; live in-flight/waiting stay as-is."""
        with self._stats_lock:
            self._peak_in_flight = self._in_flight
            self._peak_waiting = self._waiting
            self._acquired_total = 0

    def _grant(self) -> None:
        """Account one newly admitted request. Caller holds ``_stats_lock``."""
        self._in_flight += 1
        self._peak_in_flight = max(self._peak_in_flight, self._in_flight)
        self._acquired_total += 1

    async def acquire(self) -> None:
        """Wait for a slot and mark this request as in flight."""
        with self._stats_lock:
            if self._available > 0:
                self._available -= 1
                self._grant()
                return
            # Queue before parking so /status can see the wait immediately.
            self._waiting += 1
            self._peak_waiting = max(self._peak_waiting, self._waiting)
            waiter = _Waiter(future=asyncio.get_running_loop().create_future())
            self._waiters.append(waiter)

        try:
            await waiter.future
        except asyncio.CancelledError:
            with self._stats_lock:
                queued = waiter in self._waiters
                if queued:
                    self._waiters.remove(waiter)
                    self._waiting -= 1
                granted = waiter.granted
            if granted:
                # The slot was handed over, but this request was cancelled
                # before it could use it; give it back rather than leak.
                self.release()
            raise

    def release(self) -> None:
        with self._stats_lock:
            self._in_flight -= 1
            while self._waiters:
                waiter = self._waiters.popleft()
                self._waiting -= 1
                if waiter.future.done() or waiter.future.get_loop().is_closed():
                    # Timed out/cancelled between queueing and hand-off, or
                    # left over from an event loop that has since stopped.
                    if not waiter.future.done():
                        waiter.future.cancel()
                    continue
                # Hand the slot straight to the next waiter: ``_available``
                # never changes, and the waiter was already counted as waiting.
                waiter.granted = True
                self._grant()
                waiter.future.set_result(True)
                return
            self._available += 1
