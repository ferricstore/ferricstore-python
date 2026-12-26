"""Lanes of their own for commands that wait at the server."""

from __future__ import annotations

import heapq
import math
import threading
import time
from collections import deque
from collections.abc import Callable
from concurrent.futures import Future
from functools import partial
from typing import Any

FIRST_WAITING_LANE = 1 << 20
MAX_WAITING_LANES = 512


class WaitingLanes:
    """The lanes of one connection for commands that wait at the server.

    The server does the commands of a lane one after the other, so each waiting command gets a
    lane of its own and holds up nobody. Lanes are used again, since a server allows a
    connection only 1,024 of them.
    """

    def __init__(self) -> None:
        """Start without lanes; they are made when commands wait."""
        self._lock = threading.Lock()
        self._ready: deque[int] = deque()
        self._free: list[tuple[float, int, int]] = []
        self._busy: dict[int, tuple[float, int]] = {}
        self._turns: dict[int, int] = {}
        self._epoch = 0

    def take(self, wait_s: float, otherwise: int) -> tuple[int, Callable[[], None] | None]:
        """Take a lane that no command waits on; ``otherwise`` when there is none.

        Returns:
            The lane, and what to call when the answer is there. When the caller gives up
            before, the lane is used again once the server has waited ``wait_s`` seconds.
        """
        now = time.monotonic()
        with self._lock:
            lane = self._next_free(now)
            if lane is None:
                if len(self._turns) >= MAX_WAITING_LANES:
                    return otherwise, None
                lane = FIRST_WAITING_LANE + len(self._turns)
            turn = self._turns.get(lane, 0) + 1
            self._turns[lane] = turn
            free_at = now + wait_s
            self._busy[lane] = (free_at, turn)
            if math.isfinite(free_at):
                heapq.heappush(self._free, (free_at, lane, turn))
                if len(self._free) > MAX_WAITING_LANES:
                    self._compact_free_locked()
            epoch = self._epoch
        return lane, partial(self._give_back, epoch, lane, turn)

    def reset(self) -> None:
        """Forget all lanes when the connection closes, so a reconnect starts clean."""
        with self._lock:
            self._epoch += 1
            self._ready.clear()
            self._free.clear()
            self._busy.clear()
            self._turns.clear()

    def _next_free(self, now: float) -> int | None:
        if self._ready:
            return self._ready.popleft()
        while self._free:
            free_at, lane, turn = self._free[0]
            active = self._busy.get(lane)
            stale = active is None or active[1] != turn
            if not stale and free_at > now:
                return None
            heapq.heappop(self._free)
            if not stale:
                self._busy.pop(lane, None)
                return lane
        return None

    def _compact_free_locked(self) -> None:
        self._free = [
            (free_at, lane, turn)
            for lane, (free_at, turn) in self._busy.items()
            if math.isfinite(free_at)
        ]
        heapq.heapify(self._free)

    def _give_back(self, epoch: int, lane: int, turn: int) -> None:
        with self._lock:
            if self._epoch == epoch and self._turns.get(lane) == turn and lane in self._busy:
                self._busy.pop(lane)
                self._ready.append(lane)


def release_lane_on_response(
    future: Future[Any],
    give_back: Callable[[], None] | None,
) -> None:
    """Return a waiting lane only when a server response arrives on ``future``."""
    if give_back is None:
        return

    def _on_done(done: Future[Any]) -> None:
        if not done.cancelled() and done.exception() is None:
            give_back()

    future.add_done_callback(_on_done)


def select_lane(
    adapter: Any,
    lane_id: int,
    *,
    exact_lane: bool,
    wait_s: float,
) -> tuple[int, Callable[[], None] | None]:
    """Choose the lane of a request, and say what to call when its answer is there.

    A session stays on its one lane, because its commands belong together.
    """
    if wait_s and getattr(adapter, "_fixed_lane_id", None) is None:
        lanes = getattr(adapter, "_waiting_lanes", None)
        if lanes is not None:
            otherwise = lane_id if exact_lane else adapter._next_lane_id(lane_id)
            taken: tuple[int, Callable[[], None] | None] = lanes.take(wait_s, otherwise)
            return taken
    return (lane_id if exact_lane else adapter._next_lane_id(lane_id)), None


__all__ = ["WaitingLanes", "release_lane_on_response", "select_lane"]
