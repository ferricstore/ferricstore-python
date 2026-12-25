"""Lanes of their own for commands that wait at the server."""

from __future__ import annotations

import heapq
import threading
import time
from collections.abc import Callable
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
        self._free: list[tuple[float, int, int]] = []
        self._turns: dict[int, int] = {}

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
            heapq.heappush(self._free, (now + wait_s, lane, turn))
        return lane, partial(self._give_back, lane, turn)

    def _next_free(self, now: float) -> int | None:
        while self._free:
            free_at, lane, turn = self._free[0]
            used_since = self._turns[lane] != turn
            if free_at > now and not used_since:
                return None
            heapq.heappop(self._free)
            if not used_since:
                return lane
        return None

    def _give_back(self, lane: int, turn: int) -> None:
        with self._lock:
            if self._turns[lane] == turn:
                heapq.heappush(self._free, (0.0, lane, turn))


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


__all__ = ["WaitingLanes", "select_lane"]
