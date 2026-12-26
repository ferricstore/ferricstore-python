"""Keeps the leases of the Flows that a worker holds, while their handlers run."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import math
import threading
import time
from collections.abc import Callable, Sequence
from typing import Any, Final

from ferricstore.batch_core import refused_batch_results
from ferricstore.client_helpers import _extend_lease_command_args
from ferricstore.errors import FerricStoreError
from ferricstore.worker_drain import HeldJobs, WorkerDrain

_NEVER: Final = float("inf")
_RENEWALS_IN_A_LEASE: Final = 3
_SHORTEST_PAUSE_S: Final = 0.001
_CLOSE_JOIN_TIMEOUT_S: Final = 0.25

LeaseMs = Callable[[str], int]


def keeps_leases(client: Any, enabled: bool) -> bool:
    """Whether a worker of this client renews leases."""
    return enabled and callable(getattr(client, "extend_lease", None))


def _next_time(lease_ms: int) -> float:
    pause_s = lease_ms / 1000 / _RENEWALS_IN_A_LEASE
    return time.monotonic() + max(pause_s, _SHORTEST_PAUSE_S)


def _next_renewal(batches: Sequence[HeldJobs]) -> float:
    return min((held.renew_at for held in batches), default=_NEVER)


class LeaseKeeper:
    """Renews leases from a thread that runs only while the worker holds something."""

    def __init__(self, client: Any, drain: WorkerDrain, lease_ms: LeaseMs) -> None:
        """Keep the leases of what ``drain`` holds, each for as long as its state says."""
        self._client = client
        self._drain = drain
        self._lease_ms = lease_ms
        self._look_again = threading.Event()
        self._next_at = _NEVER
        self._thread: threading.Thread | None = None
        self._closed = False

    def keep(self, held: HeldJobs) -> None:
        """Set when the batch is renewed first."""
        lease_ms = self._lease_ms(held.state_name)
        held.init_leases(lease_ms, _next_time(lease_ms))

    def wake(self, held: HeldJobs) -> None:
        """Start the thread, or wake it when this batch comes before all others."""
        with self._drain.lock:
            if self._closed or held.renew_at == _NEVER:
                return
            if self._thread is not None:
                if held.renew_at < self._next_at:
                    self._look_again.set()
                return
            self._next_at = held.renew_at
            thread = threading.Thread(
                target=self._run, name="ferricstore-worker-leases", daemon=True
            )
            self._thread = thread
            try:
                thread.start()
            except RuntimeError:
                # The program is ending. The lease then runs out as it did before.
                self._thread = None

    def empty(self) -> None:
        """Wake the thread so it can exit once nothing is held."""
        self._look_again.set()

    def close(self, timeout: float = _CLOSE_JOIN_TIMEOUT_S) -> None:
        """End the thread and wait briefly for any renewal in flight to finish."""
        with self._drain.lock:
            self._closed = True
            thread = self._thread
            self._look_again.set()
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=min(max(timeout, 0.0), _CLOSE_JOIN_TIMEOUT_S))

    def _run(self) -> None:
        current = threading.current_thread()
        try:
            while True:
                with self._drain.lock:
                    if self._closed:
                        return
                    batches = self._drain.batches()
                    if not batches:
                        return
                    self._next_at = _next_renewal(batches)
                    self._look_again.clear()
                pause_s = self._next_at - time.monotonic()
                if pause_s > 0:
                    wait_s = (
                        None if not math.isfinite(pause_s) else min(pause_s, threading.TIMEOUT_MAX)
                    )
                    self._look_again.wait(wait_s)
                    continue
                now = time.monotonic()
                for held in batches:
                    if held.renew_at <= now:
                        self._renew(held, now)
        finally:
            with self._drain.lock:
                if self._thread is current:
                    self._thread = None

    def _renew(self, held: HeldJobs, now: float) -> None:
        due = held.due_leases(now)
        if due:
            answers = self._ask([(job, lease_ms) for _index, job, lease_ms in due])
            held.renewed([(index, job) for index, job, _lease_ms in due], answers)

    def _ask(self, jobs: list[tuple[Any, int]]) -> Sequence[Any]:
        send = getattr(self._client, "_execute_command_batch", None)
        if not callable(send):
            return [_answer(self._client.extend_lease, job, lease_ms) for job, lease_ms in jobs]
        try:
            return send(_commands(jobs))  # type: ignore[no-any-return]
        except Exception as error:
            return _refusals(error, len(jobs))


class AsyncLeaseKeeper:
    """Renews leases from the worker's event loop."""

    def __init__(self, client: Any, drain: WorkerDrain, lease_ms: LeaseMs) -> None:
        """Keep the leases of what ``drain`` holds, each for as long as its state says."""
        self._client = client
        self._drain = drain
        self._lease_ms = lease_ms
        self._loop: asyncio.AbstractEventLoop | None = None
        self._timer: asyncio.TimerHandle | None = None
        self._next_at = _NEVER
        self._tasks: set[asyncio.Task[None]] = set()
        self._closed = False

    def keep(self, held: HeldJobs) -> None:
        """Set when the batch is renewed first."""
        lease_ms = self._lease_ms(held.state_name)
        held.init_leases(lease_ms, _next_time(lease_ms))

    def wake(self, held: HeldJobs) -> None:
        """Set the timer to this batch when it comes before all others."""
        if self._closed or held.renewing or held.renew_at == _NEVER:
            return
        loop = asyncio.get_running_loop()
        if self._loop is not loop:
            self._loop = loop
            self._timer = None
            self._next_at = _NEVER
            self._tasks = set()
        if held.renew_at < self._next_at:
            self._set_timer(loop, held.renew_at)

    def empty(self) -> None:
        """Cancel the pending timer once nothing is held."""
        timer = self._timer
        self._timer = None
        self._next_at = _NEVER
        if timer is None:
            return
        loop = self._loop
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if loop is None or running is loop:
            timer.cancel()
        elif not loop.is_closed():
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(timer.cancel)

    def stop(self) -> None:
        """Stop scheduling and cancel any in-flight renewal tasks without awaiting them."""
        self._closed = True
        self.empty()
        for task in tuple(self._tasks):
            task.cancel()

    async def close(self) -> None:
        """Renew nothing more."""
        self.stop()
        tasks = tuple(self._tasks)
        await asyncio.gather(*tasks, return_exceptions=True)

    def _set_timer(self, loop: asyncio.AbstractEventLoop, at: float) -> None:
        if self._timer is not None:
            self._timer.cancel()
        self._next_at = at
        self._timer = loop.call_later(max(at - time.monotonic(), 0.0), self._renew_due, loop)

    def _renew_due(self, loop: asyncio.AbstractEventLoop) -> None:
        self._timer = None
        self._next_at = _NEVER
        if self._closed:
            return
        with self._drain.lock:
            batches = self._drain.batches()
        now = time.monotonic()
        for held in batches:
            if held.renew_at <= now and not held.renewing:
                due = held.due_leases(now)
                if due:
                    held.renewing = True
                    task = loop.create_task(self._renew(held, due))
                    self._tasks.add(task)
                    task.add_done_callback(self._tasks.discard)
        if batches:
            next_at = min(
                (held.renew_at for held in batches if not held.renewing),
                default=_NEVER,
            )
            if next_at < _NEVER:
                self._set_timer(loop, next_at)

    async def _renew(self, held: HeldJobs, due: list[tuple[int, Any, int]]) -> None:
        try:
            answers = await self._ask([(job, lease_ms) for _index, job, lease_ms in due])
            held.renewed([(index, job) for index, job, _lease_ms in due], answers)
        finally:
            held.renewing = False
            if not self._closed and not held.settled and held.renew_at < _NEVER:
                self.wake(held)

    async def _ask(self, jobs: list[tuple[Any, int]]) -> Sequence[Any]:
        send = getattr(self._client, "_execute_command_batch", None)
        try:
            if callable(send):
                answers = send(_commands(jobs))
                if inspect.isawaitable(answers):
                    answers = await answers
                if isinstance(answers, list) and len(answers) == len(jobs):
                    return answers
        except Exception as error:
            return _refusals(error, len(jobs))
        return [
            await _awaited(_answer(self._client.extend_lease, job, lease_ms))
            for job, lease_ms in jobs
        ]


def _commands(jobs: Sequence[tuple[Any, int]]) -> list[tuple[Any, ...]]:
    return [
        tuple(
            _extend_lease_command_args(
                job.id,
                job.lease_token,
                fencing_token=job.fencing_token,
                lease_ms=lease_ms,
                partition_key=job.partition_key,
            )
        )
        for job, lease_ms in jobs
    ]


def _refusals(error: Exception, count: int) -> list[Any]:
    if isinstance(error, FerricStoreError):
        with contextlib.suppress(FerricStoreError):
            return refused_batch_results(error, count)
    return [error] * count


def _answer(extend_lease: Callable[..., Any], job: Any, lease_ms: int) -> Any:
    try:
        return extend_lease(
            job.id,
            lease_token=job.lease_token,
            fencing_token=job.fencing_token,
            lease_ms=lease_ms,
            partition_key=job.partition_key,
        )
    except Exception as error:
        return error


async def _awaited(answer: Any) -> Any:
    try:
        return await answer if inspect.isawaitable(answer) else answer
    except Exception as error:
        return error


__all__ = ["AsyncLeaseKeeper", "LeaseKeeper", "keeps_leases"]
