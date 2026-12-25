"""Keeps the leases of the Flows that a worker holds, while their handlers run."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import threading
import time
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, Final, Protocol

from ferricstore.batch_core import refused_batch_results
from ferricstore.client_helpers import _extend_lease_command_args
from ferricstore.errors import FerricStoreError

if TYPE_CHECKING:
    from ferricstore.worker_drain import HeldJobs, WorkerDrain

_NEVER: Final = float("inf")
_RENEWALS_IN_A_LEASE: Final = 3
_SHORTEST_PAUSE_S: Final = 0.001

LeaseMs = Callable[[str], int]


class Keeper(Protocol):
    """Renews what a worker's drain says it holds."""

    def keep(self, held: HeldJobs) -> None:
        """Set when the batch is renewed first."""

    def wake(self, held: HeldJobs) -> None:
        """Look again at what is held, when this batch comes before all others."""


def keeps_leases(client: Any, enabled: bool) -> bool:
    """Whether a worker of this client renews leases."""
    return enabled and callable(getattr(client, "extend_lease", None))


def _renewed_later(held: HeldJobs) -> None:
    pause_s = held.lease_ms / 1000 / _RENEWALS_IN_A_LEASE
    held.renew_at = time.monotonic() + max(pause_s, _SHORTEST_PAUSE_S)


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

    def keep(self, held: HeldJobs) -> None:
        """Set when the batch is renewed first."""
        held.lease_ms = self._lease_ms(held.state_name)
        _renewed_later(held)

    def wake(self, held: HeldJobs) -> None:
        """Start the thread, or wake it when this batch comes before all others."""
        with self._drain.lock:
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

    def close(self) -> None:
        """End the thread when nothing is held any more."""
        self._look_again.set()

    def _run(self) -> None:
        while True:
            with self._drain.lock:
                batches = self._drain.batches()
                if not batches:
                    self._thread = None
                    return
                self._next_at = _next_renewal(batches)
                self._look_again.clear()
            pause_s = self._next_at - time.monotonic()
            if pause_s > 0:
                self._look_again.wait(pause_s)
                continue
            for held in batches:
                if held.renew_at <= time.monotonic():
                    self._renew(held)

    def _renew(self, held: HeldJobs) -> None:
        _renewed_later(held)
        jobs = held.leases()
        if jobs:
            held.renewed(jobs, self._ask([job for _index, job in jobs], held.lease_ms))

    def _ask(self, jobs: list[Any], lease_ms: int) -> Sequence[Any]:
        send = getattr(self._client, "_execute_command_batch", None)
        if not callable(send):
            return [_answer(self._client.extend_lease, job, lease_ms) for job in jobs]
        try:
            return send(_commands(jobs, lease_ms))  # type: ignore[no-any-return]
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

    def keep(self, held: HeldJobs) -> None:
        """Set when the batch is renewed first."""
        held.lease_ms = self._lease_ms(held.state_name)
        _renewed_later(held)

    def wake(self, held: HeldJobs) -> None:
        """Set the timer to this batch when it comes before all others."""
        loop = asyncio.get_running_loop()
        if self._loop is not loop:
            self._loop = loop
            self._timer = None
            self._next_at = _NEVER
            self._tasks = set()
        if held.renew_at < self._next_at:
            self._set_timer(loop, held.renew_at)

    async def close(self) -> None:
        """Renew nothing more."""
        if self._timer is not None:
            self._timer.cancel()
        self._timer = None
        self._next_at = _NEVER
        tasks = tuple(self._tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def _set_timer(self, loop: asyncio.AbstractEventLoop, at: float) -> None:
        if self._timer is not None:
            self._timer.cancel()
        self._next_at = at
        self._timer = loop.call_later(max(at - time.monotonic(), 0.0), self._renew_due, loop)

    def _renew_due(self, loop: asyncio.AbstractEventLoop) -> None:
        self._timer = None
        self._next_at = _NEVER
        with self._drain.lock:
            batches = self._drain.batches()
        now = time.monotonic()
        for held in batches:
            if held.renew_at <= now:
                _renewed_later(held)
                task = loop.create_task(self._renew(held))
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)
        if batches:
            self._set_timer(loop, _next_renewal(batches))

    async def _renew(self, held: HeldJobs) -> None:
        if held.renewing:
            return
        held.renewing = True
        try:
            jobs = held.leases()
            if jobs:
                answers = await self._ask([job for _index, job in jobs], held.lease_ms)
                held.renewed(jobs, answers)
        finally:
            held.renewing = False

    async def _ask(self, jobs: list[Any], lease_ms: int) -> Sequence[Any]:
        send = getattr(self._client, "_execute_command_batch", None)
        try:
            if callable(send):
                answers = send(_commands(jobs, lease_ms))
                if inspect.isawaitable(answers):
                    answers = await answers
                if isinstance(answers, list) and len(answers) == len(jobs):
                    return answers
        except Exception as error:
            return _refusals(error, len(jobs))
        return [await _awaited(_answer(self._client.extend_lease, job, lease_ms)) for job in jobs]


def _commands(jobs: Sequence[Any], lease_ms: int) -> list[tuple[Any, ...]]:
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
        for job in jobs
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


__all__ = ["AsyncLeaseKeeper", "Keeper", "LeaseKeeper", "keeps_leases"]
