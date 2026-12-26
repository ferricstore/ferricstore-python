"""What a worker holds, so that a drain can hand it back."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from enum import Enum
from functools import partial
from typing import Any, Final, Protocol, cast

from ferricstore.batch_core import BatchValueMatcher
from ferricstore.config_validation import validate_release_reason
from ferricstore.flow_release import released_count
from ferricstore.types import ClaimedFlow, FlowRecord
from ferricstore.worker_core import (
    AsyncWorkerInvocationTracker,
    CloseDeadline,
    CloseTimeoutError,
    many_item_error,
    raise_task_errors,
    task_terminal_error,
)
from ferricstore.worker_recovery import lost_the_server
from ferricstore.workflow_applied import AppliedWorkflowStep
from ferricstore.workflow_types import FLOW_MANY_BATCH_LIMIT, Release

#: How long ``drain`` waits for running handlers by default, in seconds.
DEFAULT_DRAIN_TIMEOUT_S: Final = 25.0
"""Under the 30 seconds that Kubernetes and most spot notices give."""

_CANCEL_UNWIND_GRACE_S: Final = 0.5
_RENEWALS_IN_A_LEASE: Final = 3
_SHORTEST_RENEWAL_PAUSE_S: Final = 0.001

HeldJob = ClaimedFlow | FlowRecord


class Keeper(Protocol):
    """Renews what a worker's drain says it holds."""

    def keep(self, held: HeldJobs) -> None:
        """Set when the batch is renewed first."""

    def wake(self, held: HeldJobs) -> None:
        """Look again at what is held, when this batch comes before all others."""

    def empty(self) -> None:
        """Nothing is held any more."""


class _Unfinished(Enum):
    """What stands for a job's outcome until its handler answers."""

    WAITING = "waiting"
    RUNNING = "running"
    HANDED_BACK = "handed back"


def is_finished(outcome: Any) -> bool:
    return not isinstance(outcome, _Unfinished)


def _left_its_lease(answer: Any) -> bool:
    """Whether the Flow waits for something else than the worker after a step."""
    return isinstance(answer, AppliedWorkflowStep) and (answer.parked or answer.error is not None)


class HeldJobs(list[HeldJob]):
    """Jobs claimed together, with what their handler answered for each.

    A drain hands back at once those whose handler has not started. One side
    settles the others, once: the worker when its handlers are done, or a drain
    that ran out of time. The other side then leaves them alone.
    """

    def __init__(self, drain: WorkerDrain, jobs: Sequence[HeldJob], state_name: str = "") -> None:
        super().__init__(jobs)
        self.drain = drain
        self.state_name = state_name
        # Handlers answer here, late ones too; ``outcomes`` is what was settled.
        self._answers: list[Any] = [_Unfinished.WAITING] * len(self)
        self.outcomes: list[Any] = []
        self.tasks: set[asyncio.Task[Any]] = set()
        self.cancelled_tasks: tuple[asyncio.Task[Any], ...] = ()
        self._contexts: dict[int, Any] = {}
        self.settled = False
        self.taken = False
        # For the worker's lease keeper.
        self.lease_ms = 0
        self.renew_at = 0.0
        self.renewing = False
        self._job_lease_ms: list[int] = [0] * len(self)
        self._job_renew_at: list[float] = [0.0] * len(self)
        self._refused_leases: dict[int, bytes] = {}
        self._lost_leases: set[int] = set()

    def start(self, index: int) -> bool:
        """Whether the job's handler may start."""
        with self.drain.lock:
            if self.drain.draining or self.settled:
                return False
            self._answers[index] = _Unfinished.RUNNING
            return True

    def start_all(self) -> bool:
        """Whether the one handler for all the jobs may start."""
        with self.drain.lock:
            if self.drain.draining or self.settled:
                return False
            self.answer_all(_Unfinished.RUNNING)
            return True

    def hand_back_waiting(self) -> list[HeldJob]:
        """The jobs whose handler never started, now the drain's to release.

        The caller holds the drain's lock.
        """
        waiting: list[HeldJob] = []
        for index, job in enumerate(self):
            if self._answers[index] is _Unfinished.WAITING:
                self._answers[index] = _Unfinished.HANDED_BACK
                waiting.append(job)
        return waiting

    def follow(self, job: HeldJob, context: Any) -> None:
        """Take the job's lease from its handler's context, where a step renews it."""
        self._contexts[id(job)] = context
        for index, held_job in enumerate(self):
            if held_job is job:
                if hasattr(context, "_lease_listener"):
                    context._lease_listener = partial(self.update_lease, index)
                break

    def init_leases(self, lease_ms: int, renew_at: float) -> None:
        """Initialize the per-job lease lengths and first renewal time."""
        self.lease_ms = lease_ms
        self.renew_at = renew_at
        self._job_lease_ms = [lease_ms] * len(self)
        self._job_renew_at = [renew_at] * len(self)

    def update_lease(self, index: int, lease_ms: int) -> None:
        """Record a new active lease length for one job and wake the keeper if sooner."""
        if lease_ms <= 0 or not 0 <= index < len(self):
            return
        pause_s = max(lease_ms / 1000 / _RENEWALS_IN_A_LEASE, _SHORTEST_RENEWAL_PAUSE_S)
        renew_at = time.monotonic() + pause_s
        with self.drain.lock:
            if self.settled:
                return
            self._job_lease_ms[index] = lease_ms
            self._job_renew_at[index] = renew_at
            self._recompute_renew_at_locked()
            keeper = self.drain.keeper
        if keeper is not None:
            keeper.wake(self)

    def _recompute_renew_at_locked(self) -> None:
        next_at = float("inf")
        for index, answer in enumerate(self._answers):
            if (
                index in self._lost_leases
                or answer is _Unfinished.HANDED_BACK
                or _left_its_lease(answer)
            ):
                continue
            job_renew_at = self._job_renew_at[index]
            if job_renew_at < next_at:
                next_at = job_renew_at
        self.renew_at = next_at

    def due_leases(self, now: float) -> list[tuple[int, HeldJob, int]]:
        """The leases due at ``now``, as ``(index, job, lease_ms)``, advancing their next time."""
        with self.drain.lock:
            if self.settled:
                return []
            due: list[tuple[int, HeldJob, int]] = []
            for index, (job, answer) in enumerate(zip(self, self._answers, strict=True)):
                if (
                    index in self._lost_leases
                    or answer is _Unfinished.HANDED_BACK
                    or _left_its_lease(answer)
                ):
                    continue
                if self._job_renew_at[index] <= now:
                    lease_ms = self._job_lease_ms[index] or self.lease_ms
                    pause_s = max(
                        lease_ms / 1000 / _RENEWALS_IN_A_LEASE,
                        _SHORTEST_RENEWAL_PAUSE_S,
                    )
                    self._job_renew_at[index] = now + pause_s
                    current = self._contexts[id(job)].job if id(job) in self._contexts else job
                    due.append((index, current, lease_ms))
            self._recompute_renew_at_locked()
            return due

    def leases(self) -> list[tuple[int, HeldJob]]:
        """The leases to renew, by the index of their job."""
        with self.drain.lock:
            if self.settled:
                return []
            return [
                (index, self._contexts[id(job)].job if id(job) in self._contexts else job)
                for index, (job, answer) in enumerate(zip(self, self._answers, strict=True))
                if index not in self._lost_leases
                and answer is not _Unfinished.HANDED_BACK
                and not _left_its_lease(answer)
            ]

    def renewed(self, jobs: Sequence[tuple[int, HeldJob]], answers: Sequence[Any]) -> None:
        """Take note of what the server said to a renewal.

        A lease is lost when it was refused twice: the first time a step may just have
        given the Flow a new one.
        """
        lost_changed = False
        for (index, job), answer in zip(jobs, answers, strict=True):
            refusal = answer if isinstance(answer, Exception) else many_item_error(answer)
            if refusal is None:
                self._refused_leases.pop(index, None)
            elif lost_the_server(refusal):
                continue
            elif self._refused_leases.get(index) == job.lease_token:
                self._lost_leases.add(index)
                lost_changed = True
            else:
                self._refused_leases[index] = job.lease_token
        if lost_changed:
            with self.drain.lock:
                self._recompute_renew_at_locked()

    def answer(self, index: int, outcome: Any) -> None:
        self._answers[index] = outcome

    def answer_all(self, outcome: Any) -> None:
        self._answers = [outcome] * len(self)

    def settle(self, *, taken: bool = False) -> list[Any] | None:
        """The outcomes in job order, or ``None`` when the other side has them."""
        with self.drain.lock:
            self.drain.forget(self)
            if self.settled:
                return None
            self.outcomes = list(self._answers)
            self.settled = True
            if taken:
                self.taken = True
            return self.outcomes

    def unfinished(self) -> list[tuple[HeldJob, Release]]:
        """The jobs to hand back, once settled."""
        if not self.settled:
            return []
        handed_back = Release(reason=self.drain.reason)
        return [
            (self._contexts[id(job)].job if id(job) in self._contexts else job, handed_back)
            for job, outcome in zip(self, self.outcomes, strict=True)
            if outcome is _Unfinished.WAITING or outcome is _Unfinished.RUNNING
        ]

    async def run(self, index: int, operation: Callable[[Any], Any]) -> None:
        """Run one async handler, which a drain that ran out of time cancels."""
        if self.start(index):
            await self._run(operation, self[index], lambda outcome: self.answer(index, outcome))

    async def run_whole(self, operation: Callable[[Any], Any]) -> None:
        """Run one async handler for all the jobs together."""
        if self.start_all():
            await self._run(operation, self, self.answer_all)

    async def _run(
        self,
        operation: Callable[[Any], Any],
        work: Any,
        answer: Callable[[Any], None],
    ) -> None:
        task = asyncio.current_task()
        if task is not None:
            self.tasks.add(task)
            self.drain.track_handler_task(task)
        try:
            answer(await operation(work))
        except asyncio.CancelledError:
            if not self.taken:
                raise
            # The cancel was the drain's, and it ends with the handler unless
            # an outer cancellation is also active on this task.
            uncancel = getattr(task, "uncancel", None)
            if callable(uncancel) and uncancel() > 0:
                raise
        finally:
            if task is not None:
                self.tasks.discard(task)
                self.drain.untrack_handler_task(task)

    def take(self) -> bool:
        """Take the jobs for a drain and cancel their async handlers."""
        tasks = tuple(self.tasks)
        if self.settle(taken=True) is None:
            return False
        self.cancelled_tasks = tasks
        for task in tasks:
            task.cancel()
        return True


class WorkerDrain:
    """Whether a worker is draining, and the jobs it holds."""

    def __init__(self) -> None:
        self.draining = False
        self.reason: str | None = None
        self.lock = threading.Lock()
        self._held: dict[int, HeldJobs] = {}
        self._handler_threads: dict[int, int] = {}
        self._handler_tasks: dict[asyncio.Task[Any], int] = {}
        self.keeper: Keeper | None = None

    @contextlib.contextmanager
    def track_handler_thread(self) -> Iterator[None]:
        ident = threading.get_ident()
        with self.lock:
            self._handler_threads[ident] = self._handler_threads.get(ident, 0) + 1
        try:
            yield
        finally:
            with self.lock:
                remaining = self._handler_threads.get(ident, 0) - 1
                if remaining > 0:
                    self._handler_threads[ident] = remaining
                else:
                    self._handler_threads.pop(ident, None)

    def in_handler_thread(self) -> bool:
        with self.lock:
            return threading.get_ident() in self._handler_threads

    def track_handler_task(self, task: asyncio.Task[Any] | None) -> None:
        if task is not None:
            self._handler_tasks[task] = self._handler_tasks.get(task, 0) + 1

    def untrack_handler_task(self, task: asyncio.Task[Any] | None) -> None:
        if task is not None:
            remaining = self._handler_tasks.get(task, 0) - 1
            if remaining > 0:
                self._handler_tasks[task] = remaining
            else:
                self._handler_tasks.pop(task, None)

    def in_handler_task(self, task: asyncio.Task[Any] | None) -> bool:
        return task is not None and task in self._handler_tasks

    def begin(self, reason: str | None) -> None:
        self.reason = validate_release_reason(reason)
        self.draining = True

    def reset(self) -> None:
        self.draining = False
        self.reason = None
        with self.lock:
            had_held = bool(self._held)
            self._held.clear()
            keeper = self.keeper
        if had_held and keeper is not None:
            keeper.empty()

    def hold(self, jobs: Sequence[HeldJob], state_name: str = "") -> HeldJobs:
        """Hold jobs claimed together, unless they were held as they were claimed ahead."""
        if isinstance(jobs, HeldJobs):
            return jobs
        held = HeldJobs(self, jobs, state_name)
        if held:
            keeper = self.keeper
            if keeper is not None:
                keeper.keep(held)
            with self.lock:
                self._held[id(held)] = held
            if keeper is not None:
                keeper.wake(held)
        return held

    def batches(self) -> list[HeldJobs]:
        """What is held now. Take the lock first."""
        return list(self._held.values())

    def hold_states(self, grouped: Mapping[str, Sequence[HeldJob]]) -> list[HeldJobs]:
        """Hold every state's jobs before the first of them runs."""
        return [self.hold(jobs, state_name) for state_name, jobs in grouped.items()]

    def hand_back_waiting(self) -> list[tuple[HeldJob, Release]]:
        """Every job whose handler never started, now the caller's to release."""
        handed_back = Release(reason=self.reason)
        with self.lock:
            return [
                (job, handed_back)
                for held in self._held.values()
                for job in held.hand_back_waiting()
            ]

    def forget(self, held: HeldJobs) -> None:
        self._held.pop(id(held), None)
        if not self._held and self.keeper is not None:
            self.keeper.empty()

    def take_all(self) -> list[HeldJobs]:
        """Every batch still with its handlers, now the caller's to settle."""
        with self.lock:
            batches = list(self._held.values())
        return [held for held in batches if held.take()]


def finished_jobs(held: HeldJobs) -> tuple[list[HeldJob], list[Any]]:
    """The settled jobs a handler answered, with their outcomes."""
    finished = [
        (job, outcome)
        for job, outcome in zip(held, held.outcomes, strict=True)
        if is_finished(outcome)
    ]
    return [job for job, _outcome in finished], [outcome for _job, outcome in finished]


class HandledOutcomes:
    """Queue handler outcomes, sorted by what each needs from the server."""

    __slots__ = ("failures", "first_result", "jobs", "mixed_results", "released")

    def __init__(self, held: HeldJobs, outcomes: list[Any] | None) -> None:
        self.jobs: list[HeldJob] = []
        self.first_result: Any = None
        self.mixed_results: list[tuple[HeldJob, Any]] | None = None
        self.failures: list[tuple[HeldJob, Exception]] = []
        self.released: list[tuple[HeldJob, Release]] = []
        if outcomes is None:
            return
        self.released.extend(held.unfinished())
        matcher: BatchValueMatcher | None = None
        for job, outcome in zip(held, outcomes, strict=True):
            if not is_finished(outcome):
                continue
            succeeded, value = outcome
            if not succeeded:
                self.failures.append((job, value))
            elif isinstance(value, Release):
                self.released.append((job, value))
            else:
                if matcher is None:
                    self.first_result = value
                    matcher = BatchValueMatcher(value)
                elif self.mixed_results is None and not matcher.matches(value):
                    self.mixed_results = [(done, self.first_result) for done in self.jobs]
                self.jobs.append(job)
                if self.mixed_results is not None:
                    self.mixed_results.append((job, value))


def _release_batches(
    released: Sequence[tuple[HeldJob, Release]],
) -> list[tuple[Release, list[ClaimedFlow]]]:
    grouped: dict[Release, list[ClaimedFlow]] = {}
    for job, outcome in released:
        grouped.setdefault(outcome, []).append(cast(ClaimedFlow, job))
    return [
        (outcome, jobs[start : start + FLOW_MANY_BATCH_LIMIT])
        for outcome, jobs in grouped.items()
        for start in range(0, len(jobs), FLOW_MANY_BATCH_LIMIT)
    ]


def release_held(client: Any, released: Sequence[tuple[HeldJob, Release]]) -> int:
    """Hand Flows back, and count those that were still ours."""
    count = 0
    for outcome, jobs in _release_batches(released):
        response = client.release_many(
            None,
            jobs,
            reason=outcome.reason,
            run_at_ms=outcome.run_at_ms,
            independent=True,
        )
        count += released_count(response, len(jobs))
    return count


async def release_held_async(client: Any, released: Sequence[tuple[HeldJob, Release]]) -> int:
    """Async counterpart to :func:`release_held`."""
    count = 0
    for outcome, jobs in _release_batches(released):
        response = client.release_many(
            None,
            jobs,
            reason=outcome.reason,
            run_at_ms=outcome.run_at_ms,
            independent=True,
        )
        if inspect.isawaitable(response):
            response = await response
        count += released_count(response, len(jobs))
    return count


def release_settled_on_error(
    client: Any,
    drain: WorkerDrain,
    held: HeldJobs,
    *,
    only_if_unsettled: bool = False,
) -> None:
    """Settle a batch after an error, releasing unfinished jobs if draining."""
    settled = held.settle()
    if (settled is not None or not only_if_unsettled) and not held.taken and drain.draining:
        with contextlib.suppress(Exception):
            release_held(client, held.unfinished())


async def release_settled_on_error_async(
    client: Any,
    drain: WorkerDrain,
    held: HeldJobs,
    *,
    only_if_unsettled: bool = False,
) -> None:
    """Async counterpart to :func:`release_settled_on_error`."""
    settled = held.settle()
    if (settled is not None or not only_if_unsettled) and not held.taken and drain.draining:
        with contextlib.suppress(Exception):
            await release_held_async(client, held.unfinished())


class DrainProgress:
    """What one drain has released itself, and the first thing that went wrong.

    A failure waits until every batch had its turn.
    """

    def __init__(self) -> None:
        self.released = 0
        self._errors: list[BaseException] = []

    def release_waiting(self, drain: WorkerDrain, client: Any) -> None:
        """Hand back the jobs whose handler has not started."""
        try:
            self.released += release_held(client, drain.hand_back_waiting())
        except Exception as exc:
            self.failed(exc)

    async def release_waiting_async(self, drain: WorkerDrain, client: Any) -> None:
        """Async counterpart to :meth:`release_waiting`."""
        try:
            self.released += await release_held_async(client, drain.hand_back_waiting())
        except Exception as exc:
            self.failed(exc)

    def settle(self, drain: WorkerDrain, settle: Callable[[HeldJobs], None]) -> None:
        """Settle every batch still with its handlers."""
        for held in drain.take_all():
            try:
                settle(held)
            except Exception as exc:
                self.failed(exc)

    def failed(self, error: BaseException) -> None:
        self._errors.append(error)

    def raise_if_failed(self) -> None:
        if self._errors:
            raise self._errors[0]


class AsyncDrainHost(Protocol):
    """What a drain needs of an async worker."""

    client: Any
    _drain: WorkerDrain
    _invocations: AsyncWorkerInvocationTracker

    async def _settle_drained(self, held: HeldJobs) -> None: ...


async def drain_async_worker(
    self: AsyncDrainHost, tasks: list[asyncio.Task[Any]], deadline: CloseDeadline
) -> DrainProgress:
    """Hand back what has not started, wait for the rest, and settle it out of time."""
    message = "async worker drain timed out"
    progress = DrainProgress()
    await progress.release_waiting_async(self._drain, self.client)
    try:
        await deadline.wait_tasks(tasks, message)
        await self._invocations.wait_for_idle(deadline, message)
        raise_task_errors(tasks)
    except CloseTimeoutError:
        taken = self._drain.take_all()
        cancelled_tasks: list[asyncio.Task[Any]] = []
        for held in taken:
            cancelled_tasks.extend(held.cancelled_tasks)
            try:
                await self._settle_drained(held)
            except Exception as exc:
                progress.failed(exc)
        if cancelled_tasks:
            current = asyncio.current_task()
            to_unwind = list(
                dict.fromkeys(
                    task for task in cancelled_tasks if not task.done() and task is not current
                )
            )
            grace_end = time.monotonic() + _CANCEL_UNWIND_GRACE_S
            if to_unwind:
                await asyncio.wait(to_unwind, timeout=_CANCEL_UNWIND_GRACE_S)
            remaining_tasks = [task for task in tasks if not task.done() and task is not current]
            remaining_grace = grace_end - time.monotonic()
            if remaining_tasks and remaining_grace > 0:
                await asyncio.wait(remaining_tasks, timeout=remaining_grace)
        for task in tasks:
            if task.done():
                task_error = task_terminal_error(task)
                if task_error is not None:
                    progress.failed(task_error)
    except Exception as exc:
        progress.failed(exc)
    return progress


__all__ = [
    "DEFAULT_DRAIN_TIMEOUT_S",
    "DrainProgress",
    "HandledOutcomes",
    "HeldJobs",
    "WorkerDrain",
    "drain_async_worker",
    "finished_jobs",
    "is_finished",
    "release_held",
    "release_held_async",
    "release_settled_on_error",
    "release_settled_on_error_async",
]
