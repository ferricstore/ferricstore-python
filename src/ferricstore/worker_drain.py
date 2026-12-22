"""What a worker holds, so that a drain can hand it back."""

from __future__ import annotations

import inspect
import threading
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, cast

from ferricstore.batch_core import BatchValueMatcher
from ferricstore.config_validation import validate_release_reason
from ferricstore.flow_release import released_count
from ferricstore.types import ClaimedFlow, FlowRecord
from ferricstore.workflow_types import FLOW_MANY_BATCH_LIMIT, Release

if TYPE_CHECKING:
    import asyncio

DEFAULT_DRAIN_TIMEOUT_S: Final = 25.0
"""Under the 30 seconds that Kubernetes and most spot notices give."""

HeldJob = ClaimedFlow | FlowRecord


class _Unfinished:
    def __repr__(self) -> str:
        return "UNFINISHED"


UNFINISHED: Final = _Unfinished()


class HeldJobs(list[HeldJob]):
    """Jobs claimed together, with what their handler answered for each.

    One side settles them, once: the worker when its handlers are done, or a
    drain that ran out of time. The other side then leaves them alone.
    """

    def __init__(self, drain: WorkerDrain, jobs: Sequence[HeldJob], state_name: str = "") -> None:
        super().__init__(jobs)
        self.drain = drain
        self.state_name = state_name
        # Handlers answer here, late ones too; ``outcomes`` is what was settled.
        self._answers: list[Any] = [UNFINISHED] * len(self)
        self.outcomes: list[Any] = []
        self.tasks: set[asyncio.Task[Any]] = set()
        self.settled = False
        self.taken = False

    def answer(self, index: int, outcome: Any) -> None:
        self._answers[index] = outcome

    def answer_all(self, outcome: Any) -> None:
        self._answers = [outcome] * len(self)

    def settle(self) -> list[Any] | None:
        """The outcomes in job order, or ``None`` when the other side has them."""
        with self.drain.lock:
            self.drain.forget(self)
            if self.settled:
                return None
            self.outcomes = list(self._answers)
            self.settled = True
            return self.outcomes

    def unfinished(self) -> list[tuple[HeldJob, Release]]:
        """The jobs to hand back, once settled."""
        if not self.settled:
            return []
        handed_back = Release(reason=self.drain.reason)
        return [
            (job, handed_back)
            for job, outcome in zip(self, self.outcomes, strict=True)
            if outcome is UNFINISHED
        ]

    async def run(self, index: int, operation: Callable[[Any], Any]) -> None:
        """Run one async handler, which a drain that ran out of time cancels."""
        await self._run(operation, self[index], lambda outcome: self.answer(index, outcome))

    async def run_whole(self, operation: Callable[[Any], Any]) -> None:
        """Run one async handler for all the jobs together."""
        await self._run(operation, self, self.answer_all)

    async def _run(
        self,
        operation: Callable[[Any], Any],
        work: Any,
        answer: Callable[[Any], None],
    ) -> None:
        import asyncio

        if self.drain.draining:
            return
        task = asyncio.current_task()
        if task is not None:
            self.tasks.add(task)
        try:
            answer(await operation(work))
        except asyncio.CancelledError:
            if not self.settled:
                raise
            # The cancel was the drain's, and it ends with the handler.
            uncancel = getattr(task, "uncancel", None)
            if callable(uncancel):
                uncancel()
        finally:
            if task is not None:
                self.tasks.discard(task)

    def take(self) -> bool:
        """Take the jobs for a drain and cancel their async handlers."""
        tasks = tuple(self.tasks)
        if self.settle() is None:
            return False
        self.taken = True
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

    def begin(self, reason: str | None) -> None:
        self.reason = validate_release_reason(reason)
        self.draining = True

    def reset(self) -> None:
        self.draining = False
        self.reason = None
        with self.lock:
            self._held.clear()

    def hold(self, jobs: Sequence[HeldJob], state_name: str = "") -> HeldJobs:
        held = HeldJobs(self, jobs, state_name)
        with self.lock:
            self._held[id(held)] = held
        return held

    def hold_states(self, grouped: Mapping[str, Sequence[HeldJob]]) -> list[HeldJobs]:
        """Hold every state's jobs before the first of them runs."""
        return [self.hold(jobs, state_name) for state_name, jobs in grouped.items()]

    def forget(self, held: HeldJobs) -> None:
        self._held.pop(id(held), None)

    def take_all(self) -> list[HeldJobs]:
        """Every batch still with its handlers, now the caller's to settle."""
        with self.lock:
            batches = list(self._held.values())
        return [held for held in batches if held.take()]


def settle_each(batches: Sequence[HeldJobs], settle: Callable[[HeldJobs], None]) -> None:
    """Settle every batch, and only then raise what the first failure was."""
    error: Exception | None = None
    for held in batches:
        try:
            settle(held)
        except Exception as exc:
            error = error or exc
    if error is not None:
        raise error


async def settle_each_async(
    batches: Sequence[HeldJobs], settle: Callable[[HeldJobs], Awaitable[None]]
) -> None:
    """Async counterpart to :func:`settle_each`."""
    error: Exception | None = None
    for held in batches:
        try:
            await settle(held)
        except Exception as exc:
            error = error or exc
    if error is not None:
        raise error


def finished_jobs(held: HeldJobs) -> tuple[list[HeldJob], list[Any]]:
    """The settled jobs a handler answered, with their outcomes."""
    finished = [
        (job, outcome)
        for job, outcome in zip(held, held.outcomes, strict=True)
        if outcome is not UNFINISHED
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
            if outcome is UNFINISHED:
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


__all__ = [
    "DEFAULT_DRAIN_TIMEOUT_S",
    "UNFINISHED",
    "HandledOutcomes",
    "HeldJobs",
    "WorkerDrain",
    "finished_jobs",
    "release_held",
    "release_held_async",
    "settle_each",
    "settle_each_async",
]
