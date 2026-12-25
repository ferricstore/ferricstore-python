"""Finishing what an ``async`` queue worker has handled."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from ferricstore.types import ClaimedFlow, FlowRecord
from ferricstore.worker_drain import HandledOutcomes, HeldJobs, release_held_async
from ferricstore.worker_models import QueueFlowWorkerResult
from ferricstore.worker_settle import finish_queue_batch, run_steps_async
from ferricstore.workflow_types import Release

if TYPE_CHECKING:
    from ferricstore.async_client_core import AsyncFlowClient

#: What an ``async`` handler gets: a small claim row or a full record.
AsyncFlowJob = ClaimedFlow | FlowRecord


@dataclass
class _AsyncHandledBatch:
    jobs: list[AsyncFlowJob]
    first_result: Any = None
    mixed_results: list[tuple[AsyncFlowJob, Any]] | None = None
    failures: list[tuple[AsyncFlowJob, Exception]] | None = None
    released: list[tuple[AsyncFlowJob, Release]] | None = None

    @classmethod
    def of(cls, held: HeldJobs, outcomes: list[Any] | None) -> _AsyncHandledBatch:
        """Sort settled outcomes; ``None`` means a drain has the jobs."""
        handled = HandledOutcomes(held, outcomes)
        return cls(
            jobs=handled.jobs,
            first_result=handled.first_result,
            mixed_results=handled.mixed_results,
            failures=handled.failures,
            released=handled.released,
        )


class AsyncWorkerCompletionMixin:
    """Own async completion and terminal error mutation policy."""

    if TYPE_CHECKING:
        client: AsyncFlowClient
        complete_independent: bool
        on_error: str
        worker: str

    async def _finish_batch(self, handled: _AsyncHandledBatch) -> QueueFlowWorkerResult:
        return await run_steps_async(
            finish_queue_batch(
                self.client,
                handled,
                worker=self.worker,
                on_error=self.on_error,
                independent=self.complete_independent,
                release=release_held_async,
            )
        )


__all__ = [
    "AsyncFlowJob",
    "AsyncWorkerCompletionMixin",
    "_AsyncHandledBatch",
]
