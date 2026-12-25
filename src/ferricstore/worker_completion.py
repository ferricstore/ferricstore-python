"""Finishing what a queue worker has handled."""

from __future__ import annotations

from collections import deque
from concurrent.futures import Future
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from ferricstore.client_core import FlowClient
from ferricstore.types import ClaimedFlow, FlowRecord
from ferricstore.worker_core import CloseDeadline, CloseTimeoutError, add_counts
from ferricstore.worker_drain import HandledOutcomes, HeldJobs, release_held
from ferricstore.worker_models import QueueFlowWorkerResult
from ferricstore.worker_settle import finish_queue_batch, run_steps
from ferricstore.workflow_types import Release

#: What a handler gets: a small claim row or a full record.
FlowJob = ClaimedFlow | FlowRecord


@dataclass
class _HandledBatch:
    jobs: list[FlowJob]
    first_result: Any = None
    mixed_results: list[tuple[FlowJob, Any]] | None = None
    failures: list[tuple[FlowJob, Exception]] | None = None
    released: list[tuple[FlowJob, Release]] | None = None

    @classmethod
    def of(cls, held: HeldJobs, outcomes: list[Any] | None) -> _HandledBatch:
        """Sort settled outcomes; ``None`` means a drain has the jobs."""
        handled = HandledOutcomes(held, outcomes)
        return cls(
            jobs=handled.jobs,
            first_result=handled.first_result,
            mixed_results=handled.mixed_results,
            failures=handled.failures,
            released=handled.released,
        )


class SyncWorkerCompletionMixin:
    """Own completion draining and terminal mutation policy for a sync worker."""

    if TYPE_CHECKING:
        client: FlowClient
        complete_independent: bool
        on_error: str
        worker: str
        _completion_clients: list[FlowClient]
        _completion_client_index: int
        _pending_completions: deque[Future[QueueFlowWorkerResult]]

    def _finish_batch(
        self,
        handled: _HandledBatch,
        client: FlowClient,
    ) -> QueueFlowWorkerResult:
        return run_steps(
            finish_queue_batch(
                client,
                handled,
                worker=self.worker,
                on_error=self.on_error,
                independent=self.complete_independent,
                release=release_held,
            )
        )

    def _next_completion_client(self) -> FlowClient:
        client = self._completion_clients[
            self._completion_client_index % len(self._completion_clients)
        ]
        self._completion_client_index += 1
        return client

    def _drain_pending_completions(
        self,
        *,
        block: bool,
        limit: int | None = None,
        deadline: CloseDeadline | None = None,
    ) -> QueueFlowWorkerResult:
        if not self._pending_completions:
            return QueueFlowWorkerResult()

        total = QueueFlowWorkerResult()
        if block:
            remaining = (
                len(self._pending_completions)
                if limit is None
                else min(limit, len(self._pending_completions))
            )
            for _ in range(remaining):
                future = self._pending_completions[0]
                try:
                    value = (
                        deadline.future_result(future, "queue worker close timed out")
                        if deadline is not None
                        else future.result()
                    )
                except CloseTimeoutError:
                    raise
                except BaseException:
                    self._pending_completions.popleft()
                    raise
                self._pending_completions.popleft()
                total = add_counts(total, value)
        else:
            retained: deque[Future[QueueFlowWorkerResult]] = deque()
            count = 0
            while self._pending_completions:
                future = self._pending_completions.popleft()
                if future.done() and (limit is None or count < limit):
                    try:
                        value = future.result()
                    except BaseException:
                        retained.extend(self._pending_completions)
                        self._pending_completions = retained
                        raise
                    total = add_counts(total, value)
                    count += 1
                else:
                    retained.append(future)
            self._pending_completions = retained
        return total

    @staticmethod
    def _merge_results(
        left: QueueFlowWorkerResult, right: QueueFlowWorkerResult
    ) -> QueueFlowWorkerResult:
        return add_counts(left, right)


__all__ = ["FlowJob", "SyncWorkerCompletionMixin", "_HandledBatch"]
