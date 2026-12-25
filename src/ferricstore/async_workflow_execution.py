"""Runs the handlers of an ``async`` workflow and applies their outcomes."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Sequence
from dataclasses import replace
from typing import Any, Protocol, cast

from ferricstore.async_client_core import AsyncFlowClient
from ferricstore.async_queue_runtime import AsyncErrorMode, AsyncFlowJob, AsyncWorkflowHandler
from ferricstore.async_workflow_context import AsyncWorkflowContext
from ferricstore.async_workflow_types import AsyncWorkflowWorkerResult
from ferricstore.batch_core import run_async_fanout
from ferricstore.lifecycle_core import raise_primary_with_cleanup
from ferricstore.mutation_core import JobMutation
from ferricstore.types import BudgetPolicy, ClaimedFlow, FencedItem, FlowStateMode
from ferricstore.worker_core import add_counts, validate_many_result
from ferricstore.worker_drain import (
    HeldJobs,
    WorkerDrain,
    finished_jobs,
    release_held_async,
    release_settled_on_error_async,
)
from ferricstore.worker_recovery import Settlement, concerns_one_batch, from_handler
from ferricstore.worker_settle import run_steps_async, settle_workflow_batch
from ferricstore.workflow_applied import AppliedWorkflowStep, parked_step
from ferricstore.workflow_types import Complete, Fail, Release, Retry, Transition, fail, retry


class AsyncWorkflowExecutionHost(Protocol):
    """Async workflow state required by the extracted batch algorithms."""

    client: AsyncFlowClient
    handlers: dict[str, AsyncWorkflowHandler]
    error_modes: dict[str, AsyncErrorMode]
    on_error: AsyncErrorMode
    budget_policies: dict[str, BudgetPolicy]
    concurrency: int
    state_modes: dict[str, str]

    def _merge_governance_attributes(
        self,
        value: Any,
        attributes: dict[str, Any],
    ) -> Transition | Complete | Retry | Fail | Release: ...

    def _job_mutation(
        self,
        job: AsyncFlowJob,
        outcome: Transition | Complete | Retry | Fail | Release,
    ) -> JobMutation: ...

    async def _apply_uniform(
        self,
        state_name: str,
        jobs: list[ClaimedFlow],
        outcome: Transition | Complete | Retry | Fail | Release,
    ) -> None: ...

    def _uniform_partition_key(self, jobs: list[ClaimedFlow]) -> str | bytes | None: ...


async def _run_held(self: AsyncWorkflowExecutionHost, held: HeldJobs) -> None:
    """Run the handler of the batch's state for each of its Flows."""
    state_name = held.state_name
    handler = self.handlers.get(state_name)
    if handler is None:
        raise ValueError(f"no handler for workflow state: {state_name!r}")

    on_error = self.error_modes.get(state_name, self.on_error)

    async def run_one(
        job: AsyncFlowJob,
    ) -> Transition | Complete | Retry | Fail | Release | AppliedWorkflowStep:
        ctx = AsyncWorkflowContext(cast(Any, self), job, state_name)
        held.follow(job, ctx)
        budget = None
        try:
            budget = ctx._state_budget(self.budget_policies.get(state_name))
            if budget is not None:
                await budget.__aenter__()
            value = handler(ctx)
            if inspect.isawaitable(value):
                value = await value
            if budget is not None:
                await budget.commit()
        except BaseException as exc:
            cleanup_error: BaseException | None = None
            if budget is not None and budget.is_open:
                try:
                    await budget.release()
                except BaseException as cleanup:
                    cleanup_error = cleanup
            if cleanup_error is not None:
                try:
                    raise_primary_with_cleanup(exc, exc.__traceback__, cleanup_error)
                except BaseException as preserved:
                    exc = preserved
            if not isinstance(exc, Exception):
                raise exc
            if ctx._applied_step is not None:
                return AppliedWorkflowStep(
                    ctx._applied_step.job,
                    ctx._applied_step.result,
                    exc,
                    ctx._applied_step.uncertain,
                )
            if on_error == "raise":
                from_handler(exc)
                raise exc
            value = fail(error=str(exc)) if on_error == "fail" else retry(error=str(exc))
            return self._merge_governance_attributes(value, ctx._governance_attributes)
        if ctx._applied_step is not None:
            if ctx._applied_step.parked:
                return parked_step(ctx._applied_step, value)
            return replace(
                ctx._applied_step,
                continuation=self._merge_governance_attributes(
                    value,
                    ctx._governance_attributes,
                ),
                has_continuation=True,
            )
        return self._merge_governance_attributes(value, ctx._governance_attributes)

    await run_async_fanout(
        range(len(held)),
        lambda index: held.run(index, run_one),
        concurrent=True,
        max_concurrency=self.concurrency,
        stop_on_error=on_error == "raise",
    )


async def handle_claimed_batch(
    self: AsyncWorkflowExecutionHost, state_name: str, jobs: Sequence[AsyncFlowJob]
) -> int:
    """Handle claimed Flows of one state, and give how many the server took."""
    if not jobs:
        return 0
    drain = WorkerDrain()
    held = drain.hold(jobs, state_name)
    return (await handle_held_batch(self, drain, held, worker=state_name)).applied


async def _settle_finished(
    self: AsyncWorkflowExecutionHost, held: HeldJobs, settlement: Settlement
) -> None:
    jobs, outcomes = finished_jobs(held)
    await run_steps_async(
        settle_workflow_batch(
            self.client,
            jobs,
            outcomes,
            on_error=str(self.error_modes.get(held.state_name, self.on_error)),
            uniform=lambda same, outcome: self._apply_uniform(held.state_name, list(same), outcome),
            mutation=self._job_mutation,
            settlement=settlement,
        )
    )


def _settled(settlement: Settlement, released: int) -> AsyncWorkflowWorkerResult:
    return AsyncWorkflowWorkerResult(
        applied=settlement.taken, released=released, lost=settlement.lost
    )


async def handle_held_batch(
    self: AsyncWorkflowExecutionHost,
    drain: WorkerDrain,
    held: HeldJobs,
    worker: str,
) -> AsyncWorkflowWorkerResult:
    """Handle a batch, and hand back what a drain kept from starting."""
    settlement = Settlement(worker)
    try:
        await _run_held(self, held)
        if held.settle() is not None:
            await _settle_finished(self, held, settlement)
    except BaseException:
        await release_settled_on_error_async(self.client, drain, held)
        raise
    released = 0 if held.taken else await release_held_async(self.client, held.unfinished())
    settlement.raise_refusal()
    return _settled(settlement, released)


async def handle_held_batches(
    self: AsyncWorkflowExecutionHost,
    drain: WorkerDrain,
    batches: Sequence[HeldJobs],
    worker: str,
) -> AsyncWorkflowWorkerResult:
    """Handle the batches of one claim, one state after the other."""
    total = AsyncWorkflowWorkerResult()
    refusal: Exception | None = None
    for index, held in enumerate(batches):
        try:
            total = add_counts(total, await handle_held_batch(self, drain, held, worker))
        except BaseException as error:
            if isinstance(error, Exception) and concerns_one_batch(error):
                refusal = refusal or error
                continue
            for remaining in batches[index:]:
                await release_settled_on_error_async(
                    self.client, drain, remaining, only_if_unsettled=True
                )
            raise
    if refusal is not None:
        raise refusal
    return total


async def apply_taken_batch(
    self: AsyncWorkflowExecutionHost,
    held: HeldJobs,
    settlement: Settlement,
    record: Callable[[AsyncWorkflowWorkerResult], None],
) -> None:
    """Settle what finished of a batch a drain took, and hand the rest back."""
    released = 0
    try:
        try:
            await _settle_finished(self, held, settlement)
        finally:
            released = await release_held_async(self.client, held.unfinished())
    finally:
        record(_settled(settlement, released))
    settlement.raise_refusal()


async def apply_uniform(
    self: AsyncWorkflowExecutionHost,
    state_name: str,
    jobs: list[ClaimedFlow],
    outcome: Transition | Complete | Retry | Fail | Release,
) -> None:
    partition_key = self._uniform_partition_key(jobs)
    if isinstance(outcome, Transition):
        if (
            self.state_modes.get(outcome.to_state) == FlowStateMode.FIFO.value
            and outcome.priority is not None
        ):
            raise ValueError("priority is not supported for fifo state")
        items = [
            FencedItem(
                id=job.id,
                lease_token=job.lease_token,
                fencing_token=job.fencing_token,
                partition_key=job.partition_key,
            )
            for job in jobs
        ]
        response = await self.client.transition_many(
            partition_key,
            from_state="running",
            to_state=outcome.to_state,
            items=items,
            payload=outcome.payload,
            priority=outcome.priority,
            values=outcome.values,
            value_refs=outcome.value_refs,
            drop_values=outcome.drop_values,
            override_values=outcome.override_values,
            attributes_merge=outcome.attributes_merge,
            state_meta=outcome.state_meta,
            run_at_ms=outcome.run_at_ms,
            independent=True,
        )
        validate_many_result(
            response,
            len(jobs),
            operation="FLOW.TRANSITION_MANY",
        )
        return
    if isinstance(outcome, Complete):
        response = await self.client.complete_many(
            partition_key,
            jobs,
            result=outcome.result,
            payload=outcome.payload,
            ttl_ms=outcome.ttl_ms,
            values=outcome.values,
            value_refs=outcome.value_refs,
            drop_values=outcome.drop_values,
            override_values=outcome.override_values,
            attributes_merge=outcome.attributes_merge,
            state_meta=outcome.state_meta,
            independent=True,
        )
        validate_many_result(
            response,
            len(jobs),
            operation="FLOW.COMPLETE_MANY",
        )
        return
    if isinstance(outcome, Retry):
        response = await self.client.retry_many(
            partition_key,
            jobs,
            error=outcome.error,
            payload=outcome.payload,
            values=outcome.values,
            value_refs=outcome.value_refs,
            drop_values=outcome.drop_values,
            override_values=outcome.override_values,
            attributes_merge=outcome.attributes_merge,
            state_meta=outcome.state_meta,
            run_at_ms=outcome.run_at_ms,
            independent=True,
        )
        validate_many_result(
            response,
            len(jobs),
            operation="FLOW.RETRY_MANY",
        )
        return
    if isinstance(outcome, Release):
        response = await self.client.release_many(
            partition_key,
            jobs,
            run_at_ms=outcome.run_at_ms,
            reason=outcome.reason,
            independent=True,
        )
        validate_many_result(
            response,
            len(jobs),
            operation="FLOW.RELEASE_MANY",
        )
        return
    response = await self.client.fail_many(
        partition_key,
        jobs,
        error=outcome.error,
        payload=outcome.payload,
        ttl_ms=outcome.ttl_ms,
        values=outcome.values,
        value_refs=outcome.value_refs,
        drop_values=outcome.drop_values,
        override_values=outcome.override_values,
        attributes_merge=outcome.attributes_merge,
        state_meta=outcome.state_meta,
        independent=True,
    )
    validate_many_result(
        response,
        len(jobs),
        operation="FLOW.FAIL_MANY",
    )


__all__ = [
    "AsyncWorkflowExecutionHost",
    "apply_taken_batch",
    "apply_uniform",
    "handle_claimed_batch",
    "handle_held_batch",
    "handle_held_batches",
]
