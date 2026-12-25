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
from ferricstore.batch_core import BatchValueMatcher, run_async_fanout
from ferricstore.errors import FerricStoreError
from ferricstore.lifecycle_core import raise_primary_with_cleanup
from ferricstore.mutation_core import JobMutation, MutationBatchPlan
from ferricstore.types import BudgetPolicy, ClaimedFlow, FencedItem, FlowStateMode
from ferricstore.worker_core import validate_many_result
from ferricstore.worker_drain import (
    HeldJobs,
    WorkerDrain,
    finished_jobs,
    release_held_async,
    release_settled_on_error_async,
)
from ferricstore.workflow_applied import AppliedWorkflowStep, parked_step
from ferricstore.workflow_mutations import complete_mutation_options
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


async def handle_claimed_batch(
    self: AsyncWorkflowExecutionHost, state_name: str, jobs: Sequence[AsyncFlowJob]
) -> int:
    if not jobs:
        return 0

    handler = self.handlers.get(state_name)
    if handler is None:
        raise ValueError(f"no handler for workflow state: {state_name!r}")

    on_error = self.error_modes.get(state_name, self.on_error)
    held = jobs if isinstance(jobs, HeldJobs) else None

    async def run_one(
        job: AsyncFlowJob,
    ) -> Transition | Complete | Retry | Fail | Release | AppliedWorkflowStep:
        ctx = AsyncWorkflowContext(cast(Any, self), job, state_name)
        if held is not None:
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

    if held is not None:
        await run_async_fanout(
            range(len(held)),
            lambda index: held.run(index, run_one),
            concurrent=True,
            max_concurrency=self.concurrency,
            stop_on_error=on_error == "raise",
        )
        settled = held.settle()
        if settled is None:
            return 0
        jobs, outcomes = finished_jobs(held)
    else:
        outcomes = await run_async_fanout(
            jobs,
            run_one,
            concurrent=True,
            max_concurrency=self.concurrency,
            stop_on_error=on_error == "raise",
        )
    return await apply_outcomes(self, state_name, jobs, outcomes)


async def apply_outcomes(
    self: AsyncWorkflowExecutionHost,
    state_name: str,
    jobs: Sequence[AsyncFlowJob],
    outcomes: Sequence[Any],
    *,
    on_applied: Callable[[int], None] | None = None,
) -> int:
    """Apply what the handlers answered, one outcome a job."""
    if not jobs:
        return 0

    if any(isinstance(outcome, AppliedWorkflowStep) for outcome in outcomes):
        applied = 0
        for job, outcome in zip(jobs, outcomes, strict=True):
            if isinstance(outcome, AppliedWorkflowStep):
                if outcome.error is not None:
                    continue
                if outcome.parked:
                    applied += 1
                    if on_applied is not None:
                        on_applied(1)
                    continue
                if not outcome.has_continuation:
                    raise FerricStoreError("applied workflow step lost its handler continuation")
                if not isinstance(outcome.job, ClaimedFlow):
                    raise FerricStoreError(
                        "applied workflow step returned an invalid refreshed claim"
                    )
                await self._apply_uniform(
                    state_name,
                    [outcome.job],
                    cast(Transition | Complete | Retry | Fail | Release, outcome.continuation),
                )
            else:
                await self._apply_uniform(
                    state_name,
                    [cast(ClaimedFlow, job)],
                    outcome,
                )
            applied += 1
            if on_applied is not None:
                on_applied(1)
        for outcome in outcomes:
            if isinstance(outcome, AppliedWorkflowStep) and outcome.error is not None:
                raise outcome.error
        return applied

    normal_outcomes = cast(list[Transition | Complete | Retry | Fail | Release], outcomes)
    first = normal_outcomes[0]
    first_matcher = BatchValueMatcher(first)
    if all(first_matcher.matches(outcome) for outcome in normal_outcomes):
        await self._apply_uniform(state_name, cast(list[ClaimedFlow], jobs), first)
        if on_applied is not None:
            on_applied(len(jobs))
        return len(jobs)

    apply_job_mutations = getattr(self.client, "apply_job_mutations", None)
    if callable(apply_job_mutations):
        plan = MutationBatchPlan.build(
            self._job_mutation(job, outcome)
            for job, outcome in zip(jobs, normal_outcomes, strict=True)
        )
        response = apply_job_mutations(plan.mutations)
        if inspect.isawaitable(response):
            response = await response
        validate_many_result(
            response,
            len(plan),
            operation="Flow workflow mutation batch",
        )
        if on_applied is not None:
            on_applied(len(plan))
        return len(plan)

    complete_job_mutations = getattr(self.client, "complete_job_mutations", None)
    if callable(complete_job_mutations) and all(
        isinstance(outcome, Complete) for outcome in normal_outcomes
    ):
        response = complete_job_mutations(
            [
                (
                    cast(ClaimedFlow, job),
                    complete_mutation_options(cast(Complete, outcome)),
                )
                for job, outcome in zip(jobs, normal_outcomes, strict=True)
            ]
        )
        if inspect.isawaitable(response):
            response = await response
        validate_many_result(
            response,
            len(jobs),
            operation="FLOW.COMPLETE batch",
        )
        if on_applied is not None:
            on_applied(len(jobs))
        return len(jobs)

    for job, outcome in zip(jobs, normal_outcomes, strict=True):
        await self._apply_uniform(state_name, [cast(ClaimedFlow, job)], outcome)
        if on_applied is not None:
            on_applied(1)
    return len(jobs)


async def handle_held_batch(
    self: AsyncWorkflowExecutionHost,
    drain: WorkerDrain,
    held: HeldJobs,
) -> AsyncWorkflowWorkerResult:
    """Handle one held batch, and hand back jobs a drain kept from starting."""
    try:
        applied = await handle_claimed_batch(self, held.state_name, held)
    except BaseException:
        await release_settled_on_error_async(self.client, drain, held)
        raise
    released = 0 if held.taken else await release_held_async(self.client, held.unfinished())
    return AsyncWorkflowWorkerResult(applied=applied, released=released)


async def handle_held_batches(
    self: AsyncWorkflowExecutionHost,
    drain: WorkerDrain,
    batches: Sequence[HeldJobs],
) -> AsyncWorkflowWorkerResult:
    """Handle grouped state batches, settling any remaining batches on error."""
    applied = 0
    released = 0
    for index, held in enumerate(batches):
        try:
            batch_result = await handle_held_batch(self, drain, held)
            applied += batch_result.applied
            released += batch_result.released
        except BaseException:
            for remaining in batches[index:]:
                await release_settled_on_error_async(
                    self.client, drain, remaining, only_if_unsettled=True
                )
            raise
    return AsyncWorkflowWorkerResult(applied=applied, released=released)


async def apply_taken_batch(
    self: AsyncWorkflowExecutionHost,
    held: HeldJobs,
    *,
    record: Callable[[int, int], None] | None = None,
) -> AsyncWorkflowWorkerResult:
    """Apply what a drain took from its handlers, and hand the rest back."""
    jobs, outcomes = finished_jobs(held)
    applied = 0
    released = 0

    def add_applied(count: int) -> None:
        nonlocal applied
        applied += count

    try:
        await apply_outcomes(
            self,
            held.state_name,
            jobs,
            outcomes,
            on_applied=add_applied,
        )
    finally:
        try:
            released = await release_held_async(self.client, held.unfinished())
        finally:
            if record is not None:
                record(applied, released)
    return AsyncWorkflowWorkerResult(applied=applied, released=released)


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
    "apply_outcomes",
    "apply_taken_batch",
    "apply_uniform",
    "handle_claimed_batch",
    "handle_held_batch",
    "handle_held_batches",
]
