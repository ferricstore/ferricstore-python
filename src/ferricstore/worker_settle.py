"""Tells the server how the handlers of a claimed batch ended, for the workers.

The steps are generators: they yield each request as a function and get its answer back, so
sync and async workers share them. A Flow that the worker lost is counted, and any other
refusal is raised only after all of the batch had its turn.
"""

from __future__ import annotations

import contextlib
import inspect
from collections.abc import Callable, Generator, Iterable, Sequence
from functools import partial
from typing import Any, Protocol, TypeVar

from ferricstore.batch_core import BatchValueMatcher
from ferricstore.client_helpers import _job_mutation_command_args
from ferricstore.errors import FerricStoreError
from ferricstore.mutation_core import JobMutation, MutationBatchPlan, MutationKind
from ferricstore.protocol_common import _encode_request_body
from ferricstore.protocol_constants import _HEADER
from ferricstore.protocol_negotiation import (
    effective_server_max_frame_bytes,
    validate_request_frame_size,
)
from ferricstore.worker_models import QueueFlowWorkerResult
from ferricstore.worker_recovery import (
    Settlement,
    from_handler,
    is_local_failure,
    is_local_size_failure,
    unstorable_message,
)
from ferricstore.workflow_applied import AppliedWorkflowStep
from ferricstore.workflow_types import (
    FLOW_MANY_BATCH_LIMIT,
    Complete,
    Fail,
    Release,
    Retry,
    Transition,
    complete,
)

_Result = TypeVar("_Result")

#: One request: it gives the answer, or something to await for it.
Request = Callable[[], Any]
Steps = Generator[Request, Any, _Result]
Handled = tuple[Any, Any]


class HandledJobs(Protocol):
    """The jobs of a batch by how their handlers ended."""

    jobs: list[Any]
    first_result: Any
    mixed_results: list[tuple[Any, Any]] | None
    failures: list[tuple[Any, Exception]] | None
    released: list[tuple[Any, Release]] | None


def run_steps(steps: Steps[_Result]) -> _Result:
    """Send the requests one after the other."""
    try:
        request = next(steps)
        while True:
            try:
                answer = request()
            except BaseException as error:
                request = steps.throw(error)
            else:
                request = steps.send(answer)
    except StopIteration as done:
        return done.value  # type: ignore[no-any-return]


async def run_steps_async(steps: Steps[_Result]) -> _Result:
    """Async counterpart to :func:`run_steps`."""
    try:
        request = next(steps)
        while True:
            try:
                answer = request()
                if inspect.isawaitable(answer):
                    answer = await answer
            except BaseException as error:
                request = steps.throw(error)
            else:
                request = steps.send(answer)
    except StopIteration as done:
        return done.value  # type: ignore[no-any-return]


def _ask(request: Request, count: int, settlement: Settlement, operation: str) -> Steps[int]:
    """Send one request for ``count`` Flows, and say how many the server took."""
    try:
        response = yield request
    except FerricStoreError as error:
        response = settlement.answers(error, count)
    if response is None:
        return count
    return settlement.count(response, count, operation=operation)


def _native_executor(executor: Any) -> Any:
    if callable(getattr(executor, "_build_protocol_command", None)):
        return executor
    children = getattr(executor, "adapters", None)
    if isinstance(children, (list, tuple)) and children:
        return _native_executor(children[0])
    mapping = getattr(executor, "_adapters", None)
    if isinstance(mapping, dict) and mapping:
        return _native_executor(next(iter(mapping.values())))
    return None


def _refusal(client: Any, mutation: Callable[[], JobMutation]) -> Exception | None:
    """Why the command that ends a Flow this way cannot be made, or ``None``."""
    codec = getattr(client, "codec", None)
    if codec is None:
        return None
    try:
        args = _job_mutation_command_args(codec, mutation(), now_ms=0)
        executor = getattr(client, "executor", None)
        native = _native_executor(executor)
        if native is not None:
            command = native._build_protocol_command(*args)
            payload = getattr(command, "payload", None)
            if isinstance(payload, (dict, bytes)):
                body, _compressed = _encode_request_body(
                    payload,
                    compression=getattr(native, "compression", "none") or "none",
                    max_frame_bytes=effective_server_max_frame_bytes(executor),
                )
                validate_request_frame_size(executor, _HEADER.size + len(body))
        else:
            http_executor = getattr(executor, "_sync", executor)
            validate_http = getattr(http_executor, "_validate_single_command_size", None)
            if callable(validate_http):
                validate_http(args)
            else:
                encode_http = getattr(http_executor, "_encode_command", None)
                if callable(encode_http):
                    encode_http(args, 0)
    except Exception as error:
        return error
    return None


def completed_or_lost(
    worker: str, complete: Callable[[], int], count: int
) -> QueueFlowWorkerResult:
    """Complete ``count`` Flows and count those the worker lost. Raises any other refusal."""
    settlement = Settlement(worker)
    try:
        completed = complete()
    except FerricStoreError as error:
        completed = settlement.count(
            settlement.answers(error, count), count, operation="FLOW.COMPLETE_MANY"
        )
        settlement.raise_refusal()
    return QueueFlowWorkerResult(completed=completed, lost=settlement.lost)


def finish_queue_batch(
    client: Any,
    handled: HandledJobs,
    *,
    worker: str,
    on_error: str,
    independent: bool,
    release: Callable[[Any, Sequence[tuple[Any, Release]]], Any],
) -> Steps[QueueFlowWorkerResult]:
    """Complete, retry, fail and release the jobs of a queue worker's batch."""
    settlement = Settlement(worker)
    released = handled.released or []
    try:
        results = handled.mixed_results
        if results is None:
            results = [(job, handled.first_result) for job in handled.jobs]
        completed, failures = yield from _complete_jobs(
            client,
            results,
            same=handled.mixed_results is None,
            independent=independent,
            settlement=settlement,
        )
        failed = 0
        if failures:
            if on_error == "raise":
                raise from_handler(failures[0][1])
            messages = [(job, unstorable_message(error)) for job, error in failures]
            failed = yield from _end_failed(client, messages, "fail", independent, settlement)
        retried = 0
        errors = handled.failures or []
        if errors:
            if on_error == "raise":
                raise from_handler(errors[0][1])
            messages = [(job, str(error)) for job, error in errors]
            ended = yield from _end_failed(client, messages, on_error, independent, settlement)
            if on_error == "fail":
                failed += ended
            else:
                retried = ended
    except BaseException:
        if released:
            with contextlib.suppress(Exception):
                yield lambda: release(client, released)
        raise
    given_back = (yield lambda: release(client, released)) if released else 0
    settlement.raise_refusal()
    return QueueFlowWorkerResult(
        completed=completed,
        retried=retried,
        failed=failed,
        released=given_back,
        lost=settlement.lost,
    )


def _complete_jobs(
    client: Any,
    results: Sequence[Handled],
    *,
    same: bool,
    independent: bool,
    settlement: Settlement,
) -> Steps[tuple[int, list[tuple[Any, Exception]]]]:
    """Complete the jobs. Returns also those whose result cannot be stored."""
    if not results:
        return 0, []
    inline_failures: list[tuple[Any, Exception]] = []
    try:
        completed = yield from _complete_storable(
            client,
            results,
            same=same,
            independent=independent,
            settlement=settlement,
            failures=inline_failures,
        )
        return completed, inline_failures
    except Exception as error:
        if not is_local_failure(error):
            raise
        refusals = [_refusal(client, partial(_completion, *each)) for each in results]
        if not any(refusals):
            if len(results) > 1 and is_local_size_failure(error):
                completed = yield from _complete_one_by_one(
                    client, results, settlement=settlement, failures=inline_failures
                )
                return completed, inline_failures
            raise
    storable = [each for each, refusal in zip(results, refusals, strict=True) if refusal is None]
    failed = [
        (job, refusal)
        for (job, _result), refusal in zip(results, refusals, strict=True)
        if refusal is not None
    ]
    completed = 0
    if storable:
        try:
            completed = yield from _complete_storable(
                client,
                storable,
                same=False,
                independent=independent,
                settlement=settlement,
                failures=inline_failures,
            )
        except Exception as error:
            if len(storable) > 1 and is_local_size_failure(error):
                completed = yield from _complete_one_by_one(
                    client, storable, settlement=settlement, failures=inline_failures
                )
            else:
                raise
        failed.extend(inline_failures)
    return completed, failed


def _completion(job: Any, result: Any) -> JobMutation:
    return JobMutation(MutationKind.COMPLETE, job, {"result": result})


def _complete_one_by_one(
    client: Any,
    results: Sequence[Handled],
    *,
    settlement: Settlement,
    failures: list[tuple[Any, Exception]] | None = None,
) -> Steps[int]:
    completed = 0
    for job, result in results:
        try:
            completed += yield from _ask(
                partial(
                    client.complete,
                    job.id,
                    lease_token=job.lease_token,
                    fencing_token=job.fencing_token,
                    partition_key=job.partition_key,
                    result=result,
                    return_record=False,
                ),
                1,
                settlement,
                "FLOW.COMPLETE",
            )
        except Exception as error:
            if failures is None or not is_local_failure(error):
                raise
            failures.append((job, error))
    return completed


def _complete_storable(
    client: Any,
    results: Sequence[Handled],
    *,
    same: bool,
    independent: bool,
    settlement: Settlement,
    failures: list[tuple[Any, Exception]] | None = None,
) -> Steps[int]:
    if same:
        jobs = [job for job, _result in results]
        return (
            yield from _ask(
                lambda: client.complete_jobs(jobs, result=results[0][1], independent=independent),
                len(jobs),
                settlement,
                "FLOW.COMPLETE_MANY",
            )
        )
    complete_job_results = getattr(client, "complete_job_results", None)
    if callable(complete_job_results):
        return (
            yield from _ask(
                lambda: complete_job_results(list(results)),
                len(results),
                settlement,
                "FLOW.COMPLETE batch",
            )
        )
    return (
        yield from _complete_one_by_one(
            client,
            results,
            settlement=settlement,
            failures=failures,
        )
    )


def _end_failed(
    client: Any,
    failures: Sequence[tuple[Any, str]],
    how: str,
    independent: bool,
    settlement: Settlement,
) -> Steps[int]:
    """Fail the jobs, or give them back to be tried again. Each keeps its message."""
    grouped: dict[str, list[Any]] = {}
    for job, message in failures:
        grouped.setdefault(message, []).append(job)
    kind = MutationKind.FAIL if how == "fail" else MutationKind.RETRY
    apply_job_mutations = getattr(client, "apply_job_mutations", None)
    if len(grouped) > 1 and callable(apply_job_mutations):
        plan = MutationBatchPlan.build(
            JobMutation(kind, job, {"error": message}) for job, message in failures
        )
        return (
            yield from _ask(
                lambda: apply_job_mutations(plan.mutations),
                len(plan),
                settlement,
                "Flow failure mutation batch",
            )
        )
    many = client.fail_many if how == "fail" else client.retry_many
    ended = 0
    for message, jobs in grouped.items():
        ended += yield from _ask(
            partial(many, None, jobs, error=message, independent=independent),
            len(jobs),
            settlement,
            "FLOW.FAIL_MANY" if how == "fail" else "FLOW.RETRY_MANY",
        )
    return ended


def settle_workflow_batch(
    client: Any,
    jobs: Iterable[Any],
    outcomes: Iterable[Any],
    *,
    on_error: str,
    uniform: Callable[[Sequence[Any], Any], Any],
    mutation: Callable[[Any, Any], JobMutation],
    settlement: Settlement,
) -> Steps[None]:
    """Move the Flows of a workflow worker's batch on, as their handlers answered.

    ``uniform`` sends one answer for several Flows, and ``mutation`` describes one Flow's.
    """
    open_jobs: list[Handled] = []
    for job, outcome in zip(jobs, outcomes, strict=True):
        if not isinstance(outcome, AppliedWorkflowStep):
            open_jobs.append((job, _as_outcome(outcome)))
        elif outcome.error is not None:
            settlement.failed_after_step(outcome.error, ends_worker=on_error == "raise")
        elif outcome.parked:
            settlement.taken += 1
        elif outcome.has_continuation:
            open_jobs.append((outcome.job, _as_outcome(outcome.continuation)))
        else:
            raise FerricStoreError("applied workflow step lost its handler continuation")
    if not open_jobs:
        return
    send = _Outcomes(client, uniform, mutation, settlement)
    inline_failures: list[tuple[Any, Exception]] = []
    try:
        yield from send.all(open_jobs, failures=inline_failures)
    except Exception as error:
        if not is_local_failure(error):
            raise
        remaining = open_jobs[send.sent_count :]
        refusals = [_refusal(client, partial(mutation, *each)) for each in remaining]
        if not any(refusals):
            if len(remaining) > 1 and is_local_size_failure(error):
                yield from send.one_by_one(remaining, failures=inline_failures)
                unstored = inline_failures
            else:
                raise
        else:
            storable = [
                each for each, refusal in zip(remaining, refusals, strict=True) if refusal is None
            ]
            unstored = [
                (job, refusal)
                for (job, _outcome), refusal in zip(remaining, refusals, strict=True)
                if refusal is not None
            ]
            if storable:
                try:
                    yield from send.all(storable, failures=inline_failures)
                except Exception as storable_error:
                    if len(storable) > 1 and is_local_size_failure(storable_error):
                        yield from send.one_by_one(storable, failures=inline_failures)
                    else:
                        raise
                unstored.extend(inline_failures)
    else:
        unstored = inline_failures
    if not unstored:
        return
    if on_error == "raise":
        raise from_handler(unstored[0][1])
    yield from send.all([(job, Fail(error=unstorable_message(error))) for job, error in unstored])


def _as_outcome(value: Any) -> Any:
    if isinstance(value, (Transition, Complete, Retry, Fail, Release)):
        return value
    return complete(result=value)


class _Outcomes:
    """Sends the outcomes of a batch in as few requests as it can."""

    def __init__(
        self,
        client: Any,
        uniform: Callable[[Sequence[Any], Any], Any],
        mutation: Callable[[Any, Any], JobMutation],
        settlement: Settlement,
    ) -> None:
        self._client = client
        self._uniform = uniform
        self._mutation = mutation
        self._settlement = settlement
        self.sent_count = 0

    def all(
        self,
        handled: Sequence[Handled],
        *,
        failures: list[tuple[Any, Exception]] | None = None,
    ) -> Steps[None]:
        self.sent_count = 0
        first = handled[0][1]
        matcher = BatchValueMatcher(first)
        if all(matcher.matches(outcome) for _job, outcome in handled):
            jobs = [job for job, _outcome in handled]
            for start in range(0, len(jobs), FLOW_MANY_BATCH_LIMIT):
                chunk = jobs[start : start + FLOW_MANY_BATCH_LIMIT]
                yield from self._same(chunk, first)
                self.sent_count = start + len(chunk)
            return
        apply_job_mutations = getattr(self._client, "apply_job_mutations", None)
        if not callable(apply_job_mutations):
            yield from self.one_by_one(handled, failures=failures)
            return
        plan = MutationBatchPlan.build(self._mutation(job, outcome) for job, outcome in handled)
        self._settlement.taken += yield from _ask(
            lambda: apply_job_mutations(plan.mutations),
            len(plan),
            self._settlement,
            "Flow workflow mutation batch",
        )
        self.sent_count = len(handled)

    def one_by_one(
        self,
        handled: Sequence[Handled],
        *,
        failures: list[tuple[Any, Exception]] | None = None,
    ) -> Steps[None]:
        for index, (job, outcome) in enumerate(handled):
            try:
                yield from self._same([job], outcome)
            except Exception as error:
                if failures is None or not is_local_failure(error):
                    raise
                failures.append((job, error))
            self.sent_count = index + 1

    def _same(self, jobs: Sequence[Any], outcome: Any) -> Steps[None]:
        self._settlement.taken += yield from _ask(
            lambda: self._uniform(jobs, outcome),
            len(jobs),
            self._settlement,
            "Flow workflow batch",
        )


__all__ = [
    "Steps",
    "completed_or_lost",
    "finish_queue_batch",
    "run_steps",
    "run_steps_async",
    "settle_workflow_batch",
]
