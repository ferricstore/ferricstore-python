from __future__ import annotations

import builtins
import inspect
import warnings
from collections.abc import Callable, Mapping, Sequence
from typing import Any, cast

from ferricstore.async_client_state import _AsyncClientMixinBase
from ferricstore.batch_core import (
    require_batch_items,
)
from ferricstore.client_claim_options import _claim_due_command_args
from ferricstore.client_helpers import (
    _append,
    _append_attributes,
    _append_bool,
    _append_named_values,
    _append_priority,
    _append_state_meta,
    _complete_command_args,
    _complete_jobs_command_args,
    _complete_many_args,
    _fail_command_args,
    _flow_return,
    _job_mutation_command_args,
    _now_ms,
    _retry_command_args,
    _step_continue_args,
    _transition_command_args,
    _validate_fencing_token,
)
from ferricstore.durable_step import (
    ClaimedJob,
    claimed_from_record,
    decode_committed_result,
    durable_mutation_outcome_is_unknown,
    durable_step_value_name,
    encode_step_result,
    refreshed_claim,
    step_outcome_unknown,
    validate_claimed_job,
    validate_step_preflight,
    value_ref,
)
from ferricstore.errors import (
    FerricStoreError,
    RequestOutcomeUnknownError,
    map_exception,
)
from ferricstore.flow_fork import _fork_cancel_args, _fork_command_args, _fork_response
from ferricstore.mutation_core import JobMutation, MutationKind
from ferricstore.types import (
    ClaimedFlow,
    FencedItem,
    FlowRecord,
)
from ferricstore.worker_core import validate_many_result


class _AsyncClientMutationsMixin(_AsyncClientMixinBase):
    async def transition(
        self,
        id: str,
        *,
        from_state: str,
        to_state: str,
        lease_token: bytes,
        fencing_token: int,
        partition_key: str | bytes | None = None,
        payload: Any = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        drop_values: builtins.list[str] | None = None,
        override_values: builtins.list[str] | None = None,
        attributes_merge: dict[str, Any] | None = None,
        attributes_delete: builtins.list[str] | None = None,
        state_meta: dict[str, Any] | None = None,
        run_at_ms: int | None = None,
        now_ms: int | None = None,
        priority: int | None = None,
        return_record: bool = False,
    ) -> FlowRecord | bytes:
        args = _transition_command_args(
            self.codec,
            id,
            from_state=from_state,
            to_state=to_state,
            lease_token=lease_token,
            fencing_token=fencing_token,
            partition_key=partition_key,
            payload=payload,
            values=values,
            value_refs=value_refs,
            drop_values=drop_values,
            override_values=override_values,
            attributes_merge=attributes_merge,
            attributes_delete=attributes_delete,
            state_meta=state_meta,
            run_at_ms=run_at_ms,
            now_ms=now_ms,
            priority=priority,
        )
        response = await self.executor.execute_command(*args)
        if not return_record:
            return _flow_return(response)
        return await self._record_or_get(response, id, partition_key)

    async def step_continue(
        self,
        id: str,
        *,
        lease_token: bytes,
        from_state: str,
        to_state: str,
        fencing_token: int,
        lease_ms: int = 30_000,
        partition_key: str | bytes | None = None,
        payload: Any = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        drop_values: builtins.list[str] | None = None,
        override_values: builtins.list[str] | None = None,
        attributes_merge: dict[str, Any] | None = None,
        attributes_delete: builtins.list[str] | None = None,
        state_meta: dict[str, Any] | None = None,
        now_ms: int | None = None,
        worker: str | None = None,
        return_job: bool = False,
    ) -> FlowRecord | ClaimedFlow:
        warnings.warn(
            "step_continue() is deprecated; use advance(job, to_state=...) or "
            "step(job, name=..., run=..., to_state=...)",
            DeprecationWarning,
            stacklevel=2,
        )
        args = _step_continue_args(
            self.codec,
            id,
            lease_token=lease_token,
            from_state=from_state,
            to_state=to_state,
            fencing_token=fencing_token,
            lease_ms=lease_ms,
            partition_key=partition_key,
            payload=payload,
            values=values,
            value_refs=value_refs,
            drop_values=drop_values,
            override_values=override_values,
            attributes_merge=attributes_merge,
            attributes_delete=attributes_delete,
            state_meta=state_meta,
            now_ms=now_ms,
            worker=worker,
            return_job=return_job,
        )
        response = await self.executor.execute_command(*args)
        if return_job:
            return ClaimedFlow.from_resp(response)
        return await self._record_or_get(response, id, partition_key)

    async def advance(
        self,
        job: ClaimedJob,
        *,
        to_state: str,
        lease_ms: int = 30_000,
        now_ms: int | None = None,
    ) -> ClaimedFlow:
        """Atomically advance a claimed workflow and return its refreshed claim."""

        validate_claimed_job(job, to_state=to_state)
        from_state = cast(str, job.run_state)
        args = _step_continue_args(
            self.codec,
            job.id,
            lease_token=job.lease_token,
            from_state=from_state,
            to_state=to_state,
            fencing_token=job.fencing_token,
            lease_ms=lease_ms,
            partition_key=job.partition_key,
            payload=None,
            values=None,
            value_refs=None,
            drop_values=None,
            override_values=None,
            attributes_merge=None,
            attributes_delete=None,
            state_meta=None,
            now_ms=now_ms,
            worker=None,
            return_job=True,
        )
        try:
            response = await self.executor.execute_command(*args)
        except RequestOutcomeUnknownError as exc:
            raise step_outcome_unknown(exc) from exc
        except FerricStoreError as exc:
            if durable_mutation_outcome_is_unknown(exc):
                raise step_outcome_unknown(exc) from exc
            raise
        except (TypeError, ValueError, OverflowError):
            raise
        except Exception as exc:
            raise step_outcome_unknown(exc) from exc
        try:
            return refreshed_claim(job, response, to_state=to_state)
        except Exception as exc:
            raise step_outcome_unknown(exc) from exc

    async def step(
        self,
        job: ClaimedJob,
        *,
        name: str,
        run: Callable[[], Any],
        to_state: str,
        lease_ms: int = 30_000,
        now_ms: int | None = None,
    ) -> tuple[ClaimedFlow, Any]:
        """Execute, journal, and atomically advance one durable workflow step."""

        validate_claimed_job(job, to_state=to_state)
        from_state = cast(str, job.run_state)
        value_name = durable_step_value_name(name)
        if not callable(run):
            raise TypeError("run must be callable")

        current = await self.extend_lease(
            job.id,
            job.lease_token,
            fencing_token=job.fencing_token,
            lease_ms=lease_ms,
            partition_key=job.partition_key,
            now_ms=now_ms,
        )
        validate_step_preflight(job, current)
        committed_ref = value_ref(current, value_name)
        if committed_ref is not None:
            if current.run_state != to_state:
                raise FerricStoreError("committed durable step did not reach its target state")
            response = await self.executor.execute_command("FLOW.VALUE.MGET", committed_ref)
            stored = require_batch_items(
                response,
                1,
                operation="FLOW.VALUE.MGET durable step result",
            )
            return claimed_from_record(current, job), decode_committed_result(self.codec, stored[0])

        result = run()
        if inspect.isawaitable(result):
            result = await result
        encoded_result, stored_result = encode_step_result(self.codec, result)

        args = _step_continue_args(
            self.codec,
            job.id,
            lease_token=job.lease_token,
            from_state=from_state,
            to_state=to_state,
            fencing_token=job.fencing_token,
            lease_ms=lease_ms,
            partition_key=job.partition_key,
            payload=None,
            values=None,
            value_refs=None,
            drop_values=None,
            override_values=None,
            attributes_merge=None,
            attributes_delete=None,
            state_meta=None,
            now_ms=now_ms,
            worker=None,
            return_job=True,
        )
        args.extend(["VALUE", value_name, encoded_result])
        try:
            response = await self.executor.execute_command(*args)
        except RequestOutcomeUnknownError as exc:
            raise step_outcome_unknown(exc) from exc
        except FerricStoreError as exc:
            if durable_mutation_outcome_is_unknown(exc):
                raise step_outcome_unknown(exc) from exc
            raise
        except (TypeError, ValueError, OverflowError):
            raise
        except Exception as exc:
            raise step_outcome_unknown(exc) from exc
        try:
            refreshed = refreshed_claim(job, response, to_state=to_state)
        except Exception as exc:
            raise step_outcome_unknown(exc) from exc
        return refreshed, stored_result

    async def complete_many(
        self,
        partition_key: str | bytes | None,
        items: builtins.list[ClaimedFlow],
        *,
        result: Any = None,
        payload: Any = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        drop_values: builtins.list[str] | None = None,
        override_values: builtins.list[str] | None = None,
        attributes_merge: dict[str, Any] | None = None,
        attributes_delete: builtins.list[str] | None = None,
        state_meta: dict[str, Any] | None = None,
        ttl_ms: int | None = None,
        now_ms: int | None = None,
        independent: bool | None = None,
        return_ok_on_success: bool = False,
    ) -> builtins.list[FlowRecord] | Any:
        if not items:
            return []

        args = _complete_many_args(
            self.codec,
            partition_key,
            items,
            result=result,
            payload=payload,
            values=values,
            value_refs=value_refs,
            drop_values=drop_values,
            override_values=override_values,
            attributes_merge=attributes_merge,
            attributes_delete=attributes_delete,
            state_meta=state_meta,
            ttl_ms=ttl_ms,
            now_ms=now_ms,
            independent=independent,
            return_ok_on_success=return_ok_on_success,
        )
        return self._records_or_response(await self.executor.execute_command(*args))

    async def complete_jobs(
        self,
        jobs: builtins.list[ClaimedFlow],
        *,
        result: Any = None,
        payload: Any = None,
        ttl_ms: int | None = None,
        now_ms: int | None = None,
        independent: bool | None = True,
        return_ok_on_success: bool = False,
    ) -> builtins.list[FlowRecord] | Any:
        if not jobs:
            return []

        first_partition = jobs[0].partition_key
        partition_key = (
            first_partition
            if first_partition is not None
            and all(job.partition_key == first_partition for job in jobs)
            else None
        )
        return await self.complete_many(
            partition_key,
            jobs,
            result=result,
            payload=payload,
            ttl_ms=ttl_ms,
            now_ms=now_ms,
            independent=independent,
            return_ok_on_success=return_ok_on_success,
        )

    async def complete_flows_and_claim_flows(
        self,
        jobs: builtins.list[ClaimedFlow],
        *,
        result: Any = None,
        payload: Any = None,
        ttl_ms: int | None = None,
        now_ms: int | None = None,
        independent: bool | None = True,
        type: str,
        state: str | None = None,
        states: builtins.list[str] | None = None,
        worker: str,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        lease_ms: int = 30_000,
        limit: int = 100,
        priority: int | None = 0,
        claim_now_ms: int | None = None,
        block_ms: int | None = None,
        reclaim_expired: bool | None = None,
        reclaim_ratio: int | None = None,
        prefer_partitions: Sequence[str | bytes] | None = None,
        prefer_window_ms: int | None = None,
        include_state: bool = False,
        include_attributes: bool = True,
    ) -> builtins.list[ClaimedFlow]:
        """Complete claimed flows and claim more in one async transport round trip."""
        if not jobs:
            return cast(
                builtins.list[ClaimedFlow],
                await self.claim_flows(
                    type,
                    state=state,
                    states=states,
                    worker=worker,
                    partition_key=partition_key,
                    partition_keys=partition_keys,
                    lease_ms=lease_ms,
                    limit=limit,
                    priority=priority,
                    now_ms=claim_now_ms,
                    block_ms=block_ms,
                    reclaim_expired=reclaim_expired,
                    reclaim_ratio=reclaim_ratio,
                    prefer_partitions=prefer_partitions,
                    prefer_window_ms=prefer_window_ms,
                    include_state=include_state,
                    include_attributes=include_attributes,
                ),
            )

        complete_args = _complete_jobs_command_args(
            self.codec,
            jobs,
            result=result,
            payload=payload,
            ttl_ms=ttl_ms,
            now_ms=now_ms,
            independent=independent,
        )
        claim_args = _claim_due_command_args(
            type,
            state=state,
            states=states,
            worker=worker,
            partition_key=partition_key,
            partition_keys=partition_keys,
            lease_ms=lease_ms,
            limit=limit,
            priority=priority,
            now_ms=claim_now_ms,
            block_ms=block_ms,
            reclaim_expired=reclaim_expired,
            reclaim_ratio=reclaim_ratio,
            prefer_partitions=prefer_partitions,
            prefer_window_ms=prefer_window_ms,
            include_record=False,
            include_state=include_state,
            include_attributes=include_attributes,
        )
        responses = await self._execute_command_batch([tuple(complete_args), tuple(claim_args)])
        if len(responses) != 2:
            raise FerricStoreError(
                "complete-and-claim batch returned invalid response cardinality",
                raw=responses,
            )
        validate_many_result(
            responses[0],
            len(jobs),
            operation="FLOW.COMPLETE_MANY",
        )
        return ClaimedFlow.from_compact_rows(responses[1])

    async def complete_jobs_and_claim_jobs(
        self,
        *args: Any,
        **kwargs: Any,
    ) -> builtins.list[ClaimedFlow]:
        return await self.complete_flows_and_claim_flows(*args, **kwargs)

    async def _execute_command_batch(
        self,
        commands: builtins.list[tuple[Any, ...]],
    ) -> builtins.list[Any]:
        execute_batch = getattr(self.executor, "execute_batch", None)
        if callable(execute_batch):
            try:
                result = execute_batch(commands)
                if inspect.isawaitable(result):
                    result = await result
                return require_batch_items(
                    result,
                    len(commands),
                    operation="executor batch",
                )
            except Exception as exc:
                mapped = map_exception(exc)
                if mapped is exc:
                    raise
                raise mapped from exc
        return [await self.command(*command) for command in commands]

    async def complete(
        self,
        id: str,
        *,
        lease_token: bytes,
        fencing_token: int,
        partition_key: str | bytes | None = None,
        result: Any = None,
        payload: Any = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        drop_values: builtins.list[str] | None = None,
        override_values: builtins.list[str] | None = None,
        attributes_merge: dict[str, Any] | None = None,
        attributes_delete: builtins.list[str] | None = None,
        state_meta: dict[str, Any] | None = None,
        ttl_ms: int | None = None,
        now_ms: int | None = None,
        return_record: bool = False,
    ) -> FlowRecord | bytes:
        args = _complete_command_args(
            self.codec,
            id,
            lease_token=lease_token,
            fencing_token=fencing_token,
            partition_key=partition_key,
            result=result,
            payload=payload,
            values=values,
            value_refs=value_refs,
            drop_values=drop_values,
            override_values=override_values,
            attributes_merge=attributes_merge,
            attributes_delete=attributes_delete,
            state_meta=state_meta,
            ttl_ms=ttl_ms,
            now_ms=now_ms,
        )
        response = await self.executor.execute_command(*args)
        if not return_record:
            return _flow_return(response)
        return await self._record_or_get(response, id, partition_key)

    async def complete_job_results(
        self,
        items: builtins.list[tuple[ClaimedFlow, Any]],
        *,
        now_ms: int | None = None,
    ) -> builtins.list[Any]:
        """Pipeline distinct completion results in one transport write/round trip."""
        return await self.complete_job_mutations(
            [(job, {"result": result}) for job, result in items],
            now_ms=now_ms,
        )

    async def complete_job_mutations(
        self,
        items: builtins.list[tuple[ClaimedFlow, Mapping[str, Any]]],
        *,
        now_ms: int | None = None,
    ) -> builtins.list[Any]:
        """Pipeline per-job completion fields without losing item-level errors."""
        return await self.apply_job_mutations(
            [JobMutation(MutationKind.COMPLETE, job, options) for job, options in items],
            now_ms=now_ms,
        )

    async def apply_job_mutations(
        self,
        mutations: Sequence[JobMutation],
        *,
        now_ms: int | None = None,
    ) -> builtins.list[Any]:
        """Apply heterogeneous fenced mutations in one routed transport batch."""
        if not mutations:
            return []
        batch_now_ms = now_ms if now_ms is not None else _now_ms()
        commands = [
            tuple(_job_mutation_command_args(self.codec, mutation, now_ms=batch_now_ms))
            for mutation in mutations
        ]
        responses = await self._execute_command_batch(commands)
        return validate_many_result(
            responses,
            len(mutations),
            operation="Flow mutation batch",
        )

    async def transition_many(
        self,
        partition_key: str | bytes | None,
        *,
        from_state: str,
        to_state: str,
        items: builtins.list[FencedItem],
        payload: Any = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        drop_values: builtins.list[str] | None = None,
        override_values: builtins.list[str] | None = None,
        attributes_merge: dict[str, Any] | None = None,
        attributes_delete: builtins.list[str] | None = None,
        state_meta: dict[str, Any] | None = None,
        run_at_ms: int | None = None,
        now_ms: int | None = None,
        priority: int | None = None,
        independent: bool | None = None,
    ) -> builtins.list[FlowRecord] | Any:
        if not items:
            return []

        mixed = partition_key is None
        wire_partition = "MIXED" if mixed else partition_key
        args: builtins.list[Any] = ["FLOW.TRANSITION_MANY", wire_partition, from_state, to_state]
        _append(args, "PAYLOAD", self.codec.encode(payload) if payload is not None else None)
        _append(args, "RUN_AT", run_at_ms)
        _append_priority(args, priority)
        _append(args, "NOW", now_ms if now_ms is not None else _now_ms())
        _append_bool(args, "INDEPENDENT", independent)
        _append_attributes(
            args,
            attributes_merge=attributes_merge,
            attributes_delete=attributes_delete,
        )
        _append_state_meta(args, state_meta)
        _append_named_values(
            args,
            self.codec,
            values=values,
            value_refs=value_refs,
            drop_values=drop_values,
            override_values=override_values,
        )
        self._append_fenced_items(
            args,
            partition_key,
            items,
            "FLOW.TRANSITION_MANY",
            include_lease=True,
        )
        return self._records_or_response(await self.executor.execute_command(*args))

    async def retry(
        self,
        id: str,
        *,
        lease_token: bytes,
        fencing_token: int,
        partition_key: str | bytes | None = None,
        error: Any = None,
        payload: Any = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        drop_values: builtins.list[str] | None = None,
        override_values: builtins.list[str] | None = None,
        attributes_merge: dict[str, Any] | None = None,
        attributes_delete: builtins.list[str] | None = None,
        state_meta: dict[str, Any] | None = None,
        run_at_ms: int | None = None,
        now_ms: int | None = None,
        return_record: bool = False,
    ) -> FlowRecord | bytes:
        args = _retry_command_args(
            self.codec,
            id,
            lease_token=lease_token,
            fencing_token=fencing_token,
            partition_key=partition_key,
            error=error,
            payload=payload,
            values=values,
            value_refs=value_refs,
            drop_values=drop_values,
            override_values=override_values,
            attributes_merge=attributes_merge,
            attributes_delete=attributes_delete,
            state_meta=state_meta,
            run_at_ms=run_at_ms,
            now_ms=now_ms,
        )
        response = await self.executor.execute_command(*args)
        if not return_record:
            return _flow_return(response)
        return await self._record_or_get(response, id, partition_key)

    async def retry_many(
        self,
        partition_key: str | bytes | None,
        items: builtins.list[ClaimedFlow],
        *,
        error: Any = None,
        payload: Any = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        drop_values: builtins.list[str] | None = None,
        override_values: builtins.list[str] | None = None,
        attributes_merge: dict[str, Any] | None = None,
        attributes_delete: builtins.list[str] | None = None,
        state_meta: dict[str, Any] | None = None,
        run_at_ms: int | None = None,
        now_ms: int | None = None,
        independent: bool | None = None,
    ) -> builtins.list[FlowRecord] | Any:
        if not items:
            return []

        args: builtins.list[Any] = [
            "FLOW.RETRY_MANY",
            "MIXED" if partition_key is None else partition_key,
        ]
        _append(args, "ERROR", self.codec.encode(error) if error is not None else None)
        _append(args, "PAYLOAD", self.codec.encode(payload) if payload is not None else None)
        _append(args, "RUN_AT", run_at_ms)
        _append(args, "NOW", now_ms if now_ms is not None else _now_ms())
        _append_bool(args, "INDEPENDENT", independent)
        _append_attributes(
            args,
            attributes_merge=attributes_merge,
            attributes_delete=attributes_delete,
        )
        _append_state_meta(args, state_meta)
        _append_named_values(
            args,
            self.codec,
            values=values,
            value_refs=value_refs,
            drop_values=drop_values,
            override_values=override_values,
        )
        self._append_claimed_items(args, partition_key, items, "FLOW.RETRY_MANY")
        return self._records_or_response(await self.executor.execute_command(*args))

    async def fail(
        self,
        id: str,
        *,
        lease_token: bytes,
        fencing_token: int,
        partition_key: str | bytes | None = None,
        error: Any = None,
        payload: Any = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        drop_values: builtins.list[str] | None = None,
        override_values: builtins.list[str] | None = None,
        attributes_merge: dict[str, Any] | None = None,
        attributes_delete: builtins.list[str] | None = None,
        state_meta: dict[str, Any] | None = None,
        ttl_ms: int | None = None,
        now_ms: int | None = None,
        return_record: bool = False,
    ) -> FlowRecord | bytes:
        args = _fail_command_args(
            self.codec,
            id,
            lease_token=lease_token,
            fencing_token=fencing_token,
            partition_key=partition_key,
            error=error,
            payload=payload,
            values=values,
            value_refs=value_refs,
            drop_values=drop_values,
            override_values=override_values,
            attributes_merge=attributes_merge,
            attributes_delete=attributes_delete,
            state_meta=state_meta,
            ttl_ms=ttl_ms,
            now_ms=now_ms,
        )
        response = await self.executor.execute_command(*args)
        if not return_record:
            return _flow_return(response)
        return await self._record_or_get(response, id, partition_key)

    async def fail_many(
        self,
        partition_key: str | bytes | None,
        items: builtins.list[ClaimedFlow],
        *,
        error: Any = None,
        payload: Any = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        drop_values: builtins.list[str] | None = None,
        override_values: builtins.list[str] | None = None,
        attributes_merge: dict[str, Any] | None = None,
        attributes_delete: builtins.list[str] | None = None,
        state_meta: dict[str, Any] | None = None,
        ttl_ms: int | None = None,
        now_ms: int | None = None,
        independent: bool | None = None,
    ) -> builtins.list[FlowRecord] | Any:
        if not items:
            return []

        args: builtins.list[Any] = [
            "FLOW.FAIL_MANY",
            "MIXED" if partition_key is None else partition_key,
        ]
        _append(args, "ERROR", self.codec.encode(error) if error is not None else None)
        _append(args, "PAYLOAD", self.codec.encode(payload) if payload is not None else None)
        _append(args, "TTL", ttl_ms)
        _append(args, "NOW", now_ms if now_ms is not None else _now_ms())
        _append_bool(args, "INDEPENDENT", independent)
        _append_attributes(
            args,
            attributes_merge=attributes_merge,
            attributes_delete=attributes_delete,
        )
        _append_state_meta(args, state_meta)
        _append_named_values(
            args,
            self.codec,
            values=values,
            value_refs=value_refs,
            drop_values=drop_values,
            override_values=override_values,
        )
        self._append_claimed_items(args, partition_key, items, "FLOW.FAIL_MANY")
        return self._records_or_response(await self.executor.execute_command(*args))

    async def cancel(
        self,
        id: str,
        *,
        fencing_token: int,
        lease_token: bytes | None = None,
        partition_key: str | bytes | None = None,
        reason: Any = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        drop_values: builtins.list[str] | None = None,
        override_values: builtins.list[str] | None = None,
        attributes_merge: dict[str, Any] | None = None,
        attributes_delete: builtins.list[str] | None = None,
        state_meta: dict[str, Any] | None = None,
        ttl_ms: int | None = None,
        now_ms: int | None = None,
        return_record: bool = False,
    ) -> FlowRecord | bytes:
        _validate_fencing_token(fencing_token)
        args: builtins.list[Any] = [
            "FLOW.CANCEL",
            id,
            "FENCING",
            fencing_token,
            "NOW",
            now_ms if now_ms is not None else _now_ms(),
        ]
        _append(args, "LEASE_TOKEN", lease_token)
        _append(args, "PARTITION", partition_key)
        _append(args, "REASON", self.codec.encode(reason) if reason is not None else None)
        _append(args, "TTL", ttl_ms)
        _append_attributes(
            args,
            attributes_merge=attributes_merge,
            attributes_delete=attributes_delete,
        )
        _append_state_meta(args, state_meta)
        _append_named_values(
            args,
            self.codec,
            values=values,
            value_refs=value_refs,
            drop_values=drop_values,
            override_values=override_values,
        )
        response = await self.executor.execute_command(*args)
        if not return_record:
            return _flow_return(response)
        return await self._record_or_get(response, id, partition_key)

    async def cancel_many(
        self,
        partition_key: str | bytes | None,
        items: builtins.list[FencedItem],
        *,
        reason: Any = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        drop_values: builtins.list[str] | None = None,
        override_values: builtins.list[str] | None = None,
        state_meta: dict[str, Any] | None = None,
        ttl_ms: int | None = None,
        now_ms: int | None = None,
        independent: bool | None = None,
    ) -> builtins.list[FlowRecord] | Any:
        if not items:
            return []

        args: builtins.list[Any] = [
            "FLOW.CANCEL_MANY",
            "MIXED" if partition_key is None else partition_key,
        ]
        _append(args, "REASON", self.codec.encode(reason) if reason is not None else None)
        _append(args, "TTL", ttl_ms)
        _append(args, "NOW", now_ms if now_ms is not None else _now_ms())
        _append_bool(args, "INDEPENDENT", independent)
        _append_state_meta(args, state_meta)
        _append_named_values(
            args,
            self.codec,
            values=values,
            value_refs=value_refs,
            drop_values=drop_values,
            override_values=override_values,
        )
        self._append_fenced_items(args, partition_key, items, "FLOW.CANCEL_MANY")
        return self._records_or_response(await self.executor.execute_command(*args))

    async def rewind(
        self,
        id: str,
        *,
        to_event: str,
        partition_key: str | bytes | None = None,
        expect_state: str | None = None,
        run_at_ms: int | None = None,
        reason: Any = None,
        now_ms: int | None = None,
        return_record: bool = False,
    ) -> FlowRecord | bytes:
        args: builtins.list[Any] = [
            "FLOW.REWIND",
            id,
            "TO_EVENT",
            to_event,
            "NOW",
            now_ms if now_ms is not None else _now_ms(),
        ]
        _append(args, "PARTITION", partition_key)
        _append(args, "EXPECT_STATE", expect_state)
        _append(args, "RUN_AT", run_at_ms)
        _append(args, "REASON", self.codec.encode(reason) if reason is not None else None)
        response = await self.executor.execute_command(*args)
        if not return_record:
            return _flow_return(response)
        return await self._record_or_get(response, id, partition_key)

    async def fork(
        self, id: str, *, to_event: str, group: str, arm: str, **options: Any
    ) -> dict[str, Any]:
        """Copy Flow ``id`` as of history event ``to_event`` into isolated runs of ``group``'s
        ``arm`` (FerricStore 0.12.25+); the source is not changed.

        Options: ``count`` (1-100), ``partition_key`` of the source, ``expected_version``,
        ``run_at_ms``, ``ttl_ms``, ``attributes``, ``now_ms``. Returns ``ids``, ``type`` and
        ``partition_key``; claim the forks with ``claim_due(type, fork=(group, arm))``.
        """
        args = _fork_command_args(id, to_event=to_event, group=group, arm=arm, **options)
        return cast(dict[str, Any], _fork_response(await self.executor.execute_command(*args)))

    async def fork_get(self, group: str) -> dict[str, Any]:
        """A fork group's runs by arm: each arm's type, counts by state and runs."""
        return cast(
            dict[str, Any],
            _fork_response(await self.executor.execute_command("FLOW.FORK.GET", group)),
        )

    async def fork_cancel(self, group: str, *, reason: str | None = None) -> dict[str, Any]:
        """Cancel every run of fork group ``group`` that is not terminal."""
        response = await self.executor.execute_command(*_fork_cancel_args(group, reason))
        return cast(dict[str, Any], _fork_response(response))
