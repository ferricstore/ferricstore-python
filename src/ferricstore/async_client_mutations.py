"""Finishing, retrying and moving claimed Flows, for the ``async`` client."""

from __future__ import annotations

import builtins
import inspect
import warnings
from collections.abc import Callable, Mapping, Sequence
from functools import partial
from typing import Any, cast

from ferricstore.async_client_state import _AsyncClientMixinBase
from ferricstore.batch_core import (
    refused_batch_results,
    require_batch_items,
)
from ferricstore.client_claim_options import (
    _claim_due_command_args,
    _translate_prefer_states_refusal,
)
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
from ferricstore.command_grammar import flow_value_mget_args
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
from ferricstore.worker_core import claims_after_completion, validate_many_result


class _AsyncClientMutationsMixin(_AsyncClientMixinBase):
    """Methods of :class:`AsyncFlowClient` that move, end, retry, rewind and copy Flows."""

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
        """Move a claimed Flow to its next state and let go of it.

        This is how work goes through steps: an order from ``paid`` to ``packed`` to
        ``shipped``, each state worked by whoever claims it. To keep hold of the Flow
        through the next step use ``advance`` or ``step``. To move a Flow that waits and
        that nobody holds use ``signal``.

        Args:
            id: The Flow's id.
            from_state: The state it must be in now. For a Flow you claimed that is
                ``"running"``, not the state you claimed it from.
            to_state: The state it goes to. Not ``"running"``, and not an end: for those
                use ``complete``, ``fail`` or ``cancel``.
            lease_token: The token the claim gave you.
            fencing_token: The fencing token the claim gave you.
            partition_key: The Flow's partition: ``job.partition_key`` from the claim.
            payload: A new payload for the next step, run through the client's codec. The
                payload stays as it is when left out.
            values: Named values to store with the Flow in the same write, run through the
                client's codec.
            value_refs: Named values to add by reference (name to ``ref``), for values you
                stored with ``value_put``.
            drop_values: Names of values to take away.
            override_values: Names in ``values`` that may replace a value that is already
                there. Without it a name keeps its value and the call is refused.
            attributes_merge: Attributes to set. The others stay as they are.
            attributes_delete: Names of attributes to take away.
            state_meta: Facts about the state it goes to.
            run_at_ms: Not to be claimed in the new state before this time, in
                milliseconds since 1970.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            priority: A new priority, 0, 1 or 2.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowWrongStateError: The Flow is not in ``from_state``.
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            Pack an order and leave it for whoever ships:

            >>> await client.create("order-3", type="shop", state="paid")
            b'OK'
            >>> [job] = await client.claim_flows("shop", state="paid", worker="packer-1")
            >>> await client.transition(
            ...     job.id,
            ...     from_state="running",
            ...     to_state="packed",
            ...     lease_token=job.lease_token,
            ...     fencing_token=job.fencing_token,
            ...     partition_key=job.partition_key,
            ...     payload="box 12",
            ... )
            b'OK'
            >>> [flow] = await client.claim_due("shop", state="packed", worker="shipper-1")
            >>> flow.payload
            b'box 12'
        """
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
        """Move a Flow you hold to its next step and keep holding it. Deprecated.

        Use ``advance`` to move on, or ``step`` to run one piece of work, save its
        result and move on in one write. This older form needs every token by hand and
        warns with a ``DeprecationWarning``.

        Args:
            id: The Flow's id.
            lease_token: The token from the claim, or from the last step.
            from_state: The step it is at: the Flow's ``run_state``.
            to_state: The next step. After a crash the Flow waits there, so some worker
                must know how to go on from it.
            fencing_token: The fencing token from the claim, or from the last step.
            lease_ms: Hold it for this many milliseconds from now.
            partition_key: The Flow's partition: ``job.partition_key`` from the claim.
            payload: A new payload, run through the client's codec.
            values: Named values to store with the Flow in the same write, run through the
                client's codec.
            value_refs: Named values to add by reference (name to ``ref``), for values you
                stored with ``value_put``.
            drop_values: Names of values to take away.
            override_values: Names in ``values`` that may replace a value that is already
                there. Without it a name keeps its value and the call is refused.
            attributes_merge: Attributes to set. The others stay as they are.
            attributes_delete: Names of attributes to take away.
            state_meta: Facts about the step it goes to.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            worker: A new owner's name.
            return_job: ``True`` returns a small :class:`ClaimedFlow`, without
                ``run_state``, in place of the whole record.

        Returns:
            The Flow with **new tokens**. Use those from here on.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> import warnings
            >>> warnings.simplefilter("ignore", DeprecationWarning)
            >>> await client.create("report-1", type="report", state="collect")
            b'OK'
            >>> [job] = await client.claim_flows("report", worker="w1", include_state=True)
            >>> flow = await client.step_continue(
            ...     job.id,
            ...     lease_token=job.lease_token,
            ...     fencing_token=job.fencing_token,
            ...     partition_key=job.partition_key,
            ...     from_state="collect",
            ...     to_state="render",
            ... )
            >>> flow.run_state
            'render'
        """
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
        """Record that a claimed Flow reached its next step, and keep holding it.

        Use it for work of several steps that one worker does in a row. When the worker
        dies, the next one starts at the step that was reached, not at the beginning. To
        save what a step produced as well, use ``step``. To let any worker take the next
        step, use ``transition``.

        Args:
            job: The claim, with its ``run_state``: claim with ``include_state=True``, or
                with ``claim_due``. Afterwards use the claim this returns, not this one.
            to_state: The next step. After a crash the Flow waits there, so some worker
                must know how to go on from it.
            lease_ms: Hold it for this many milliseconds from now.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The claim with new tokens and the new ``run_state``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            RequestOutcomeUnknownError: The connection broke before the answer came, so
                the step may or may not be recorded. Drop the job: when its lease runs
                out, a new claim shows the step that was reached.

        Example:
            >>> await client.create("report-2", type="report", state="collect")
            b'OK'
            >>> [job] = await client.claim_flows("report", worker="w1", include_state=True)
            >>> job = await client.advance(job, to_state="render")
            >>> job.run_state
            'render'
            >>> await client.complete_jobs([job], result="report.pdf")
            [b'OK']
        """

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
        """Run one step, save its result and move on, so that a restart does not repeat it.

        The result and the move are one write. When the worker dies after it, the next
        worker's ``step`` with the same name returns the saved result without calling
        ``run``. When it dies before, ``run`` is called again: give outside systems a
        stable provider idempotency key, such as the Flow's id and the step's name.

        Args:
            job: The claim, with its ``run_state``: claim with ``include_state=True``, or
                with ``claim_due``. Afterwards use the claim this returns.
            name: The step's name, unique in the Flow. It must remain stable across
                retries and releases of your program.
            run: Does the work and returns its result, which the client's codec must be
                able to encode. It may be a coroutine function.
            to_state: The step to go to with the result. After a crash the Flow waits
                there, so some worker must know how to go on from it.
            lease_ms: Hold the Flow for this many milliseconds, from the start of the
                step and again from its end. Choose longer than ``run`` takes.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            ``(job, result)``: the claim with new tokens, and the result after a round
            trip through the client's codec, the same on the first run and after a
            restart. The default codec returns ``bytes``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            RequestOutcomeUnknownError: The connection broke before the answer came, so
                the step may or may not be saved. Drop the job and let a new claim
                continue it.

        Example:
            Charge a card once. The payment provider gets a key made from the order:

            >>> async def charge():
            ...     return "charge-for-order-9"  # call the provider with key "order-9:charge"
            >>> await client.create("order-9", type="checkout", state="new")
            b'OK'
            >>> [job] = await client.claim_flows("checkout", worker="w1", include_state=True)
            >>> job, charge_id = await client.step(
            ...     job, name="charge", run=charge, to_state="charged"
            ... )
            >>> job.run_state, charge_id
            ('charged', b'charge-for-order-9')
        """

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
            response = await self.executor.execute_command(*flow_value_mget_args([committed_ref]))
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
        items: Sequence[ClaimedFlow | FencedItem],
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
        """Say that many claimed Flows are done, in one request, with the same result.

        ``complete_jobs`` does the same and works out the partition itself. For a
        different result for each Flow use ``complete_job_results``.

        Args:
            partition_key: The partition all of them are in, or ``None`` to use each
                item's own.
            items: The claims. With ``None`` as partition each one needs its
                ``partition_key``, which claims have.
            result: What came out, the same for all, run through the client's codec.
            payload: A new payload for all of them.
            values: Named values to store with the Flow in the same write, run through the
                client's codec.
            value_refs: Named values to add by reference (name to ``ref``), for values you
                stored with ``value_put``.
            drop_values: Names of values to take away.
            override_values: Names in ``values`` that may replace a value that is already
                there. Without it a name keeps its value and the call is refused.
            attributes_merge: Attributes to set. The others stay as they are.
            attributes_delete: Names of attributes to take away.
            state_meta: Facts about the state they end in.
            ttl_ms: Keep them for this many milliseconds from now, in place of their
                retention.
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.
            independent: ``True`` decides each Flow on its own, so one refusal does not
                stop the others.
            return_ok_on_success: With ``independent=True``, return ``b"OK"`` in place of
                a list when all of them worked.

        Returns:
            ``b"OK"`` when the whole batch was accepted. With ``independent=True`` a list in
            the order of ``items``: ``b"OK"``, or ``[b"error", reason]`` for a
            refused one.
            ``[]`` when ``items`` is empty.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            ValueError: An item's partition is not ``partition_key``, or is missing.

        Example:
            >>> from ferricstore import CreateItem
            >>> batch = [CreateItem("sms-1"), CreateItem("sms-2")]
            >>> await client.create_many("acme", batch, type="sms")
            b'OK'
            >>> jobs = await client.claim_flows("sms", worker="w1", partition_key="acme", limit=2)
            >>> await client.complete_many("acme", jobs, result="sent")
            b'OK'
        """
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
        """Say that a batch of claimed Flows is done, each decided on its own.

        This is the usual way for a worker that claims in batches to finish one.

        Args:
            jobs: The claims, from one or from many partitions.
            result: What came out, the same for all, run through the client's codec.
            payload: A new payload for all of them.
            ttl_ms: Keep them for this many milliseconds from now, in place of their
                retention.
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.
            independent: ``False`` refuses all Flows that share a partition with a refused
                one.
            return_ok_on_success: Return ``b"OK"`` in place of a list when all of them
                worked.

        Returns:
            A list in the order of ``jobs``: ``b"OK"``, or ``[b"error",
            reason]`` for one that was refused, for example because its lease ran out. A
            refused one does not raise. ``[]`` when ``jobs`` is empty.

        Example:
            >>> from ferricstore import CreateItem
            >>> await client.enqueue_many([CreateItem("sms-3"), CreateItem("sms-4")], type="sms")
            [b'OK', b'OK']
            >>> jobs = await client.claim_flows("sms", worker="w1", limit=2)
            >>> await client.complete_jobs(jobs, result="sent", return_ok_on_success=True)
            b'OK'
        """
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
        priority: int | None = None,
        claim_now_ms: int | None = None,
        block_ms: int | None = None,
        reclaim_expired: bool | None = None,
        reclaim_ratio: int | None = None,
        prefer_partitions: Sequence[str | bytes] | None = None,
        prefer_states: Sequence[str] | None = None,
        prefer_window_ms: int | None = None,
        include_state: bool = False,
        include_attributes: bool = True,
    ) -> builtins.list[ClaimedFlow]:
        """Finish the last batch and claim the next one in one turn.

        A busy worker saves a round trip for every batch. When one Flow cannot be
        completed the claim still runs.

        Args:
            jobs: The claims to complete. When empty, this only claims.
            result: What came out, the same for all, run through the client's codec.
            payload: A new payload for all of them.
            ttl_ms: Keep the finished Flows for this many milliseconds from now, in
                place of their retention.
            now_ms: The time to use as "now" for completing, in milliseconds since 1970.
                Set it in tests only.
            independent: ``False`` refuses all Flows that share a partition with a refused
                one.
            type: The type of Flow to work on.
            state: Only Flows that wait in this state. Every state when left out. Flows whose
                lease ran out come from any state all the same: look at ``run_state`` before
                you work on one, or pass ``reclaim_expired=False``.
            states: Only Flows that wait in one of these states, with the same exception.
                Give this or ``state``.
            worker: Your name, up to 256 bytes. It shows as the Flow's ``lease_owner``.
            partition_key: Only this partition, or ``"ANY"`` for all of them. When left
                out, only Flows created without a partition.
            partition_keys: Only these partitions. Give this or ``partition_key``.
            lease_ms: How long you hold them, in milliseconds. Choose longer than the work
                usually takes, or call ``extend_lease`` while you work.
            limit: At most this many Flows, up to 10,000.
            priority: Only Flows of this priority: 0, 1 or 2. All, highest first, when
                left out.
            claim_now_ms: The time to use as "now" for claiming. Set it in tests only.
            block_ms: When nothing is due, wait up to this many milliseconds for
                something. ``0`` waits without end.
            reclaim_expired: Whether to take Flows whose lease ran out as well.
            reclaim_ratio: How much of ``limit`` goes to those first, in percent.
            prefer_partitions: Partitions to take from first, best first, up to 16.
                Needs ferricstore2 0.2.12 or newer.
            prefer_states: States to take from first, best first, up to 16. With both
                lists, partitions count first and their lengths multiplied may be at most 64.
                Needs ferricstore2 0.2.18 or newer.
            prefer_window_ms: How long a Flow may be passed over for a preferred one.
            include_state: ``True`` fills ``run_state``, the state each Flow was claimed
                from. ``advance`` and ``step`` need it.
            include_attributes: ``False`` leaves the attributes out, to save bytes.

        Returns:
            The new claims, empty when nothing is due.

        Raises:
            FerricStoreError: A Flow could not be completed. Its ``results`` say what became
                of each, and its ``claimed`` has the new claims: do not lose them.

        Example:
            >>> from ferricstore import CreateItem
            >>> await client.enqueue_many([CreateItem("sms-5"), CreateItem("sms-6")], type="sms")
            [b'OK', b'OK']
            >>> jobs = await client.claim_flows("sms", worker="w1", limit=1)
            >>> jobs = await client.complete_flows_and_claim_flows(
            ...     jobs, type="sms", worker="w1", limit=1
            ... )
            >>> len(jobs)
            1
        """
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
                    prefer_states=prefer_states,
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
            prefer_states=prefer_states,
            prefer_window_ms=prefer_window_ms,
            include_record=False,
            include_state=include_state,
            include_attributes=include_attributes,
        )
        try:
            answers = await self._execute_command_batch([tuple(complete_args), tuple(claim_args)])
        except FerricStoreError as error:
            translated = _translate_prefer_states_refusal(error, claim_args)
            if translated is not error:
                raise translated from error
            answers = refused_batch_results(error, 2)
        if len(answers) == 2 and isinstance(answers[1], FerricStoreError):
            translated = _translate_prefer_states_refusal(answers[1], claim_args)
            if translated is not answers[1]:
                answers = [answers[0], translated]
        return claims_after_completion(
            answers, len(jobs), partial(ClaimedFlow.from_compact_rows, type=type)
        )

    async def complete_jobs_and_claim_jobs(
        self,
        *args: Any,
        **kwargs: Any,
    ) -> builtins.list[ClaimedFlow]:
        """Do what ``complete_flows_and_claim_flows`` does, under its older name. New code
        should call that one.

        Args:
            *args: The claims to complete, as for ``complete_flows_and_claim_flows``.
            **kwargs: The options of ``complete_flows_and_claim_flows``.

        Returns:
            The new claims, empty when nothing is due.

        Example:
            >>> await client.enqueue("sms-7", type="sms")
            b'OK'
            >>> jobs = await client.complete_jobs_and_claim_jobs([], type="sms", worker="w1")
            >>> [job.id for job in jobs]
            ['sms-7']
        """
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
        """Say that a claimed Flow's work is done, with its result.

        The Flow ends in the state ``completed``: no worker gets it again, and it stays
        readable until its retention is over.

        Args:
            id: The Flow's id.
            lease_token: The token the claim gave you.
            fencing_token: The fencing token the claim gave you.
            partition_key: The Flow's partition: ``job.partition_key`` from the claim.
            result: What came out, run through the client's codec.
            payload: A new payload, run through the client's codec.
            values: Named values to store with the Flow in the same write, run through the
                client's codec.
            value_refs: Named values to add by reference (name to ``ref``), for values you
                stored with ``value_put``.
            drop_values: Names of values to take away.
            override_values: Names in ``values`` that may replace a value that is already
                there. Without it a name keeps its value and the call is refused.
            attributes_merge: Attributes to set. The others stay as they are.
            attributes_delete: Names of attributes to take away.
            state_meta: Facts about the state it ends in.
            ttl_ms: Keep it for this many milliseconds from now, in place of its
                retention.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FerricStoreError: The Flow has already ended.

        Example:
            >>> await client.create("order-3", type="shop")
            b'OK'
            >>> [job] = await client.claim_flows("shop", worker="shipper-1")
            >>> await client.complete(
            ...     job.id,
            ...     lease_token=job.lease_token,
            ...     fencing_token=job.fencing_token,
            ...     partition_key=job.partition_key,
            ...     result="track 9Z",
            ... )
            b'OK'
            >>> flow = await client.get("order-3", payload=True)
            >>> flow.state, flow.result
            ('completed', b'track 9Z')
        """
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
        """Complete a batch of claimed Flows, each with its own result, in one turn.

        Args:
            items: ``(job, result)`` pairs.
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.

        Returns:
            A list in the order of ``items`` with ``b"OK"`` for each.

        Raises:
            StaleLeaseError: At least one of the Flows is no longer yours. The others
                were still completed.

        Example:
            >>> from ferricstore import CreateItem
            >>> photos = [CreateItem("photo-1"), CreateItem("photo-2")]
            >>> await client.enqueue_many(photos, type="resize")
            [b'OK', b'OK']
            >>> jobs = await client.claim_flows("resize", worker="w1", limit=2)
            >>> await client.complete_job_results([(job, f"{job.id}.webp") for job in jobs])
            [b'OK', b'OK']
        """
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
        """Complete a batch of claimed Flows, each with its own options, in one turn.

        Args:
            items: ``(job, options)`` pairs. The options are those of ``complete``, such
                as ``result``, ``values``, ``attributes_merge`` and ``ttl_ms``.
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.

        Returns:
            A list in the order of ``items`` with ``b"OK"`` for each.

        Raises:
            StaleLeaseError: At least one of the Flows is no longer yours. The others
                were still completed.

        Example:
            >>> await client.enqueue("scan-1", type="ocr")
            b'OK'
            >>> [job] = await client.claim_flows("ocr", worker="w1")
            >>> await client.complete_job_mutations(
            ...     [(job, {"result": "12 pages", "attributes_merge": {"language": "en"}})]
            ... )
            [b'OK']
        """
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
        """Finish a batch of claimed Flows in different ways in one turn.

        One job of a batch worked, one has to be tried again, one is hopeless: this
        sends all three together. Each is decided on its own, not as one transaction.

        Args:
            mutations: What to do with each job, as ``JobMutation(kind, job, options)``
                from ``ferricstore.mutation_core``. The options are those of the method
                that ``kind`` names: ``complete``, ``transition``, ``retry``, ``release``
                or ``fail``.
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.

        Returns:
            A list in the order of ``mutations`` with ``b"OK"`` for each.

        Raises:
            StaleLeaseError: At least one of the Flows is no longer yours. The others
                were still changed.

        Example:
            >>> from ferricstore import CreateItem
            >>> from ferricstore import JobMutation, MutationKind
            >>> await client.enqueue_many(
            ...     [CreateItem("call-1"), CreateItem("call-2")], type="webhook"
            ... )
            [b'OK', b'OK']
            >>> first, second = await client.claim_flows("webhook", worker="w1", limit=2)
            >>> await client.apply_job_mutations(
            ...     [
            ...         JobMutation(MutationKind.COMPLETE, first, {"result": "200"}),
            ...         JobMutation(MutationKind.RETRY, second, {"error": "503"}),
            ...     ]
            ... )
            [b'OK', b'OK']
        """
        if not mutations:
            return []
        commands = [
            tuple(_job_mutation_command_args(self.codec, mutation, now_ms=now_ms))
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
        """Move many Flows to another state in one request, claimed or waiting.

        Args:
            partition_key: The partition all of them are in, or ``None`` to use each
                item's own.
            from_state: The state they must be in now: ``"running"`` for Flows you
                claimed.
            to_state: The state they go to. Not ``"running"``, and not an end.
            items: The Flows, each with its ``fencing_token``, and with its
                ``lease_token`` when you claimed it. A Flow that waits has none.
            payload: A new payload for all of them, run through the client's codec.
            values: Named values to store with the Flow in the same write, run through the
                client's codec.
            value_refs: Named values to add by reference (name to ``ref``), for values you
                stored with ``value_put``.
            drop_values: Names of values to take away.
            override_values: Names in ``values`` that may replace a value that is already
                there. Without it a name keeps its value and the call is refused.
            attributes_merge: Attributes to set. The others stay as they are.
            attributes_delete: Names of attributes to take away.
            state_meta: Facts about the state they go to.
            run_at_ms: Not to be claimed in the new state before this time, in
                milliseconds since 1970.
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.
            priority: A new priority, 0, 1 or 2.
            independent: ``True`` decides each Flow on its own, so one refusal does not
                stop the others.

        Returns:
            ``b"OK"`` when the whole batch was accepted. With ``independent=True`` a list in
            the order of ``items``: ``b"OK"``, or ``[b"error", reason]`` for a
            refused one.
            ``[]`` when ``items`` is empty.

        Raises:
            FlowWrongStateError: A Flow is not in ``from_state``.
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            ValueError: An item of ``"running"`` Flows has no ``lease_token``, or an item is
                of another partition.

        Example:
            >>> from ferricstore import CreateItem, FencedItem
            >>> parcels = [CreateItem("p-1"), CreateItem("p-2")]
            >>> await client.create_many("acme", parcels, type="parcel", state="paid")
            b'OK'
            >>> jobs = await client.claim_flows(
            ...     "parcel", worker="w1", partition_key="acme", limit=2
            ... )
            >>> await client.transition_many(
            ...     "acme",
            ...     from_state="running",
            ...     to_state="packed",
            ...     items=[FencedItem(job.id, job.fencing_token, job.lease_token) for job in jobs],
            ... )
            b'OK'
        """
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
            lease_needed=from_state == "running",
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
        """Say that the work failed but is worth another try.

        The mail server did not answer, the API said 503. The Flow goes back to the
        state it was claimed from and waits before anyone gets it again; the wait grows
        with each attempt. When the attempts are used up it ends as ``failed``, or goes
        to the state the policy names. Set how often and how long for a whole type with
        ``install_policy``. When nothing went wrong with the work itself use
        ``release``.

        Args:
            id: The Flow's id.
            lease_token: The token the claim gave you.
            fencing_token: The fencing token the claim gave you.
            partition_key: The Flow's partition: ``job.partition_key`` from the claim.
            error: What went wrong, run through the client's codec. Kept with the Flow.
            payload: A new payload for the next attempt.
            values: Named values to store with the Flow in the same write, run through the
                client's codec.
            value_refs: Named values to add by reference (name to ``ref``), for values you
                stored with ``value_put``.
            drop_values: Names of values to take away.
            override_values: Names in ``values`` that may replace a value that is already
                there. Without it a name keeps its value and the call is refused.
            attributes_merge: Attributes to set. The others stay as they are.
            attributes_delete: Names of attributes to take away.
            state_meta: Facts about the state it goes back to.
            run_at_ms: Try again at this time, in milliseconds since 1970, in place of
                the policy's wait.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.
            The same when that was the last attempt: look at ``state`` to know.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> await client.create("mail-9", type="outbox")
            b'OK'
            >>> [job] = await client.claim_flows("outbox", worker="w1")
            >>> flow = await client.retry(
            ...     job.id,
            ...     lease_token=job.lease_token,
            ...     fencing_token=job.fencing_token,
            ...     partition_key=job.partition_key,
            ...     error="503 from mail server",
            ...     return_record=True,
            ... )
            >>> flow.state, flow.attempts
            ('queued', 1)
        """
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
        items: Sequence[ClaimedFlow | FencedItem],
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
        """Send many claimed Flows back for another try in one request.

        Use it when the reason is the same for the whole batch, such as a gateway that
        is down.

        Args:
            partition_key: The partition all of them are in, or ``None`` to use each
                item's own.
            items: The claims.
            error: What went wrong, the same for all, run through the client's codec.
            payload: A new payload for the next attempt, the same for all.
            values: Named values to store with the Flow in the same write, run through the
                client's codec.
            value_refs: Named values to add by reference (name to ``ref``), for values you
                stored with ``value_put``.
            drop_values: Names of values to take away.
            override_values: Names in ``values`` that may replace a value that is already
                there. Without it a name keeps its value and the call is refused.
            attributes_merge: Attributes to set. The others stay as they are.
            attributes_delete: Names of attributes to take away.
            state_meta: Facts about the state they go back to.
            run_at_ms: Try again at this time, in milliseconds since 1970, in place of
                the policy's wait.
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.
            independent: ``True`` decides each Flow on its own, so one refusal does not
                stop the others.

        Returns:
            ``b"OK"`` when the whole batch was accepted. With ``independent=True`` a list in
            the order of ``items``: ``b"OK"``, or ``[b"error", reason]`` for a
            refused one.
            ``[]`` when ``items`` is empty.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> from ferricstore import CreateItem
            >>> await client.enqueue_many([CreateItem("push-1"), CreateItem("push-2")], type="push")
            [b'OK', b'OK']
            >>> jobs = await client.claim_flows("push", worker="w1", limit=2)
            >>> await client.retry_many(None, jobs, error="gateway down")
            b'OK'
        """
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
        """Say that the work failed and another try would not help.

        The card is stolen, the file is not an image. The Flow ends in the state
        ``failed``. Once the cause is mended you can put it back with ``rewind``.

        Args:
            id: The Flow's id.
            lease_token: The token the claim gave you.
            fencing_token: The fencing token the claim gave you.
            partition_key: The Flow's partition: ``job.partition_key`` from the claim.
            error: What went wrong, run through the client's codec.
            payload: A new payload, run through the client's codec.
            values: Named values to store with the Flow in the same write, run through the
                client's codec.
            value_refs: Named values to add by reference (name to ``ref``), for values you
                stored with ``value_put``.
            drop_values: Names of values to take away.
            override_values: Names in ``values`` that may replace a value that is already
                there. Without it a name keeps its value and the call is refused.
            attributes_merge: Attributes to set. The others stay as they are.
            attributes_delete: Names of attributes to take away.
            state_meta: Facts about the state it ends in.
            ttl_ms: Keep it for this many milliseconds from now, in place of its
                retention.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> await client.create("photo-3", type="resize", payload="cat.txt")
            b'OK'
            >>> [job] = await client.claim_flows("resize", worker="w1")
            >>> flow = await client.fail(
            ...     job.id,
            ...     lease_token=job.lease_token,
            ...     fencing_token=job.fencing_token,
            ...     partition_key=job.partition_key,
            ...     error="not an image",
            ...     return_record=True,
            ... )
            >>> flow.state, await client.value_mget([flow.error_ref])
            ('failed', [b'not an image'])
        """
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
        items: Sequence[ClaimedFlow | FencedItem],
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
        """End many claimed Flows as failed in one request, for the same reason.

        Args:
            partition_key: The partition all of them are in, or ``None`` to use each
                item's own.
            items: The claims.
            error: What went wrong, the same for all, run through the client's codec.
            payload: A new payload for all of them.
            values: Named values to store with the Flow in the same write, run through the
                client's codec.
            value_refs: Named values to add by reference (name to ``ref``), for values you
                stored with ``value_put``.
            drop_values: Names of values to take away.
            override_values: Names in ``values`` that may replace a value that is already
                there. Without it a name keeps its value and the call is refused.
            attributes_merge: Attributes to set. The others stay as they are.
            attributes_delete: Names of attributes to take away.
            state_meta: Facts about the state they end in.
            ttl_ms: Keep them for this many milliseconds from now, in place of their
                retention.
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.
            independent: ``True`` decides each Flow on its own, so one refusal does not
                stop the others.

        Returns:
            ``b"OK"`` when the whole batch was accepted. With ``independent=True`` a list in
            the order of ``items``: ``b"OK"``, or ``[b"error", reason]`` for a
            refused one.
            ``[]`` when ``items`` is empty.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> from ferricstore import CreateItem
            >>> await client.enqueue_many([CreateItem("scan-2"), CreateItem("scan-3")], type="ocr")
            [b'OK', b'OK']
            >>> jobs = await client.claim_flows("ocr", worker="w1", limit=2)
            >>> await client.fail_many(None, jobs, error="scanner is broken")
            b'OK'
        """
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
        """End a Flow because nobody wants it any more.

        The customer cancelled the order. A Flow that waits needs no lease. For one that
        a worker holds, read its tokens with ``get`` and give them; the worker finds out
        when its next call raises ``StaleLeaseError``.

        Args:
            id: The Flow's id.
            fencing_token: The Flow's fencing token, from ``get``. 0 before the first
                claim.
            lease_token: The current token, needed only for a Flow that is held.
            partition_key: The partition it was created with. Leave it out for a Flow
                created without one.
            reason: Why, run through the client's codec. Kept as the Flow's error.
            values: Named values to store with the Flow in the same write, run through the
                client's codec.
            value_refs: Named values to add by reference (name to ``ref``), for values you
                stored with ``value_put``.
            drop_values: Names of values to take away.
            override_values: Names in ``values`` that may replace a value that is already
                there. Without it a name keeps its value and the call is refused.
            attributes_merge: Attributes to set. The others stay as they are.
            attributes_delete: Names of attributes to take away.
            state_meta: Facts about the state it ends in.
            ttl_ms: Keep it for this many milliseconds from now, in place of its
                retention.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            StaleLeaseError: A worker claimed it since you read the tokens. Read again.
            FerricStoreError: The Flow has already ended.

        Example:
            >>> await client.create("order-4", type="order")
            b'OK'
            >>> await client.cancel(
            ...     "order-4", fencing_token=0, reason="customer changed their mind"
            ... )
            b'OK'
            >>> (await client.get("order-4")).state
            'cancelled'
        """
        _validate_fencing_token(fencing_token)
        args: builtins.list[Any] = [
            "FLOW.CANCEL",
            id,
            "FENCING",
            fencing_token,
        ]
        _append(args, "NOW", now_ms)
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
        """Cancel many Flows that wait, in one request.

        Args:
            partition_key: The partition all of them are in, or ``None`` to use each
                item's own.
            items: The Flows, each with its fencing token: 0 before the first claim.
                Lease tokens are not sent, so a Flow that a worker holds is refused:
                cancel it with ``cancel``.
            reason: Why, the same for all, run through the client's codec.
            values: Named values to store with each Flow, run through the client's codec.
            value_refs: Named values to add by reference.
            drop_values: Names of values to take away.
            override_values: Names in ``values`` that may replace a value that is there.
            state_meta: Facts about the state they end in.
            ttl_ms: Keep them for this many milliseconds from now, in place of their
                retention.
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.
            independent: ``True`` decides each Flow on its own, so one refusal does not
                stop the others.

        Returns:
            ``b"OK"`` when the whole batch was accepted. With ``independent=True`` a list in
            the order of ``items``: ``b"OK"``, or ``[b"error", reason]`` for a
            refused one.
            ``[]`` when ``items`` is empty.

        Raises:
            StaleLeaseError: A Flow is held, or its fencing token is not the current one.

        Example:
            The sale is over, so its mails need not go out:

            >>> from ferricstore import CreateItem, FencedItem
            >>> mails = [CreateItem("promo-1"), CreateItem("promo-2")]
            >>> await client.create_many("acme", mails, type="promo")
            b'OK'
            >>> await client.cancel_many(
            ...     "acme",
            ...     [FencedItem("promo-1", 0), FencedItem("promo-2", 0)],
            ...     reason="sale is over",
            ... )
            b'OK'
        """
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
        """Put a Flow back to where it was at an event of its history.

        It gets back the state and the payload it had then. Use it to run failed Flows
        again after you fixed the bug that broke them. To try another way and leave the
        Flow alone use ``fork``.

        Args:
            id: The Flow's id.
            to_event: The id of the event to go back to, from ``history``.
            partition_key: The partition it was created with. Leave it out for a Flow
                created without one.
            expect_state: Only when it is in this state now, such as ``"failed"``.
            run_at_ms: Not to be claimed before this time, in milliseconds since 1970.
            reason: Why, run through the client's codec. Kept in the history.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FerricStoreError: A worker holds the Flow, it has children or a parent, or
                its history has no such event.

        Example:
            A deploy broke the PDF step. Once it is fixed, run the Flow from its start:

            >>> await client.create("pdf-1", type="pdf", payload="invoice 7")
            b'OK'
            >>> [job] = await client.claim_flows("pdf", worker="w1")
            >>> await client.fail_many(None, [job], error="font is missing")
            b'OK'
            >>> [(created, _), *_] = await client.history("pdf-1")
            >>> await client.rewind("pdf-1", to_event=created, expect_state="failed")
            b'OK'
            >>> [flow] = await client.claim_due("pdf", worker="w1")
            >>> flow.payload
            b'invoice 7'
        """
        args: builtins.list[Any] = [
            "FLOW.REWIND",
            id,
            "TO_EVENT",
            to_event,
        ]
        _append(args, "NOW", now_ms)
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
        """Make copies of a Flow as it was at an event, and leave the Flow alone.

        Use it to compare: the same conversation from the same point with two prompts,
        three runs of each. The copies are set apart from real work: an ordinary claim
        never sees them, and they go away by themselves. Claim them with the type of the
        original and ``fork=(group, arm)``.

        Args:
            id: The Flow to copy.
            to_event: The id of the event to start from, from ``history``.
            group: The experiment's name: up to 64 letters, digits, ``.``, ``_`` and
                ``-``.
            arm: The way these copies try, such as ``"prompt-b"``: up to 32 of the same.
            **options: ``count`` copies (1 to 100, default 1), ``partition_key`` of the
                Flow, ``expected_version`` to copy only when the Flow has not changed,
                ``run_at_ms``, ``ttl_ms`` to keep the copies (default 7 days, up to a
                year), ``attributes`` for the copies, and ``now_ms``.

        Returns:
            A dict with the ``ids`` of the copies, and the ``type`` and ``partition_key``
            they were given. Sent twice, it answers the same and makes nothing new.

        Raises:
            FlowNotFoundError: There is no such Flow, or not in that partition.

        Example:
            >>> await client.create("chat-1", type="agent", state="answer", payload="Where is it?")
            b'OK'
            >>> [(created, _)] = await client.history("chat-1")
            >>> copies = await client.fork(
            ...     "chat-1", to_event=created.decode(), group="tone", arm="short"
            ... )
            >>> copies["ids"]
            ['chat-1~tone~short~0']
            >>> [run] = await client.claim_due("agent", worker="w1", fork=("tone", "short"))
            >>> run.payload
            b'Where is it?'
        """
        args = _fork_command_args(id, to_event=to_event, group=group, arm=arm, **options)
        return cast(dict[str, Any], _fork_response(await self.executor.execute_command(*args)))

    async def fork_get(self, group: str) -> dict[str, Any]:
        """Read an experiment made with ``fork``: every arm, its copies and their states.

        Args:
            group: The experiment's name.

        Returns:
            A dict whose ``arms`` are keyed by name, each with ``type``, ``counts`` by
            state and ``runs``. A group that is not there has no arms. Up to 1,000 copies
            are listed. Read a copy's result with ``get``, in the ``partition_key`` this
            answer names.

        Example:
            >>> await client.create("chat-2", type="agent", state="answer")
            b'OK'
            >>> [(created, _)] = await client.history("chat-2")
            >>> copies = await client.fork(
            ...     "chat-2", to_event=created.decode(), group="model", arm="small", count=3
            ... )
            >>> (await client.fork_get("model"))["arms"]["small"]["counts"]
            {'answer': 3}
        """
        return cast(
            dict[str, Any],
            _fork_response(await self.executor.execute_command("FLOW.FORK.GET", group)),
        )

    async def fork_cancel(self, group: str, *, reason: str | None = None) -> dict[str, Any]:
        """Cancel every copy of an experiment that has not ended.

        Args:
            group: The experiment's name.
            reason: Why. Kept with each copy.

        Returns:
            A dict with ``cancelled``, the ids it cancelled; ``already_terminal``, how
            many had ended before; and ``failed``, those it could not cancel. Call it
            again for these.

        Example:
            >>> await client.create("chat-3", type="agent", state="answer")
            b'OK'
            >>> [(created, _)] = await client.history("chat-3")
            >>> copies = await client.fork(
            ...     "chat-3", to_event=created.decode(), group="tone", arm="long"
            ... )
            >>> (await client.fork_cancel("tone", reason="short wins"))["cancelled"]
            ['chat-3~tone~long~0']
        """
        response = await self.executor.execute_command(*_fork_cancel_args(group, reason))
        return cast(dict[str, Any], _fork_response(response))
