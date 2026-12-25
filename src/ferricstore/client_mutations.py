"""Finishing, retrying and moving claimed Flows."""

from __future__ import annotations

import builtins
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast

from ferricstore.client_helpers import (
    _append,
    _append_attributes,
    _append_bool,
    _append_named_values,
    _append_priority,
    _append_state_meta,
    _complete_command_args,
    _fail_command_args,
    _flow_return,
    _job_mutation_command_args,
    _now_ms,
    _retry_command_args,
    _validate_fencing_token,
)
from ferricstore.client_state import _ClientMixinBase
from ferricstore.flow_fork import _fork_cancel_args, _fork_command_args, _fork_response
from ferricstore.mutation_core import JobMutation, MutationKind
from ferricstore.types import (
    ClaimedFlow,
    FencedItem,
    FlowRecord,
)
from ferricstore.worker_core import validate_many_result


class _ClientMutationsMixin(_ClientMixinBase):
    """Methods of :class:`FlowClient` that end, retry, rewind and copy Flows."""

    if TYPE_CHECKING:
        _append_claimed_items: Callable[..., builtins.list[Any]]
        _append_fenced_items: Callable[..., builtins.list[Any]]
        _execute_command_batch: Callable[[builtins.list[tuple[Any, ...]]], builtins.list[Any]]
        _record_or_get: Callable[..., FlowRecord]
        _records_or_response: Callable[[Any], builtins.list[FlowRecord] | Any]

    def complete(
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
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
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
            ``get`` does not carry the result. Read it by its reference:

            >>> client.create("order-3", type="shop")
            b'OK'
            >>> [job] = client.claim_flows("shop", worker="shipper-1")
            >>> client.complete(
            ...     job.id,
            ...     lease_token=job.lease_token,
            ...     fencing_token=job.fencing_token,
            ...     partition_key=job.partition_key,
            ...     result="track 9Z",
            ... )
            b'OK'
            >>> flow = client.get("order-3")
            >>> flow.state, client.value_mget([flow.raw[b"result_ref"]])
            ('completed', [b'track 9Z'])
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
        response = self.executor.execute_command(*args)
        if not return_record:
            return _flow_return(response)
        return self._record_or_get(response, id, partition_key)

    def complete_job_results(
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
            >>> client.enqueue_many(photos, type="resize")
            [b'OK', b'OK']
            >>> jobs = client.claim_flows("resize", worker="w1", limit=2)
            >>> client.complete_job_results([(job, f"{job.id}.webp") for job in jobs])
            [b'OK', b'OK']
        """
        return self.complete_job_mutations(
            [(job, {"result": result}) for job, result in items],
            now_ms=now_ms,
        )

    def complete_job_mutations(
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
            >>> client.enqueue("scan-1", type="ocr")
            b'OK'
            >>> [job] = client.claim_flows("ocr", worker="w1")
            >>> client.complete_job_mutations(
            ...     [(job, {"result": "12 pages", "attributes_merge": {"language": "en"}})]
            ... )
            [b'OK']
        """
        return self.apply_job_mutations(
            [JobMutation(MutationKind.COMPLETE, job, options) for job, options in items],
            now_ms=now_ms,
        )

    def apply_job_mutations(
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
            >>> from ferricstore.mutation_core import JobMutation, MutationKind
            >>> client.enqueue_many([CreateItem("call-1"), CreateItem("call-2")], type="webhook")
            [b'OK', b'OK']
            >>> first, second = client.claim_flows("webhook", worker="w1", limit=2)
            >>> client.apply_job_mutations(
            ...     [
            ...         JobMutation(MutationKind.COMPLETE, first, {"result": "200"}),
            ...         JobMutation(MutationKind.RETRY, second, {"error": "503"}),
            ...     ]
            ... )
            [b'OK', b'OK']
        """
        if not mutations:
            return []
        batch_now_ms = now_ms if now_ms is not None else _now_ms()
        commands = [
            tuple(_job_mutation_command_args(self.codec, mutation, now_ms=batch_now_ms))
            for mutation in mutations
        ]
        responses = self._execute_command_batch(commands)
        return validate_many_result(
            responses,
            len(mutations),
            operation="Flow mutation batch",
        )

    def transition_many(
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
        """Move many claimed Flows to their next state in one request.

        Args:
            partition_key: The partition all of them are in, or ``None`` to use each
                item's own.
            from_state: The state they must be in now: ``"running"`` for Flows you
                claimed.
            to_state: The state they go to. Not ``"running"``, and not an end.
            items: The Flows, each with its ``lease_token`` and ``fencing_token``. This
                client sends no Flow without a lease token; to move Flows that wait use
                ``signal``.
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
            the order of ``items``: ``b"OK"`` or ``b"ok"``, or ``[b"error", reason]`` for a
            refused one.
            ``[]`` when ``items`` is empty.

        Raises:
            FlowWrongStateError: A Flow is not in ``from_state``.
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            ValueError: An item has no ``lease_token``, or not the right partition.

        Example:
            >>> from ferricstore import CreateItem, FencedItem
            >>> parcels = [CreateItem("p-1"), CreateItem("p-2")]
            >>> client.create_many("acme", parcels, type="parcel", state="paid")
            b'OK'
            >>> jobs = client.claim_flows("parcel", worker="w1", partition_key="acme", limit=2)
            >>> client.transition_many(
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
        )
        return self._records_or_response(self.executor.execute_command(*args))

    def retry(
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
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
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
            >>> client.create("mail-9", type="outbox")
            b'OK'
            >>> [job] = client.claim_flows("outbox", worker="w1")
            >>> flow = client.retry(
            ...     job.id,
            ...     lease_token=job.lease_token,
            ...     fencing_token=job.fencing_token,
            ...     partition_key=job.partition_key,
            ...     error="503 from mail server",
            ...     return_record=True,
            ... )
            >>> flow.state, flow.raw[b"attempts"]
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
        response = self.executor.execute_command(*args)
        if not return_record:
            return _flow_return(response)
        return self._record_or_get(response, id, partition_key)

    def retry_many(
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
            the order of ``items``: ``b"OK"`` or ``b"ok"``, or ``[b"error", reason]`` for a
            refused one.
            ``[]`` when ``items`` is empty.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> from ferricstore import CreateItem
            >>> client.enqueue_many([CreateItem("push-1"), CreateItem("push-2")], type="push")
            [b'OK', b'OK']
            >>> jobs = client.claim_flows("push", worker="w1", limit=2)
            >>> client.retry_many(None, jobs, error="gateway down")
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
        return self._records_or_response(self.executor.execute_command(*args))

    def fail(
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
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> client.create("photo-3", type="resize", payload="cat.txt")
            b'OK'
            >>> [job] = client.claim_flows("resize", worker="w1")
            >>> flow = client.fail(
            ...     job.id,
            ...     lease_token=job.lease_token,
            ...     fencing_token=job.fencing_token,
            ...     partition_key=job.partition_key,
            ...     error="not an image",
            ...     return_record=True,
            ... )
            >>> flow.state, client.value_mget([flow.raw[b"error_ref"]])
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
        response = self.executor.execute_command(*args)
        if not return_record:
            return _flow_return(response)
        return self._record_or_get(response, id, partition_key)

    def fail_many(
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
            the order of ``items``: ``b"OK"`` or ``b"ok"``, or ``[b"error", reason]`` for a
            refused one.
            ``[]`` when ``items`` is empty.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> from ferricstore import CreateItem
            >>> client.enqueue_many([CreateItem("scan-2"), CreateItem("scan-3")], type="ocr")
            [b'OK', b'OK']
            >>> jobs = client.claim_flows("ocr", worker="w1", limit=2)
            >>> client.fail_many(None, jobs, error="scanner is broken")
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
        return self._records_or_response(self.executor.execute_command(*args))

    def cancel(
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
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            StaleLeaseError: A worker claimed it since you read the tokens. Read again.
            FerricStoreError: The Flow has already ended.

        Example:
            >>> client.create("order-4", type="order")
            b'OK'
            >>> client.cancel("order-4", fencing_token=0, reason="customer changed their mind")
            b'OK'
            >>> (client.get("order-4")).state
            'cancelled'
        """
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
        response = self.executor.execute_command(*args)
        if not return_record:
            return _flow_return(response)
        return self._record_or_get(response, id, partition_key)

    def cancel_many(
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
            the order of ``items``: ``b"OK"`` or ``b"ok"``, or ``[b"error", reason]`` for a
            refused one.
            ``[]`` when ``items`` is empty.

        Raises:
            StaleLeaseError: A Flow is held, or its fencing token is not the current one.

        Example:
            The sale is over, so its mails need not go out:

            >>> from ferricstore import CreateItem, FencedItem
            >>> mails = [CreateItem("promo-1"), CreateItem("promo-2")]
            >>> client.create_many("acme", mails, type="promo")
            b'OK'
            >>> client.cancel_many(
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
        return self._records_or_response(self.executor.execute_command(*args))

    def rewind(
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
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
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

            >>> client.create("pdf-1", type="pdf", payload="invoice 7")
            b'OK'
            >>> [job] = client.claim_flows("pdf", worker="w1")
            >>> client.fail_many(None, [job], error="font is missing")
            b'OK'
            >>> [(created, _), *_] = client.history("pdf-1")
            >>> client.rewind("pdf-1", to_event=created, expect_state="failed")
            b'OK'
            >>> [flow] = client.claim_due("pdf", worker="w1")
            >>> flow.payload
            b'invoice 7'
        """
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
        response = self.executor.execute_command(*args)
        if not return_record:
            return _flow_return(response)
        return self._record_or_get(response, id, partition_key)

    def fork(
        self, id: str, *, to_event: str, group: str, arm: str, **options: Any
    ) -> dict[str, Any]:
        """Make copies of a Flow as it was at an event, and leave the Flow alone.

        Use it to compare: the same conversation from the same point with two prompts,
        three runs of each. The copies are set apart from real work: an ordinary claim
        never sees them, and they go away by themselves. Claim them with the type of the
        original and ``fork=(group, arm)``. Needs FerricStore 0.12.25 or newer, or
        ferricstore2.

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
            >>> client.create("chat-1", type="agent", state="answer", payload="Where is it?")
            b'OK'
            >>> [(created, _)] = client.history("chat-1")
            >>> copies = client.fork("chat-1", to_event=created.decode(), group="tone", arm="short")
            >>> copies["ids"]
            ['chat-1~tone~short~0']
            >>> [run] = client.claim_due("agent", worker="w1", fork=("tone", "short"))
            >>> run.payload
            b'Where is it?'
        """
        args = _fork_command_args(id, to_event=to_event, group=group, arm=arm, **options)
        return cast(dict[str, Any], _fork_response(self.executor.execute_command(*args)))

    def fork_get(self, group: str) -> dict[str, Any]:
        """Read an experiment made with ``fork``: every arm, its copies and their states.

        Needs FerricStore 0.12.25 or newer, or ferricstore2.

        Args:
            group: The experiment's name.

        Returns:
            A dict whose ``arms`` are keyed by name, each with ``type``, ``counts`` by
            state and ``runs``. A group that is not there has no arms. Up to 1,000 copies
            are listed. Read a copy's result with ``get``, in the ``partition_key`` this
            answer names.

        Example:
            >>> client.create("chat-2", type="agent", state="answer")
            b'OK'
            >>> [(created, _)] = client.history("chat-2")
            >>> copies = client.fork(
            ...     "chat-2", to_event=created.decode(), group="model", arm="small", count=3
            ... )
            >>> (client.fork_get("model"))["arms"]["small"]["counts"]
            {'answer': 3}
        """
        return cast(
            dict[str, Any], _fork_response(self.executor.execute_command("FLOW.FORK.GET", group))
        )

    def fork_cancel(self, group: str, *, reason: str | None = None) -> dict[str, Any]:
        """Cancel every copy of an experiment that has not ended.

        Needs FerricStore 0.12.25 or newer, or ferricstore2.

        Args:
            group: The experiment's name.
            reason: Why. Kept with each copy.

        Returns:
            A dict with ``cancelled``, the ids it cancelled; ``already_terminal``, how
            many had ended before; and ``failed``, those it could not cancel. Call it
            again for these.

        Example:
            >>> client.create("chat-3", type="agent", state="answer")
            b'OK'
            >>> [(created, _)] = client.history("chat-3")
            >>> copies = client.fork("chat-3", to_event=created.decode(), group="tone", arm="long")
            >>> (client.fork_cancel("tone", reason="short wins"))["cancelled"]
            ['chat-3~tone~long~0']
        """
        response = self.executor.execute_command(*_fork_cancel_args(group, reason))
        return cast(dict[str, Any], _fork_response(response))
