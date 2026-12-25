"""Creating Flows."""

from __future__ import annotations

import builtins
from collections.abc import Callable, Sequence
from concurrent.futures import Future
from typing import TYPE_CHECKING, Any, cast

from ferricstore.batch_core import (
    CreateManyPlan,
)
from ferricstore.client_helpers import (
    _append,
    _append_attributes,
    _append_bool,
    _append_encoded,
    _append_named_values,
    _append_priority,
    _append_state_meta,
    _expand_many_response,
    _flow_return,
    _now_ms,
    _run_steps_many_args,
    _run_steps_many_items,
)
from ferricstore.client_state import _ClientMixinBase
from ferricstore.config_validation import normalize_optional_max_active_ms
from ferricstore.errors import map_exception
from ferricstore.lifecycle_core import (
    try_set_future_exception,
    try_set_future_result,
)
from ferricstore.producer_commands import _create_many_args
from ferricstore.types import (
    CreateItem,
    FlowRecord,
)


class _ClientProducerMixin(_ClientMixinBase):
    """Methods of :class:`FlowClient` that start work."""

    if TYPE_CHECKING:
        _execute_producer_write: Callable[..., Any]
        _record_or_get: Callable[..., FlowRecord]
        _records_or_response: Callable[[Any], builtins.list[FlowRecord] | Any]

    def create(
        self,
        id: str,
        *,
        type: str,
        state: str = "queued",
        payload: Any = None,
        partition_key: str | bytes | None = None,
        parent_flow_id: str | None = None,
        root_flow_id: str | None = None,
        correlation_id: str | None = None,
        run_at_ms: int | None = None,
        now_ms: int | None = None,
        priority: int | None = None,
        idempotent: bool | None = None,
        retention_ttl_ms: int | None = None,
        max_active_ms: int | float | str | None = None,
        attributes: dict[str, Any] | None = None,
        state_meta: dict[str, Any] | None = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        return_record: bool = False,
    ) -> FlowRecord | bytes:
        """Create a Flow: one unit of work that a worker claims and finishes.

        Give it an id that says what it is, such as ``order-1042``, and the same work
        cannot be started twice.

        Args:
            id: The Flow's id, up to 256 bytes.
            type: What kind of work it is, up to 128 bytes. Workers claim by type.
            state: The state it starts in, up to 64 bytes. Never ``"running"``: only a
                claim enters that state.
            payload: The input for the worker, run through the client's codec. The
                default codec takes ``str`` and ``bytes``; use ``JsonCodec()`` for dicts.
            partition_key: The group it belongs to, such as a tenant. Give the same one
                in every later call about this Flow. The server picks one from the id
                when left out.
            parent_flow_id: A note of which Flow it came from. For children that report
                back to their parent use ``spawn_children``.
            root_flow_id: A note of the first Flow of the family. Its own id when left
                out.
            correlation_id: An id of your own that ties it to a request or a trace.
            run_at_ms: Not to be claimed before this time, in milliseconds since 1970.
                Now when left out.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            priority: 0, 1 or 2. Higher is claimed first. 0 when left out.
            idempotent: ``True`` accepts a second call with the same content, so your
                own retry is safe. The same id with other content is still refused.
            retention_ttl_ms: How long to keep the Flow after it ends, in milliseconds.
                The type's policy decides when left out, else 7 days.
            max_active_ms: Give up on the Flow this many milliseconds after it was
                created: it ends as ``failed``. ``"infinity"`` never gives up. The type's
                policy decides when left out.
            attributes: Facts to filter by later, such as ``{"region": "eu"}``: up to 16
                texts, numbers or booleans.
            state_meta: Facts about the state it starts in, up to 16.
            values: Named values to store beside the payload, run through the client's
                codec. Read them with ``get(..., values=[...])``.
            value_refs: Named values given by reference (name to ``ref``), for values you
                stored with ``value_put``.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowAlreadyExistsError: The id is taken in that partition.
            FerricStoreError: With ``idempotent=True``, the id is taken by a Flow with
                other content.
            OverloadedError: The server has too much waiting. The client already waited
                and tried again; slow down the producer.

        Example:
            A customer paid. Start the shipping once, even when the request is repeated:

            >>> client.create("order-1042", type="order", payload="3 books", idempotent=True)
            b'OK'
            >>> client.create("order-1042", type="order", payload="3 books", idempotent=True)
            b'OK'
            >>> client.get("order-1042").state
            'queued'
        """
        args: builtins.list[Any] = ["FLOW.CREATE", id, "TYPE", type, "STATE", state]
        _append(args, "NOW", now_ms)
        _append(args, "PARTITION", partition_key)
        _append_encoded(args, "PAYLOAD", self.codec, payload)
        _append(args, "PARENT_FLOW_ID", parent_flow_id)
        _append(args, "ROOT_FLOW_ID", root_flow_id)
        _append(args, "CORRELATION_ID", correlation_id)
        _append(args, "RUN_AT", run_at_ms if run_at_ms is not None else now_ms)
        _append_priority(args, priority)
        _append_bool(args, "IDEMPOTENT", idempotent)
        _append(args, "RETENTION_TTL_MS", retention_ttl_ms)
        _append(args, "MAX_ACTIVE_MS", normalize_optional_max_active_ms(max_active_ms))
        _append_attributes(args, attributes=attributes)
        _append_state_meta(args, state_meta)
        _append_named_values(args, self.codec, values=values, value_refs=value_refs)
        response = self._execute_producer_write(*args)
        if not return_record:
            return _flow_return(response)
        return self._record_or_get(response, id, partition_key)

    def enqueue(
        self,
        id: str,
        *,
        type: str,
        payload: Any = None,
        state: str = "queued",
        partition_key: str | bytes | None = None,
        parent_flow_id: str | None = None,
        root_flow_id: str | None = None,
        correlation_id: str | None = None,
        run_at_ms: int | None = None,
        now_ms: int | None = None,
        priority: int | None = 0,
        idempotent: bool | None = None,
        retention_ttl_ms: int | None = None,
        max_active_ms: int | float | str | None = None,
        attributes: dict[str, Any] | None = None,
        state_meta: dict[str, Any] | None = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        return_record: bool = False,
    ) -> FlowRecord | bytes:
        """Add one job to a queue: ``create`` that starts in ``queued``.

        Use it for plain background jobs, where every Flow of a type goes through the
        one state ``queued``.

        Args:
            id: The job's id. The same id cannot be used twice in a partition, so a job
                named after what it does cannot be queued twice.
            type: The queue: workers claim by this name.
            payload: The input for the worker, run through the client's codec.
            state: The state it starts in.
            partition_key: The group it belongs to, such as a tenant. Give the same one
                in every later call about this job.
            parent_flow_id: A note of which Flow it came from.
            root_flow_id: A note of the first Flow of the family. Its own id when left
                out.
            correlation_id: An id of your own that ties it to a request or a trace.
            run_at_ms: Not to be claimed before this time, in milliseconds since 1970.
                Now when left out.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            priority: 0, 1 or 2. Higher is claimed first.
            idempotent: ``True`` accepts a second call with the same content.
            retention_ttl_ms: How long to keep the Flow after it ends, in milliseconds.
                The type's policy decides when left out, else 7 days.
            max_active_ms: Give up on the Flow this many milliseconds after it was
                created: it ends as ``failed``. ``"infinity"`` never gives up. The type's
                policy decides when left out.
            attributes: Facts to filter by later, such as ``{"region": "eu"}``: up to 16
                texts, numbers or booleans.
            state_meta: Facts about the state it starts in, up to 16.
            values: Named values to store beside the payload, run through the client's
                codec. Read them with ``get(..., values=[...])``.
            value_refs: Named values given by reference (name to ``ref``), for values you
                stored with ``value_put``.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowAlreadyExistsError: The id is taken in that partition.

        Example:
            Send a receipt from a worker, not from the web request:

            >>> client.enqueue("receipt-1042", type="email", payload="ann@example.com")
            b'OK'
            >>> [job.id for job in client.claim_flows("email", worker="mailer-1")]
            ['receipt-1042']
        """
        return self.create(
            id,
            type=type,
            state=state,
            payload=payload,
            partition_key=partition_key,
            parent_flow_id=parent_flow_id,
            root_flow_id=root_flow_id,
            correlation_id=correlation_id,
            run_at_ms=run_at_ms,
            now_ms=now_ms,
            priority=priority,
            idempotent=idempotent,
            retention_ttl_ms=retention_ttl_ms,
            max_active_ms=max_active_ms,
            attributes=attributes,
            state_meta=state_meta,
            values=values,
            value_refs=value_refs,
            return_record=return_record,
        )

    def start_and_claim(
        self,
        id: str,
        *,
        type: str,
        initial_state: str,
        worker: str,
        lease_ms: int = 30_000,
        payload: Any = None,
        partition_key: str | bytes | None = None,
        parent_flow_id: str | None = None,
        root_flow_id: str | None = None,
        correlation_id: str | None = None,
        now_ms: int | None = None,
        priority: int | None = None,
        retention_ttl_ms: int | None = None,
        max_active_ms: int | float | str | None = None,
        attributes: dict[str, Any] | None = None,
        state_meta: dict[str, Any] | None = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
    ) -> FlowRecord:
        """Create a Flow that you already hold, in one request.

        Use it when the work starts where it is asked for, such as a request handler or
        an agent's run, and you still want its steps on record and another worker to
        pick it up if you crash.

        Args:
            id: The Flow's id.
            type: What kind of work it is.
            initial_state: The first step. When your lease runs out, another worker
                claims the Flow in this state.
            worker: Your name. It shows as the Flow's ``lease_owner``.
            lease_ms: How long you hold it, in milliseconds.
            payload: The input, run through the client's codec.
            partition_key: The group it belongs to, such as a tenant.
            parent_flow_id: A note of which Flow it came from.
            root_flow_id: A note of the first Flow of the family.
            correlation_id: An id of your own that ties it to a request or a trace.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            priority: 0, 1 or 2, for when another worker has to claim it.
            retention_ttl_ms: How long to keep the Flow after it ends, in milliseconds.
                The type's policy decides when left out, else 7 days.
            max_active_ms: Give up on the Flow this many milliseconds after it was
                created: it ends as ``failed``. ``"infinity"`` never gives up. The type's
                policy decides when left out.
            attributes: Facts to filter by later, such as ``{"region": "eu"}``: up to 16
                texts, numbers or booleans.
            state_meta: Facts about the state it starts in, up to 16.
            values: Named values to store beside the payload, run through the client's
                codec. Read them with ``get(..., values=[...])``.
            value_refs: Named values given by reference (name to ``ref``), for values you
                stored with ``value_put``.

        Returns:
            The Flow, with the ``lease_token`` and ``fencing_token`` that finish it.

        Raises:
            FlowAlreadyExistsError: The id is taken in that partition.

        Example:
            >>> run = client.start_and_claim(
            ...     "chat-1", type="agent", initial_state="plan", worker="agent-7"
            ... )
            >>> run.state, run.run_state
            ('running', 'plan')
            >>> client.complete(
            ...     run.id,
            ...     lease_token=run.lease_token,
            ...     fencing_token=run.fencing_token,
            ...     partition_key=run.partition_key,
            ...     result="table for two at 8",
            ... )
            b'OK'
        """
        args: builtins.list[Any] = [
            "FLOW.START_AND_CLAIM",
            id,
            "TYPE",
            type,
            "INITIAL_STATE",
            initial_state,
            "WORKER",
            worker,
            "LEASE_MS",
            lease_ms,
        ]
        _append(args, "NOW", now_ms)
        _append(args, "PARTITION", partition_key)
        _append_encoded(args, "PAYLOAD", self.codec, payload)
        _append(args, "PARENT_FLOW_ID", parent_flow_id)
        _append(args, "ROOT_FLOW_ID", root_flow_id)
        _append(args, "CORRELATION_ID", correlation_id)
        _append_priority(args, priority)
        _append(args, "RETENTION_TTL_MS", retention_ttl_ms)
        _append(args, "MAX_ACTIVE_MS", normalize_optional_max_active_ms(max_active_ms))
        _append_attributes(args, attributes=attributes)
        _append_state_meta(args, state_meta)
        _append_named_values(args, self.codec, values=values, value_refs=value_refs)
        response = self.executor.execute_command(*args)
        return self._record_or_get(response, id, partition_key)

    def run_steps_many(
        self,
        items: builtins.list[str | dict[str, Any] | CreateItem],
        *,
        type: str,
        states: Sequence[str] | None = None,
        steps: int | None = None,
        worker: str,
        lease_ms: int = 30_000,
        now_ms: int | None = None,
        payload: Any = None,
        result: Any = None,
        partition_key: str | bytes | None = None,
        retention_ttl_ms: int | None = None,
    ) -> bytes:
        """Create Flows, take each through its steps and complete it, all in one request.

        No worker runs in between. Use it to load work that is already done, with its
        history, or to measure a server. For work that needs your code use ``enqueue``
        or ``start_and_claim``.

        Args:
            items: The Flows: an id, ``{"id": ..., "partition_key": ...}`` or a
                :class:`CreateItem`. Only the id and the partition of an item are used.
            type: What kind of work it was.
            states: The names of the steps, in order. Give this or ``steps``.
            steps: How many steps, up to 1,000, named ``step_1``, ``step_2`` and so on.
            worker: The name to record as the worker.
            lease_ms: The lease to record, in milliseconds.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            payload: The input to store with every Flow, run through the client's codec.
            result: The result to store with every Flow, run through the client's codec.
            partition_key: The partition for items that name none.
            retention_ttl_ms: How long to keep the Flows, in milliseconds.

        Returns:
            ``b"OK"``, also for an empty list.

        Example:
            Load yesterday's import, which another system ran:

            >>> client.run_steps_many(
            ...     ["import-2026-12-24"], type="etl", worker="import", states=["extract", "load"]
            ... )
            b'OK'
            >>> client.get("import-2026-12-24").state
            'completed'
        """
        if not items:
            return b"OK"
        args = _run_steps_many_args(
            self.codec,
            items,
            type=type,
            states=states,
            steps=steps,
            worker=worker,
            lease_ms=lease_ms,
            now_ms=now_ms,
            payload=payload,
            result=result,
            partition_key=partition_key,
            retention_ttl_ms=retention_ttl_ms,
        )
        return cast(bytes, _flow_return(self.executor.execute_command(*args)))

    @staticmethod
    def _run_steps_many_items(
        items: builtins.list[str | dict[str, Any] | CreateItem],
        partition_key: str | bytes | None,
    ) -> builtins.list[dict[str, str | bytes]]:
        return _run_steps_many_items(items, partition_key)

    def enqueue_many(
        self,
        items: builtins.list[CreateItem],
        *,
        type: str,
        state: str = "queued",
        partition_key: str | bytes | None = None,
        run_at_ms: int | None = None,
        now_ms: int | None = None,
        priority: int | None = 0,
        idempotent: bool | None = None,
        independent: bool | None = True,
        return_ok_on_success: bool = False,
        retention_ttl_ms: int | None = None,
        max_active_ms: int | float | str | None = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        attributes: dict[str, Any] | None = None,
        state_meta: dict[str, Any] | None = None,
    ) -> builtins.list[Any] | Any:
        """Add many jobs to a queue, each to its own partition or to one the server picks.

        One call with 1,000 jobs costs far less than 1,000 calls. Use ``create_many``
        instead when the batch must be all or nothing in one partition.

        Args:
            items: The jobs. An item's own ``partition_key``, ``values`` and
                ``max_active_ms`` win over the shared ones.
            type: The queue: workers claim by this name.
            state: The state they start in.
            partition_key: Put all of them in this partition.
            run_at_ms: Not to be claimed before this time, in milliseconds since 1970.
                Now when left out.
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.
            priority: 0, 1 or 2, for all of them.
            idempotent: ``True`` accepts an item that is already there with the same
                content.
            independent: ``True`` decides each job on its own. ``False`` refuses all jobs
                that share a partition with a refused one.
            return_ok_on_success: Ask the server for one short answer when all worked.
                The result here has one entry for each item either way, except with
                ``partition_key``, where it is ``b"OK"``.
            retention_ttl_ms: How long to keep the Flow after it ends, in milliseconds.
                The type's policy decides when left out, else 7 days.
            max_active_ms: Give up on the Flow this many milliseconds after it was
                created: it ends as ``failed``. ``"infinity"`` never gives up. The type's
                policy decides when left out.
            values: Named values for all of them, run through the client's codec.
            value_refs: Named values for all of them, given by reference.
            attributes: Facts to filter by later, for all of them.
            state_meta: Facts about the state they start in, for all of them.

        Returns:
            A list in the order of ``items``: ``b"OK"``, or ``[b"error",
            reason]`` for a job that was refused. Look for those: a refused job does not
            raise. ``[]`` when ``items`` is empty.

        Example:
            >>> from ferricstore import CreateItem
            >>> client.enqueue_many(
            ...     [CreateItem("mail-1", "hi Ann"), CreateItem("mail-2", "hi Bob")], type="email"
            ... )
            [b'OK', b'OK']
        """
        if not items:
            return []

        if partition_key is not None:
            return self.create_many(
                partition_key,
                items,
                type=type,
                state=state,
                run_at_ms=run_at_ms,
                now_ms=now_ms,
                priority=priority,
                idempotent=idempotent,
                independent=independent,
                return_ok_on_success=return_ok_on_success,
                retention_ttl_ms=retention_ttl_ms,
                max_active_ms=max_active_ms,
                values=values,
                value_refs=value_refs,
                attributes=attributes,
                state_meta=state_meta,
            )

        plan = CreateManyPlan.build(items, now_ms=now_ms, clock=_now_ms)
        commands = [
            _create_many_args(
                self.codec,
                group.partition_key,
                group.items,
                type=type,
                state=state,
                run_at_ms=run_at_ms,
                now_ms=plan.now_ms,
                priority=priority,
                idempotent=idempotent,
                independent=independent,
                return_ok_on_success=return_ok_on_success,
                retention_ttl_ms=retention_ttl_ms,
                max_active_ms=max_active_ms,
                values=values,
                value_refs=value_refs,
                attributes=attributes,
                state_meta=state_meta,
            )
            for group in plan.groups
        ]

        def execute_group(command: builtins.list[Any]) -> Any:
            return self._execute_producer_write(*command)

        raw_executor = getattr(self.executor, "_executor", self.executor)
        responses = self._fanout_executor.run(
            commands,
            execute_group,
            concurrent=getattr(raw_executor, "supports_concurrent_fanout", False) is True,
        )

        decoded_responses = [self._records_or_response(response) for response in responses]
        return plan.merge(decoded_responses, _expand_many_response)

    def create_many(
        self,
        partition_key: str | bytes | None,
        items: builtins.list[CreateItem],
        *,
        type: str,
        state: str = "queued",
        run_at_ms: int | None = None,
        now_ms: int | None = None,
        priority: int | None = None,
        idempotent: bool | None = None,
        independent: bool | None = None,
        return_ok_on_success: bool = False,
        retention_ttl_ms: int | None = None,
        max_active_ms: int | float | str | None = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        attributes: dict[str, Any] | None = None,
        state_meta: dict[str, Any] | None = None,
    ) -> builtins.list[FlowRecord] | Any:
        """Create many Flows in one request.

        Use it for imports, fan-outs and nightly jobs. In one named partition the batch
        is all or nothing unless you say ``independent=True``.

        Args:
            partition_key: The partition for all of them. ``None`` uses each item's own,
                and lets the server pick one when no item has any; then only Flows that
                share a shard are all or nothing together.
            items: The Flows, up to 100,000. An item's own ``values`` and
                ``max_active_ms`` win over the shared ones. ``attributes`` and
                ``state_meta`` are shared by the whole request, so items may carry them
                only when all carry the same.
            type: What kind of work they are.
            state: The state they start in.
            run_at_ms: Not to be claimed before this time, in milliseconds since 1970.
                Now when left out.
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.
            priority: 0, 1 or 2, for all of them.
            idempotent: ``True`` accepts an item that is already there with the same
                content.
            independent: ``True`` decides each Flow on its own, so one refusal does not
                stop the others.
            return_ok_on_success: With ``independent=True``, return ``b"OK"`` in place of
                a list when every Flow was created.
            retention_ttl_ms: How long to keep the Flow after it ends, in milliseconds.
                The type's policy decides when left out, else 7 days.
            max_active_ms: Give up on the Flow this many milliseconds after it was
                created: it ends as ``failed``. ``"infinity"`` never gives up. The type's
                policy decides when left out.
            values: Named values for all of them, run through the client's codec.
            value_refs: Named values for all of them, given by reference.
            attributes: Facts to filter by later, for all of them.
            state_meta: Facts about the state they start in, for all of them.

        Returns:
            ``b"OK"`` when the whole batch was accepted. With ``independent=True`` a list in
            the order of ``items``: ``b"OK"``, or ``[b"error", reason]`` for a
            refused one.
            ``[]`` when ``items`` is empty.

        Raises:
            FlowAlreadyExistsError: An id is taken and the batch is not independent.
                No Flow of that partition was created.

        Example:
            A newsletter for one tenant. ``mail-2`` was sent before:

            >>> from ferricstore import CreateItem
            >>> client.create("mail-2", type="email", partition_key="tenant-a")
            b'OK'
            >>> client.create_many(
            ...     "tenant-a",
            ...     [CreateItem("mail-1", "hi Ann"), CreateItem("mail-2", "hi Bob")],
            ...     type="email",
            ...     independent=True,
            ... )
            [b'OK', [b'error', b'ERR flow already exists']]
        """
        if not items:
            return []

        args = _create_many_args(
            self.codec,
            partition_key,
            items,
            type=type,
            state=state,
            run_at_ms=run_at_ms,
            now_ms=now_ms,
            priority=priority,
            idempotent=idempotent,
            independent=independent,
            return_ok_on_success=return_ok_on_success,
            retention_ttl_ms=retention_ttl_ms,
            max_active_ms=max_active_ms,
            values=values,
            value_refs=value_refs,
            attributes=attributes,
            state_meta=state_meta,
        )
        return self._records_or_response(self._execute_producer_write(*args))

    def submit_create_many(
        self,
        partition_key: str | bytes | None,
        items: builtins.list[CreateItem],
        *,
        type: str,
        state: str = "queued",
        run_at_ms: int | None = None,
        now_ms: int | None = None,
        priority: int | None = None,
        idempotent: bool | None = None,
        independent: bool | None = None,
        return_ok_on_success: bool = False,
        retention_ttl_ms: int | None = None,
        max_active_ms: int | float | str | None = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        attributes: dict[str, Any] | None = None,
        state_meta: dict[str, Any] | None = None,
    ) -> Future[Any]:
        """Send a ``create_many`` and return at once, with a future for its answer.

        Use it to keep several batches on the way over one connection, in an import that
        would otherwise spend its time waiting. Unlike ``create_many`` it does not wait
        and try again when the server is busy: look at the error and send again yourself.

        Args:
            partition_key: The partition for all of them, or ``None``, as in
                ``create_many``.
            items: The Flows, up to 100,000.
            type: What kind of work they are.
            state: The state they start in.
            run_at_ms: Not to be claimed before this time, in milliseconds since 1970.
                Now when left out.
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.
            priority: 0, 1 or 2, for all of them.
            idempotent: ``True`` accepts an item that is already there with the same
                content.
            independent: ``True`` decides each Flow on its own, so one refusal does not
                stop the others.
            return_ok_on_success: With ``independent=True``, answer ``b"OK"`` in place of
                a list when every Flow was created.
            retention_ttl_ms: How long to keep the Flow after it ends, in milliseconds.
                The type's policy decides when left out, else 7 days.
            max_active_ms: Give up on the Flow this many milliseconds after it was
                created: it ends as ``failed``. ``"infinity"`` never gives up. The type's
                policy decides when left out.
            values: Named values for all of them, run through the client's codec.
            value_refs: Named values for all of them, given by reference.
            attributes: Facts to filter by later, for all of them.
            state_meta: Facts about the state they start in, for all of them.

        Returns:
            A future with what ``create_many`` returns, or its error. It holds a
            ``RuntimeError`` when the client's transport cannot send ahead, such as HTTP.

        Example:
            >>> from ferricstore import CreateItem
            >>> pending = [
            ...     client.submit_create_many("tenant-a", [CreateItem(f"row-{n}")], type="import")
            ...     for n in range(3)
            ... ]
            >>> [future.result(timeout=5) for future in pending]
            [b'OK', b'OK', b'OK']
        """
        future: Future[Any] = Future()
        if not items:
            future.set_result([])
            return future

        submit_command = getattr(self.executor, "submit_command", None)
        if not callable(submit_command):
            future.set_exception(RuntimeError("submit_create_many requires async executor support"))
            return future

        args = _create_many_args(
            self.codec,
            partition_key,
            items,
            type=type,
            state=state,
            run_at_ms=run_at_ms,
            now_ms=now_ms,
            priority=priority,
            idempotent=idempotent,
            independent=independent,
            return_ok_on_success=return_ok_on_success,
            retention_ttl_ms=retention_ttl_ms,
            max_active_ms=max_active_ms,
            values=values,
            value_refs=value_refs,
            attributes=attributes,
            state_meta=state_meta,
        )
        source = submit_command(*args)
        future.set_running_or_notify_cancel()

        def complete(source_future: Future[Any]) -> None:
            if future.cancelled():
                return
            try:
                value = self._records_or_response(source_future.result())
            except Exception as exc:
                mapped = map_exception(exc)
                try_set_future_exception(future, mapped if mapped is not exc else exc)
            else:
                try_set_future_result(future, value)

        source.add_done_callback(complete)
        return future
