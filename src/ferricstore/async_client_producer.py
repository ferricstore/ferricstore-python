"""Creating Flows, for the ``async`` client."""

from __future__ import annotations

import builtins
from collections.abc import Sequence
from typing import Any, cast

from ferricstore.async_client_state import _AsyncClientMixinBase
from ferricstore.batch_core import (
    CreateManyGroup,
    CreateManyPlan,
    require_batch_items,
    run_async_fanout,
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
)
from ferricstore.config_validation import normalize_optional_max_active_ms
from ferricstore.model_core import _normalize_ref_meta
from ferricstore.producer_commands import _create_many_args
from ferricstore.types import CreateItem, FlowRecord


class _AsyncClientProducerMixin(_AsyncClientMixinBase):
    """Methods of :class:`AsyncFlowClient` that start work, and store values and signals for it."""

    async def create(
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

            >>> await client.create("order-1042", type="order", payload="3 books", idempotent=True)
            b'OK'
            >>> await client.create("order-1042", type="order", payload="3 books", idempotent=True)
            b'OK'
            >>> (await client.get("order-1042")).state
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
        response = await self._execute_producer_write(*args)
        if not return_record:
            return _flow_return(response)
        return await self._record_or_get(response, id, partition_key)

    async def enqueue(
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

            >>> await client.enqueue("receipt-1042", type="email", payload="ann@example.com")
            b'OK'
            >>> [job.id for job in await client.claim_flows("email", worker="mailer-1")]
            ['receipt-1042']
        """
        return await self.create(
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

    async def start_and_claim(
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
            >>> run = await client.start_and_claim(
            ...     "chat-1", type="agent", initial_state="plan", worker="agent-7"
            ... )
            >>> run.state, run.run_state
            ('running', 'plan')
            >>> await client.complete(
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
        response = await self.executor.execute_command(*args)
        return await self._record_or_get(response, id, partition_key)

    async def run_steps_many(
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

            >>> await client.run_steps_many(
            ...     ["import-2026-12-24"], type="etl", worker="import", states=["extract", "load"]
            ... )
            b'OK'
            >>> (await client.get("import-2026-12-24")).state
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
        return cast(bytes, _flow_return(await self.executor.execute_command(*args)))

    async def enqueue_many(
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
            >>> await client.enqueue_many(
            ...     [CreateItem("mail-1", "hi Ann"), CreateItem("mail-2", "hi Bob")], type="email"
            ... )
            [b'OK', b'OK']
        """
        if not items:
            return []

        if partition_key is not None:
            return await self.create_many(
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

        async def create_group(group: CreateManyGroup) -> Any:
            return await self.create_many(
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

        raw_executor = getattr(self.executor, "_executor", self.executor)
        responses = await run_async_fanout(
            plan.groups,
            create_group,
            concurrent=getattr(raw_executor, "supports_concurrent_fanout", False) is True,
        )

        return plan.merge(responses, _expand_many_response)

    async def create_many(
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
            >>> await client.create("mail-2", type="email", partition_key="tenant-a")
            b'OK'
            >>> await client.create_many(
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
        return self._records_or_response(await self._execute_producer_write(*args))

    async def value_put(
        self,
        value: Any,
        *,
        partition_key: str | bytes | None = None,
        owner_flow_id: str | None = None,
        name: str | None = None,
        override: bool | None = None,
        ttl_ms: int | None = None,
        now_ms: int | None = None,
    ) -> Any:
        """Store a value for Flows and return its reference.

        Without an owner it is a *shared value*: store a large input once and point a
        thousand Flows at it with ``value_refs``. With ``owner_flow_id`` and ``name`` it
        is a named value of that one Flow, such as a step's draft.

        Args:
            value: The value, run through the client's codec.
            partition_key: The partition of the Flows that will use it. A shared value
                needs one: only Flows created in the same partition can use its reference,
                and the server refuses it for all others (``CROSSSLOT``).
            owner_flow_id: The Flow it belongs to. Goes with ``name``.
            name: Its name in that Flow, up to 256 bytes.
            override: ``True`` replaces a value that is there under that name.
            ttl_ms: Remove a shared value after this many milliseconds. It is kept when
                left out. Not for a named value, which goes when its Flow goes.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            A dict with ``bytes`` keys. ``b"ref"`` is the reference for ``value_refs`` and
            ``value_mget``. A named value also has ``b"version"`` and ``b"created"``.

        Raises:
            FlowAlreadyExistsError: The name has another value and ``override`` is not
                set.

        Example:
            One price list for every shop of a tenant:

            >>> prices = await client.value_put("books 10, pens 2", partition_key="acme")
            >>> await client.create(
            ...     "reprice-1",
            ...     type="reprice",
            ...     partition_key="acme",
            ...     value_refs={"prices": prices[b"ref"]},
            ... )
            b'OK'
            >>> flow = await client.get("reprice-1", partition_key="acme", values=["prices"])
            >>> flow.values
            {'prices': b'books 10, pens 2'}
        """
        args: builtins.list[Any] = [
            "FLOW.VALUE.PUT",
            self.codec.encode(value),
        ]
        _append(args, "NOW", now_ms)
        _append(args, "PARTITION", partition_key)
        _append(args, "OWNER_FLOW_ID", owner_flow_id)
        _append(args, "NAME", name)
        _append_bool(args, "OVERRIDE", override)
        _append(args, "TTL", ttl_ms)
        return await self.executor.execute_command(*args)

    async def value_mget(
        self, refs: builtins.list[str], *, max_bytes: int | None = None
    ) -> builtins.list[Any]:
        """Read stored values by their references.

        This is how to read a finished Flow's result, and any value too large to come
        with the Flow itself.

        Args:
            refs: References from ``value_put``, or a Flow's ``payload_ref``,
                ``result_ref``, ``error_ref`` and ``value_refs``.
            max_bytes: Leave out a value larger than this many bytes and say its size
                instead. The server uses 65,536.

        Returns:
            A list in the order of ``refs``: the value run through the client's codec,
            ``None`` for one that is not there, or a dict with ``value_size`` and
            ``value_omitted`` for one that is too large. Ask again with a ``max_bytes``
            of that size.

        Example:
            >>> stored = await client.value_put("a long report")
            >>> await client.value_mget([stored[b"ref"]])
            [b'a long report']
            >>> [skipped] = await client.value_mget([stored[b"ref"]], max_bytes=4)
            >>> skipped["value_size"]
            13
        """
        if not refs:
            return []
        args: builtins.list[Any] = ["FLOW.VALUE.MGET", *refs]
        _append(args, "MAX_BYTES", max_bytes)
        response = await self.executor.execute_command(*args)
        items = require_batch_items(response, len(refs), operation="FLOW.VALUE.MGET")
        return [
            _normalize_ref_meta(value)
            if isinstance(value, dict)
            else value
            if value is None
            else self.codec.decode(value)
            for value in items
        ]

    async def signal(
        self,
        id: str,
        *,
        signal: str,
        partition_key: str | bytes | None = None,
        idempotency_key: str | None = None,
        if_state: str | builtins.list[str] | tuple[str, ...] | None = None,
        transition_to: str | None = None,
        run_at_ms: int | None = None,
        now_ms: int | None = None,
        priority: int | None = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        drop_values: builtins.list[str] | None = None,
        override_values: builtins.list[str] | None = None,
    ) -> Any:
        """Tell a Flow that something happened outside, and move it on if you like.

        The customer paid, a person approved, a webhook came. The signal goes into the
        Flow's history, can leave named values, and can move a waiting Flow to its next
        state. It needs no lease.

        Args:
            id: The Flow's id.
            signal: What happened, in a name of your own.
            partition_key: The partition it was created with. Leave it out for a Flow
                created without one.
            idempotency_key: The event's own id, for a webhook that may come twice. On
                ferricstore2 a second signal with it changes nothing and answers like the
                first. FerricStore works on it again, so a move that was made already is
                refused with ``ERR flow state mismatch``.
            if_state: Move it only when it is in this state, or in one of several. Checked
                only together with ``transition_to``: without a move the signal is kept
                whatever the state.
            transition_to: Move it to this state. Needs ``if_state``.
            run_at_ms: With a move: not to be claimed before this time, in milliseconds
                since 1970.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            priority: With a move: the new priority, 0, 1 or 2.
            values: Named values to leave with the Flow, run through the client's codec.
            value_refs: Named values to leave, given by reference.
            drop_values: Names of values to take away.
            override_values: Names in ``values`` that may replace a value that is there.

        Returns:
            ``b"OK"``.

        Raises:
            FlowNotFoundError: There is no such Flow in that partition.
            FerricStoreError: The Flow to move is not in ``if_state``, or the key was used
                by a signal with other content.

        Example:
            An order waits in a state that no worker claims, until the payment provider
            calls back:

            >>> await client.create("order-7", type="shop", state="awaiting_payment")
            b'OK'
            >>> await client.signal(
            ...     "order-7",
            ...     signal="paid",
            ...     if_state="awaiting_payment",
            ...     transition_to="paid",
            ...     idempotency_key="evt_81",
            ...     values={"receipt": "R-556"},
            ... )
            b'OK'
            >>> [job] = await client.claim_flows("shop", state="paid", worker="packer-1")
            >>> job.id
            'order-7'
        """
        args: builtins.list[Any] = ["FLOW.SIGNAL", id, "SIGNAL", signal]
        _append(args, "PARTITION", partition_key)
        _append(args, "IDEMPOTENCY", idempotency_key)
        if isinstance(if_state, (list, tuple)):
            for state in if_state:
                _append(args, "IF_STATE", state)
        else:
            _append(args, "IF_STATE", if_state)
        _append(args, "TRANSITION_TO", transition_to)
        _append(args, "RUN_AT", run_at_ms)
        _append(args, "NOW", now_ms)
        _append_priority(args, priority)
        _append_named_values(
            args,
            self.codec,
            values=values,
            value_refs=value_refs,
            drop_values=drop_values,
            override_values=override_values,
        )
        return await self.executor.execute_command(*args)

    async def flow_signal(self, id: str, **kwargs: Any) -> Any:
        """Do what ``signal`` does, under its older name. New code should call ``signal``.

        Args:
            id: The Flow's id.
            **kwargs: The options of ``signal``.

        Returns:
            ``b"OK"``.

        Example:
            >>> await client.create("ticket-1", type="ticket")
            b'OK'
            >>> await client.flow_signal("ticket-1", signal="customer_wrote")
            b'OK'
        """
        return await self.signal(id, **kwargs)
