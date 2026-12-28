"""What a workflow handler gets: the Flow, its values, and calls about it.

In the examples here ``ctx`` is what the handler got: order ``order-1``, claimed from
its state ``"charge"``.
"""

from __future__ import annotations

import asyncio
import builtins
import inspect
from collections.abc import Callable, Mapping, Sequence
from typing import Any, cast

from ferricstore.async_client_core import AsyncFlowClient
from ferricstore.async_queue_runtime import (
    _CURRENT_PARTITION,
    AsyncFlowJob,
)
from ferricstore.async_workflow_budget import AsyncWorkflowBudget as AsyncWorkflowBudget
from ferricstore.child_results import ChildGroupResults, require_child_group
from ferricstore.flow_query_builder import _lineage_query_options
from ferricstore.lifecycle_core import (
    await_cancellation_safe,
    raise_primary_with_cleanup,
)
from ferricstore.policy_types import PolicySnapshot
from ferricstore.types import (
    BudgetPolicy,
    BudgetResult,
    ChildSpec,
    ClaimedFlow,
    CreateItem,
    EffectResult,
    FlowRecord,
)
from ferricstore.workflow_applied import AppliedWorkflowStep
from ferricstore.workflow_durable_context import AsyncDurableWorkflowContextMixin
from ferricstore.workflow_effect_core import (
    resolve_effect_replay,
    resolve_external_id,
    resolve_operation_digest,
)
from ferricstore.workflow_types import AsyncWorkflowHost
from ferricstore.workflow_values import references


class AsyncWorkflowFlowCommands:
    """The client's Flow calls, with this Flow's id, type, partition and lease filled in.

    You find it as ``ctx.flow``. Anything not listed here, such as ``schedule_create``, is
    passed on to the client as it is.

    Moving or finishing the Flow is easier from the handler's return value. Do it here
    only when you must see the server's answer, and then return nothing.

    Example:
        Look at the Flow and tell another one:

        >>> (await ctx.flow.get()).state
        'running'
        >>> await ctx.flow.create("mail-1", type="mail", payload="order-1 is paid")
        b'OK'
    """

    __slots__ = ("_ctx",)

    def __init__(self, ctx: AsyncWorkflowContext) -> None:
        """Bind the client's calls to a handler's context. ``ctx.flow`` is one already.

        Args:
            ctx: The context.
        """
        self._ctx = ctx

    @property
    def client(self) -> AsyncFlowClient:
        """The client the workflow sends with, without anything filled in."""
        return self._ctx.client

    def __getattr__(self, name: str) -> Any:
        """Pass every other name on to the client, with nothing filled in."""
        return getattr(self.client, name)

    def _partition(self, partition_key: str | bytes | object | None) -> str | bytes | None:
        if partition_key is _CURRENT_PARTITION:
            return self._ctx.partition_key
        return cast(str | bytes | None, partition_key)

    def _claimed_state(self) -> str:
        return self._ctx.run_state or self._ctx.state_name

    def _type(self, type: str | None) -> str:
        return self._ctx.workflow.type if type is None else type

    def _state(self, type: str | None, state: str | None) -> str:
        if state is not None:
            return state
        if type is None or type == self._ctx.workflow.type:
            return self._ctx.workflow.initial_state
        return "queued"

    async def get(
        self,
        id: str | None = None,
        *,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        **kwargs: Any,
    ) -> Any:
        """Read this Flow as the server has it now, or another one.

        Args:
            id: Another Flow's id. This Flow when left out.
            partition_key: The other Flow's partition. This Flow's when left out; ``None`` for
                a Flow created without one.
            **kwargs: Anything else ``AsyncFlowClient.get`` takes, such as ``payload=True``.

        Returns:
            The :class:`FlowRecord`, or ``None`` when there is no such Flow.

        Example:
            >>> (await ctx.flow.get()).id
            'order-1'
            >>> print(await ctx.flow.get("order-99"))
            None
        """
        return await self.client.get(
            self._ctx.id if id is None else id,
            partition_key=self._partition(partition_key),
            **kwargs,
        )

    async def child_results(
        self, group_id: str = "default", *, max_bytes: int | None = None
    ) -> ChildGroupResults:
        """Read what this Flow's children returned.

        Args:
            group_id: The group's name, as given to ``wait_for_children``.
            max_bytes: Leave out results larger than this many bytes.

        Returns:
            A :class:`ChildGroupResults`: its ``children`` have the ``id``, ``state`` and
            ``result`` of each.

        Raises:
            FerricStoreError: This Flow has no such group.

        Example:
            The handler of the state you gave as ``success``::

                async def packed(ctx):
                    group = await ctx.flow.child_results("parcels")
                    return [child.result for child in group.children]
        """

        group = await self.client.child_results(
            self._ctx.id,
            partition_key=self._ctx.partition_key,
            group_id=group_id,
            max_bytes=max_bytes,
        )
        return require_child_group(self._ctx.id, group_id, group)

    async def history(
        self,
        id: str | None = None,
        *,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        **kwargs: Any,
    ) -> Any:
        """Read what happened to this Flow so far, oldest first, or to another one.

        Args:
            id: Another Flow's id. This Flow when left out.
            partition_key: The other Flow's partition. This Flow's when left out; ``None`` for
                a Flow created without one.
            **kwargs: Anything else ``AsyncFlowClient.history`` takes, such as ``count`` or
                ``rev``.

        Returns:
            One entry for each event: its id and its fields.

        Example:
            >>> events = await ctx.flow.history()
            >>> [fields[b"event"] for event_id, fields in events]
            [b'created', b'claimed']
        """
        return await self.client.history(
            self._ctx.id if id is None else id,
            partition_key=self._partition(partition_key),
            **kwargs,
        )

    async def create(
        self,
        id: str,
        *,
        type: str | None = None,
        state: str | None = None,
        payload: Any = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        return_record: bool = False,
        max_active_ms: int | float | str | None = None,
        **kwargs: Any,
    ) -> Any:
        """Create another Flow, in this Flow's partition.

        It is not a child: this Flow does not wait for it. For that use
        ``ctx.wait_for_children``.

        Args:
            id: The new Flow's id. Make it from ``ctx.id``, so that a second attempt of this
                handler does not create another one.
            type: The type of Flow. This workflow's when left out.
            state: The state it starts in. This workflow's first state, or ``"queued"`` for
                another type, when left out.
            payload: Its input, run through the client's codec.
            partition_key: Its partition. This Flow's when left out; ``None`` for no partition.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.
            max_active_ms: Give up on it this many milliseconds from now, or ``"infinity"``.
            **kwargs: Anything else ``AsyncFlowClient.create`` takes, such as
                ``idempotent=True``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowAlreadyExistsError: There is a Flow with this id. With ``idempotent=True`` one
                with the same content is accepted.

        Example:
            >>> await ctx.flow.create(
            ...     f"mail:{ctx.id}", type="mail", payload="paid", idempotent=True
            ... )
            b'OK'
        """
        if max_active_ms is not None:
            kwargs["max_active_ms"] = max_active_ms
        return await self.client.create(
            id,
            type=self._type(type),
            state=self._state(type, state),
            payload=payload,
            partition_key=self._partition(partition_key),
            return_record=return_record,
            **kwargs,
        )

    async def enqueue(
        self,
        id: str,
        *,
        type: str | None = None,
        state: str | None = None,
        payload: Any = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        return_record: bool = False,
        max_active_ms: int | float | str | None = None,
        **kwargs: Any,
    ) -> Any:
        """Create another Flow, in this Flow's partition. The same as ``create``.

        Args:
            id: The new Flow's id. Make it from ``ctx.id``, so that a second attempt of this
                handler does not create another one.
            type: The type of Flow. This workflow's when left out.
            state: The state it starts in. This workflow's first state, or ``"queued"`` for
                another type, when left out.
            payload: Its input, run through the client's codec.
            partition_key: Its partition. This Flow's when left out; ``None`` for no partition.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.
            max_active_ms: Give up on it this many milliseconds from now, or ``"infinity"``.
            **kwargs: Anything else ``AsyncFlowClient.enqueue`` takes.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowAlreadyExistsError: There is a Flow with this id.

        Example:
            >>> await ctx.flow.enqueue(f"mail:{ctx.id}", type="mail", payload="paid")
            b'OK'
        """
        if max_active_ms is not None:
            kwargs["max_active_ms"] = max_active_ms
        return await self.client.enqueue(
            id,
            type=self._type(type),
            state=self._state(type, state),
            payload=payload,
            partition_key=self._partition(partition_key),
            return_record=return_record,
            **kwargs,
        )

    async def start_and_claim(
        self,
        id: str,
        *,
        type: str | None = None,
        initial_state: str | None = None,
        worker: str,
        payload: Any = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        max_active_ms: int | float | str | None = None,
        **kwargs: Any,
    ) -> FlowRecord:
        """Create another Flow in this Flow's partition and hold it at once.

        Args:
            id: The new Flow's id.
            type: The type of Flow. This workflow's when left out.
            initial_state: The state it starts in. This workflow's first state, or
                ``"queued"`` for another type, when left out.
            worker: Your name. It shows as the new Flow's ``lease_owner``.
            payload: Its input, run through the client's codec.
            partition_key: Its partition. This Flow's when left out; ``None`` for no partition.
            max_active_ms: Give up on it this many milliseconds from now, or ``"infinity"``.
            **kwargs: Anything else ``AsyncFlowClient.start_and_claim`` takes.

        Returns:
            The new Flow with your lease, a :class:`FlowRecord`.

        Raises:
            FlowAlreadyExistsError: There is a Flow with this id.

        Example:
            >>> refund = await ctx.flow.start_and_claim("refund-1", type="refund", worker="w1")
            >>> refund.state, refund.partition_key
            ('running', 'shop')
        """
        if max_active_ms is not None:
            kwargs["max_active_ms"] = max_active_ms
        return await self.client.start_and_claim(
            id,
            type=self._type(type),
            initial_state=self._state(type, None) if initial_state is None else initial_state,
            worker=worker,
            payload=payload,
            partition_key=self._partition(partition_key),
            **kwargs,
        )

    async def create_many(
        self,
        items: builtins.list[CreateItem],
        *,
        type: str | None = None,
        state: str | None = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        max_active_ms: int | float | str | None = None,
        **kwargs: Any,
    ) -> builtins.list[FlowRecord] | Any:
        """Create many Flows in this Flow's partition with one request.

        Args:
            items: One :class:`CreateItem` for each.
            type: The type of Flow. This workflow's when left out.
            state: The state they start in. This workflow's first state, or ``"queued"`` for
                another type, when left out.
            partition_key: Their partition. This Flow's when left out; ``None`` for no
                partition.
            max_active_ms: Give up on them this many milliseconds from now, or
                ``"infinity"``.
            **kwargs: Anything else ``AsyncFlowClient.create_many`` takes.

        Returns:
            ``b"OK"`` when all were accepted. With ``independent=True`` one answer for each.

        Raises:
            FlowAlreadyExistsError: One of the ids is taken.

        Example:
            >>> from ferricstore import CreateItem
            >>> mails = [CreateItem(f"mail:{ctx.id}:{who}", who) for who in ("buyer", "shop")]
            >>> await ctx.flow.create_many(mails, type="mail")
            b'OK'
        """
        if max_active_ms is not None:
            kwargs["max_active_ms"] = max_active_ms
        return await self.client.create_many(
            self._partition(partition_key),
            items,
            type=self._type(type),
            state=self._state(type, state),
            **kwargs,
        )

    async def enqueue_many(
        self,
        items: builtins.list[CreateItem],
        *,
        type: str | None = None,
        state: str | None = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        max_active_ms: int | float | str | None = None,
        **kwargs: Any,
    ) -> builtins.list[Any] | Any:
        """Create many Flows in this Flow's partition with one request, each on its own.

        Args:
            items: One :class:`CreateItem` for each.
            type: The type of Flow. This workflow's when left out.
            state: The state they start in. This workflow's first state, or ``"queued"`` for
                another type, when left out.
            partition_key: Their partition. This Flow's when left out; ``None`` for no
                partition.
            max_active_ms: Give up on them this many milliseconds from now, or
                ``"infinity"``.
            **kwargs: Anything else ``AsyncFlowClient.enqueue_many`` takes.

        Returns:
            One answer for each, in the same order: ``b"OK"``, or ``[b"error", reason]`` for one
            that was refused.

        Example:
            >>> from ferricstore import CreateItem
            >>> mails = [CreateItem(f"mail:{ctx.id}:{who}", who) for who in ("buyer", "shop")]
            >>> await ctx.flow.enqueue_many(mails, type="mail")
            [b'OK', b'OK']
        """
        if max_active_ms is not None:
            kwargs["max_active_ms"] = max_active_ms
        return await self.client.enqueue_many(
            items,
            type=self._type(type),
            state=self._state(type, state),
            partition_key=self._partition(partition_key),
            **kwargs,
        )

    async def run_steps_many(
        self,
        items: builtins.list[str | dict[str, Any] | CreateItem],
        *,
        type: str | None = None,
        states: Sequence[str] | None = None,
        steps: int | None = None,
        worker: str,
        payload: Any = None,
        result: Any = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        **kwargs: Any,
    ) -> bytes:
        """Create Flows and take them through a row of steps to the end, in one request.

        Args:
            items: An id, a dict with an ``"id"``, or a :class:`CreateItem` for each Flow.
            type: The type of Flow. This workflow's when left out.
            states: The states they pass through. Give this or ``steps``.
            steps: How many steps, up to 1,000, named ``step_1``, ``step_2`` and so on.
            worker: Your name. It shows in the history.
            payload: The payload for all of them.
            result: The result for all of them.
            partition_key: Their partition. This Flow's when left out; ``None`` for no
                partition.
            **kwargs: Anything else ``AsyncFlowClient.run_steps_many`` takes.

        Returns:
            ``b"OK"``.

        Raises:
            FlowAlreadyExistsError: One of the ids is taken.

        Example:
            >>> await ctx.flow.run_steps_many(
            ...     ["audit-1"], type="audit", states=["seen"], worker="w1"
            ... )
            b'OK'
        """
        return await self.client.run_steps_many(
            items,
            type=self._type(type),
            states=states,
            steps=steps,
            worker=worker,
            payload=payload,
            result=result,
            partition_key=self._partition(partition_key),
            **kwargs,
        )

    async def claim_due(
        self, type: str | None = None, **kwargs: Any
    ) -> builtins.list[FlowRecord] | builtins.list[ClaimedFlow]:
        """Take more Flows, from any partition: the partition is not filled in here.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``AsyncFlowClient.claim_due`` takes: ``worker``, ``limit``,
                ``partition_key`` and others.

        Returns:
            The Flows. ``[]`` when nothing is due.

        Example:
            >>> await ctx.flow.claim_due("mail", worker="w1")
            []
        """
        return await self.client.claim_due(self._type(type), **kwargs)

    async def claim_flows(
        self, type: str | None = None, **kwargs: Any
    ) -> builtins.list[ClaimedFlow]:
        """Take more Flows in the short form, from any partition: it is not filled in here.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``AsyncFlowClient.claim_flows`` takes: ``worker``, ``limit``,
                ``partition_key`` and others.

        Returns:
            One :class:`ClaimedFlow` for each. ``[]`` when nothing is due.

        Example:
            >>> await ctx.flow.claim_flows("mail", worker="w1")
            []
        """
        return await self.client.claim_flows(self._type(type), **kwargs)

    async def claim_jobs(
        self, type: str | None = None, **kwargs: Any
    ) -> builtins.list[ClaimedFlow]:
        """The older name of ``claim_flows``.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``claim_flows`` takes.

        Returns:
            One :class:`ClaimedFlow` for each. ``[]`` when nothing is due.

        Example:
            >>> await ctx.flow.claim_jobs("mail", worker="w1")
            []
        """
        return await self.claim_flows(type, **kwargs)

    async def signal(
        self,
        id: str | None = None,
        **kwargs: Any,
    ) -> Any:
        """Tell another Flow in this partition that something happened.

        Args:
            id: The other Flow. This one when left out, which is only useful to note a fact on
                it.
            **kwargs: What ``AsyncFlowClient.signal`` takes: ``signal``, ``if_state``,
                ``transition_to`` and others.

        Returns:
            What ``AsyncFlowClient.signal`` returns.

        Raises:
            FlowNotFoundError: There is no such Flow in this partition.

        Example:
            >>> await ctx.flow.create("parcel-1", type="parcel", state="unpaid")
            b'OK'
            >>> answer = await ctx.flow.signal(
            ...     "parcel-1", signal="paid", if_state="unpaid", transition_to="pack"
            ... )
            >>> (await ctx.flow.get("parcel-1")).state
            'pack'
        """
        kwargs.setdefault("partition_key", self._ctx.partition_key)
        return await self.client.signal(self._ctx.id if id is None else id, **kwargs)

    async def flow_signal(self, id: str | None = None, **kwargs: Any) -> Any:
        """The same as ``signal``.

        Args:
            id: The other Flow. This one when left out.
            **kwargs: What ``signal`` takes.

        Returns:
            What ``signal`` returns.

        Example:
            >>> answer = await ctx.flow.flow_signal(signal="receipt_seen")
        """
        return await self.signal(id, **kwargs)

    async def reclaim(self, type: str | None = None, **kwargs: Any) -> builtins.list[FlowRecord]:
        """Take over Flows whose lease ran out, from any partition: it is not filled in here.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``AsyncFlowClient.reclaim`` takes: ``worker``, ``limit``,
                ``partition_key`` and others.

        Returns:
            The Flows, now yours. ``[]`` when there are none.

        Example:
            >>> await ctx.flow.reclaim("mail", worker="w1")
            []
        """
        return cast(
            builtins.list[FlowRecord],
            await self.client.reclaim(self._type(type), **kwargs),
        )

    async def extend_lease(
        self,
        id: str | None = None,
        lease_token: bytes | None = None,
        *,
        fencing_token: int | None = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        **kwargs: Any,
    ) -> FlowRecord:
        """Hold this Flow for longer than the worker does by itself.

        The worker renews the lease until your handler is done, so few handlers need this:
        call it when the worker runs with ``lease_renewal=False``, before the lease runs out.
        Afterwards another worker may have the Flow.

        Args:
            id: Another Flow's id. This Flow when left out.
            lease_token: Another token. The one of this claim when left out.
            fencing_token: Another fencing token. The one of this claim when left out.
            partition_key: The other Flow's partition. This Flow's when left out; ``None`` for
                a Flow created without one.
            **kwargs: Anything else ``AsyncFlowClient.extend_lease`` takes. ``lease_ms`` is how
                long you hold it from now, in milliseconds: as long as the worker holds
                it when left out.

        Returns:
            The Flow, a :class:`FlowRecord`. The tokens stay the same.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            A long video, one part at a time:

            >>> for part in range(3):
            ...     held = await ctx.flow.extend_lease(lease_ms=60_000)
            >>> held.state
            'running'
        """
        used_lease_ms = kwargs.setdefault("lease_ms", self._ctx._lease_ms()) if id is None else None
        record = await self.client.extend_lease(
            self._ctx.id if id is None else id,
            self._ctx.lease_token if lease_token is None else lease_token,
            fencing_token=self._ctx.fencing_token if fencing_token is None else fencing_token,
            partition_key=self._partition(partition_key),
            **kwargs,
        )
        if id is None and type(used_lease_ms) is int:
            self._ctx._update_active_lease_ms(used_lease_ms)
        return record

    async def transition(
        self,
        to_state: str,
        *,
        id: str | None = None,
        from_state: str | None = None,
        lease_token: bytes | None = None,
        fencing_token: int | None = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        return_record: bool = False,
        **kwargs: Any,
    ) -> Any:
        """Move this Flow to another state now, instead of when the handler returns.

        Return the outcome from the handler instead when you can: the worker then stores it.
        After this call the handler no longer holds the Flow, so let it return
        nothing; the worker's own answer for it is refused.

        Args:
            to_state: The state to move to.
            id: Another Flow's id. This Flow when left out.
            from_state: The state it must be in. ``"running"`` when left out.
            lease_token: Another token. The one of this claim when left out.
            fencing_token: Another fencing token. The one of this claim when left out.
            partition_key: The other Flow's partition. This Flow's when left out; ``None`` for
                a Flow created without one.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.
            **kwargs: Anything else ``AsyncFlowClient.transition`` takes.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FlowWrongStateError: The Flow is not in ``from_state``.

        Example:
            >>> await ctx.flow.transition("ship")
            b'OK'
            >>> (await ctx.flow.get()).state
            'ship'
        """
        return await self.client.transition(
            self._ctx.id if id is None else id,
            from_state=self._ctx.state if from_state is None else from_state,
            to_state=to_state,
            lease_token=self._ctx.lease_token if lease_token is None else lease_token,
            fencing_token=self._ctx.fencing_token if fencing_token is None else fencing_token,
            partition_key=self._partition(partition_key),
            return_record=return_record,
            **kwargs,
        )

    async def step_continue(
        self,
        to_state: str,
        *,
        id: str | None = None,
        from_state: str | None = None,
        lease_token: bytes | None = None,
        fencing_token: int | None = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        **kwargs: Any,
    ) -> FlowRecord | ClaimedFlow:
        """Move this Flow to another state and keep holding it, with a new lease.

        In a handler ``ctx.advance`` is easier: it uses the new lease from then on. After this
        call ``ctx`` still has the old one.

        Args:
            to_state: The state to move to.
            id: Another Flow's id. This Flow when left out.
            from_state: The state it was claimed from. This Flow's when left out.
            lease_token: Another token. The one of this claim when left out.
            fencing_token: Another fencing token. The one of this claim when left out.
            partition_key: The other Flow's partition. This Flow's when left out; ``None`` for
                a Flow created without one.
            **kwargs: Anything else ``AsyncFlowClient.step_continue`` takes. The new lease is as
                long as the worker's, unless you give a ``lease_ms``.

        Returns:
            The Flow with its new lease.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FlowWrongStateError: ``from_state`` is not the state it was claimed from.

        Example:
            >>> job = await ctx.flow.step_continue("ship")
            >>> job.fencing_token > ctx.fencing_token
            True
        """
        if id is None:
            kwargs.setdefault("lease_ms", self._ctx._lease_ms(to_state))
        return await self.client.step_continue(
            self._ctx.id if id is None else id,
            lease_token=self._ctx.lease_token if lease_token is None else lease_token,
            from_state=self._claimed_state() if from_state is None else from_state,
            to_state=to_state,
            fencing_token=self._ctx.fencing_token if fencing_token is None else fencing_token,
            partition_key=self._partition(partition_key),
            **kwargs,
        )

    async def complete(
        self,
        id: str | None = None,
        *,
        lease_token: bytes | None = None,
        fencing_token: int | None = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        return_record: bool = False,
        **kwargs: Any,
    ) -> Any:
        """Finish this Flow now, instead of when the handler returns.

        Return the outcome from the handler instead when you can: the worker then stores it.
        After this call the handler no longer holds the Flow, so let it return
        nothing; the worker's own answer for it is refused.

        Args:
            id: Another Flow's id. This Flow when left out.
            lease_token: Another token. The one of this claim when left out.
            fencing_token: Another fencing token. The one of this claim when left out.
            partition_key: The other Flow's partition. This Flow's when left out; ``None`` for
                a Flow created without one.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.
            **kwargs: Anything else ``AsyncFlowClient.complete`` takes, such as ``result``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> await ctx.flow.complete(result="paid")
            b'OK'
        """
        return await self.client.complete(
            self._ctx.id if id is None else id,
            lease_token=self._ctx.lease_token if lease_token is None else lease_token,
            fencing_token=self._ctx.fencing_token if fencing_token is None else fencing_token,
            partition_key=self._partition(partition_key),
            return_record=return_record,
            **kwargs,
        )

    async def retry(
        self,
        id: str | None = None,
        *,
        lease_token: bytes | None = None,
        fencing_token: int | None = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        return_record: bool = False,
        **kwargs: Any,
    ) -> Any:
        """Give this Flow back for another attempt now, instead of when the handler returns.

        Return the outcome from the handler instead when you can: the worker then stores it.
        After this call the handler no longer holds the Flow, so let it return
        nothing; the worker's own answer for it is refused.

        Args:
            id: Another Flow's id. This Flow when left out.
            lease_token: Another token. The one of this claim when left out.
            fencing_token: Another fencing token. The one of this claim when left out.
            partition_key: The other Flow's partition. This Flow's when left out; ``None`` for
                a Flow created without one.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.
            **kwargs: Anything else ``AsyncFlowClient.retry`` takes, such as ``error`` or
                ``run_at_ms``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> await ctx.flow.retry(error="the bank did not answer")
            b'OK'
        """
        return await self.client.retry(
            self._ctx.id if id is None else id,
            lease_token=self._ctx.lease_token if lease_token is None else lease_token,
            fencing_token=self._ctx.fencing_token if fencing_token is None else fencing_token,
            partition_key=self._partition(partition_key),
            return_record=return_record,
            **kwargs,
        )

    async def fail(
        self,
        id: str | None = None,
        *,
        lease_token: bytes | None = None,
        fencing_token: int | None = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        return_record: bool = False,
        **kwargs: Any,
    ) -> Any:
        """End this Flow as ``failed`` now, instead of when the handler returns.

        Return the outcome from the handler instead when you can: the worker then stores it.
        After this call the handler no longer holds the Flow, so let it return
        nothing; the worker's own answer for it is refused.

        Args:
            id: Another Flow's id. This Flow when left out.
            lease_token: Another token. The one of this claim when left out.
            fencing_token: Another fencing token. The one of this claim when left out.
            partition_key: The other Flow's partition. This Flow's when left out; ``None`` for
                a Flow created without one.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.
            **kwargs: Anything else ``AsyncFlowClient.fail`` takes, such as ``error``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> await ctx.flow.fail(error="the card was stolen")
            b'OK'
        """
        return await self.client.fail(
            self._ctx.id if id is None else id,
            lease_token=self._ctx.lease_token if lease_token is None else lease_token,
            fencing_token=self._ctx.fencing_token if fencing_token is None else fencing_token,
            partition_key=self._partition(partition_key),
            return_record=return_record,
            **kwargs,
        )

    async def cancel(
        self,
        id: str | None = None,
        *,
        fencing_token: int | None = None,
        lease_token: bytes | None = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        return_record: bool = False,
        **kwargs: Any,
    ) -> Any:
        """End this Flow because it is not needed any more, or another one.

        Return the outcome from the handler instead when you can: the worker then stores it.
        After this call the handler no longer holds the Flow, so let it return
        nothing; the worker's own answer for it is refused.

        Args:
            id: Another Flow's id. This Flow when left out. For another one give its
                ``fencing_token`` too.
            fencing_token: The other Flow's fencing token: 0 when it was never claimed.
            lease_token: Another token. The one of this claim when left out.
            partition_key: The other Flow's partition. This Flow's when left out; ``None`` for
                a Flow created without one.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.
            **kwargs: Anything else ``AsyncFlowClient.cancel`` takes, such as ``reason``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> await ctx.flow.cancel()
            b'OK'
            >>> (await ctx.flow.get()).state
            'cancelled'
        """
        return await self.client.cancel(
            self._ctx.id if id is None else id,
            fencing_token=self._ctx.fencing_token if fencing_token is None else fencing_token,
            lease_token=self._ctx.lease_token if lease_token is None else lease_token,
            partition_key=self._partition(partition_key),
            return_record=return_record,
            **kwargs,
        )

    async def rewind(
        self,
        id: str | None = None,
        *,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        return_record: bool = False,
        **kwargs: Any,
    ) -> Any:
        """Set an ended Flow back to an earlier moment, so that it runs again from there.

        Args:
            id: Another Flow's id. This Flow when left out.
            partition_key: The other Flow's partition. This Flow's when left out; ``None`` for
                a Flow created without one.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.
            **kwargs: Anything else ``AsyncFlowClient.rewind`` takes: ``to_event``, the
                id of the event to go back to, and others.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowNotFoundError: There is no such Flow.

        Example:
            >>> await ctx.flow.fail(error="a bug")
            b'OK'
            >>> [(created, _), *_] = await ctx.flow.history()
            >>> await ctx.flow.rewind(to_event=created)
            b'OK'
            >>> (await ctx.flow.get()).state
            'charge'
        """
        return await self.client.rewind(
            self._ctx.id if id is None else id,
            partition_key=self._partition(partition_key),
            return_record=return_record,
            **kwargs,
        )

    async def list(self, type: str | None = None, **kwargs: Any) -> builtins.list[FlowRecord]:
        """List Flows of this workflow's type that are in one state.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``AsyncFlowClient.list`` takes. ``partition_key`` is required and
                not filled in; ``state`` is ``"queued"`` when left out.

        Returns:
            The Flows. ``[]`` when there are none.

        Example:
            >>> await ctx.flow.list(state="ship", partition_key=ctx.partition_key)
            []
        """
        return await self.client.list(self._type(type), **kwargs)

    async def terminals(self, type: str | None = None, **kwargs: Any) -> builtins.list[FlowRecord]:
        """List Flows of this workflow's type that have ended.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``AsyncFlowClient.terminals`` takes. ``partition_key`` is required
                and not filled in.

        Returns:
            The Flows. ``[]`` when there are none.

        Example:
            >>> await ctx.flow.terminals(partition_key=ctx.partition_key)
            []
        """
        return await self.client.terminals(self._type(type), **kwargs)

    async def failures(self, type: str | None = None, **kwargs: Any) -> builtins.list[FlowRecord]:
        """List Flows of this workflow's type that ended as ``failed``.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``AsyncFlowClient.failures`` takes. ``partition_key`` is required
                and not filled in.

        Returns:
            The Flows. ``[]`` when there are none.

        Example:
            >>> await ctx.flow.failures(partition_key=ctx.partition_key)
            []
        """
        return await self.client.failures(self._type(type), **kwargs)

    async def by_parent(
        self,
        parent_flow_id: str | None = None,
        *,
        partition_key: str | bytes | None = None,
        state: str | None = None,
        count: int | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        rev: bool | None = None,
        attributes: Mapping[str, Any] | None = None,
        terminal_only: bool | None = None,
        include_cold: bool | None = None,
        consistent_projection: bool | None = None,
    ) -> builtins.list[FlowRecord]:
        """List this Flow's children, or another Flow's.

        Args:
            parent_flow_id: Another parent. This Flow when left out.
            partition_key: The partition to look in. Required, and not filled in:
                ``ValueError`` without it.
            state: Only Flows in this state. Every state when left out, or with ``"any"``.
            count: At most this many, 1 to 100. 100 when left out.
            from_ms: Only Flows changed at or after this time, in milliseconds since 1970.
            to_ms: Only Flows changed at or before this time.
            rev: ``True`` puts the newest change first. Oldest first when left out.
            attributes: Only Flows with these attributes, as a dict. The type's policy must
                index each name.
            terminal_only: ``True`` finds only Flows that have ended.
            include_cold: Not supported here: ``True`` raises ``ValueError``.
            consistent_projection: Not supported here: ``True`` raises ``ValueError``.

        Returns:
            The Flows. ``[]`` when there are none.

        Example:
            >>> await ctx.flow.by_parent(partition_key=ctx.partition_key)
            []
        """
        target = self._ctx.id if parent_flow_id is None else parent_flow_id
        return await self.client.by_parent(target, **_lineage_query_options(locals()))

    async def by_root(
        self,
        root_flow_id: str | None = None,
        *,
        partition_key: str | bytes | None = None,
        state: str | None = None,
        count: int | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        rev: bool | None = None,
        attributes: Mapping[str, Any] | None = None,
        terminal_only: bool | None = None,
        include_cold: bool | None = None,
        consistent_projection: bool | None = None,
    ) -> builtins.list[FlowRecord]:
        """List all Flows that began with the same Flow as this one.

        Args:
            root_flow_id: Another first Flow. The one this Flow came from when left out, or
                this Flow itself.
            partition_key: The partition to look in. Required, and not filled in:
                ``ValueError`` without it.
            state: Only Flows in this state. Every state when left out, or with ``"any"``.
            count: At most this many, 1 to 100. 100 when left out.
            from_ms: Only Flows changed at or after this time, in milliseconds since 1970.
            to_ms: Only Flows changed at or before this time.
            rev: ``True`` puts the newest change first. Oldest first when left out.
            attributes: Only Flows with these attributes, as a dict. The type's policy must
                index each name.
            terminal_only: ``True`` finds only Flows that have ended.
            include_cold: Not supported here: ``True`` raises ``ValueError``.
            consistent_projection: Not supported here: ``True`` raises ``ValueError``.

        Returns:
            The Flows. ``[]`` when there are none.

        Example:
            >>> [flow.id for flow in await ctx.flow.by_root(partition_key=ctx.partition_key)]
            ['order-1']
        """
        root = root_flow_id
        if root is None:
            root = getattr(self._ctx, "root_flow_id", None) or self._ctx.id
        return await self.client.by_root(root, **_lineage_query_options(locals()))

    async def by_correlation(
        self,
        correlation_id: str | None = None,
        *,
        partition_key: str | bytes | None = None,
        state: str | None = None,
        count: int | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        rev: bool | None = None,
        attributes: Mapping[str, Any] | None = None,
        terminal_only: bool | None = None,
        include_cold: bool | None = None,
        consistent_projection: bool | None = None,
    ) -> builtins.list[FlowRecord]:
        """List the Flows with the same ``correlation_id`` as this one.

        Args:
            correlation_id: Another id. This Flow's when left out.
            partition_key: The partition to look in. Required, and not filled in:
                ``ValueError`` without it.
            state: Only Flows in this state. Every state when left out, or with ``"any"``.
            count: At most this many, 1 to 100. 100 when left out.
            from_ms: Only Flows changed at or after this time, in milliseconds since 1970.
            to_ms: Only Flows changed at or before this time.
            rev: ``True`` puts the newest change first. Oldest first when left out.
            attributes: Only Flows with these attributes, as a dict. The type's policy must
                index each name.
            terminal_only: ``True`` finds only Flows that have ended.
            include_cold: Not supported here: ``True`` raises ``ValueError``.
            consistent_projection: Not supported here: ``True`` raises ``ValueError``.

        Returns:
            The Flows. ``[]`` when there are none.

        Raises:
            ValueError: This Flow has no ``correlation_id`` and you gave none.

        Example:
            >>> [flow.id for flow in await ctx.flow.by_correlation(partition_key=ctx.partition_key)]
            ['order-1']
        """
        correlation = correlation_id
        if correlation is None:
            correlation = getattr(self._ctx, "correlation_id", None)
        if correlation is None:
            raise ValueError("correlation_id is required when current flow has no correlation_id")
        return await self.client.by_correlation(correlation, **_lineage_query_options(locals()))

    async def info(self, type: str | None = None, **kwargs: Any) -> dict[Any, Any]:
        """Count the Flows of this workflow's type, by state.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``AsyncFlowClient.info`` takes. ``partition_key`` is not filled in.

        Returns:
            A dict with bytes as keys, such as ``b"running"`` and ``b"completed"``.

        Example:
            >>> (await ctx.flow.info(partition_key=ctx.partition_key))[b"running"]
            1
        """
        return await self.client.info(self._type(type), **kwargs)

    async def stuck(self, type: str | None = None, **kwargs: Any) -> builtins.list[FlowRecord]:
        """List claimed Flows of this workflow's type whose lease ran out.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``AsyncFlowClient.stuck`` takes. ``partition_key`` is required and
                not filled in.

        Returns:
            The Flows. ``[]`` when there are none.

        Example:
            >>> await ctx.flow.stuck(partition_key=ctx.partition_key)
            []
        """
        return await self.client.stuck(self._type(type), **kwargs)

    async def value_put(self, value: Any, **kwargs: Any) -> Any:
        """Store a value by itself, owned by this Flow, to point at from several places.

        It goes away with this Flow. To give the Flow itself a named value, return
        ``transition(..., values={...})`` instead.

        Args:
            value: The value, run through the client's codec.
            **kwargs: Anything else ``AsyncFlowClient.value_put`` takes, such as ``name`` or
                ``ttl_ms``.

        Returns:
            A dict that describes it. ``result[b"ref"]`` is what you point at it with.

        Example:
            >>> stored = await ctx.flow.value_put("a long contract")
            >>> await ctx.flow.value_mget([stored[b"ref"]])
            [b'a long contract']
        """
        kwargs.setdefault("partition_key", self._ctx.partition_key)
        kwargs.setdefault("owner_flow_id", self._ctx.id)
        return await self.client.value_put(value, **kwargs)

    async def put_value(self, name: str, value: Any, **kwargs: Any) -> Any:
        """The same as ``value_put``, with the name first.

        Args:
            name: The value's name.
            value: The value, run through the client's codec.
            **kwargs: Anything else ``value_put`` takes.

        Returns:
            What ``value_put`` returns.

        Example:
            >>> stored = await ctx.flow.put_value("contract", "a long contract")
            >>> await ctx.flow.value_mget([stored[b"ref"]])
            [b'a long contract']
        """
        kwargs.setdefault("name", name)
        kwargs.setdefault("partition_key", self._ctx.partition_key)
        kwargs.setdefault("owner_flow_id", self._ctx.id)
        return await self.client.value_put(value, **kwargs)

    async def value_mget(
        self, refs: builtins.list[str], *, max_bytes: int | None = None
    ) -> builtins.list[Any]:
        """Read stored values by where they are kept.

        Args:
            refs: The refs, from ``value_put`` or a Flow's ``value_refs``.
            max_bytes: Leave out values larger than this many bytes.

        Returns:
            The values, in the same order. ``None`` for one that is not there.

        Example:
            >>> stored = await ctx.flow.value_put("a long contract")
            >>> await ctx.flow.value_mget([stored[b"ref"]])
            [b'a long contract']
        """
        return await self.client.value_mget(refs, max_bytes=max_bytes)

    async def value(self, name: str, default: Any = None, *, local_cache: bool = False) -> Any:
        """Read one named value of this Flow. ``ctx.value`` does the same.

        Args:
            name: The value's name.
            default: What to return when the Flow has no such value.
            local_cache: ``True`` keeps the value for the rest of the handler.

        Returns:
            The value, or ``default``.

        Example:
            >>> await ctx.flow.value("address")
            b'1 Main St'
        """
        return await self._ctx.value(name, default, local_cache=local_cache)

    async def values(
        self, names: builtins.list[str], *, local_cache: bool = False
    ) -> dict[str, Any]:
        """Read several named values of this Flow. ``ctx.value_many`` does the same.

        Args:
            names: The values' names.
            local_cache: ``True`` keeps them for the rest of the handler.

        Returns:
            A dict by name. Names the Flow does not have are left out.

        Example:
            >>> await ctx.flow.values(["address", "gift_note"])
            {'address': b'1 Main St'}
        """
        return await self._ctx.value_many(names, local_cache=local_cache)

    async def spawn_children(
        self,
        children: builtins.list[ChildSpec],
        *,
        parent_flow_id: str | None = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        lease_token: bytes | None = None,
        fencing_token: int | None = None,
        max_active_ms: int | float | str | None = None,
        **kwargs: Any,
    ) -> Any:
        """Start child Flows and let this Flow wait for them.

        ``ctx.wait_for_children`` is easier: it checks the states and tells the worker that the
        Flow is parked.

        Args:
            children: One :class:`ChildSpec` for each.
            parent_flow_id: Another parent. This Flow when left out.
            partition_key: The parent's partition. This Flow's when left out.
            lease_token: Another token. The one of this claim when left out.
            fencing_token: Another fencing token. The one of this claim when left out.
            max_active_ms: Give up on a child this many milliseconds after it was created.
            **kwargs: Anything else ``AsyncFlowClient.spawn_children`` takes: ``group_id``,
                ``from_state``, ``wait_state``, ``success``, ``failure`` and others.

        Returns:
            ``b"OK"``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FlowAlreadyExistsError: A child's id is taken.

        Example:
            >>> from ferricstore import ChildSpec
            >>> await ctx.flow.spawn_children(
            ...     [ChildSpec("parcel-1", "parcel", payload="3 books")],
            ...     group_id="parcels",
            ...     from_state="running",
            ...     wait_state="packing",
            ...     success="packed",
            ...     failure="needs_help",
            ... )
            b'OK'
        """
        if max_active_ms is not None:
            kwargs["max_active_ms"] = max_active_ms
        return await self.client.spawn_children(
            self._ctx.id if parent_flow_id is None else parent_flow_id,
            children,
            partition_key=self._partition(partition_key),
            lease_token=self._ctx.lease_token if lease_token is None else lease_token,
            fencing_token=self._ctx.fencing_token if fencing_token is None else fencing_token,
            **kwargs,
        )

    async def install_policy(
        self,
        type: str | None = None,
        *,
        max_active_ms: int | float | str | None = None,
        replace: bool = True,
        expected_generation: int | None = None,
        **kwargs: Any,
    ) -> PolicySnapshot:
        """Tell the server how to treat Flows of a type. Do this when your program starts instead.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``AsyncFlowClient.install_policy`` takes.

        Returns:
            The policy as stored, a :class:`PolicySnapshot`.

        Example:
            >>> from ferricstore import RetryPolicy
            >>> policy = await ctx.flow.install_policy("mail", retry=RetryPolicy(max_retries=5))
            >>> policy.retry["max_retries"]
            5
        """
        if max_active_ms is not None:
            kwargs["max_active_ms"] = max_active_ms
        return await self.client.install_policy(
            self._type(type),
            replace=replace,
            expected_generation=expected_generation,
            **kwargs,
        )

    async def policy_get(self, type: str | None = None, **kwargs: Any) -> PolicySnapshot:
        """Read the policy the server has for a type of Flow.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``AsyncFlowClient.policy_get`` takes, such as ``state``.

        Returns:
            A :class:`PolicySnapshot`. The server's own settings when none was installed.

        Example:
            >>> (await ctx.flow.policy_get()).retry["max_retries"]
            3
        """
        return await self.client.policy_get(self._type(type), **kwargs)


class AsyncWorkflowEffect:
    """A call to the outside world that is made at most once. Made by ``ctx.effect(...)``.

    ``call`` does everything: note it, make the call, note the outcome. ``async with`` does it
    for a block of code. ``reserve``, ``confirm`` and ``fail`` do the parts. Use one effect for
    one call: the second time it is taken for a repeat.

    Attributes:
        ctx: The context of the handler it belongs to.
        effect_key: The name of the call within the Flow.
        effect_type: The kind of call.
        operation_digest: What says exactly what is asked.
        idempotency_key: The key for the outside service.
        governance_scope: The scope the effect is recorded under.
        external_id: The outside service's id, or the function that finds it.
        replay: What to call when an earlier attempt reserved it.
        reservation: The server's answer to ``reserve``, or ``None`` before it.

    Example:
        As a decorator:

        >>> @ctx.effect("receipt", "email", idempotency_key="order-1:receipt")
        ... async def send_receipt(address):
        ...     return "sent to " + address
        >>> await send_receipt("ann@example.com")
        'sent to ann@example.com'
    """

    def __init__(
        self,
        ctx: AsyncWorkflowContext,
        effect_key: str,
        effect_type: str,
        *,
        operation_digest: str | None = None,
        idempotency_key: str | None = None,
        governance_scope: str | None = None,
        external_id: str | Callable[[Any], str | None] | None = None,
        replay: Callable[[EffectResult], Any] | None = None,
    ) -> None:
        """Prepare an effect. ``ctx.effect(...)`` does this for you and explains the arguments.

        Args:
            ctx: The context of the handler it belongs to.
            effect_key: A name for this call within the Flow.
            effect_type: The kind of call.
            operation_digest: Something that says what exactly is asked.
            idempotency_key: The key you send to the outside service. The server requires it.
            governance_scope: The scope the effect is recorded under.
            external_id: The outside service's id, or a function of the result that returns it.
            replay: Called with the note when an earlier attempt reserved it.
        """
        self.ctx = ctx
        self.effect_key = effect_key
        self.effect_type = effect_type
        self.operation_digest = resolve_operation_digest(
            effect_type,
            effect_key,
            operation_digest,
            idempotency_key,
        )
        self.idempotency_key = idempotency_key
        self.governance_scope = governance_scope
        self.external_id = external_id
        self.replay = replay
        self.reservation: EffectResult | None = None
        self._result: EffectResult | None = None
        self._started_at: float | None = None
        self._begun = False
        self._closed = False
        self._in_block = False
        self._reservation_task: asyncio.Task[EffectResult] | None = None
        self._settlement_task: asyncio.Task[EffectResult] | None = None
        self._settlement_kind: str | None = None

    async def reserve(self) -> EffectResult:
        """Note at the server that you are about to make the call.

        Again on the same object it returns the first answer.

        Returns:
            An :class:`EffectResult`. When its ``decision`` is
            ``"already_reserved"``, an earlier attempt got here: do not make the call.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FlowAlreadyExistsError: The key was used with another ``operation_digest``.
            FerricStoreError: The policy of the Flow's type does not allow the effect now.

        Example:
            >>> effect = ctx.effect("charge", "payment", idempotency_key="order-1:charge")
            >>> (await effect.reserve()).status
            'reserved'
        """
        if self.reservation is not None:
            return self.reservation

        async def reserve_and_record() -> EffectResult:
            reservation = await self.ctx.client.effect_reserve(
                self.ctx.id,
                self.effect_key,
                self.effect_type,
                partition_key=self.ctx.partition_key,
                lease_token=self.ctx.lease_token,
                fencing_token=self.ctx.fencing_token,
                operation_digest=self.operation_digest,
                idempotency_key=self.idempotency_key,
                governance_scope=self.governance_scope,
            )
            self.reservation = reservation
            self._started_at = asyncio.get_running_loop().time()
            return reservation

        task = self._reservation_task
        if task is None:
            task = asyncio.create_task(reserve_and_record())
            self._reservation_task = task
        try:
            return cast(EffectResult, await await_cancellation_safe(task))
        except asyncio.CancelledError:
            if task.cancelled() and self._reservation_task is task:
                self._reservation_task = None
            raise
        except BaseException:
            if self._reservation_task is task:
                self._reservation_task = None
            raise

    async def confirm(
        self,
        *,
        external_id: str | None = None,
        latency_ms: int | None = None,
    ) -> EffectResult:
        """Note that the call worked. It reserves first when you did not.

        A second call changes nothing and returns the first answer.

        Args:
            external_id: The outside service's id for what it did.
            latency_ms: How long the call took, in milliseconds. Measured from ``reserve`` when
                left out.

        Returns:
            An :class:`EffectResult`.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> effect = ctx.effect("charge", "payment", idempotency_key="order-1:charge")
            >>> reserved = await effect.reserve()
            >>> (await effect.confirm(external_id="pay-88")).status
            'confirmed'
        """
        if self._closed and self._result is not None:
            return self._result
        await self.reserve()

        async def confirm_and_record() -> EffectResult:
            self._result = await self.ctx.client.effect_confirm(
                self.ctx.id,
                self.effect_key,
                partition_key=self.ctx.partition_key,
                lease_token=self.ctx.lease_token,
                fencing_token=self.ctx.fencing_token,
                external_id=external_id,
                latency_ms=self._latency_ms(latency_ms),
            )
            self._closed = True
            return self._result

        task = self._settlement_task
        if task is None:
            task = asyncio.create_task(confirm_and_record())
            self._settlement_task = task
            self._settlement_kind = "confirm"
        try:
            return cast(EffectResult, await await_cancellation_safe(task))
        except asyncio.CancelledError:
            if task.cancelled() and self._settlement_task is task:
                self._settlement_task = None
                self._settlement_kind = None
            raise
        except BaseException:
            if self._settlement_task is task:
                self._settlement_task = None
                self._settlement_kind = None
            raise

    async def fail(
        self,
        *,
        error: str | None = None,
        reason: str | None = None,
        latency_ms: int | None = None,
    ) -> EffectResult:
        """Note that the call did not work.

        This is final: to make the call again, use another ``effect_key``. A second call of
        this method changes nothing and returns the first answer.

        Args:
            error: The message.
            reason: A short word for the kind of error.
            latency_ms: How long the call took, in milliseconds. Measured from ``reserve`` when
                left out.

        Returns:
            An :class:`EffectResult`.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> effect = ctx.effect("charge", "payment", idempotency_key="order-1:charge")
            >>> reserved = await effect.reserve()
            >>> (await effect.fail(error="card refused", reason="refused")).status
            'failed'
        """
        if self._closed and self._result is not None:
            return self._result
        await self.reserve()

        async def fail_and_record() -> EffectResult:
            self._result = await self.ctx.client.effect_fail(
                self.ctx.id,
                self.effect_key,
                partition_key=self.ctx.partition_key,
                lease_token=self.ctx.lease_token,
                fencing_token=self.ctx.fencing_token,
                error=error,
                reason=reason,
                latency_ms=self._latency_ms(latency_ms),
            )
            self._closed = True
            return self._result

        while True:
            task = self._settlement_task
            kind = self._settlement_kind
            if task is None:
                task = asyncio.create_task(fail_and_record())
                self._settlement_task = task
                self._settlement_kind = "fail"
                kind = "fail"
            try:
                return cast(EffectResult, await await_cancellation_safe(task))
            except asyncio.CancelledError:
                if not task.cancelled():
                    raise
                if self._settlement_task is task:
                    self._settlement_task = None
                    self._settlement_kind = None
                if kind == "confirm":
                    continue
                raise
            except BaseException:
                if self._settlement_task is task:
                    self._settlement_task = None
                    self._settlement_kind = None
                if kind == "confirm":
                    continue
                raise

    async def _begin(self) -> EffectResult:
        """Reserve for one run of the call. The next run on this object asks the server again.

        A call in the block of the effect's own ``with`` is still the first one.
        """
        if self._closed or (self._begun and not self._in_block):
            self.reservation = None
            self._reservation_task = None
        self._begun = True
        self._in_block = False
        return await self.reserve()

    async def call(self, func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """Note the call, make it, and note how it went.

        Args:
            func: The function that makes the call. It may be an ``async`` function.
            *args: Its arguments.
            **kwargs: Its named arguments.

        Returns:
            What ``func`` returned, or what ``replay`` returned when an earlier attempt had
            reserved the effect.

        Raises:
            EffectAlreadyReservedError: An earlier attempt reserved it, and there is no
                ``replay``. Ask the outside service whether it happened before you go on.
            Exception: What ``func`` raised. The effect is noted as failed.
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> async def send_mail(address):
            ...     return "mail-31"
            >>> effect = ctx.effect(
            ...     "receipt", "email", idempotency_key="order-1:receipt", external_id=str
            ... )
            >>> await effect.call(send_mail, "ann@example.com")
            'mail-31'
        """
        reservation = await self._begin()
        replayed, replay_value = resolve_effect_replay(reservation, self.replay)
        if replayed:
            if inspect.isawaitable(replay_value):
                replay_value = await replay_value
            return replay_value
        try:
            result = func(*args, **kwargs)
            if inspect.isawaitable(result):
                result = await result
        except BaseException as exc:
            try:
                await self.fail(error=str(exc), reason=exc.__class__.__name__)
            except BaseException as cleanup:
                raise_primary_with_cleanup(exc, exc.__traceback__, cleanup)
            raise
        await self.confirm(external_id=self._resolve_external_id(result))
        return result

    def __call__(self, func: Callable[..., Any]) -> Callable[..., Any]:
        """Decorate a function, so that calling it goes through ``call``.

        Args:
            func: The function that makes the call.

        Returns:
            A function with the same arguments.
        """

        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            return await self.call(func, *args, **kwargs)

        return wrapper

    async def __aenter__(self) -> AsyncWorkflowEffect:
        """Reserve the effect. When it was reserved before, the block does not run.

        ``replay`` is not used here: Python cannot leave a block out and go on after it.

        Raises:
            EffectAlreadyReservedError: An earlier attempt reserved it. Its ``reservation`` is
                the note. Catch it around the ``async with`` to decide what to do.
        """
        resolve_effect_replay(await self._begin(), None)
        self._in_block = True
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Confirm the effect, or note it as failed after an exception, unless you did."""
        self._in_block = False
        if self._closed:
            return
        if exc_type is None:
            await self.confirm()
        else:
            try:
                await self.fail(
                    error=str(exc) if exc is not None else None,
                    reason=exc_type.__name__ if exc_type is not None else None,
                )
            except BaseException as cleanup:
                if exc is not None:
                    raise_primary_with_cleanup(exc, tb, cleanup)
                raise

    def _resolve_external_id(self, result: Any) -> str | None:
        return resolve_external_id(self.external_id, result)

    def _latency_ms(self, explicit: int | None = None) -> int | None:
        if explicit is not None:
            return explicit
        if self._started_at is None:
            return None
        return max(int((asyncio.get_running_loop().time() - self._started_at) * 1000), 0)


class AsyncWorkflowContext(AsyncDurableWorkflowContextMixin):
    """The one argument of a workflow handler: the Flow, and what you can do with it.

    Attributes:
        workflow: The workflow the handler belongs to.
        job: The Flow as it was claimed. After ``step`` or ``advance`` the one with the new
            lease.
        state_name: The state whose handler this is.
        flow: The client's Flow calls with this Flow's id, partition and lease filled in.
            See :class:`AsyncWorkflowFlowCommands`.

    Example:
        >>> ctx.id, ctx.type, ctx.payload
        ('order-1', 'order', b'3 books')
        >>> (await ctx.value("address")).decode()
        '1 Main St'
    """

    client: AsyncFlowClient

    def __init__(self, workflow: AsyncWorkflowHost, job: AsyncFlowJob, state_name: str) -> None:
        """Make a context. The worker does this.

        Args:
            workflow: The workflow the handler belongs to.
            job: The Flow, claimed.
            state_name: The state whose handler it is for.
        """
        self.workflow = workflow
        self.client = workflow.client
        self.job = job
        self.state_name = state_name
        self._active_lease_ms: int | None = None
        self._lease_listener: Callable[[int], None] | None = None
        self.flow = AsyncWorkflowFlowCommands(self)
        self._applied_step: AppliedWorkflowStep | None = None
        self._value_cache: dict[str, Any] = {}
        self._governance_attributes: dict[str, Any] = {}

    def __getattr__(self, name: str) -> Any:
        """Read anything else from the claimed Flow, such as ``ctx.attributes``."""
        return getattr(self.job, name)

    @property
    def id(self) -> str:
        """The Flow's id."""
        return self.job.id

    @property
    def type(self) -> str:
        """The Flow's type."""
        return cast(str, getattr(self.job, "type", self.workflow.type))

    @property
    def state(self) -> str:
        """``"running"``, because the Flow is claimed. The state it came from is ``run_state``."""
        return getattr(self.job, "state", "running")

    @property
    def run_state(self) -> str | None:
        """The state the Flow was claimed from. ``None`` when the claim did not say it."""
        return getattr(self.job, "run_state", self.state_name)

    @property
    def partition_key(self) -> str | bytes | None:
        """The Flow's partition. ``None`` for a Flow created without one."""
        return self.job.partition_key

    @property
    def lease_token(self) -> bytes:
        """The token that proves you hold the Flow. ``ctx.flow`` sends it for you."""
        return self.job.lease_token

    @property
    def fencing_token(self) -> int:
        """A number that grows with each claim, so the server can refuse an older worker.

        Give it to another system that must refuse an older worker as well.
        """
        return self.job.fencing_token

    @property
    def values(self) -> dict[str, Any]:
        """The named values that came with the claim (``claim_values``), by name.

        ``value(name)`` fetches the others too.
        """
        return getattr(self.job, "values", None) or {}

    @property
    def value_refs(self) -> dict[str, Any]:
        """Where the Flow's named values are kept: a dict with ``"ref"`` for each name."""
        return getattr(self.job, "value_refs", None) or {}

    async def value(
        self, name: str, default: Any = None, *, local_cache: bool | None = None
    ) -> Any:
        """Read one named value of the Flow.

        A value that came with the claim (``claim_values``) costs nothing. Another one costs a
        request, and two when the claim brought neither the payload nor other values.

        Args:
            name: The value's name.
            default: What to return when the Flow has no such value.
            local_cache: ``True`` keeps the value, so that reading it again in this handler
                sends nothing. The workflow's ``value_config`` decides when left out.

        Returns:
            The value, read back by the client's codec, or ``default``.

        Example:
            >>> await ctx.value("address")
            b'1 Main St'
            >>> await ctx.value("gift_note", "no note")
            'no note'
        """
        values = await self.value_many([name], local_cache=local_cache)
        return values.get(name, default)

    async def value_many(
        self, names: list[str], *, local_cache: bool | None = None
    ) -> dict[str, Any]:
        """Read several named values of the Flow, with one request for all that did not come along.

        Args:
            names: The values' names.
            local_cache: ``True`` keeps them, so that reading them again in this handler sends
                nothing. The workflow's ``value_config`` decides when left out.

        Returns:
            A dict by name. Names the Flow does not have are left out.

        Example:
            >>> await ctx.value_many(["address", "gift_note"])
            {'address': b'1 Main St'}
        """
        use_local_cache = (
            self.workflow.value_config.local_cache if local_cache is None else local_cache
        )
        values: dict[str, Any] = {}
        for name in names:
            if use_local_cache and name in self._value_cache:
                values[name] = self._value_cache[name]
            elif name in self.values:
                values[name] = self.values[name]
        missing = [name for name in names if name not in values]
        if missing:
            values.update(await self._load_values(missing))
        if use_local_cache:
            self._value_cache.update(values)
        return values

    def _lease_ms(self, target_state: str | None = None) -> int:
        if self._active_lease_ms is not None:
            return self._active_lease_ms
        return int(self.workflow.lease_ms)

    def _update_active_lease_ms(self, lease_ms: int) -> None:
        if type(lease_ms) is int and lease_ms > 0:
            self._active_lease_ms = lease_ms
            if self._lease_listener is not None:
                self._lease_listener(lease_ms)

    async def _load_values(self, names: list[str]) -> dict[str, Any]:
        value_refs: dict[str, Any] | None = self.value_refs
        if not isinstance(self.job, FlowRecord):
            # A small claim does not say which values the Flow has.
            record = await self.client.get(self.id, partition_key=self.partition_key)
            value_refs = record.value_refs if record is not None else None
        found = references(names, value_refs)
        if not found:
            return {}
        refs = list(found.values())
        fetched = await self.client.value_mget(refs, max_bytes=self.workflow.value_max_bytes)
        return dict(zip(found, fetched, strict=True))

    def budget(
        self,
        scope: str,
        amount: int,
        *,
        limit: int | None = None,
        window_ms: int | None = None,
        usage_key: str = "amount",
        attribute_prefix: str = "governance_budget",
    ) -> AsyncWorkflowBudget:
        """Set an amount aside from a budget while you do something that costs.

        Use it when you know only afterwards what was used, such as the tokens of a model. For
        a fixed amount each time, give the state a :class:`BudgetPolicy`.

        Args:
            scope: The budget's name, for example one for each customer.
            amount: How much to set aside, in a whole unit of your choice: tokens, cents.
            limit: How much there is in one window. Needed the first time a budget is used.
            window_ms: How long a window is, in milliseconds. Needed the first time.
            usage_key: The name under which the amount is noted with the commit.
            attribute_prefix: How the names of the attributes begin in which the reservation
                is noted on the Flow.

        Returns:
            A :class:`AsyncWorkflowBudget` for ``~with``. Nothing is reserved before
            that.

        Example:
            >>> async with ctx.budget(
            ...     "tokens:ann", 1_000, limit=50_000, window_ms=86_400_000
            ... ) as budget:
            ...     tokens_used = 700
            ...     left = (await budget.commit(tokens_used)).remaining
            >>> left
            49300
        """
        return AsyncWorkflowBudget(
            self,
            scope=scope,
            amount=amount,
            limit=limit,
            window_ms=window_ms,
            usage_key=usage_key,
            attribute_prefix=attribute_prefix,
        )

    def effect(
        self,
        effect_key: str,
        effect_type: str,
        *,
        operation_digest: str | None = None,
        idempotency_key: str | None = None,
        governance_scope: str | None = None,
        external_id: str | Callable[[Any], str | None] | None = None,
        replay: Callable[[EffectResult], Any] | None = None,
    ) -> AsyncWorkflowEffect:
        """Do something in the outside world at most once, such as a payment or an e-mail.

        The server notes the call before you make it and its outcome afterwards. When the
        worker dies in between, the next attempt finds the note and does not make the call
        again: it raises ``EffectAlreadyReservedError``, or calls ``replay``. The same
        happens after a call that failed, so a retry of the Flow needs a ``replay`` that
        looks at the note's ``status`` and makes the call when it is safe to. With
        ``async with`` there is no ``replay``: catch the error around it.

        Args:
            effect_key: A name for this call within the Flow, such as ``"charge"``.
            effect_type: The kind of call, such as ``"payment"``.
            operation_digest: Something that says what exactly is asked, such as a hash of the
                request. The same key with another digest is refused. The
                ``idempotency_key`` when left out.
            idempotency_key: The key you send to the outside service, kept with the note. The
                server requires it.
            governance_scope: The scope the effect is recorded under. The Flow's partition
                when left out.
            external_id: The outside service's id for what it did, or a function that takes the
                result and returns it. Kept with the note.
            replay: Called with the note, an :class:`EffectResult`, instead of the work when an
                earlier attempt reserved it. What it returns is the answer.

        Returns:
            An :class:`AsyncWorkflowEffect`. Use ``call``, decorate a function with it, or
            use it with ``async with``.

        Example:
            >>> async def charge_card(cents):
            ...     return {"id": "pay-88", "cents": cents}
            >>> effect = ctx.effect(
            ...     "charge",
            ...     "payment",
            ...     idempotency_key="order-1:charge",
            ...     external_id=lambda paid: paid["id"],
            ... )
            >>> await effect.call(charge_card, 1_250)
            {'id': 'pay-88', 'cents': 1250}
            >>> (await client.effect_get("order-1", "charge", partition_key="shop")).external_id
            'pay-88'
        """
        return AsyncWorkflowEffect(
            self,
            effect_key,
            effect_type,
            operation_digest=operation_digest,
            idempotency_key=idempotency_key,
            governance_scope=governance_scope,
            external_id=external_id,
            replay=replay,
        )

    def _state_budget(self, policy: BudgetPolicy | None) -> AsyncWorkflowBudget | None:
        if policy is None:
            return None
        scope = policy.scope(self) if callable(policy.scope) else policy.scope
        return self.budget(
            scope,
            policy.amount,
            limit=policy.limit,
            window_ms=policy.window_ms,
            usage_key=policy.usage_key,
            attribute_prefix=policy.attribute_prefix,
        )

    def _record_budget_result(self, prefix: str, result: BudgetResult) -> None:
        attrs = {
            f"{prefix}_scope": result.scope,
            f"{prefix}_status": result.status,
            f"{prefix}_reservation_id": result.reservation_id,
            f"{prefix}_reserved_amount": result.reserved_amount,
            f"{prefix}_actual_amount": result.actual_amount,
            f"{prefix}_overage_amount": result.overage_amount,
            f"{prefix}_remaining": result.remaining,
            f"{prefix}_over_budget": result.over_budget,
        }
        self._governance_attributes.update(
            {key: value for key, value in attrs.items() if value is not None}
        )
