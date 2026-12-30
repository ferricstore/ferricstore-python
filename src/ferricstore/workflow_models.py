"""What a workflow handler gets: the Flow, its values, and calls about it.

In the examples here ``ctx`` is what the handler got: order ``order-1``, claimed from
its state ``"charge"``.
"""

from __future__ import annotations

import builtins
import contextlib
import time
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlparse

from ferricstore.child_results import ChildGroupResults, require_child_group
from ferricstore.flow_query_builder import _lineage_query_options
from ferricstore.lifecycle_core import (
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
from ferricstore.workflow_budget import WorkflowBudget as WorkflowBudget
from ferricstore.workflow_durable_context import SyncDurableWorkflowContextMixin
from ferricstore.workflow_effect_core import (
    resolve_effect_replay,
    resolve_external_id,
    resolve_operation_digest,
)
from ferricstore.workflow_types import (
    FLOW_MANY_BATCH_LIMIT as FLOW_MANY_BATCH_LIMIT,
)
from ferricstore.workflow_types import WorkflowHost
from ferricstore.workflow_values import references

if TYPE_CHECKING:
    from ferricstore.client_core import FlowClient

_PROTOCOL_URL_SCHEMES = {"ferric", "ferrics"}


def _close_resource_safely(resource: Any) -> None:
    with contextlib.suppress(BaseException):
        resource.close()


def _is_protocol_url(value: str) -> bool:
    return urlparse(value).scheme.lower() in _PROTOCOL_URL_SCHEMES


_CURRENT_PARTITION = object()

#: The ``WorkerConfig`` fields that a workflow worker uses.
WORKFLOW_WORKER_CONFIG_KEYS = frozenset(
    {
        "batch_size",
        "lease_renewal",
        "priority",
        "reclaim_expired",
        "reclaim_ratio",
        "claim_partition_batch_size",
        "block_ms",
        "idle_sleep_s",
        "max_idle_sleep_s",
        "apply_async_depth",
        "on_login_expiring",
    }
)


class WorkflowFlowCommands:
    """The client's Flow calls, with this Flow's id, type, partition and lease filled in.

    You find it as ``ctx.flow``. Anything not listed here, such as ``schedule_create``, is
    passed on to the client as it is.

    Moving or finishing the Flow is easier from the handler's return value. Do it here
    only when you must see the server's answer, and then return nothing.

    Example:
        Look at the Flow and tell another one:

        >>> ctx.flow.get().state
        'running'
        >>> ctx.flow.create("mail-1", type="mail", payload="order-1 is paid")
        b'OK'
    """

    __slots__ = ("_ctx",)

    def __init__(self, ctx: WorkflowContext) -> None:
        """Bind the client's calls to a handler's context. ``ctx.flow`` is one already.

        Args:
            ctx: The context.
        """
        self._ctx = ctx

    @property
    def client(self) -> FlowClient:
        """The client the workflow sends with, without anything filled in."""
        return self._ctx.workflow.client

    def __getattr__(self, name: str) -> Any:
        """Pass every other name on to the client, with nothing filled in."""
        return getattr(self.client, name)

    def _partition(self, partition_key: Any) -> str | bytes | None:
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

    def get(
        self,
        id: str | None = None,
        *,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        **kwargs: Any,
    ) -> FlowRecord | None:
        """Read this Flow as the server has it now, or another one.

        Args:
            id: Another Flow's id. This Flow when left out.
            partition_key: The other Flow's partition. This Flow's when left out; ``None`` for
                a Flow created without one.
            **kwargs: Anything else ``FlowClient.get`` takes, such as ``payload=True``.

        Returns:
            The :class:`FlowRecord`, or ``None`` when there is no such Flow.

        Example:
            >>> ctx.flow.get().id
            'order-1'
            >>> print(ctx.flow.get("order-99"))
            None
        """
        return self.client.get(
            self._ctx.id if id is None else id,
            partition_key=self._partition(partition_key),
            **kwargs,
        )

    def child_results(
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

                def packed(ctx):
                    group = ctx.flow.child_results("parcels")
                    return [child.result for child in group.children]
        """

        group = self.client.child_results(
            self._ctx.id,
            partition_key=self._ctx.partition_key,
            group_id=group_id,
            max_bytes=max_bytes,
        )
        return require_child_group(self._ctx.id, group_id, group)

    def history(
        self,
        id: str | None = None,
        *,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        **kwargs: Any,
    ) -> builtins.list[Any]:
        """Read what happened to this Flow so far, oldest first, or to another one.

        Args:
            id: Another Flow's id. This Flow when left out.
            partition_key: The other Flow's partition. This Flow's when left out; ``None`` for
                a Flow created without one.
            **kwargs: Anything else ``FlowClient.history`` takes, such as ``count`` or
                ``rev``.

        Returns:
            One entry for each event: its id and its fields.

        Example:
            >>> events = ctx.flow.history()
            >>> [fields[b"event"] for event_id, fields in events]
            [b'created', b'claimed']
        """
        return self.client.history(
            self._ctx.id if id is None else id,
            partition_key=self._partition(partition_key),
            **kwargs,
        )

    def create(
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
    ) -> FlowRecord | bytes:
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
            **kwargs: Anything else ``FlowClient.create`` takes, such as
                ``idempotent=True``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowAlreadyExistsError: There is a Flow with this id. With ``idempotent=True`` one
                with the same content is accepted.

        Example:
            >>> ctx.flow.create(f"mail:{ctx.id}", type="mail", payload="paid", idempotent=True)
            b'OK'
        """
        if max_active_ms is not None:
            kwargs["max_active_ms"] = max_active_ms
        return self.client.create(
            id,
            type=self._type(type),
            state=self._state(type, state),
            payload=payload,
            partition_key=self._partition(partition_key),
            return_record=return_record,
            **kwargs,
        )

    def enqueue(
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
    ) -> FlowRecord | bytes:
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
            **kwargs: Anything else ``FlowClient.enqueue`` takes.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowAlreadyExistsError: There is a Flow with this id.

        Example:
            >>> ctx.flow.enqueue(f"mail:{ctx.id}", type="mail", payload="paid")
            b'OK'
        """
        if max_active_ms is not None:
            kwargs["max_active_ms"] = max_active_ms
        return self.client.enqueue(
            id,
            type=self._type(type),
            state=self._state(type, state),
            payload=payload,
            partition_key=self._partition(partition_key),
            return_record=return_record,
            **kwargs,
        )

    def start_and_claim(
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
            **kwargs: Anything else ``FlowClient.start_and_claim`` takes.

        Returns:
            The new Flow with your lease, a :class:`FlowRecord`.

        Raises:
            FlowAlreadyExistsError: There is a Flow with this id.

        Example:
            >>> refund = ctx.flow.start_and_claim("refund-1", type="refund", worker="w1")
            >>> refund.state, refund.partition_key
            ('running', 'shop')
        """
        if max_active_ms is not None:
            kwargs["max_active_ms"] = max_active_ms
        return self.client.start_and_claim(
            id,
            type=self._type(type),
            initial_state=self._state(type, None) if initial_state is None else initial_state,
            worker=worker,
            payload=payload,
            partition_key=self._partition(partition_key),
            **kwargs,
        )

    def create_many(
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
            **kwargs: Anything else ``FlowClient.create_many`` takes.

        Returns:
            ``b"OK"`` when all were accepted. With ``independent=True`` one answer for each.

        Raises:
            FlowAlreadyExistsError: One of the ids is taken.

        Example:
            >>> from ferricstore import CreateItem
            >>> mails = [CreateItem(f"mail:{ctx.id}:{who}", who) for who in ("buyer", "shop")]
            >>> ctx.flow.create_many(mails, type="mail")
            b'OK'
        """
        if max_active_ms is not None:
            kwargs["max_active_ms"] = max_active_ms
        return self.client.create_many(
            self._partition(partition_key),
            items,
            type=self._type(type),
            state=self._state(type, state),
            **kwargs,
        )

    def enqueue_many(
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
            **kwargs: Anything else ``FlowClient.enqueue_many`` takes.

        Returns:
            One answer for each, in the same order: ``b"OK"``, or ``[b"error", reason]`` for one
            that was refused.

        Example:
            >>> from ferricstore import CreateItem
            >>> mails = [CreateItem(f"mail:{ctx.id}:{who}", who) for who in ("buyer", "shop")]
            >>> ctx.flow.enqueue_many(mails, type="mail")
            [b'OK', b'OK']
        """
        if max_active_ms is not None:
            kwargs["max_active_ms"] = max_active_ms
        return self.client.enqueue_many(
            items,
            type=self._type(type),
            state=self._state(type, state),
            partition_key=self._partition(partition_key),
            **kwargs,
        )

    def run_steps_many(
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
            **kwargs: Anything else ``FlowClient.run_steps_many`` takes.

        Returns:
            ``b"OK"``.

        Raises:
            FlowAlreadyExistsError: One of the ids is taken.

        Example:
            >>> ctx.flow.run_steps_many(["audit-1"], type="audit", states=["seen"], worker="w1")
            b'OK'
        """
        return self.client.run_steps_many(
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

    def claim_due(
        self, type: str | None = None, **kwargs: Any
    ) -> builtins.list[FlowRecord] | builtins.list[ClaimedFlow]:
        """Take more Flows, from any partition: the partition is not filled in here.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``FlowClient.claim_due`` takes: ``worker``, ``limit``,
                ``partition_key`` and others.

        Returns:
            The Flows. ``[]`` when nothing is due.

        Example:
            >>> ctx.flow.claim_due("mail", worker="w1")
            []
        """
        return self.client.claim_due(self._type(type), **kwargs)

    def claim_flows(self, type: str | None = None, **kwargs: Any) -> builtins.list[ClaimedFlow]:
        """Take more Flows in the short form, from any partition: it is not filled in here.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``FlowClient.claim_flows`` takes: ``worker``, ``limit``,
                ``partition_key`` and others.

        Returns:
            One :class:`ClaimedFlow` for each. ``[]`` when nothing is due.

        Example:
            >>> ctx.flow.claim_flows("mail", worker="w1")
            []
        """
        return self.client.claim_flows(self._type(type), **kwargs)

    def claim_jobs(self, type: str | None = None, **kwargs: Any) -> builtins.list[ClaimedFlow]:
        """The older name of ``claim_flows``.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``claim_flows`` takes.

        Returns:
            One :class:`ClaimedFlow` for each. ``[]`` when nothing is due.

        Example:
            >>> ctx.flow.claim_jobs("mail", worker="w1")
            []
        """
        return self.claim_flows(type, **kwargs)

    def signal(self, id: str | None = None, **kwargs: Any) -> Any:
        """Tell another Flow in this partition that something happened.

        Args:
            id: The other Flow. This one when left out, which is only useful to note a fact on
                it.
            **kwargs: What ``FlowClient.signal`` takes: ``signal``, ``if_state``,
                ``transition_to`` and others.

        Returns:
            What ``FlowClient.signal`` returns.

        Raises:
            FlowNotFoundError: There is no such Flow in this partition.

        Example:
            >>> ctx.flow.create("parcel-1", type="parcel", state="unpaid")
            b'OK'
            >>> answer = ctx.flow.signal(
            ...     "parcel-1", signal="paid", if_state="unpaid", transition_to="pack"
            ... )
            >>> ctx.flow.get("parcel-1").state
            'pack'
        """
        kwargs.setdefault("partition_key", self._ctx.partition_key)
        return self.client.signal(self._ctx.id if id is None else id, **kwargs)

    def flow_signal(self, id: str | None = None, **kwargs: Any) -> Any:
        """The same as ``signal``.

        Args:
            id: The other Flow. This one when left out.
            **kwargs: What ``signal`` takes.

        Returns:
            What ``signal`` returns.

        Example:
            >>> answer = ctx.flow.flow_signal(signal="receipt_seen")
        """
        return self.signal(id, **kwargs)

    def reclaim(self, type: str | None = None, **kwargs: Any) -> builtins.list[FlowRecord]:
        """Take over Flows whose lease ran out, from any partition: it is not filled in here.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``FlowClient.reclaim`` takes: ``worker``, ``limit``,
                ``partition_key`` and others.

        Returns:
            The Flows, now yours. ``[]`` when there are none.

        Example:
            >>> ctx.flow.reclaim("mail", worker="w1")
            []
        """
        return cast(builtins.list[FlowRecord], self.client.reclaim(self._type(type), **kwargs))

    def extend_lease(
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
            **kwargs: Anything else ``FlowClient.extend_lease`` takes. ``lease_ms`` is how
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
            ...     held = ctx.flow.extend_lease(lease_ms=60_000)
            >>> held.state
            'running'
        """
        used_lease_ms = kwargs.setdefault("lease_ms", self._ctx._lease_ms()) if id is None else None
        record = self.client.extend_lease(
            self._ctx.id if id is None else id,
            self._ctx.lease_token if lease_token is None else lease_token,
            fencing_token=self._ctx.fencing_token if fencing_token is None else fencing_token,
            partition_key=self._partition(partition_key),
            **kwargs,
        )
        if id is None and type(used_lease_ms) is int:
            self._ctx._update_active_lease_ms(used_lease_ms)
        return record

    def transition(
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
    ) -> FlowRecord | bytes:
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
            **kwargs: Anything else ``FlowClient.transition`` takes.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FlowWrongStateError: The Flow is not in ``from_state``.

        Example:
            >>> ctx.flow.transition("ship")
            b'OK'
            >>> ctx.flow.get().state
            'ship'
        """
        return self.client.transition(
            self._ctx.id if id is None else id,
            from_state=self._ctx.state if from_state is None else from_state,
            to_state=to_state,
            lease_token=self._ctx.lease_token if lease_token is None else lease_token,
            fencing_token=self._ctx.fencing_token if fencing_token is None else fencing_token,
            partition_key=self._partition(partition_key),
            return_record=return_record,
            **kwargs,
        )

    def step_continue(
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
            **kwargs: Anything else ``FlowClient.step_continue`` takes. The new lease is as
                long as the worker's, unless you give a ``lease_ms``.

        Returns:
            The Flow with its new lease.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FlowWrongStateError: ``from_state`` is not the state it was claimed from.

        Example:
            >>> job = ctx.flow.step_continue("ship")
            >>> job.fencing_token > ctx.fencing_token
            True
        """
        if id is None:
            kwargs.setdefault("lease_ms", self._ctx._lease_ms(to_state))
        return self.client.step_continue(
            self._ctx.id if id is None else id,
            lease_token=self._ctx.lease_token if lease_token is None else lease_token,
            from_state=self._claimed_state() if from_state is None else from_state,
            to_state=to_state,
            fencing_token=self._ctx.fencing_token if fencing_token is None else fencing_token,
            partition_key=self._partition(partition_key),
            **kwargs,
        )

    def complete(
        self,
        id: str | None = None,
        *,
        lease_token: bytes | None = None,
        fencing_token: int | None = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        return_record: bool = False,
        **kwargs: Any,
    ) -> FlowRecord | bytes:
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
            **kwargs: Anything else ``FlowClient.complete`` takes, such as ``result``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> ctx.flow.complete(result="paid")
            b'OK'
        """
        return self.client.complete(
            self._ctx.id if id is None else id,
            lease_token=self._ctx.lease_token if lease_token is None else lease_token,
            fencing_token=self._ctx.fencing_token if fencing_token is None else fencing_token,
            partition_key=self._partition(partition_key),
            return_record=return_record,
            **kwargs,
        )

    def retry(
        self,
        id: str | None = None,
        *,
        lease_token: bytes | None = None,
        fencing_token: int | None = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        return_record: bool = False,
        **kwargs: Any,
    ) -> FlowRecord | bytes:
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
            **kwargs: Anything else ``FlowClient.retry`` takes, such as ``error`` or
                ``run_at_ms``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> ctx.flow.retry(error="the bank did not answer")
            b'OK'
        """
        return self.client.retry(
            self._ctx.id if id is None else id,
            lease_token=self._ctx.lease_token if lease_token is None else lease_token,
            fencing_token=self._ctx.fencing_token if fencing_token is None else fencing_token,
            partition_key=self._partition(partition_key),
            return_record=return_record,
            **kwargs,
        )

    def fail(
        self,
        id: str | None = None,
        *,
        lease_token: bytes | None = None,
        fencing_token: int | None = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        return_record: bool = False,
        **kwargs: Any,
    ) -> FlowRecord | bytes:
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
            **kwargs: Anything else ``FlowClient.fail`` takes, such as ``error``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> ctx.flow.fail(error="the card was stolen")
            b'OK'
        """
        return self.client.fail(
            self._ctx.id if id is None else id,
            lease_token=self._ctx.lease_token if lease_token is None else lease_token,
            fencing_token=self._ctx.fencing_token if fencing_token is None else fencing_token,
            partition_key=self._partition(partition_key),
            return_record=return_record,
            **kwargs,
        )

    def cancel(
        self,
        id: str | None = None,
        *,
        fencing_token: int | None = None,
        lease_token: bytes | None = None,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        return_record: bool = False,
        **kwargs: Any,
    ) -> FlowRecord | bytes:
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
            **kwargs: Anything else ``FlowClient.cancel`` takes, such as ``reason``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> ctx.flow.cancel()
            b'OK'
            >>> ctx.flow.get().state
            'cancelled'
        """
        return self.client.cancel(
            self._ctx.id if id is None else id,
            fencing_token=self._ctx.fencing_token if fencing_token is None else fencing_token,
            lease_token=self._ctx.lease_token if lease_token is None else lease_token,
            partition_key=self._partition(partition_key),
            return_record=return_record,
            **kwargs,
        )

    def rewind(
        self,
        id: str | None = None,
        *,
        partition_key: str | bytes | object | None = _CURRENT_PARTITION,
        return_record: bool = False,
        **kwargs: Any,
    ) -> FlowRecord | bytes:
        """Set an ended Flow back to an earlier moment, so that it runs again from there.

        Args:
            id: Another Flow's id. This Flow when left out.
            partition_key: The other Flow's partition. This Flow's when left out; ``None`` for
                a Flow created without one.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.
            **kwargs: Anything else ``FlowClient.rewind`` takes: ``to_event``, the
                id of the event to go back to, and others.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowNotFoundError: There is no such Flow.

        Example:
            >>> ctx.flow.fail(error="a bug")
            b'OK'
            >>> [(created, _), *_] = ctx.flow.history()
            >>> ctx.flow.rewind(to_event=created)
            b'OK'
            >>> ctx.flow.get().state
            'charge'
        """
        return self.client.rewind(
            self._ctx.id if id is None else id,
            partition_key=self._partition(partition_key),
            return_record=return_record,
            **kwargs,
        )

    def list(self, type: str | None = None, **kwargs: Any) -> builtins.list[FlowRecord]:
        """List Flows of this workflow's type that are in one state.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``FlowClient.list`` takes. ``partition_key`` is required and
                not filled in; ``state`` is ``"queued"`` when left out.

        Returns:
            The Flows. ``[]`` when there are none.

        Example:
            >>> ctx.flow.list(state="ship", partition_key=ctx.partition_key)
            []
        """
        return self.client.list(self._type(type), **kwargs)

    def terminals(self, type: str | None = None, **kwargs: Any) -> builtins.list[FlowRecord]:
        """List Flows of this workflow's type that have ended.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``FlowClient.terminals`` takes. ``partition_key`` is required
                and not filled in.

        Returns:
            The Flows. ``[]`` when there are none.

        Example:
            >>> ctx.flow.terminals(partition_key=ctx.partition_key)
            []
        """
        return self.client.terminals(self._type(type), **kwargs)

    def failures(self, type: str | None = None, **kwargs: Any) -> builtins.list[FlowRecord]:
        """List Flows of this workflow's type that ended as ``failed``.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``FlowClient.failures`` takes. ``partition_key`` is required
                and not filled in.

        Returns:
            The Flows. ``[]`` when there are none.

        Example:
            >>> ctx.flow.failures(partition_key=ctx.partition_key)
            []
        """
        return self.client.failures(self._type(type), **kwargs)

    def by_parent(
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
            >>> ctx.flow.by_parent(partition_key=ctx.partition_key)
            []
        """
        target = self._ctx.id if parent_flow_id is None else parent_flow_id
        return self.client.by_parent(target, **_lineage_query_options(locals()))

    def by_root(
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
            >>> [flow.id for flow in ctx.flow.by_root(partition_key=ctx.partition_key)]
            ['order-1']
        """
        root = root_flow_id
        if root is None:
            root = self._ctx.root_flow_id or self._ctx.id
        return self.client.by_root(root, **_lineage_query_options(locals()))

    def by_correlation(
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
            >>> [flow.id for flow in ctx.flow.by_correlation(partition_key=ctx.partition_key)]
            ['order-1']
        """
        correlation = correlation_id
        if correlation is None:
            correlation = self._ctx.correlation_id
        if correlation is None:
            raise ValueError("correlation_id is required when current flow has no correlation_id")
        return self.client.by_correlation(correlation, **_lineage_query_options(locals()))

    def info(self, type: str | None = None, **kwargs: Any) -> dict[Any, Any]:
        """Count the Flows of this workflow's type, by state.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``FlowClient.info`` takes. ``partition_key`` is not filled in.

        Returns:
            A dict with bytes as keys, such as ``b"running"`` and ``b"completed"``.

        Example:
            >>> ctx.flow.info(partition_key=ctx.partition_key)[b"running"]
            1
        """
        return self.client.info(self._type(type), **kwargs)

    def stuck(self, type: str | None = None, **kwargs: Any) -> builtins.list[FlowRecord]:
        """List claimed Flows of this workflow's type whose lease ran out.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``FlowClient.stuck`` takes. ``partition_key`` is required and
                not filled in.

        Returns:
            The Flows. ``[]`` when there are none.

        Example:
            >>> ctx.flow.stuck(partition_key=ctx.partition_key)
            []
        """
        return self.client.stuck(self._type(type), **kwargs)

    def value_put(self, value: Any, **kwargs: Any) -> Any:
        """Store a value by itself, owned by this Flow, to point at from several places.

        It goes away with this Flow. To give the Flow itself a named value, return
        ``transition(..., values={...})`` instead.

        Args:
            value: The value, run through the client's codec.
            **kwargs: Anything else ``FlowClient.value_put`` takes, such as ``name`` or
                ``ttl_ms``.

        Returns:
            A dict that describes it. ``result[b"ref"]`` is what you point at it with.

        Example:
            >>> stored = ctx.flow.value_put("a long contract")
            >>> ctx.flow.value_mget([stored[b"ref"]])
            [b'a long contract']
        """
        kwargs.setdefault("partition_key", self._ctx.partition_key)
        kwargs.setdefault("owner_flow_id", self._ctx.id)
        return self.client.value_put(value, **kwargs)

    def put_value(self, name: str, value: Any, **kwargs: Any) -> Any:
        """The same as ``value_put``, with the name first.

        Args:
            name: The value's name.
            value: The value, run through the client's codec.
            **kwargs: Anything else ``value_put`` takes.

        Returns:
            What ``value_put`` returns.

        Example:
            >>> stored = ctx.flow.put_value("contract", "a long contract")
            >>> ctx.flow.value_mget([stored[b"ref"]])
            [b'a long contract']
        """
        kwargs.setdefault("name", name)
        kwargs.setdefault("partition_key", self._ctx.partition_key)
        kwargs.setdefault("owner_flow_id", self._ctx.id)
        return self.client.value_put(value, **kwargs)

    def value_mget(
        self, refs: builtins.list[str], *, max_bytes: int | None = None
    ) -> builtins.list[Any]:
        """Read stored values by where they are kept.

        Args:
            refs: The refs, from ``value_put`` or a Flow's ``value_refs``.
            max_bytes: Leave out values larger than this many bytes.

        Returns:
            The values, in the same order. ``None`` for one that is not there.

        Example:
            >>> stored = ctx.flow.value_put("a long contract")
            >>> ctx.flow.value_mget([stored[b"ref"]])
            [b'a long contract']
        """
        return self.client.value_mget(refs, max_bytes=max_bytes)

    def value(self, name: str, default: Any = None, *, local_cache: bool = False) -> Any:
        """Read one named value of this Flow. ``ctx.value`` does the same.

        Args:
            name: The value's name.
            default: What to return when the Flow has no such value.
            local_cache: ``True`` keeps the value for the rest of the handler.

        Returns:
            The value, or ``default``.

        Example:
            >>> ctx.flow.value("address")
            b'1 Main St'
        """
        return self._ctx.value(name, default, local_cache=local_cache)

    def values(self, names: builtins.list[str], *, local_cache: bool = False) -> dict[str, Any]:
        """Read several named values of this Flow. ``ctx.value_many`` does the same.

        Args:
            names: The values' names.
            local_cache: ``True`` keeps them for the rest of the handler.

        Returns:
            A dict by name. Names the Flow does not have are left out.

        Example:
            >>> ctx.flow.values(["address", "gift_note"])
            {'address': b'1 Main St'}
        """
        return self._ctx.value_many(names, local_cache=local_cache)

    def spawn_children(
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
            **kwargs: Anything else ``FlowClient.spawn_children`` takes: ``group_id``,
                ``from_state``, ``wait_state``, ``success``, ``failure`` and others.

        Returns:
            ``b"OK"``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FlowAlreadyExistsError: A child's id is taken.

        Example:
            >>> from ferricstore import ChildSpec
            >>> ctx.flow.spawn_children(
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
        return self.client.spawn_children(
            self._ctx.id if parent_flow_id is None else parent_flow_id,
            children,
            partition_key=self._partition(partition_key),
            lease_token=self._ctx.lease_token if lease_token is None else lease_token,
            fencing_token=self._ctx.fencing_token if fencing_token is None else fencing_token,
            **kwargs,
        )

    def install_policy(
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
            **kwargs: What ``FlowClient.install_policy`` takes.

        Returns:
            The policy as stored, a :class:`PolicySnapshot`.

        Example:
            >>> from ferricstore import RetryPolicy
            >>> policy = ctx.flow.install_policy("mail", retry=RetryPolicy(max_retries=5))
            >>> policy.retry["max_retries"]
            5
        """
        if max_active_ms is not None:
            kwargs["max_active_ms"] = max_active_ms
        return self.client.install_policy(
            self._type(type),
            replace=replace,
            expected_generation=expected_generation,
            **kwargs,
        )

    def policy_get(self, type: str | None = None, **kwargs: Any) -> PolicySnapshot:
        """Read the policy the server has for a type of Flow.

        Args:
            type: The type of Flow. This workflow's when left out.
            **kwargs: What ``FlowClient.policy_get`` takes, such as ``state``.

        Returns:
            A :class:`PolicySnapshot`. The server's own settings when none was installed.

        Example:
            >>> ctx.flow.policy_get().retry["max_retries"]
            3
        """
        return self.client.policy_get(self._type(type), **kwargs)


class WorkflowEffect:
    """A call to the outside world that is made at most once. Made by ``ctx.effect(...)``.

    ``call`` does everything: note it, make the call, note the outcome. ``with`` does it for
    a block of code. ``reserve``, ``confirm`` and ``fail`` do the parts. Use one effect for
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
        ... def send_receipt(address):
        ...     return "sent to " + address
        >>> send_receipt("ann@example.com")
        'sent to ann@example.com'
    """

    __slots__ = (
        "_begun",
        "_closed",
        "_in_block",
        "_result",
        "_started_at",
        "ctx",
        "effect_key",
        "effect_type",
        "external_id",
        "governance_scope",
        "idempotency_key",
        "operation_digest",
        "replay",
        "reservation",
    )

    def __init__(
        self,
        ctx: WorkflowContext,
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

    def reserve(self) -> EffectResult:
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
            >>> effect.reserve().status
            'reserved'
        """
        if self.reservation is not None:
            return self.reservation
        self.reservation = self.ctx.client.effect_reserve(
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
        self._started_at = time.perf_counter()
        return self.reservation

    def confirm(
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
            >>> reserved = effect.reserve()
            >>> effect.confirm(external_id="pay-88").status
            'confirmed'
        """
        if self._closed and self._result is not None:
            return self._result
        self.reserve()
        self._result = self.ctx.client.effect_confirm(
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

    def fail(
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
            >>> reserved = effect.reserve()
            >>> effect.fail(error="card refused", reason="refused").status
            'failed'
        """
        if self._closed and self._result is not None:
            return self._result
        self.reserve()
        self._result = self.ctx.client.effect_fail(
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

    def _begin(self) -> EffectResult:
        """Reserve for one run of the call. The next run on this object asks the server again.

        A call in the block of the effect's own ``with`` is still the first one.
        """
        if self._closed or (self._begun and not self._in_block):
            self.reservation = None
        self._begun = True
        self._in_block = False
        return self.reserve()

    def call(self, func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """Note the call, make it, and note how it went.

        Args:
            func: The function that makes the call.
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
            >>> def send_mail(address):
            ...     return "mail-31"
            >>> effect = ctx.effect(
            ...     "receipt", "email", idempotency_key="order-1:receipt", external_id=str
            ... )
            >>> effect.call(send_mail, "ann@example.com")
            'mail-31'
        """
        reservation = self._begin()
        replayed, replay_value = resolve_effect_replay(reservation, self.replay)
        if replayed:
            return replay_value
        try:
            result = func(*args, **kwargs)
        except BaseException as exc:
            try:
                self.fail(error=str(exc), reason=exc.__class__.__name__)
            except BaseException as cleanup:
                raise_primary_with_cleanup(exc, exc.__traceback__, cleanup)
            raise
        self.confirm(external_id=self._resolve_external_id(result))
        return result

    def __call__(self, func: Callable[..., Any]) -> Callable[..., Any]:
        """Decorate a function, so that calling it goes through ``call``.

        Args:
            func: The function that makes the call.

        Returns:
            A function with the same arguments.
        """

        def wrapper(*args: Any, **kwargs: Any) -> Any:
            return self.call(func, *args, **kwargs)

        return wrapper

    def __enter__(self) -> WorkflowEffect:
        """Reserve the effect. When it was reserved before, the block does not run.

        ``replay`` is not used here: Python cannot leave a block out and go on after it.

        Raises:
            EffectAlreadyReservedError: An earlier attempt reserved it. Its ``reservation`` is
                the note. Catch it around the ``with`` to decide what to do.
        """
        resolve_effect_replay(self._begin(), None)
        self._in_block = True
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Confirm the effect, or note it as failed after an exception, unless you did."""
        self._in_block = False
        if self._closed:
            return
        if exc_type is None:
            self.confirm()
        else:
            try:
                self.fail(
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
        return max(int((time.perf_counter() - self._started_at) * 1000), 0)


class WorkflowContext(SyncDurableWorkflowContextMixin):
    """The one argument of a workflow handler: the Flow, and what you can do with it.

    Attributes:
        workflow: The workflow the handler belongs to.
        job: The Flow as it was claimed. After ``step`` or ``advance`` the one with the new
            lease.
        state_name: The state whose handler this is.
        flow: The client's Flow calls with this Flow's id, partition and lease filled in.
            See :class:`WorkflowFlowCommands`.

    Example:
        >>> ctx.id, ctx.type, ctx.payload
        ('order-1', 'order', b'3 books')
        >>> ctx.value("address").decode()
        '1 Main St'
    """

    __slots__ = (
        "_applied_step",
        "_governance_attributes",
        "_value_cache",
        "flow",
        "job",
        "state_name",
        "workflow",
    )

    def __init__(
        self,
        workflow: WorkflowHost,
        job: FlowRecord | ClaimedFlow,
        state_name: str,
    ) -> None:
        """Make a context. The worker does this; in a test use ``workflow.context(job)``.

        Args:
            workflow: The workflow the handler belongs to.
            job: The Flow, claimed.
            state_name: The state whose handler it is for.
        """
        self.workflow = workflow
        self.job = job
        self.state_name = state_name
        # The worker renews with this state's lease, also after a step to another.
        self._held_in = state_name
        self._active_lease_ms: int | None = None
        self._lease_listener: Callable[[int], None] | None = None
        self.flow = WorkflowFlowCommands(self)
        self._applied_step: AppliedWorkflowStep | None = None
        self._governance_attributes: dict[str, Any] = {}
        self._value_cache: dict[str, Any] = {}

    @property
    def client(self) -> FlowClient:
        """The client the workflow sends with, for calls about other things than this Flow."""
        return self.workflow.client

    @property
    def id(self) -> str:
        """The Flow's id."""
        return self.job.id

    @property
    def type(self) -> str:
        """The Flow's type."""
        return self.job.type or self.workflow.type

    @property
    def state(self) -> str:
        """``"running"``, because the Flow is claimed. The state it came from is ``run_state``."""
        return self.job.state

    @property
    def run_state(self) -> str | None:
        """The state the Flow was claimed from. ``None`` when the claim did not say it."""
        return self.job.run_state

    @property
    def logical_state(self) -> str:
        """The state whose handler this is. After ``step`` or ``advance`` it stays the same."""
        return self.state_name

    @property
    def partition_key(self) -> str | bytes | None:
        """The Flow's partition. ``None`` for a Flow created without one."""
        return self.job.partition_key

    @property
    def payload(self) -> Any:
        """The Flow's input, read back by the client's codec.

        ``None`` when the state has ``claim_payload=False``.
        """
        return self.job.payload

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

    def value(self, name: str, default: Any = None, *, local_cache: bool | None = None) -> Any:
        """Read one named value of the Flow.

        A value that came with the claim (``claim_values``) costs nothing. Another one costs a
        request, and two in a state with ``claim_record=False``.

        Args:
            name: The value's name.
            default: What to return when the Flow has no such value.
            local_cache: ``True`` keeps the value, so that reading it again in this handler
                sends nothing. The workflow's ``value_config`` decides when left out.

        Returns:
            The value, read back by the client's codec, or ``default``.

        Example:
            >>> ctx.value("address")
            b'1 Main St'
            >>> ctx.value("gift_note", "no note")
            'no note'
        """
        return self.value_many([name], local_cache=local_cache).get(name, default)

    def value_many(
        self, names: builtins.list[str], *, local_cache: bool | None = None
    ) -> dict[str, Any]:
        """Read several named values of the Flow, with one request for all that did not come along.

        Args:
            names: The values' names.
            local_cache: ``True`` keeps them, so that reading them again in this handler sends
                nothing. The workflow's ``value_config`` decides when left out.

        Returns:
            A dict by name. Names the Flow does not have are left out.

        Example:
            >>> ctx.value_many(["address", "gift_note"])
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
            values.update(self._load_values(missing))
        if use_local_cache:
            self._value_cache.update(values)
        return values

    def _load_values(self, names: builtins.list[str]) -> dict[str, Any]:
        value_refs: dict[str, Any] | None = self.value_refs
        if not isinstance(self.job, FlowRecord):
            # A small claim does not say which values the Flow has.
            record = self.client.get(self.id, partition_key=self.partition_key)
            value_refs = record.value_refs if record is not None else None
        found = references(names, value_refs)
        if not found:
            return {}
        refs = list(found.values())
        fetched = self.client.value_mget(refs, max_bytes=self._value_max_bytes())
        return dict(zip(found, fetched, strict=True))

    def _lease_ms(self, target_state: str | None = None) -> int:
        if target_state is not None:
            target_config = self.workflow._states.get(target_state)
            if target_config is not None and target_config.lease_ms is not None:
                return target_config.lease_ms
        if self._active_lease_ms is not None:
            return self._active_lease_ms
        if self._held_in in self.workflow._states:
            return self.workflow.lease_ms(self._held_in)
        return 30_000

    def _update_active_lease_ms(self, lease_ms: int) -> None:
        if type(lease_ms) is int and lease_ms > 0:
            self._active_lease_ms = lease_ms
            if self._lease_listener is not None:
                self._lease_listener(lease_ms)

    def _value_max_bytes(self) -> int | None:
        config = self.workflow._states.get(self.state_name)
        return None if config is None else config.value_max_bytes

    def budget(
        self,
        scope: str,
        amount: int,
        *,
        limit: int | None = None,
        window_ms: int | None = None,
        usage_key: str = "amount",
        attribute_prefix: str = "governance_budget",
    ) -> WorkflowBudget:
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
            A :class:`WorkflowBudget` for ``~with``. Nothing is reserved before
            that.

        Example:
            >>> with ctx.budget("tokens:ann", 1_000, limit=50_000, window_ms=86_400_000) as budget:
            ...     tokens_used = 700
            ...     left = budget.commit(tokens_used).remaining
            >>> left
            49300
        """
        return WorkflowBudget(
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
    ) -> WorkflowEffect:
        """Do something in the outside world at most once, such as a payment or an e-mail.

        The server notes the call before you make it and its outcome afterwards. When the
        worker dies in between, the next attempt finds the note and does not make the call
        again: it raises ``EffectAlreadyReservedError``, or calls ``replay``. The same
        happens after a call that failed, so a retry of the Flow needs a ``replay`` that
        looks at the note's ``status`` and makes the call when it is safe to. With
        ``with`` there is no ``replay``: catch the error around it.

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
            A :class:`WorkflowEffect`. Use ``call``, decorate a function with it, or use it with
            ``with``.

        Example:
            >>> def charge_card(cents):
            ...     return {"id": "pay-88", "cents": cents}
            >>> effect = ctx.effect(
            ...     "charge",
            ...     "payment",
            ...     idempotency_key="order-1:charge",
            ...     external_id=lambda paid: paid["id"],
            ... )
            >>> effect.call(charge_card, 1_250)
            {'id': 'pay-88', 'cents': 1250}
            >>> client.effect_get("order-1", "charge", partition_key="shop").external_id
            'pay-88'
        """
        return WorkflowEffect(
            self,
            effect_key,
            effect_type,
            operation_digest=operation_digest,
            idempotency_key=idempotency_key,
            governance_scope=governance_scope,
            external_id=external_id,
            replay=replay,
        )

    def _state_budget(self, policy: BudgetPolicy | None) -> WorkflowBudget | None:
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
    def version(self) -> int:
        """A number that grows with each change of the Flow. 0 when the claim did not say it."""
        return getattr(self.job, "version", 0)

    @property
    def parent_flow_id(self) -> str | None:
        """The id of the Flow that started this one. ``None`` when there is none or the claim did
        not say it.
        """
        return getattr(self.job, "parent_flow_id", None)

    @property
    def root_flow_id(self) -> str | None:
        """The id of the Flow it all began with. ``None`` when the claim did not say it."""
        return getattr(self.job, "root_flow_id", None)

    @property
    def correlation_id(self) -> str | None:
        """Your own id for what belongs together. ``None`` when there is none or the claim did not
        say it.
        """
        return getattr(self.job, "correlation_id", None)

    @property
    def now_ms(self) -> int:
        """The time now, in milliseconds since 1970, for ``run_at_ms`` and the like."""
        return int(time.time() * 1000)
