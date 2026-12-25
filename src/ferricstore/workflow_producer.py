"""How a workflow starts new Flows."""

from __future__ import annotations

import builtins
from collections.abc import Sequence
from typing import Any

from ferricstore.client_core import FlowClient
from ferricstore.types import CreateItem, FlowRecord
from ferricstore.workflow_core import pop_workflow_partition_key, workflow_partition_key


class _WorkflowProducerMixin:
    """Creation and routing surface shared by typed workflow runtimes."""

    client: FlowClient
    type: str
    initial_state: str
    partition_by: Sequence[str]

    def create(
        self,
        id: str,
        *,
        payload: Any = None,
        max_active_ms: int | float | str | None = None,
        **attrs: Any,
    ) -> FlowRecord | bytes:
        """Start a new Flow of this workflow.

        Args:
            id: The Flow's id. Choose one that names the work, such as ``"order-42"``: the
                same id again is refused, so a call you repeat does not start it twice.
            payload: The input for the handlers, run through the client's codec.
            max_active_ms: Give up on it this many milliseconds from now, or
                ``"infinity"``.
            **attrs: The facts named in ``partition_by``, and anything else
                ``FlowClient.create`` takes, such as ``partition_key``, ``run_at_ms``,
                ``attributes`` or ``state``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowAlreadyExistsError: There is a Flow with this id.
            KeyError: A fact named in ``partition_by`` is missing.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> orders = WorkflowClient(client).workflow(
            ...     type="order", initial_state="charge", partition_by=["customer"]
            ... )
            >>> orders.create("order-1", payload="3 books", customer="ann")
            b'OK'
        """
        if max_active_ms is not None:
            attrs["max_active_ms"] = max_active_ms
        partition_key = self._resolve_partition_key(attrs)
        return self.client.create(
            id,
            type=self.type,
            state=attrs.pop("state", self.initial_state),
            payload=payload,
            partition_key=partition_key,
            **attrs,
        )

    def enqueue(
        self,
        id: str,
        *,
        payload: Any = None,
        max_active_ms: int | float | str | None = None,
        **attrs: Any,
    ) -> FlowRecord | bytes:
        """Start a new Flow of this workflow.

        Args:
            id: The Flow's id. The same id again is refused, so a call you repeat does not
                start it twice.
            payload: The input for the handlers, run through the client's codec.
            max_active_ms: Give up on it this many milliseconds from now, or
                ``"infinity"``.
            **attrs: The facts named in ``partition_by``, and anything else
                ``FlowClient.enqueue`` takes, such as ``partition_key``, ``run_at_ms`` or
                ``correlation_id``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowAlreadyExistsError: There is a Flow with this id.
            KeyError: A fact named in ``partition_by`` is missing.

        Example:
            Remind a customer tomorrow:

            >>> import time
            >>> from ferricstore import WorkflowClient
            >>> carts = WorkflowClient(client).workflow(type="cart", initial_state="remind")
            >>> tomorrow = int(time.time() * 1000) + 24 * 60 * 60 * 1000
            >>> carts.enqueue("cart-7", payload="ann@example.com", run_at_ms=tomorrow)
            b'OK'
        """
        if max_active_ms is not None:
            attrs["max_active_ms"] = max_active_ms
        partition_key = self._resolve_partition_key(attrs)
        return self.client.enqueue(
            id,
            type=self.type,
            state=attrs.pop("state", self.initial_state),
            payload=payload,
            partition_key=partition_key,
            **attrs,
        )

    def start_and_claim(
        self,
        id: str,
        *,
        worker: str,
        payload: Any = None,
        initial_state: str | None = None,
        max_active_ms: int | float | str | None = None,
        **attrs: Any,
    ) -> FlowRecord:
        """Start a new Flow and hold it at once, in one request.

        Use it when you do the first step yourself, right now, but want the server to give
        the Flow to a worker when you crash. Then hand it to ``handle``, or finish it with
        ``client.transition`` and the like.

        Args:
            id: The Flow's id.
            worker: Your name, up to 256 bytes. It shows as the Flow's ``lease_owner``.
            payload: The input for the handlers, run through the client's codec.
            initial_state: The state it starts in. The workflow's when left out.
            max_active_ms: Give up on it this many milliseconds from now, or
                ``"infinity"``.
            **attrs: The facts named in ``partition_by``, and anything else
                ``FlowClient.start_and_claim`` takes, such as ``lease_ms``.

        Returns:
            The Flow with your lease, a :class:`FlowRecord`. Its ``payload`` is ``None``: you
            have it already.

        Raises:
            FlowAlreadyExistsError: There is a Flow with this id.

        Example:
            Charge while the customer waits, and leave the shipping to a worker:

            >>> from ferricstore import WorkflowClient, transition
            >>> orders = WorkflowClient(client).workflow(type="order", initial_state="charge")
            >>> @orders.state("charge")
            ... def charge(ctx):
            ...     return transition("ship")
            >>> order = orders.start_and_claim("order-1", worker="web-1", payload="3 books")
            >>> orders.handle(order)
            b'OK'
            >>> client.get("order-1").state
            'ship'
        """
        if max_active_ms is not None:
            attrs["max_active_ms"] = max_active_ms
        partition_key = self._resolve_partition_key(attrs)
        return self.client.start_and_claim(
            id,
            type=self.type,
            initial_state=self.initial_state if initial_state is None else initial_state,
            worker=worker,
            payload=payload,
            partition_key=partition_key,
            **attrs,
        )

    def create_many(
        self,
        partition_key: str | bytes | None,
        items: builtins.list[CreateItem],
        *,
        max_active_ms: int | float | str | None = None,
        **attrs: Any,
    ) -> builtins.list[FlowRecord]:
        """Start many Flows of this workflow with one request.

        Args:
            partition_key: The partition for all of them. ``None`` uses the facts named in
                ``partition_by``, and without those the server chooses one for each.
            items: One :class:`CreateItem` for each.
            max_active_ms: Give up on them this many milliseconds from now, or
                ``"infinity"``.
            **attrs: The facts named in ``partition_by``, and anything else
                ``FlowClient.create_many`` takes, for all of them, such as
                ``independent=True``.

        Returns:
            ``b"OK"`` when all were accepted. With ``independent=True`` one answer for each.

        Raises:
            FlowAlreadyExistsError: One of the ids is taken. None of the Flows is started
                then, unless you gave ``independent=True``.
            KeyError: A fact named in ``partition_by`` is missing, and there is a Flow
                without a partition of its own.

        Example:
            >>> from ferricstore import CreateItem, WorkflowClient
            >>> orders = WorkflowClient(client).workflow(
            ...     type="order", initial_state="charge", partition_by=["customer"]
            ... )
            >>> of_ann = orders.partition_key({"customer": "ann"})
            >>> orders.create_many(
            ...     of_ann, [CreateItem("order-1", "book"), CreateItem("order-2", "pen")]
            ... )
            b'OK'
        """
        if max_active_ms is not None:
            attrs["max_active_ms"] = max_active_ms
        if partition_key is None and any(item.partition_key is None for item in items):
            partition_key = self._resolve_partition_key(attrs)
        return self.client.create_many(
            partition_key,
            items,
            type=self.type,
            state=attrs.pop("state", self.initial_state),
            **attrs,
        )

    def partition_key(self, attrs: dict[str, Any]) -> str | bytes | None:
        """The partition that ``partition_by`` gives for these facts.

        You need it to read or claim the Flows of, for example, one customer.

        Args:
            attrs: The facts, with one for each name in ``partition_by``.

        Returns:
            The partition key, or ``None`` when the workflow has no ``partition_by``.

        Raises:
            KeyError: A fact named in ``partition_by`` is missing.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> orders = WorkflowClient(client).workflow(type="order", partition_by=["customer"])
            >>> orders.partition_key({"customer": "ann"})
            'fpk:3:ann'
        """
        return workflow_partition_key(attrs, self.partition_by)

    def _resolve_partition_key(self, attrs: dict[str, Any]) -> str | bytes | None:
        return pop_workflow_partition_key(
            attrs,
            self.partition_by,
            resolver=self.partition_key,
        )
