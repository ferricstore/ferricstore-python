"""How a workflow starts new Flows."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from ferricstore.async_client_core import AsyncFlowClient
from ferricstore.async_producer import AsyncProducerLoop
from ferricstore.types import CreateItem
from ferricstore.worker_core import AsyncWorkerInvocationTracker
from ferricstore.workflow_core import pop_workflow_partition_key


class _AsyncWorkflowProducerMixin:
    """Producer and signal surface for the managed async workflow runtime."""

    client: AsyncFlowClient
    type: str
    initial_state: str
    partition_by: Sequence[str]
    _ensure_open: Callable[[], None]
    _invocations: AsyncWorkerInvocationTracker
    _producer_loop: AsyncProducerLoop | None

    async def enqueue(
        self,
        id: str,
        *,
        payload: Any = None,
        max_active_ms: int | float | str | None = None,
        **attrs: Any,
    ) -> Any:
        """Start a new Flow of this workflow.

        The same as ``start_flow``, with the name that queues use.

        Args:
            id: The Flow's id. The same id again is refused, so a call you repeat does not
                start it twice.
            payload: The input for the handlers, run through the client's codec.
            max_active_ms: Give up on it this many milliseconds from now, or
                ``"infinity"``.
            **attrs: The facts named in ``partition_by``, and anything else
                ``AsyncFlowClient.enqueue`` takes, such as ``partition_key`` or ``run_at_ms``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowAlreadyExistsError: There is a Flow with this id.
            KeyError: A fact named in ``partition_by`` is missing.

        Example:
            Remind a customer tomorrow:

            >>> import time
            >>> from ferricstore import AsyncWorkflowClient
            >>> carts = AsyncWorkflowClient(client).workflow(type="cart", initial_state="remind")
            >>> tomorrow = int(time.time() * 1000) + 24 * 60 * 60 * 1000
            >>> await carts.enqueue("cart-7", payload="ann@example.com", run_at_ms=tomorrow)
            b'OK'
        """
        self._ensure_open()
        if max_active_ms is not None:
            attrs["max_active_ms"] = max_active_ms
        partition_key = pop_workflow_partition_key(attrs, self.partition_by)
        state = attrs.pop("state", self.initial_state)
        return_record = attrs.pop("return_record", False)

        async def send(client: AsyncFlowClient) -> Any:
            return await client.enqueue(
                id,
                type=self.type,
                state=state,
                payload=payload,
                partition_key=partition_key,
                return_record=return_record,
                **attrs,
            )

        return await self._invocations.run_while_open(
            lambda: self._run_producer(send),
            closed_message="workflow is closed",
        )

    async def start_flow(
        self,
        id: str,
        *,
        payload: Any = None,
        max_active_ms: int | float | str | None = None,
        **attrs: Any,
    ) -> Any:
        """Start a new Flow of this workflow.

        Args:
            id: The Flow's id. Choose one that names the work, such as ``"order-42"``: the
                same id again is refused, so a call you repeat does not start it twice.
            payload: The input for the handlers, run through the client's codec.
            max_active_ms: Give up on it this many milliseconds from now, or
                ``"infinity"``.
            **attrs: The facts named in ``partition_by``, and anything else
                ``AsyncFlowClient.enqueue`` takes, such as ``partition_key``, ``run_at_ms``,
                ``attributes`` or ``state``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowAlreadyExistsError: There is a Flow with this id.
            KeyError: A fact named in ``partition_by`` is missing.

        Example:
            >>> from ferricstore import AsyncWorkflowClient
            >>> orders = AsyncWorkflowClient(client).workflow(
            ...     type="order", initial_state="charge", partition_by=["customer"]
            ... )
            >>> await orders.start_flow("order-1", payload="3 books", customer="ann")
            b'OK'
        """
        return await self.enqueue(
            id,
            payload=payload,
            max_active_ms=max_active_ms,
            **attrs,
        )

    async def signal(self, id: str, **kwargs: Any) -> Any:
        """Tell a waiting Flow that something happened, such as "paid" or "approved".

        Args:
            id: The Flow's id.
            **kwargs: What ``AsyncFlowClient.signal`` takes: ``signal``, ``transition_to``,
                ``if_state``, ``partition_key``, ``idempotency_key`` and others.

        Returns:
            What ``AsyncFlowClient.signal`` returns.

        Raises:
            FlowNotFoundError: There is no such Flow in this partition.

        Example:
            >>> from ferricstore import AsyncWorkflowClient
            >>> orders = AsyncWorkflowClient(client).workflow(type="order", initial_state="unpaid")
            >>> await orders.start_flow("order-1")
            b'OK'
            >>> answer = await orders.signal(
            ...     "order-1", signal="paid", if_state="unpaid", transition_to="ship"
            ... )
            >>> (await client.get("order-1")).state
            'ship'
        """
        self._ensure_open()
        return await self._invocations.run_while_open(
            lambda: self.client.signal(id, **kwargs),
            closed_message="workflow is closed",
        )

    async def flow_signal(self, id: str, **kwargs: Any) -> Any:
        """The same as ``signal``.

        Args:
            id: The Flow's id.
            **kwargs: What ``AsyncFlowClient.signal`` takes.

        Returns:
            What ``signal`` returns.

        Example:
            >>> from ferricstore import AsyncWorkflowClient
            >>> orders = AsyncWorkflowClient(client).workflow(type="order", initial_state="unpaid")
            >>> await orders.start_flow("order-1")
            b'OK'
            >>> answer = await orders.flow_signal(
            ...     "order-1", signal="paid", if_state="unpaid", transition_to="ship"
            ... )
        """
        return await self.signal(id, **kwargs)

    async def enqueue_many(
        self,
        items: Sequence[CreateItem | tuple[str, Any] | str],
        *,
        max_active_ms: int | float | str | None = None,
        **attrs: Any,
    ) -> Any:
        """Start many Flows of this workflow with one request.

        Args:
            items: One :class:`CreateItem`, ``(id, payload)`` or id for each.
            max_active_ms: Give up on them this many milliseconds from now, or
                ``"infinity"``.
            **attrs: The facts named in ``partition_by``, and anything else
                ``AsyncFlowClient.create_many`` takes, for all of them.

        Returns:
            One answer for each, in the same order: ``b"OK"``, or ``[b"error", reason]`` for
            one that was refused. With ``independent=False`` one ``b"OK"`` for all.

        Example:
            >>> from ferricstore import AsyncWorkflowClient
            >>> orders = AsyncWorkflowClient(client).workflow(type="order", initial_state="charge")
            >>> await orders.enqueue_many([("order-1", "book"), ("order-2", "pen")])
            [b'OK', b'OK']
        """
        self._ensure_open()
        if max_active_ms is not None:
            attrs["max_active_ms"] = max_active_ms
        partition_key = pop_workflow_partition_key(attrs, self.partition_by)
        state = attrs.pop("state", self.initial_state)
        independent = attrs.pop("independent", True)
        create_items = [
            item
            if isinstance(item, CreateItem)
            else CreateItem(item[0], item[1])
            if isinstance(item, tuple)
            else CreateItem(item)
            for item in items
        ]

        async def send(client: AsyncFlowClient) -> Any:
            return await client.enqueue_many(
                create_items,
                type=self.type,
                state=state,
                partition_key=partition_key,
                independent=independent,
                **attrs,
            )

        return await self._invocations.run_while_open(
            lambda: self._run_producer(send),
            closed_message="workflow is closed",
        )

    async def _run_producer(self, send: Callable[[AsyncFlowClient], Awaitable[Any]]) -> Any:
        producer_loop = self._producer_loop
        if producer_loop is None:
            return await send(self.client)
        return await producer_loop.run(send)
