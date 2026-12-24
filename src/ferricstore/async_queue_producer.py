"""Creating Flows through an ``async`` queue."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from ferricstore.async_client_core import AsyncFlowClient
from ferricstore.async_producer import AsyncProducerLoop
from ferricstore.types import CreateItem
from ferricstore.worker_core import AsyncWorkerInvocationTracker


class _AsyncQueueProducerMixin:
    """Producer commands shared by the managed async queue runtime."""

    client: AsyncFlowClient
    type: str
    state: str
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
        """Put one piece of work in this worker's queue, for example from inside a handler.

        Args:
            id: The Flow's id. The same id again is refused.
            payload: The input for the handler, run through the client's codec.
            max_active_ms: Give up on it this many milliseconds from now, or
                ``"infinity"``.
            **attrs: Anything else ``create`` takes, such as ``run_at_ms``. A Flow with a
                ``partition_key`` is not seen by this worker.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowAlreadyExistsError: There is a Flow with this id.

        Example:
            >>> from ferricstore import AsyncQueueFlow
            >>> pages = AsyncQueueFlow(client, type="crawl")
            >>> await pages.enqueue("https://example.com/")
            b'OK'
            >>> await pages.close()
        """
        if max_active_ms is not None:
            attrs["max_active_ms"] = max_active_ms
        state = attrs.pop("state", self.state)
        partition_key = attrs.pop("partition_key", None)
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
            closed_message="queue flow is closed",
        )

    async def signal(self, id: str, **kwargs: Any) -> Any:
        """Send a signal to a Flow: the same as ``AsyncFlowClient.signal``.

        Args:
            id: The Flow's id.
            **kwargs: What ``signal`` takes: ``signal`` (its name) and more.

        Returns:
            What ``signal`` returns.

        Raises:
            FlowNotFoundError: There is no such Flow.

        Example:
            ::

                await pages.signal("https://example.com/", signal="recrawl")
        """
        return await self._invocations.run_while_open(
            lambda: self.client.signal(id, **kwargs),
            closed_message="queue flow is closed",
        )

    async def flow_signal(self, id: str, **kwargs: Any) -> Any:
        """The same as ``signal``, under its older name.

        Args:
            id: The Flow's id.
            **kwargs: What ``signal`` takes.

        Returns:
            What ``signal`` returns.

        Example:
            ::

                await pages.flow_signal("https://example.com/", signal="recrawl")
        """
        return await self.signal(id, **kwargs)

    async def enqueue_many(
        self,
        items: Sequence[CreateItem | tuple[str, Any] | str],
        *,
        max_active_ms: int | float | str | None = None,
        **attrs: Any,
    ) -> Any:
        """Put many pieces of work in this worker's queue with one request.

        Args:
            items: One :class:`CreateItem`, ``(id, payload)`` or id for each.
            max_active_ms: Give up on them this many milliseconds from now, or
                ``"infinity"``.
            **attrs: Anything else ``create_many`` takes, for all of them.

        Returns:
            One answer per item, in the same order: ``b"OK"``, or ``[b"error", reason]``
            for one that was refused.

        Example:
            >>> from ferricstore import AsyncQueueFlow
            >>> pages = AsyncQueueFlow(client, type="crawl")
            >>> await pages.enqueue_many(["https://example.com/a", "https://example.com/b"])
            [b'OK', b'OK']
            >>> await pages.close()
        """
        if max_active_ms is not None:
            attrs["max_active_ms"] = max_active_ms
        state = attrs.pop("state", self.state)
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
                independent=independent,
                **attrs,
            )

        return await self._invocations.run_while_open(
            lambda: self._run_producer(send),
            closed_message="queue flow is closed",
        )

    async def _run_producer(self, send: Callable[[AsyncFlowClient], Awaitable[Any]]) -> Any:
        producer_loop = self._producer_loop
        if producer_loop is None:
            return await send(self.client)
        return await producer_loop.run(send)
