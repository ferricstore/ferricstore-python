"""Wake-ups: the server says when Flows are ready, so that a worker need not ask."""

from __future__ import annotations

import threading
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from ferricstore.protocol_common import _flow_wake_payload
from ferricstore.protocol_constants import (
    _OP_SUBSCRIBE_EVENTS,
    _USE_ADAPTER_TIMEOUT,
    ProtocolResponse,
)


class SyncProtocolSubscriptionMixin:
    """Reconnect-stable Flow wake subscriptions for a sync transport host."""

    if TYPE_CHECKING:
        _flow_wake_subscriptions: list[dict[str, Any]]
        _subscription_lock: threading.Lock

        def _request(
            self,
            opcode: int,
            lane_id: int,
            payload: dict[str, Any] | bytes,
            flags: int = 0,
            *,
            timeout: float | object | None = _USE_ADAPTER_TIMEOUT,
            exact_lane: bool = False,
            expected_collection_items: int | None = None,
        ) -> ProtocolResponse: ...

        def _response_value(self, response: ProtocolResponse) -> Any: ...

    def subscribe_flow_wake(
        self,
        type: str,
        *,
        state: str | None = None,
        states: list[str] | None = None,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        priority: int | None = None,
        limit: int | None = None,
    ) -> Any:
        """Ask the server to say when Flows are ready, and read that with ``wait_event``.

        An event is only a hint: claim afterwards. ``FlowClient.subscribe_flow_wake`` is the same.
        Kept for compatibility: ferricstore2 does not support it. Use ``block_ms`` on a claim,
        or a push subscription.

        One adapter has one such request: a new call replaces the old one. After a lost
        connection it is made again by itself.

        Args:
            type: The type of Flow.
            state: Only this state.
            states: Only these states. Give this or ``state``.
            partition_key: Only this partition.
            partition_keys: Only these partitions. Give this or ``partition_key``.
            priority: Only this priority, 0 to 2. Every one when left out.
            limit: How many ready Flows you can take. The server stops telling you after
                that many, until you subscribe again.

        Returns:
            What the server subscribed.

        Raises:
            FerricStoreError: The server does not know wake-ups, or the connection is closed.

        Example:
            Be told as soon as an order waits::

                from ferricstore import ProtocolAdapter

                adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
                adapter.subscribe_flow_wake("order", state="queued", limit=10)
                event = adapter.wait_event(timeout=30)
        """
        payload = _flow_wake_payload(
            type,
            state=state,
            states=states,
            partition_key=partition_key,
            partition_keys=partition_keys,
            priority=priority,
            limit=limit,
        )
        response = self._request(
            _OP_SUBSCRIBE_EVENTS,
            0,
            payload,
        )
        value = self._response_value(response)
        self.register_flow_wake_subscription(
            type,
            state=state,
            states=states,
            partition_key=partition_key,
            partition_keys=partition_keys,
            priority=priority,
            limit=limit,
        )
        return value

    def register_flow_wake_subscription(
        self,
        type: str,
        *,
        state: str | None = None,
        states: list[str] | None = None,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        priority: int | None = None,
        limit: int | None = None,
    ) -> None:
        """Remember what to ask for the next time a connection opens, without asking now.

        The pools use it for connections that are not open yet. In a program
        ``subscribe_flow_wake`` is enough: it asks now and remembers too.

        Args:
            type: The type of Flow.
            state: Only this state.
            states: Only these states. Give this or ``state``.
            partition_key: Only this partition.
            partition_keys: Only these partitions. Give this or ``partition_key``.
            priority: Only this priority, 0 to 2. Every one when left out.
            limit: How many ready Flows you can take. The server stops telling you after
                that many, until you subscribe again.

        Example:
            Ask on every connection that opens from now on::

                from ferricstore import ProtocolAdapter

                adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
                adapter.register_flow_wake_subscription("order", state="queued", limit=10)
        """
        payload = _flow_wake_payload(
            type,
            state=state,
            states=states,
            partition_key=partition_key,
            partition_keys=partition_keys,
            priority=priority,
            limit=limit,
        )
        with self._subscription_lock:
            self._flow_wake_subscriptions[:] = [payload]


class AsyncProtocolSubscriptionMixin:
    """Reconnect-stable Flow wake subscriptions for an async transport host."""

    if TYPE_CHECKING:
        _flow_wake_subscriptions: list[dict[str, Any]]

        async def _request(
            self,
            opcode: int,
            lane_id: int,
            payload: dict[str, Any] | bytes,
            flags: int = 0,
            *,
            timeout: float | object | None = _USE_ADAPTER_TIMEOUT,
            exact_lane: bool = False,
            expected_collection_items: int | None = None,
        ) -> ProtocolResponse: ...

        def _response_value(self, response: ProtocolResponse) -> Any: ...

    async def subscribe_flow_wake(
        self,
        type: str,
        *,
        state: str | None = None,
        states: list[str] | None = None,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        priority: int | None = None,
        limit: int | None = None,
    ) -> Any:
        """Ask the server to say when Flows are ready, and read that with ``wait_event``.

        An event is only a hint: claim afterwards. ``FlowClient.subscribe_flow_wake`` is the same.
        Kept for compatibility: ferricstore2 does not support it. Use ``block_ms`` on a claim,
        or a push subscription.

        One adapter has one such request: a new call replaces the old one. After a lost
        connection it is made again by itself.

        Args:
            type: The type of Flow.
            state: Only this state.
            states: Only these states. Give this or ``state``.
            partition_key: Only this partition.
            partition_keys: Only these partitions. Give this or ``partition_key``.
            priority: Only this priority, 0 to 2. Every one when left out.
            limit: How many ready Flows you can take. The server stops telling you after
                that many, until you subscribe again.

        Returns:
            What the server subscribed.

        Raises:
            FerricStoreError: The server does not know wake-ups, or the connection is closed.

        Example:
            Be told as soon as an order waits::

                from ferricstore import AsyncProtocolAdapter

                adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
                await adapter.subscribe_flow_wake("order", state="queued", limit=10)
                event = await adapter.wait_event(timeout=30)
        """
        payload = _flow_wake_payload(
            type,
            state=state,
            states=states,
            partition_key=partition_key,
            partition_keys=partition_keys,
            priority=priority,
            limit=limit,
        )
        response = await self._request(
            _OP_SUBSCRIBE_EVENTS,
            0,
            payload,
        )
        value = self._response_value(response)
        self.register_flow_wake_subscription(
            type,
            state=state,
            states=states,
            partition_key=partition_key,
            partition_keys=partition_keys,
            priority=priority,
            limit=limit,
        )
        return value

    def register_flow_wake_subscription(
        self,
        type: str,
        *,
        state: str | None = None,
        states: list[str] | None = None,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        priority: int | None = None,
        limit: int | None = None,
    ) -> None:
        """Remember what to ask for the next time a connection opens, without asking now.

        The pools use it for connections that are not open yet. In a program
        ``subscribe_flow_wake`` is enough: it asks now and remembers too.

        Args:
            type: The type of Flow.
            state: Only this state.
            states: Only these states. Give this or ``state``.
            partition_key: Only this partition.
            partition_keys: Only these partitions. Give this or ``partition_key``.
            priority: Only this priority, 0 to 2. Every one when left out.
            limit: How many ready Flows you can take. The server stops telling you after
                that many, until you subscribe again.

        Example:
            Ask on every connection that opens from now on::

                from ferricstore import AsyncProtocolAdapter

                adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
                adapter.register_flow_wake_subscription("order", state="queued", limit=10)
        """
        payload = _flow_wake_payload(
            type,
            state=state,
            states=states,
            partition_key=partition_key,
            partition_keys=partition_keys,
            priority=priority,
            limit=limit,
        )
        self._flow_wake_subscriptions[:] = [payload]


__all__ = ["AsyncProtocolSubscriptionMixin", "SyncProtocolSubscriptionMixin"]
