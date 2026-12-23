from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable, Sequence
from typing import Any

from ferricstore.errors import FerricStoreError
from ferricstore.protocol_constants import (
    _FLAG_CUSTOM_PAYLOAD,
    _OP_FLOW_PUSH_CREDIT,
    _OP_FLOW_PUSH_SUBSCRIBE,
    _OP_FLOW_PUSH_UNSUBSCRIBE,
)
from ferricstore.protocol_flow_codec import (
    _compact_flow_push_credit_payload,
    _compact_flow_push_subscribe_payload,
    _compact_flow_push_unsubscribe_payload,
)
from ferricstore.protocol_push import (
    adapter_supports_flow_push,
    build_push_claim_payload,
    require_push_preference,
)


def async_push_registry(adapter: Any) -> dict[int, asyncio.Queue[tuple[str, Any]]]:
    subs = getattr(adapter, "_push_subscriptions", None)
    if subs is None:
        subs = {}
        adapter._push_subscriptions = subs
    return subs


def async_dispatch_push_batch(adapter: Any, value: Any) -> None:
    if not isinstance(value, tuple) or len(value) != 3:
        return
    sub_id, kind, payload = value
    subs = async_push_registry(adapter)
    inbox = subs.pop(sub_id, None) if kind == "terminated" else subs.get(sub_id)
    if inbox is not None:
        inbox.put_nowait((kind, payload))


def async_fail_push_subscriptions(adapter: Any, exc: BaseException) -> None:
    subs = getattr(adapter, "_push_subscriptions", None)
    if not subs:
        return
    inboxes = list(subs.values())
    subs.clear()
    for inbox in inboxes:
        inbox.put_nowait(("closed", exc))


async def async_open_push_subscription(
    adapter: Any,
    *,
    flow_type: str,
    worker: str,
    initial_credits: int,
    max_batch: int = 32,
    state: str | None = None,
    lease_ms: int = 30_000,
    partition_key: str | bytes | None = None,
    partition_keys: Sequence[str | bytes] | None = None,
    return_mode: str = "JOBS_COMPACT",
    reclaim_expired: bool = False,
    reclaim_ratio: int = 25,
    priority: int | None = None,
    prefer_partitions: Sequence[str | bytes] | None = None,
    prefer_window_ms: int | None = None,
    decoder: Callable[[list[list[Any]]], Any] | None = None,
) -> AsyncFlowPushSubscription:
    claim_payload = build_push_claim_payload(
        flow_type=flow_type,
        worker=worker,
        max_batch=max_batch,
        state=state,
        lease_ms=lease_ms,
        partition_key=partition_key,
        partition_keys=partition_keys,
        return_mode=return_mode,
        reclaim_expired=reclaim_expired,
        reclaim_ratio=reclaim_ratio,
        priority=priority,
        prefer_partitions=prefer_partitions,
        prefer_window_ms=prefer_window_ms,
    )
    await adapter._ensure_connected()
    if not adapter_supports_flow_push(adapter):
        raise FerricStoreError("server does not support flow_push_batch_v1")
    require_push_preference(adapter, claim_payload)
    sub_id = int(getattr(adapter, "_push_subscription_seq", 0)) + 1
    adapter._push_subscription_seq = sub_id
    body = _compact_flow_push_subscribe_payload(sub_id, initial_credits, max_batch, claim_payload)
    if body is None:
        raise ValueError("invalid flow push subscribe parameters")
    inbox: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
    subs = async_push_registry(adapter)
    subs[sub_id] = inbox
    lane_id = 1
    try:
        response = await adapter._request(
            _OP_FLOW_PUSH_SUBSCRIBE,
            lane_id,
            body,
            _FLAG_CUSTOM_PAYLOAD,
        )
        adapter._response_value(response)
    except Exception:
        subs.pop(sub_id, None)
        raise
    return AsyncFlowPushSubscription(adapter, sub_id, lane_id, inbox, decoder=decoder)


class AsyncFlowPushSubscription:
    """Credit-based push subscription backed by an `AsyncProtocolAdapter` (ADR-037)."""

    def __init__(
        self,
        adapter: Any,
        subscription_id: int,
        lane_id: int,
        inbox: asyncio.Queue[tuple[str, Any]],
        *,
        decoder: Callable[[list[list[Any]]], Any] | None = None,
    ) -> None:
        self._adapter = adapter
        self.subscription_id = subscription_id
        self._lane_id = lane_id
        self._inbox = inbox
        self._decoder = decoder
        self._closed = False

    @property
    def closed(self) -> bool:
        return self._closed

    async def recv(self, timeout: float | None = None) -> Any | None:
        if self._closed and self._inbox.empty():
            raise FerricStoreError("flow push subscription is closed")
        try:
            if timeout is None:
                kind, payload = await self._inbox.get()
            else:
                kind, payload = await asyncio.wait_for(self._inbox.get(), timeout)
        except asyncio.TimeoutError:
            return None
        if kind == "jobs":
            return self._decoder(payload) if self._decoder is not None else payload
        self._closed = True
        if isinstance(payload, BaseException):
            raise payload
        raise FerricStoreError(str(payload))

    async def grant_credits(self, credits: int, *, no_reply: bool = True) -> None:
        if self._closed:
            raise FerricStoreError("flow push subscription is closed")
        if credits <= 0:
            return
        body = _compact_flow_push_credit_payload(self.subscription_id, credits)
        if no_reply:
            await self._adapter._send_no_reply(
                _OP_FLOW_PUSH_CREDIT,
                self._lane_id,
                body,
                _FLAG_CUSTOM_PAYLOAD,
            )
            return
        response = await self._adapter._request(
            _OP_FLOW_PUSH_CREDIT,
            self._lane_id,
            body,
            _FLAG_CUSTOM_PAYLOAD,
        )
        self._adapter._response_value(response)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._adapter._unregister_push_subscription(self.subscription_id)
        body = _compact_flow_push_unsubscribe_payload(self.subscription_id)
        with contextlib.suppress(Exception):
            response = await self._adapter._request(
                _OP_FLOW_PUSH_UNSUBSCRIBE,
                self._lane_id,
                body,
                _FLAG_CUSTOM_PAYLOAD,
            )
            self._adapter._response_value(response)

    async def __aenter__(self) -> AsyncFlowPushSubscription:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()


__all__ = [
    "AsyncFlowPushSubscription",
    "async_dispatch_push_batch",
    "async_fail_push_subscriptions",
    "async_open_push_subscription",
    "async_push_registry",
]
