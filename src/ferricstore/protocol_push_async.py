"""Push subscriptions of the asyncio client: the server sends Flows without being asked."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable, Sequence
from typing import Any

from ferricstore.claim_preference import (
    _validate_window,
    max_preferred_partitions_for_states,
    validate_prefer_states,
)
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
from ferricstore.temporary_login import (
    LoginExpiringCallback,
    LoginExpiringEvent,
    _validate_optional_login_expiring_callback,
)
from ferricstore.worker_heartbeat import (
    WorkerHeartbeatResult,
    WorkerPoolConfig,
    translate_worker_heartbeat_error,
    worker_heartbeat_args,
    worker_leave_args,
)
from ferricstore.worker_login import AsyncLoginKeeper
from ferricstore.worker_pool_runtime import (
    AsyncWorkerPoolKeeper,
    validate_worker_pool_option,
)


def async_push_registry(adapter: Any) -> dict[int, asyncio.Queue[tuple[str, Any]]]:
    """Get the inboxes of a connection's push subscriptions, made when missing."""
    subs = getattr(adapter, "_push_subscriptions", None)
    if subs is None:
        subs = {}
        adapter._push_subscriptions = subs
    return subs


def async_dispatch_push_batch(adapter: Any, value: Any) -> None:
    """Put Flows the server pushed into the inbox of their subscription."""
    if not isinstance(value, tuple) or len(value) != 3:
        return
    sub_id, kind, payload = value
    subs = async_push_registry(adapter)
    inbox = subs.pop(sub_id, None) if kind == "terminated" else subs.get(sub_id)
    if inbox is not None:
        inbox.put_nowait((kind, payload))


def async_unregister_push_subscription(adapter: Any, subscription_id: int) -> None:
    """Forget an async push subscription on this connection."""
    custom = getattr(adapter, "_unregister_push_subscription", None)
    if custom is not None:
        custom(subscription_id)
        return
    async_push_registry(adapter).pop(subscription_id, None)


def async_fail_push_subscriptions(adapter: Any, exc: BaseException) -> None:
    """End every push subscription of a connection that was lost."""
    subs = getattr(adapter, "_push_subscriptions", None)
    if not subs:
        return
    inboxes = list(subs.values())
    subs.clear()
    for inbox in inboxes:
        inbox.put_nowait(("closed", exc))


class _AsyncAdapterHeartbeatClient:
    """Thin adapter shim so direct async adapter push subscriptions can run pool heartbeats."""

    def __init__(self, adapter: Any) -> None:
        self._adapter = adapter

    async def worker_heartbeat(
        self,
        pool: str,
        worker: str,
        partition_keys: Sequence[str | bytes],
        *,
        ttl_ms: int | None = None,
    ) -> WorkerHeartbeatResult:
        args = worker_heartbeat_args(pool, worker, partition_keys, ttl_ms=ttl_ms)
        try:
            raw = await self._adapter.execute_command(*args)
        except FerricStoreError as exc:
            translated = translate_worker_heartbeat_error(exc)
            if translated is not exc:
                raise translated from exc
            raise
        return WorkerHeartbeatResult.from_resp(raw)

    async def worker_leave(self, pool: str, worker: str) -> None:
        args = worker_leave_args(pool, worker)
        try:
            await self._adapter.execute_command(*args)
        except FerricStoreError as exc:
            translated = translate_worker_heartbeat_error(exc)
            if translated is not exc:
                raise translated from exc
            raise


class _AsyncPushInboxSink:
    """Routes one async wire subscription id into a stable subscription inbox."""

    def __init__(
        self,
        inbox: asyncio.Queue[tuple[str, Any]],
        sub_id: int,
        *,
        is_current: Callable[[int], bool],
        on_jobs: Callable[[int], None],
    ) -> None:
        self._inbox = inbox
        self._sub_id = sub_id
        self._is_current = is_current
        self._on_jobs = on_jobs

    def put_nowait(self, item: tuple[str, Any]) -> None:
        kind, payload = item
        if kind == "jobs":
            if isinstance(payload, Sequence):
                self._on_jobs(len(payload))
            self._inbox.put_nowait(item)
            return
        if self._is_current(self._sub_id):
            self._inbox.put_nowait(item)


def _next_async_push_subscription_id(adapter: Any) -> int:
    sub_id = int(getattr(adapter, "_push_subscription_seq", 0)) + 1
    adapter._push_subscription_seq = sub_id
    return sub_id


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
    prefer_states: Sequence[str] | None = None,
    prefer_window_ms: int | None = None,
    worker_pool: WorkerPoolConfig | None = None,
    decoder: Callable[[list[list[Any]]], Any] | None = None,
    on_login_expiring: LoginExpiringCallback | None = None,
    _heartbeat_client: Any = None,
) -> AsyncFlowPushSubscription:
    """Open a push subscription on a connection.

    ``AsyncFlowClient.open_push_subscription`` is what a program uses: it calls this and turns the
    answers into Flows. It is also a method of :class:`AsyncProtocolAdapter`, with the name
    ``open_flow_push_subscription``. Needs ferricstore2.

    Args:
        adapter: The connection, a :class:`AsyncProtocolAdapter`. As a method, leave it out.
        flow_type: The type of Flow to work on.
        worker: Your name, up to 256 bytes.
        initial_credits: How many Flows the server may send before you ask for more.
        max_batch: At most this many Flows in one ``recv``.
        state: Only Flows that wait in this state.
        lease_ms: How long you hold them, in milliseconds.
        partition_key: Only this partition.
        partition_keys: Only these partitions. Give this or ``partition_key``.
        return_mode: What each row holds. ``"JOBS_COMPACT"`` is the id, partition, lease token
            and fencing token.
        reclaim_expired: ``True`` takes Flows whose lease ran out as well.
        reclaim_ratio: How much goes to those first, in percent.
        priority: Only this priority.
        prefer_partitions: Partitions to take from first, best first, up to 16.
            Needs ferricstore2 0.2.12 or newer.
        prefer_states: States to take from first, best first, up to 16.
            Needs ferricstore2 0.2.18 or newer.
        prefer_window_ms: How long a Flow may be passed over for a preferred one, in
            milliseconds.
        worker_pool: Opt-in :class:`WorkerPoolConfig` for automatic partition rendezvous
            and transparent resubscription when assigned partitions change. Cannot be
            combined with ``prefer_partitions``. Needs ferricstore2 0.2.18 or newer.
        decoder: Turns the server's rows into what ``recv`` returns. The rows themselves when
            left out.
        on_login_expiring: Optional callback invoked with a :class:`LoginExpiringEvent`
            when a self-renewing temporary login reaches its ``max_seconds`` lifetime cap
            or is revoked/expired and the subscription closes.

    Returns:
        A subscription, with ``recv``, ``grant_credits``, ``resubscribe`` and ``close``.

    Raises:
        FerricStoreError: The server cannot send Flows by itself.
        ValueError: An option is out of range.

    Example:
        >>> from ferricstore import AsyncProtocolAdapter
        >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
        >>> jobs = await adapter.open_flow_push_subscription(
        ...     flow_type="resize", worker="w1", initial_credits=1
        ... )
        >>> await jobs.close()
        >>> await adapter.close()
    """
    on_login_expiring = _validate_optional_login_expiring_callback(on_login_expiring)
    resolved_pool = validate_worker_pool_option(worker_pool, prefer_partitions=prefer_partitions)
    base_claim_options: dict[str, Any] = {
        "flow_type": flow_type,
        "worker": worker,
        "max_batch": max_batch,
        "state": state,
        "lease_ms": lease_ms,
        "partition_key": partition_key,
        "partition_keys": list(partition_keys) if partition_keys is not None else None,
        "return_mode": return_mode,
        "reclaim_expired": reclaim_expired,
        "reclaim_ratio": reclaim_ratio,
        "priority": priority,
    }
    validated_states = (
        validate_prefer_states(prefer_states, state=state) if prefer_states is not None else ()
    )
    if resolved_pool is None:
        claim_payload = build_push_claim_payload(
            **base_claim_options,
            prefer_partitions=prefer_partitions,
            prefer_states=prefer_states,
            prefer_window_ms=prefer_window_ms,
        )
        pool_keeper: AsyncWorkerPoolKeeper | None = None
    else:
        _validate_window((), prefer_window_ms, prefer_states)
        await adapter._ensure_connected()
        if not adapter_supports_flow_push(adapter):
            raise FerricStoreError("server does not support flow_push_batch_v1")
        hb_client = _heartbeat_client or _AsyncAdapterHeartbeatClient(adapter)
        pool_keeper = AsyncWorkerPoolKeeper(hb_client, resolved_pool, default_worker=worker)
        await pool_keeper.start()
        cap = max_preferred_partitions_for_states(len(validated_states))
        initial_partitions = pool_keeper.assigned_partitions()[:cap]
        claim_payload = build_push_claim_payload(
            **base_claim_options,
            prefer_partitions=initial_partitions,
            prefer_states=prefer_states,
            prefer_window_ms=prefer_window_ms,
        )

    try:
        await adapter._ensure_connected()
        if not adapter_supports_flow_push(adapter):
            raise FerricStoreError("server does not support flow_push_batch_v1")
        require_push_preference(adapter, claim_payload)
        sub_id = _next_async_push_subscription_id(adapter)
        body = _compact_flow_push_subscribe_payload(
            sub_id, initial_credits, max_batch, claim_payload
        )
        if body is None:
            raise ValueError("invalid flow push subscribe parameters")
        inbox: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
        subscription = AsyncFlowPushSubscription(
            adapter,
            sub_id,
            1,
            inbox,
            decoder=decoder,
            lease_ms=lease_ms,
            on_login_expiring=on_login_expiring,
            _initial_credits=initial_credits,
            _base_claim_options=base_claim_options,
            _claim_payload=claim_payload,
            _prefer_states=validated_states,
            _prefer_window_ms=prefer_window_ms,
            _pool_keeper=pool_keeper,
        )
        subs = async_push_registry(adapter)
        subs[sub_id] = subscription._make_sink(sub_id)  # type: ignore[assignment]
        try:
            response = await adapter._request(
                _OP_FLOW_PUSH_SUBSCRIBE,
                1,
                body,
                _FLAG_CUSTOM_PAYLOAD,
            )
            adapter._response_value(response)
        except Exception:
            subs.pop(sub_id, None)
            await subscription._login_keeper.close()
            raise
        if pool_keeper is not None:
            pool_keeper._on_partitions_changed = subscription._on_pool_partitions_changed
        return subscription
    except BaseException:
        if pool_keeper is not None:
            await pool_keeper.stop_and_leave()
        raise


class AsyncFlowPushSubscription:
    """An open push subscription. ``open_push_subscription`` returns it.

    Needs ferricstore2.

    ``recv`` gives you the Flows the server has sent, and ``grant_credits`` lets it send
    more. Use it in ``async with``, or call ``close`` yourself. One connection carries up to 64
    of them. When the connection is lost the subscription ends: open a new one.

    Attributes:
        subscription_id: The number of the subscription on its connection.

    Example:
        >>> await client.create("resize-1", type="resize")
        b'OK'
        >>> jobs = await client.open_push_subscription("resize", worker="w1", initial_credits=1)
        >>> [job.id for job in await jobs.recv(timeout=5)]
        ['resize-1']
        >>> await jobs.close()
    """

    def __init__(
        self,
        adapter: Any,
        subscription_id: int,
        lane_id: int,
        inbox: asyncio.Queue[tuple[str, Any]],
        *,
        decoder: Callable[[list[list[Any]]], Any] | None = None,
        lease_ms: int = 30_000,
        on_login_expiring: LoginExpiringCallback | None = None,
        _initial_credits: int = 0,
        _base_claim_options: dict[str, Any] | None = None,
        _claim_payload: dict[str, Any] | None = None,
        _prefer_states: tuple[str, ...] = (),
        _prefer_window_ms: int | None = None,
        _pool_keeper: AsyncWorkerPoolKeeper | None = None,
    ) -> None:
        """Take over an accepted subscription. ``open_push_subscription`` does this.

        Args:
            adapter: The connection it was opened on.
            subscription_id: Its number on that connection.
            lane_id: The lane its requests use.
            inbox: Where the connection puts what the server sends.
            decoder: Turns the server's rows into what ``recv`` returns. The rows as they came when
                left out.
            lease_ms: Lease duration in milliseconds used to calibrate server clock on delivery.
            on_login_expiring: Optional callback invoked with a :class:`LoginExpiringEvent`
                when a self-renewing temporary login reaches its ``max_seconds`` lifetime cap
                or is revoked/expired and the subscription closes.
        """
        on_login_expiring = _validate_optional_login_expiring_callback(on_login_expiring)
        self._adapter = adapter
        self.subscription_id = subscription_id
        self._lane_id = lane_id
        self._inbox = inbox
        self._decoder = decoder
        self._lease_ms = lease_ms
        self._closed = False
        self._resubscribe_lock = asyncio.Lock()
        self._outstanding_credits = max(0, _initial_credits)
        self._base_claim_options = dict(_base_claim_options) if _base_claim_options else None
        self._claim_payload = dict(_claim_payload) if _claim_payload else None
        self._prefer_states = _prefer_states
        self._prefer_window_ms = _prefer_window_ms
        self._pool_keeper = _pool_keeper
        self._login_keeper = AsyncLoginKeeper(
            adapter,
            on_drain=self._drain_for_expiring_login,
            on_login_expiring=on_login_expiring,
        )
        self._login_keeper.start()

    def _make_sink(self, sub_id: int) -> _AsyncPushInboxSink:
        return _AsyncPushInboxSink(
            self._inbox,
            sub_id,
            is_current=lambda sid: self.subscription_id == sid,
            on_jobs=self._consume_credits,
        )

    def _consume_credits(self, delivered: int) -> None:
        self._outstanding_credits = max(0, self._outstanding_credits - delivered)

    async def _on_pool_partitions_changed(self, partitions: tuple[str | bytes, ...]) -> None:
        cap = max_preferred_partitions_for_states(len(self._prefer_states))
        await self.resubscribe(
            prefer_partitions=partitions[:cap],
            prefer_states=self._prefer_states or None,
            prefer_window_ms=self._prefer_window_ms,
        )

    async def resubscribe(
        self,
        *,
        prefer_partitions: Sequence[str | bytes] | None = None,
        prefer_states: Sequence[str] | None = None,
        prefer_window_ms: int | None = None,
    ) -> bool:
        """Switch this subscription to updated preferences without dropping leased Flows.

        Opens the new subscription on the server first and only unsubscribes the old one
        after the new subscription is accepted. Flows already pushed on the old
        subscription remain leased and are still delivered by ``recv``.

        Args:
            prefer_partitions: New preferred partitions (or empty/``None`` for none).
            prefer_states: New preferred states (or empty/``None`` for none).
            prefer_window_ms: Optional shared preference window in milliseconds.

        Returns:
            ``True`` if a new wire subscription was opened, ``False`` if preferences
            were unchanged or the subscription is already closed.

        Raises:
            FerricStoreError: The server refused the new subscription or does not
                support the requested preference.
            ValueError: Preferences are invalid.

        Example:
            Switch preferred states while continuing to receive in-flight Flows::

                async with await client.open_push_subscription(
                    "page", worker="artist-1", initial_credits=4, partition_key="ANY"
                ) as jobs:
                    await jobs.resubscribe(prefer_states=["draw"])
        """
        if self._base_claim_options is None:
            raise FerricStoreError("push subscription cannot resubscribe without claim options")
        async with self._resubscribe_lock:
            if self._closed:
                return False
            new_claim_payload = build_push_claim_payload(
                **self._base_claim_options,
                prefer_partitions=prefer_partitions,
                prefer_states=prefer_states,
                prefer_window_ms=prefer_window_ms,
            )
            if new_claim_payload == self._claim_payload:
                return False
            require_push_preference(self._adapter, new_claim_payload)
            old_sub_id = self.subscription_id
            credits = self._outstanding_credits
            new_sub_id = _next_async_push_subscription_id(self._adapter)
            max_batch = int(self._base_claim_options["max_batch"])
            body = _compact_flow_push_subscribe_payload(
                new_sub_id, credits, max_batch, new_claim_payload
            )
            if body is None:
                raise ValueError("invalid flow push subscribe parameters")
            subs = async_push_registry(self._adapter)
            subs[new_sub_id] = self._make_sink(new_sub_id)  # type: ignore[assignment]
            try:
                response = await self._adapter._request(
                    _OP_FLOW_PUSH_SUBSCRIBE,
                    self._lane_id,
                    body,
                    _FLAG_CUSTOM_PAYLOAD,
                )
                self._adapter._response_value(response)
            except Exception:
                subs.pop(new_sub_id, None)
                raise
            self.subscription_id = new_sub_id
            self._claim_payload = new_claim_payload
            self._prefer_states = tuple(new_claim_payload.get("prefer_states", ()))
            self._prefer_window_ms = prefer_window_ms
            # Unsubscribe old AFTER new succeeded; keep old sink registered until
            # UNSUBSCRIBE finishes so already-pushed Flows are never dropped.
            old_unsub = _compact_flow_push_unsubscribe_payload(old_sub_id)
            try:
                with contextlib.suppress(Exception):
                    response = await self._adapter._request(
                        _OP_FLOW_PUSH_UNSUBSCRIBE,
                        self._lane_id,
                        old_unsub,
                        _FLAG_CUSTOM_PAYLOAD,
                    )
                    self._adapter._response_value(response)
            finally:
                async_unregister_push_subscription(self._adapter, old_sub_id)
            return True

    async def _drain_for_expiring_login(self, _event: LoginExpiringEvent) -> None:
        await self.close()

    @property
    def closed(self) -> bool:
        """Whether the subscription has ended."""
        return self._closed

    async def recv(self, timeout: float | None = None) -> Any | None:
        """Wait for the next Flows.

        Args:
            timeout: Wait at most this many seconds. For ever when left out.

        Returns:
            A list of claimed Flows, or ``None`` when nothing came in time.

        Raises:
            FerricStoreError: The subscription has ended: you closed it, the server did, or
                the connection was lost.

        Example:
            >>> jobs = await client.open_push_subscription("resize", worker="w1", initial_credits=1)
            >>> print(await jobs.recv(timeout=0.05))
            None
            >>> await jobs.close()
        """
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
            jobs = self._decoder(payload) if self._decoder is not None else payload
            if isinstance(jobs, Sequence):
                self._login_keeper.observe_claimed_jobs(jobs, lease_ms=self._lease_ms)
            return jobs
        self._closed = True
        if isinstance(payload, BaseException):
            raise payload
        raise FerricStoreError(str(payload))

    async def grant_credits(self, credits: int, *, no_reply: bool = True) -> None:
        """Let the server send this many Flows more.

        Grant one credit for each Flow you finish, and you never hold more than
        ``initial_credits`` at a time.

        Args:
            credits: How many. 0 or less does nothing.
            no_reply: ``False`` waits until the server has taken it.

        Raises:
            FerricStoreError: The subscription has ended.

        Example:
            >>> for number in (1, 2):
            ...     made = await client.create(f"resize-{number}", type="resize")
            >>> jobs = await client.open_push_subscription("resize", worker="w1", initial_credits=1)
            >>> first = await jobs.recv(timeout=5)
            >>> await jobs.grant_credits(1)
            >>> second = await jobs.recv(timeout=5)
            >>> len(first), len(second)
            (1, 1)
            >>> await jobs.close()
        """
        if self._closed:
            raise FerricStoreError("flow push subscription is closed")
        if credits <= 0:
            return
        self._outstanding_credits += credits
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
        """Tell the server to send no more. A second call does nothing.

        Flows you received and did not finish stay yours until their lease runs out. Hand them
        back with ``release`` when another worker should have them at once.

        Example:
            >>> jobs = await client.open_push_subscription("resize", worker="w1", initial_credits=1)
            >>> await jobs.close()
            >>> jobs.closed
            True
        """
        if self._closed:
            await self._login_keeper.close()
            if self._pool_keeper is not None:
                await self._pool_keeper.stop_and_leave()
            return
        async with self._resubscribe_lock:
            if self._closed:
                return
            self._closed = True
            sub_id = self.subscription_id
            body = _compact_flow_push_unsubscribe_payload(sub_id)
            try:
                with contextlib.suppress(Exception):
                    response = await self._adapter._request(
                        _OP_FLOW_PUSH_UNSUBSCRIBE,
                        self._lane_id,
                        body,
                        _FLAG_CUSTOM_PAYLOAD,
                    )
                    self._adapter._response_value(response)
            finally:
                async_unregister_push_subscription(self._adapter, sub_id)
        await self._login_keeper.close()
        if self._pool_keeper is not None:
            await self._pool_keeper.stop_and_leave()

    async def __aenter__(self) -> AsyncFlowPushSubscription:
        """Give the subscription, so that ``async with`` closes it at the end."""
        return self

    async def __aexit__(self, *_exc: object) -> None:
        """Close the subscription."""
        await self.close()


__all__ = [
    "AsyncFlowPushSubscription",
    "async_dispatch_push_batch",
    "async_fail_push_subscriptions",
    "async_open_push_subscription",
    "async_push_registry",
]
