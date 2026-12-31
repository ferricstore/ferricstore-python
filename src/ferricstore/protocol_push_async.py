"""Push subscriptions of the asyncio client: the server sends Flows without being asked."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Callable, Coroutine, Sequence
from typing import Any

from ferricstore.claim_preference import (
    _validate_window,
    max_preferred_partitions_for_states,
    validate_prefer_states,
)
from ferricstore.command_waits import _clear_command_timeout_override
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
from ferricstore.protocol_push_common import (
    _MAX_GRANT_RETRY_ATTEMPTS,
    MAX_DRAINING_SUBSCRIPTIONS,
    _adapter_transport_closed,
    _is_closed_push_subscription_error,
    _is_transport_disconnect_error,
    _is_unknown_subscribe_outcome,
    _pool_desired_claim_payload,
    _PushSubState,
    _resolve_draining_wait_timeout,
    _resolve_pool_switch_wait_timeout,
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

_logger = logging.getLogger(__name__)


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
    """Routes one async wire subscription id into its owning push subscription."""

    def __init__(
        self,
        sub_id: int,
        on_message: Callable[[int, tuple[str, Any]], None],
    ) -> None:
        self._sub_id = sub_id
        self._on_message = on_message

    def put_nowait(self, item: tuple[str, Any]) -> None:
        self._on_message(self._sub_id, item)


def _next_async_push_subscription_id(adapter: Any) -> int:
    sub_id = int(getattr(adapter, "_push_subscription_seq", 0)) + 1
    adapter._push_subscription_seq = sub_id
    return sub_id


def _schedule_async_best_effort_unsubscribe(
    adapter: Any,
    lane_id: int,
    sub_id: int,
) -> None:
    """Schedule a non-blocking best-effort async UNSUBSCRIBE for an initial SUBSCRIBE."""
    if _adapter_transport_closed(adapter):
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    body = _compact_flow_push_unsubscribe_payload(sub_id)
    request_on_lane = getattr(adapter, "_request_on_lane", adapter._request)

    async def _send() -> None:
        if _adapter_transport_closed(adapter):
            return
        with contextlib.suppress(Exception), _clear_command_timeout_override():
            response = await request_on_lane(
                _OP_FLOW_PUSH_UNSUBSCRIBE,
                lane_id,
                body,
                _FLAG_CUSTOM_PAYLOAD,
            )
            adapter._response_value(response)

    tasks = getattr(adapter, "_push_cleanup_tasks", None)
    if not isinstance(tasks, set):
        tasks = set()
        adapter._push_cleanup_tasks = tasks
    task = loop.create_task(_send(), name=f"ferricstore-async-push-unsub-{sub_id}")
    tasks.add(task)
    task.add_done_callback(tasks.discard)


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
    _max_draining: int = MAX_DRAINING_SUBSCRIPTIONS,
    _draining_wait_timeout_s: float | None = None,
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

    opened = False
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
            _max_draining=_max_draining,
            _draining_wait_timeout_s=_draining_wait_timeout_s,
        )
        subs = async_push_registry(adapter)
        subs[sub_id] = subscription._make_sink(sub_id)  # type: ignore[assignment]
        request_on_lane = getattr(adapter, "_request_on_lane", adapter._request)
        open_settled = False
        try:
            response = await request_on_lane(
                _OP_FLOW_PUSH_SUBSCRIBE,
                1,
                body,
                _FLAG_CUSTOM_PAYLOAD,
            )
            adapter._response_value(response)
            open_settled = True
        except asyncio.CancelledError:
            open_settled = True
            subs.pop(sub_id, None)
            _schedule_async_best_effort_unsubscribe(adapter, 1, sub_id)
            await subscription._login_keeper.close()
            raise
        except Exception as exc:
            open_settled = True
            subs.pop(sub_id, None)
            if _is_unknown_subscribe_outcome(
                exc,
                extra_timeout_types=(asyncio.TimeoutError,),
            ):
                _schedule_async_best_effort_unsubscribe(adapter, 1, sub_id)
            await subscription._login_keeper.close()
            raise
        finally:
            if not open_settled:
                subs.pop(sub_id, None)
                _schedule_async_best_effort_unsubscribe(adapter, 1, sub_id)
                await subscription._login_keeper.close()
        if pool_keeper is not None:
            pool_keeper._on_assignment_adopted = subscription._on_pool_assignment_adopted
            await subscription._on_pool_assignment_adopted(pool_keeper.assigned_partitions())
        opened = True
        return subscription
    finally:
        if not opened and pool_keeper is not None:
            await pool_keeper.stop_and_leave()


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
        _max_draining: int = MAX_DRAINING_SUBSCRIPTIONS,
        _draining_wait_timeout_s: float | None = None,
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
        self._close_started = False
        self._active_terminated = False
        self._transport_failed = False
        self._terminal_enqueued = False
        self._resubscribe_lock = asyncio.Lock()
        self._active = _PushSubState(
            sub_id=subscription_id,
            credits=max(0, _initial_credits),
            active=True,
        )
        self._subs_by_id: dict[int, _PushSubState] = {subscription_id: self._active}
        self._draining: dict[int, _PushSubState] = {}
        self._max_draining = max(1, int(_max_draining))
        self._draining_wait_timeout_s = _draining_wait_timeout_s
        self._state_waiters: list[asyncio.Future[None]] = []
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self._deferred_bg_ops: list[tuple[str, int]] = []
        self._pending_pool_partitions: tuple[str | bytes, ...] | None = None
        self._pool_switch_task: asyncio.Task[None] | None = None
        self._pool_switch_warning_logged = False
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
        return _AsyncPushInboxSink(sub_id, self._on_push_message)

    def _is_stopping(self) -> bool:
        return self._closed or self._active_terminated or self._transport_failed

    def _notify_state_waiters(self) -> None:
        waiters = self._state_waiters
        if not waiters:
            return
        self._state_waiters = []
        for waiter in waiters:
            if not waiter.done():
                waiter.set_result(None)

    async def _wait_for_state_change(self, timeout: float | None) -> bool:
        loop = asyncio.get_running_loop()
        waiter: asyncio.Future[None] = loop.create_future()
        self._state_waiters.append(waiter)
        try:
            if timeout is None:
                await waiter
            else:
                await asyncio.wait_for(waiter, timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False
        finally:
            if not waiter.done():
                waiter.cancel()
            with contextlib.suppress(ValueError):
                self._state_waiters.remove(waiter)

    def _schedule_bg_op(self, kind: str, value: int) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            self._deferred_bg_ops.append((kind, value))
            return
        self._spawn_bg_op(loop, kind, value)

    def _spawn_bg_op(self, loop: asyncio.AbstractEventLoop, kind: str, value: int) -> None:
        coro: Coroutine[Any, Any, None] = (
            self._bg_unsubscribe(value) if kind == "unsub" else self._bg_transfer_credits(value)
        )
        task = loop.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    def _flush_deferred_bg_ops(self) -> None:
        if not self._deferred_bg_ops:
            return
        loop = asyncio.get_running_loop()
        pending = self._deferred_bg_ops
        self._deferred_bg_ops = []
        for kind, value in pending:
            self._spawn_bg_op(loop, kind, value)

    async def _bg_unsubscribe(self, sub_id: int) -> None:
        try:
            await self._send_unsubscribe_and_unregister(sub_id)
        except asyncio.CancelledError:
            async_unregister_push_subscription(self._adapter, sub_id)
            self._draining.pop(sub_id, None)
            sub = self._subs_by_id.get(sub_id)
            if sub is not None and sub.in_flight_grants == 0:
                self._subs_by_id.pop(sub_id, None)
            self._notify_state_waiters()
            raise
        except Exception:
            _logger.warning(
                "async push background unsubscribe failed for sub_id=%d",
                sub_id,
                exc_info=True,
            )

    async def _bg_transfer_credits(self, credits: int) -> None:
        try:
            if not self._is_stopping():
                await self._grant_credits_impl(
                    credits,
                    no_reply=False,
                    internal_transfer=True,
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            _logger.warning(
                "async push background transfer of %d credits failed",
                credits,
                exc_info=True,
            )

    async def _send_unsubscribe_and_unregister(self, sub_id: int) -> None:
        body = _compact_flow_push_unsubscribe_payload(sub_id)
        try:
            if not self._transport_failed and not _adapter_transport_closed(self._adapter):
                request_on_lane = getattr(self._adapter, "_request_on_lane", self._adapter._request)
                with contextlib.suppress(Exception), _clear_command_timeout_override():
                    response = await request_on_lane(
                        _OP_FLOW_PUSH_UNSUBSCRIBE,
                        self._lane_id,
                        body,
                        _FLAG_CUSTOM_PAYLOAD,
                    )
                    self._adapter._response_value(response)
        finally:
            async_unregister_push_subscription(self._adapter, sub_id)
            self._draining.pop(sub_id, None)
            sub = self._subs_by_id.get(sub_id)
            if sub is not None and sub.in_flight_grants == 0:
                self._subs_by_id.pop(sub_id, None)
            self._notify_state_waiters()

    def _on_push_message(self, sub_id: int, item: tuple[str, Any]) -> None:
        kind, payload = item
        if kind == "jobs":
            delivered = len(payload) if isinstance(payload, Sequence) else 0
            unsub_id: int | None = None
            sub = self._subs_by_id.get(sub_id)
            if sub is not None and delivered > 0:
                sub.credits -= delivered
                if sub.ready_to_unsubscribe():
                    sub.unsubscribing = True
                    unsub_id = sub.sub_id
                elif sub.active and sub.credits <= 0 and sub.in_flight_grants == 0:
                    self._notify_state_waiters()
            self._inbox.put_nowait(item)
            if unsub_id is not None:
                self._schedule_bg_op("unsub", unsub_id)
            return

        if kind == "terminated":
            sub = self._subs_by_id.get(sub_id)
            if sub is None:
                return
            sub.closed_by_server = True
            if sub.active:
                self._active_terminated = True
                if not self._terminal_enqueued:
                    self._terminal_enqueued = True
                    self._inbox.put_nowait(item)
                self._notify_state_waiters()
            else:
                self._draining.pop(sub_id, None)
                if sub.in_flight_grants == 0:
                    self._subs_by_id.pop(sub_id, None)
                transfer = 0
                if sub.credits > 0:
                    transfer = sub.credits
                    sub.credits -= transfer
                self._notify_state_waiters()
                if transfer > 0 and not self._is_stopping():
                    self._schedule_bg_op("transfer", transfer)
            return

        # Transport-level failure ("closed"): end outer subscription once and wake waiters.
        self._transport_failed = True
        sub = self._subs_by_id.get(sub_id)
        if sub is not None:
            sub.closed_by_server = True
        self._draining.clear()
        if not self._terminal_enqueued:
            self._terminal_enqueued = True
            self._inbox.put_nowait(item)
        self._notify_state_waiters()

    async def _on_pool_assignment_adopted(self, partitions: tuple[str | bytes, ...]) -> None:
        if self._is_stopping():
            return
        switch_running = self._pool_switch_task is not None and not self._pool_switch_task.done()
        desired_payload = _pool_desired_claim_payload(
            self._base_claim_options,
            partitions,
            self._prefer_states,
            self._prefer_window_ms,
        )
        if desired_payload is None:
            return
        if not switch_running and desired_payload == self._claim_payload:
            self._pool_switch_warning_logged = False
            self._pending_pool_partitions = None
            return
        self._pending_pool_partitions = partitions
        self._notify_state_waiters()
        if not switch_running:
            loop = asyncio.get_running_loop()
            task = loop.create_task(
                self._run_pool_switches(),
                name="ferricstore-async-push-pool-switch",
            )
            self._pool_switch_task = task
            self._bg_tasks.add(task)
            task.add_done_callback(self._bg_tasks.discard)

    async def _run_pool_switches(self) -> None:
        current = asyncio.current_task()
        try:
            while not self._is_stopping():
                partitions = self._pending_pool_partitions
                if partitions is None:
                    return
                self._pending_pool_partitions = None
                prefer_states = self._prefer_states
                prefer_window_ms = self._prefer_window_ms
                desired_payload = _pool_desired_claim_payload(
                    self._base_claim_options,
                    partitions,
                    prefer_states,
                    prefer_window_ms,
                )
                if desired_payload is None or desired_payload == self._claim_payload:
                    self._pool_switch_warning_logged = False
                    continue
                cap = max_preferred_partitions_for_states(len(prefer_states))
                try:
                    await self.resubscribe(
                        prefer_partitions=partitions[:cap],
                        prefer_states=prefer_states or None,
                        prefer_window_ms=prefer_window_ms,
                        _wait_timeout=_resolve_pool_switch_wait_timeout(
                            self._draining_wait_timeout_s
                        ),
                        _raise_on_timeout=True,
                    )
                except asyncio.CancelledError:
                    return
                except Exception as exc:
                    self._pending_pool_partitions = None
                    if not self._is_stopping() and not self._pool_switch_warning_logged:
                        self._pool_switch_warning_logged = True
                        _logger.warning(
                            "async push subscription pool resubscribe failed; keeping active "
                            "subscription and retrying on next worker heartbeat: %s",
                            exc,
                        )
                    return
                self._pool_switch_warning_logged = False
        except asyncio.CancelledError:
            return
        except Exception:
            _logger.exception("async push subscription pool switch runner crashed unexpectedly")
        finally:
            if self._pool_switch_task is current:
                self._pool_switch_task = None

    async def resubscribe(
        self,
        *,
        prefer_partitions: Sequence[str | bytes] | None = None,
        prefer_states: Sequence[str] | None = None,
        prefer_window_ms: int | None = None,
        _wait_timeout: float | None = None,
        _raise_on_timeout: bool = True,
    ) -> bool:
        """Switch this subscription to updated preferences without leaking leased Flows.

        Opens the new wire subscription with ``0`` initial credits, routes all subsequent
        ``grant_credits`` calls to it, and keeps the previous subscription open until its
        remaining credits are delivered (or the server closes it), unsubscribing it once
        its credits drain to ``0``. Because preferences are advisory and draining avoids
        leaking leased Flows, up to as many Flows as the previous subscription's remaining
        credits may still arrive under the previous preference while it drains.

        Args:
            prefer_partitions: New preferred partitions (or empty/``None`` for none).
            prefer_states: New preferred states (or empty/``None`` for none).
            prefer_window_ms: Optional shared preference window in milliseconds.

        Returns:
            ``True`` if a new wire subscription was opened, ``False`` if preferences
            were unchanged or the subscription is already closed.

        Raises:
            FerricStoreError: The server refused the new subscription, does not support
                the requested preference, or waiting for draining subscriptions timed out.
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
        self._flush_deferred_bg_ops()
        async with self._resubscribe_lock:
            if self._is_stopping():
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

            wait_timeout = _resolve_draining_wait_timeout(
                self._adapter,
                _wait_timeout,
                self._draining_wait_timeout_s,
            )
            deadline = time.monotonic() + wait_timeout
            while True:
                if self._is_stopping():
                    return False
                active = self._active
                needs_draining_slot = active.credits > 0 or active.in_flight_grants > 0
                if not needs_draining_slot or len(self._draining) < self._max_draining:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    if not _raise_on_timeout:
                        return False
                    raise FerricStoreError(
                        "timed out waiting for draining push subscriptions to free a slot",
                        retryable=True,
                        safe_to_retry=True,
                    )
                await self._wait_for_state_change(remaining)

            new_sub_id = _next_async_push_subscription_id(self._adapter)
            max_batch = int(self._base_claim_options["max_batch"])
            body = _compact_flow_push_subscribe_payload(new_sub_id, 0, max_batch, new_claim_payload)
            if body is None:
                raise ValueError("invalid flow push subscribe parameters")
            new_sub = _PushSubState(sub_id=new_sub_id, credits=0, active=False)
            self._subs_by_id[new_sub_id] = new_sub
            subs = async_push_registry(self._adapter)
            subs[new_sub_id] = self._make_sink(new_sub_id)  # type: ignore[assignment]
            request_on_lane = getattr(self._adapter, "_request_on_lane", self._adapter._request)
            subscribe_settled = False
            try:
                response = await request_on_lane(
                    _OP_FLOW_PUSH_SUBSCRIBE,
                    self._lane_id,
                    body,
                    _FLAG_CUSTOM_PAYLOAD,
                )
                self._adapter._response_value(response)
                subscribe_settled = True
            except asyncio.CancelledError:
                subscribe_settled = True
                subs.pop(new_sub_id, None)
                self._subs_by_id.pop(new_sub_id, None)
                if not self._is_stopping() and not _adapter_transport_closed(self._adapter):
                    self._schedule_bg_op("unsub", new_sub_id)
                raise
            except Exception as exc:
                subscribe_settled = True
                subs.pop(new_sub_id, None)
                self._subs_by_id.pop(new_sub_id, None)
                if (
                    _is_unknown_subscribe_outcome(exc, extra_timeout_types=(asyncio.TimeoutError,))
                    and not self._is_stopping()
                    and not _adapter_transport_closed(self._adapter)
                ):
                    self._schedule_bg_op("unsub", new_sub_id)
                raise
            finally:
                if not subscribe_settled:
                    subs.pop(new_sub_id, None)
                    self._subs_by_id.pop(new_sub_id, None)
                    if not self._is_stopping() and not _adapter_transport_closed(self._adapter):
                        self._schedule_bg_op("unsub", new_sub_id)

            if self._is_stopping():
                new_sub.unsubscribing = True
                await self._send_unsubscribe_and_unregister(new_sub_id)
                return False
            if new_sub.closed_by_server:
                self._subs_by_id.pop(new_sub_id, None)
                async_unregister_push_subscription(self._adapter, new_sub_id)
                raise FerricStoreError("new push subscription closed before activation")

            old_sub = self._active
            old_sub.active = False
            new_sub.active = True
            self._active = new_sub
            self.subscription_id = new_sub_id
            self._claim_payload = new_claim_payload
            self._prefer_states = tuple(new_claim_payload.get("prefer_states", ()))
            self._prefer_window_ms = prefer_window_ms

            immediate_unsub_id: int | None = None
            if old_sub.ready_to_unsubscribe():
                old_sub.unsubscribing = True
                immediate_unsub_id = old_sub.sub_id
            elif not old_sub.closed_by_server and not old_sub.unsubscribing:
                self._draining[old_sub.sub_id] = old_sub
            elif old_sub.closed_by_server and old_sub.in_flight_grants == 0:
                self._subs_by_id.pop(old_sub.sub_id, None)
            self._notify_state_waiters()

            if immediate_unsub_id is not None:
                await self._send_unsubscribe_and_unregister(immediate_unsub_id)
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
        self._flush_deferred_bg_ops()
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
        self._flush_deferred_bg_ops()
        if self._is_stopping():
            raise FerricStoreError("flow push subscription is closed")
        if credits <= 0:
            return
        await self._grant_credits_impl(credits, no_reply=no_reply, internal_transfer=False)

    async def _grant_credits_impl(
        self,
        credits: int,
        *,
        no_reply: bool,
        internal_transfer: bool,
    ) -> None:
        remaining_attempts = _MAX_GRANT_RETRY_ATTEMPTS
        while remaining_attempts > 0:
            remaining_attempts -= 1
            if self._is_stopping():
                if internal_transfer:
                    return
                raise FerricStoreError("flow push subscription is closed")
            target = self._active
            if target.closed_by_server:
                if internal_transfer:
                    return
                raise FerricStoreError("flow push subscription is closed")
            target.in_flight_grants += 1
            sub_id = target.sub_id

            body = _compact_flow_push_credit_payload(sub_id, credits)
            grant_settled = False
            try:
                if no_reply:
                    await self._adapter._send_no_reply(
                        _OP_FLOW_PUSH_CREDIT,
                        self._lane_id,
                        body,
                        _FLAG_CUSTOM_PAYLOAD,
                    )
                else:
                    response = await self._adapter._request(
                        _OP_FLOW_PUSH_CREDIT,
                        self._lane_id,
                        body,
                        _FLAG_CUSTOM_PAYLOAD,
                    )
                    self._adapter._response_value(response)
            except Exception as exc:
                grant_settled = True
                target.in_flight_grants -= 1
                retry_on_active = (
                    not self._is_stopping()
                    and self._active is not target
                    and (
                        _is_closed_push_subscription_error(exc)
                        or (
                            target.closed_by_server
                            and isinstance(exc, FerricStoreError)
                            and not _is_transport_disconnect_error(exc)
                        )
                    )
                )
                unsub_id: int | None = None
                if target.ready_to_unsubscribe():
                    target.unsubscribing = True
                    unsub_id = target.sub_id
                elif target.closed_by_server and target.in_flight_grants == 0:
                    self._draining.pop(target.sub_id, None)
                    self._subs_by_id.pop(target.sub_id, None)
                if target.in_flight_grants == 0 and (
                    (target.active and target.credits <= 0) or target.closed_by_server
                ):
                    self._notify_state_waiters()
                if unsub_id is not None:
                    self._schedule_bg_op("unsub", unsub_id)
                if retry_on_active:
                    continue
                if internal_transfer:
                    _logger.warning(
                        "async background credit transfer of %d credits failed for sub_id=%d",
                        credits,
                        sub_id,
                        exc_info=True,
                    )
                    return
                raise
            else:
                grant_settled = True
            finally:
                if not grant_settled:
                    target.in_flight_grants -= 1
                    abort_unsub_id: int | None = None
                    if target.ready_to_unsubscribe():
                        target.unsubscribing = True
                        abort_unsub_id = target.sub_id
                    elif target.closed_by_server and target.in_flight_grants == 0:
                        self._draining.pop(target.sub_id, None)
                        self._subs_by_id.pop(target.sub_id, None)
                    if target.in_flight_grants == 0 and (
                        (target.active and target.credits <= 0) or target.closed_by_server
                    ):
                        self._notify_state_waiters()
                    if abort_unsub_id is not None:
                        self._schedule_bg_op("unsub", abort_unsub_id)

            target.in_flight_grants -= 1
            target.credits += credits
            transfer = 0
            unsub_id = None
            if target.closed_by_server:
                if target.credits > 0:
                    transfer = target.credits
                    target.credits -= transfer
                if target.in_flight_grants == 0:
                    self._draining.pop(target.sub_id, None)
                    self._subs_by_id.pop(target.sub_id, None)
                    self._notify_state_waiters()
            elif target.ready_to_unsubscribe():
                target.unsubscribing = True
                unsub_id = target.sub_id
            elif target.active and target.credits <= 0 and target.in_flight_grants == 0:
                self._notify_state_waiters()

            if unsub_id is not None:
                self._schedule_bg_op("unsub", unsub_id)
            if transfer > 0 and not self._is_stopping():
                if internal_transfer:
                    credits = transfer
                    continue
                self._schedule_bg_op("transfer", transfer)
            return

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
        self._flush_deferred_bg_ops()
        already_started = self._close_started
        self._close_started = True
        self._closed = True
        self._pending_pool_partitions = None
        self._notify_state_waiters()
        if already_started:
            await self._login_keeper.close()
            if self._pool_keeper is not None:
                await self._pool_keeper.stop_and_leave()
            return

        remaining_unregistered: list[int] = []
        async with self._resubscribe_lock:
            to_unsub: list[int] = []
            for sub_id, sub in list(self._subs_by_id.items()):
                if not sub.closed_by_server and not sub.unsubscribing:
                    sub.unsubscribing = True
                    to_unsub.append(sub_id)
                elif not sub.closed_by_server:
                    remaining_unregistered.append(sub_id)
            self._notify_state_waiters()
            for sub_id in to_unsub:
                await self._send_unsubscribe_and_unregister(sub_id)

        current = asyncio.current_task()
        pending_tasks = [t for t in self._bg_tasks if t is not current and not t.done()]
        if pending_tasks:
            await asyncio.gather(*pending_tasks, return_exceptions=True)

        still_present = [sid for sid in remaining_unregistered if sid in self._subs_by_id]
        self._draining.clear()
        self._subs_by_id.clear()
        self._deferred_bg_ops.clear()
        for sub_id in still_present:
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
