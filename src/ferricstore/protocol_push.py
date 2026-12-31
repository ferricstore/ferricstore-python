"""Push subscriptions of the blocking client: the server sends Flows without being asked."""

from __future__ import annotations

import contextlib
import logging
import queue
import threading
import time
from collections.abc import Callable, Sequence
from typing import Any

from ferricstore.claim_preference import (
    _validate_window,
    max_preferred_partitions_for_states,
    validate_prefer_states,
)
from ferricstore.command_waits import _clear_command_timeout_override
from ferricstore.errors import FerricStoreError
from ferricstore.protocol_common import (
    _sync_adapter_deadline,
    _timeout_with_deadline,
)
from ferricstore.protocol_constants import (
    _FLAG_CUSTOM_PAYLOAD,
    _FLAG_NO_REPLY,
    _HEADER,
    _MAGIC,
    _OP_FLOW_PUSH_BATCH,
    _OP_FLOW_PUSH_CREDIT,
    _OP_FLOW_PUSH_SUBSCRIBE,
    _OP_FLOW_PUSH_UNSUBSCRIBE,
    _REQUEST_VERSION,
    ProtocolResponse,
)
from ferricstore.protocol_flow_codec import (
    _compact_flow_push_credit_payload,
    _compact_flow_push_subscribe_payload,
    _compact_flow_push_unsubscribe_payload,
)
from ferricstore.protocol_framing import frame_parts
from ferricstore.protocol_framing import send_frames as _send_frames
from ferricstore.protocol_negotiation import validate_request_frame_size
from ferricstore.protocol_push_common import (
    _BG_JOIN_TIMEOUT_S,
    _MAX_GRANT_RETRY_ATTEMPTS,
    MAX_DRAINING_SUBSCRIPTIONS,
    _adapter_transport_closed,
    _is_closed_push_subscription_error,
    _is_complete_and_claim_pair,
    _is_transport_disconnect_error,
    _is_unknown_subscribe_outcome,
    _pool_desired_claim_payload,
    _PushSubState,
    _resolve_draining_wait_timeout,
    _resolve_pool_switch_wait_timeout,
    _schedule_sync_best_effort_unsubscribe,
    _try_complete_and_claim_payload,
    _try_execute_complete_and_claim,
    _unpack_complete_and_claim_value,
    adapter_supports_flow_push,
    build_push_claim_payload,
    push_return_mode,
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
from ferricstore.worker_login import LoginKeeper
from ferricstore.worker_pool_runtime import (
    SyncWorkerPoolKeeper,
    validate_worker_pool_option,
)

_logger = logging.getLogger(__name__)


def sync_handle_unsolicited(adapter: Any, response: ProtocolResponse) -> None:
    """Give a frame nobody asked for to its push subscription, or to the events."""
    if response.opcode == _OP_FLOW_PUSH_BATCH:
        sync_dispatch_push_batch(adapter, response.value)
    else:
        adapter._enqueue_event(response.value)


def sync_send_no_reply(
    adapter: Any,
    opcode: int,
    lane_id: int,
    payload: bytes,
    flags: int = 0,
) -> None:
    """Send a request the server does not answer."""
    custom = getattr(adapter, "_send_no_reply", None)
    if custom is not None:
        custom(opcode, lane_id, payload, flags)
        return
    adapter._ensure_connected()
    with adapter._lock:
        sock = adapter._require_socket()
        request_id = adapter._next_request_id()
        header = _HEADER.pack(
            _MAGIC,
            _REQUEST_VERSION,
            flags | _FLAG_NO_REPLY,
            lane_id,
            opcode,
            request_id,
            len(payload),
        )
        validate_request_frame_size(adapter, len(header) + len(payload))
        write_timeout = _timeout_with_deadline(
            adapter.timeout,
            _sync_adapter_deadline(adapter),
        )
        _send_frames(sock, frame_parts(header, payload), timeout=write_timeout)
        adapter._last_activity = time.monotonic()


def sync_unregister_push_subscription(adapter: Any, subscription_id: int) -> None:
    """Forget a push subscription of this connection."""
    custom = getattr(adapter, "_unregister_push_subscription", None)
    if custom is not None:
        custom(subscription_id)
        return
    lock, subs = sync_push_registry(adapter)
    with lock:
        subs.pop(subscription_id, None)


def sync_push_registry(
    adapter: Any,
) -> tuple[threading.Lock, dict[int, queue.Queue[tuple[str, Any]]]]:
    """Get the lock and the inboxes of a connection's push subscriptions, made when missing."""
    lock = getattr(adapter, "_push_lock", None)
    if lock is None:
        lock = threading.Lock()
        adapter._push_lock = lock
    subs = getattr(adapter, "_push_subscriptions", None)
    if subs is None:
        subs = {}
        adapter._push_subscriptions = subs
    return lock, subs


def sync_dispatch_push_batch(adapter: Any, value: Any) -> None:
    """Put Flows the server pushed into the inbox of their subscription."""
    if not isinstance(value, tuple) or len(value) != 3:
        return
    sub_id, kind, payload = value
    lock, subs = sync_push_registry(adapter)
    with lock:
        inbox = subs.pop(sub_id, None) if kind == "terminated" else subs.get(sub_id)
    if inbox is not None:
        inbox.put((kind, payload))


def sync_fail_push_subscriptions(adapter: Any, exc: BaseException) -> None:
    """End every push subscription of a connection that was lost."""
    lock = getattr(adapter, "_push_lock", None)
    subs = getattr(adapter, "_push_subscriptions", None)
    if not subs:
        return
    if lock is not None:
        with lock:
            inboxes = list(subs.values())
            subs.clear()
    else:
        inboxes = list(subs.values())
        subs.clear()
    for inbox in inboxes:
        inbox.put(("closed", exc))


class _SyncAdapterHeartbeatClient:
    """Thin adapter shim so direct adapter push subscriptions can run pool heartbeats."""

    def __init__(self, adapter: Any) -> None:
        self._adapter = adapter

    def worker_heartbeat(
        self,
        pool: str,
        worker: str,
        partition_keys: Sequence[str | bytes],
        *,
        ttl_ms: int | None = None,
    ) -> WorkerHeartbeatResult:
        args = worker_heartbeat_args(pool, worker, partition_keys, ttl_ms=ttl_ms)
        try:
            raw = self._adapter.execute_command(*args)
        except FerricStoreError as exc:
            translated = translate_worker_heartbeat_error(exc)
            if translated is not exc:
                raise translated from exc
            raise
        return WorkerHeartbeatResult.from_resp(raw)

    def worker_leave(self, pool: str, worker: str) -> None:
        args = worker_leave_args(pool, worker)
        try:
            self._adapter.execute_command(*args)
        except FerricStoreError as exc:
            translated = translate_worker_heartbeat_error(exc)
            if translated is not exc:
                raise translated from exc
            raise


class _SyncPushInboxSink:
    """Routes one wire subscription id into its owning push subscription."""

    def __init__(
        self,
        sub_id: int,
        on_message: Callable[[int, tuple[str, Any]], None],
    ) -> None:
        self._sub_id = sub_id
        self._on_message = on_message

    def put(self, item: tuple[str, Any]) -> None:
        self._on_message(self._sub_id, item)


def _next_push_subscription_id(adapter: Any) -> int:
    lock, _subs = sync_push_registry(adapter)
    with lock:
        sub_id = int(getattr(adapter, "_push_subscription_seq", 0)) + 1
        adapter._push_subscription_seq = sub_id
        return sub_id


def sync_open_push_subscription(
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
) -> SyncFlowPushSubscription:
    """Open a push subscription on a connection.

    ``FlowClient.open_push_subscription`` is what a program uses: it calls this and turns the
    answers into Flows. It is also a method of :class:`ProtocolAdapter`, with the name
    ``open_flow_push_subscription``. Needs ferricstore2.

    Args:
        adapter: The connection, a :class:`ProtocolAdapter`. As a method, leave it out.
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
        >>> from ferricstore import ProtocolAdapter
        >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
        >>> jobs = adapter.open_flow_push_subscription(
        ...     flow_type="resize", worker="w1", initial_credits=1
        ... )
        >>> jobs.close()
        >>> adapter.close()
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
        pool_keeper: SyncWorkerPoolKeeper | None = None
    else:
        _validate_window((), prefer_window_ms, prefer_states)
        adapter._ensure_connected()
        if not adapter_supports_flow_push(adapter):
            raise FerricStoreError("server does not support flow_push_batch_v1")
        hb_client = _heartbeat_client or _SyncAdapterHeartbeatClient(adapter)
        pool_keeper = SyncWorkerPoolKeeper(hb_client, resolved_pool, default_worker=worker)
        pool_keeper.start()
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
        adapter._ensure_connected()
        if not adapter_supports_flow_push(adapter):
            raise FerricStoreError("server does not support flow_push_batch_v1")
        require_push_preference(adapter, claim_payload)
        sub_id = _next_push_subscription_id(adapter)
        body = _compact_flow_push_subscribe_payload(
            sub_id, initial_credits, max_batch, claim_payload
        )
        if body is None:
            raise ValueError("invalid flow push subscribe parameters")
        inbox: queue.Queue[tuple[str, Any]] = queue.Queue()
        subscription = SyncFlowPushSubscription(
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
        lock, subs = sync_push_registry(adapter)
        with lock:
            subs[sub_id] = subscription._make_sink(sub_id)  # type: ignore[assignment]
        request_on_lane = getattr(adapter, "_request_on_lane", adapter._request)
        open_settled = False
        try:
            response = request_on_lane(
                _OP_FLOW_PUSH_SUBSCRIBE,
                1,
                body,
                _FLAG_CUSTOM_PAYLOAD,
            )
            adapter._response_value(response)
            open_settled = True
        except Exception as exc:
            open_settled = True
            with lock:
                subs.pop(sub_id, None)
            if _is_unknown_subscribe_outcome(exc):
                _schedule_sync_best_effort_unsubscribe(adapter, 1, sub_id)
            subscription._login_keeper.close()
            raise
        finally:
            if not open_settled:
                with lock:
                    subs.pop(sub_id, None)
                _schedule_sync_best_effort_unsubscribe(adapter, 1, sub_id)
                subscription._login_keeper.close()
        if pool_keeper is not None:
            pool_keeper._on_assignment_adopted = subscription._on_pool_assignment_adopted
            subscription._on_pool_assignment_adopted(pool_keeper.assigned_partitions())
        opened = True
        return subscription
    finally:
        if not opened and pool_keeper is not None:
            pool_keeper.stop_and_leave()


class SyncFlowPushSubscription:
    """An open push subscription. ``open_push_subscription`` returns it.

    Needs ferricstore2.

    ``recv`` gives you the Flows the server has sent, and ``grant_credits`` lets it send
    more. Use it in ``with``, or call ``close`` yourself. One connection carries up to 64
    of them. When the connection is lost the subscription ends: open a new one.

    Attributes:
        subscription_id: The number of the subscription on its connection.

    Example:
        >>> client.create("resize-1", type="resize")
        b'OK'
        >>> jobs = client.open_push_subscription("resize", worker="w1", initial_credits=1)
        >>> [job.id for job in jobs.recv(timeout=5)]
        ['resize-1']
        >>> jobs.close()
    """

    def __init__(
        self,
        adapter: Any,
        subscription_id: int,
        lane_id: int,
        inbox: queue.Queue[tuple[str, Any]],
        *,
        decoder: Callable[[list[list[Any]]], Any] | None = None,
        lease_ms: int = 30_000,
        on_login_expiring: LoginExpiringCallback | None = None,
        _initial_credits: int = 0,
        _base_claim_options: dict[str, Any] | None = None,
        _claim_payload: dict[str, Any] | None = None,
        _prefer_states: tuple[str, ...] = (),
        _prefer_window_ms: int | None = None,
        _pool_keeper: SyncWorkerPoolKeeper | None = None,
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
        self._state_lock = threading.Lock()
        self._state_cond = threading.Condition(self._state_lock)
        self._resubscribe_lock = threading.Lock()
        self._active = _PushSubState(
            sub_id=subscription_id,
            credits=max(0, _initial_credits),
            active=True,
        )
        self._subs_by_id: dict[int, _PushSubState] = {subscription_id: self._active}
        self._draining: dict[int, _PushSubState] = {}
        self._max_draining = max(1, int(_max_draining))
        self._draining_wait_timeout_s = _draining_wait_timeout_s
        self._bg_ops: queue.Queue[tuple[str, int] | None] = queue.Queue()
        self._bg_thread: threading.Thread | None = None
        self._bg_closed = False
        self._pending_pool_partitions: tuple[str | bytes, ...] | None = None
        self._pool_switch_thread: threading.Thread | None = None
        self._pool_switch_warning_logged = False
        self._base_claim_options = dict(_base_claim_options) if _base_claim_options else None
        self._claim_payload = dict(_claim_payload) if _claim_payload else None
        self._prefer_states = _prefer_states
        self._prefer_window_ms = _prefer_window_ms
        self._pool_keeper = _pool_keeper
        self._login_keeper = LoginKeeper(
            adapter,
            on_drain=self._drain_for_expiring_login,
            on_login_expiring=on_login_expiring,
        )
        self._login_keeper.start()

    def _make_sink(self, sub_id: int) -> _SyncPushInboxSink:
        return _SyncPushInboxSink(sub_id, self._on_push_message)

    def _is_stopping_locked(self) -> bool:
        return self._closed or self._active_terminated or self._transport_failed

    def _is_stopping(self) -> bool:
        with self._state_cond:
            return self._is_stopping_locked()

    def _ensure_bg_thread_locked(self) -> None:
        if self._bg_closed:
            return
        if self._bg_thread is not None and self._bg_thread.is_alive():
            return
        thread = threading.Thread(
            target=self._run_bg_ops,
            name="ferricstore-push-bg-ops",
            daemon=True,
        )
        self._bg_thread = thread
        try:
            thread.start()
        except RuntimeError:
            self._bg_thread = None

    def _enqueue_bg_op(self, kind: str, value: int) -> None:
        with self._state_cond:
            if self._bg_closed:
                return
            self._ensure_bg_thread_locked()
            self._bg_ops.put_nowait((kind, value))

    def _run_bg_ops(self) -> None:
        current = threading.current_thread()
        try:
            while True:
                item = self._bg_ops.get()
                if item is None:
                    return
                kind, value = item
                try:
                    if kind == "unsub":
                        self._send_unsubscribe_and_unregister(value)
                    elif kind == "transfer" and not self._is_stopping():
                        self._grant_credits_impl(
                            value,
                            no_reply=False,
                            internal_transfer=True,
                        )
                except Exception:
                    _logger.warning(
                        "push background op %s(%d) failed",
                        kind,
                        value,
                        exc_info=True,
                    )
        except Exception:
            _logger.exception("push background ops thread crashed unexpectedly")
        finally:
            with self._state_cond:
                if self._bg_thread is current:
                    self._bg_thread = None

    def _send_unsubscribe_and_unregister(self, sub_id: int) -> None:
        body = _compact_flow_push_unsubscribe_payload(sub_id)
        try:
            if not self._transport_failed and not _adapter_transport_closed(self._adapter):
                request_on_lane = getattr(self._adapter, "_request_on_lane", self._adapter._request)
                with contextlib.suppress(Exception), _clear_command_timeout_override():
                    response = request_on_lane(
                        _OP_FLOW_PUSH_UNSUBSCRIBE,
                        self._lane_id,
                        body,
                        _FLAG_CUSTOM_PAYLOAD,
                    )
                    self._adapter._response_value(response)
        finally:
            sync_unregister_push_subscription(self._adapter, sub_id)
            with self._state_cond:
                self._draining.pop(sub_id, None)
                sub = self._subs_by_id.get(sub_id)
                if sub is not None and sub.in_flight_grants == 0:
                    self._subs_by_id.pop(sub_id, None)
                self._state_cond.notify_all()

    def _on_push_message(self, sub_id: int, item: tuple[str, Any]) -> None:
        kind, payload = item
        if kind == "jobs":
            delivered = len(payload) if isinstance(payload, Sequence) else 0
            unsub_id: int | None = None
            with self._state_cond:
                sub = self._subs_by_id.get(sub_id)
                if sub is not None and delivered > 0:
                    sub.credits -= delivered
                    if sub.ready_to_unsubscribe():
                        sub.unsubscribing = True
                        unsub_id = sub.sub_id
                    elif sub.active and sub.credits <= 0 and sub.in_flight_grants == 0:
                        self._state_cond.notify_all()
            self._inbox.put(item)
            if unsub_id is not None:
                self._enqueue_bg_op("unsub", unsub_id)
            return

        if kind == "terminated":
            transfer = 0
            should_enqueue_terminal = False
            with self._state_cond:
                sub = self._subs_by_id.get(sub_id)
                if sub is None:
                    return
                sub.closed_by_server = True
                if sub.active:
                    self._active_terminated = True
                    if not self._terminal_enqueued:
                        self._terminal_enqueued = True
                        should_enqueue_terminal = True
                    self._state_cond.notify_all()
                else:
                    self._draining.pop(sub_id, None)
                    if sub.in_flight_grants == 0:
                        self._subs_by_id.pop(sub_id, None)
                    if sub.credits > 0:
                        transfer = sub.credits
                        sub.credits -= transfer
                    self._state_cond.notify_all()
            if should_enqueue_terminal:
                self._inbox.put(item)
            elif transfer > 0 and not self._is_stopping():
                self._enqueue_bg_op("transfer", transfer)
            return

        # Transport-level failure ("closed"): end outer subscription once and wake waiters.
        should_enqueue_terminal = False
        with self._state_cond:
            self._transport_failed = True
            sub = self._subs_by_id.get(sub_id)
            if sub is not None:
                sub.closed_by_server = True
            self._draining.clear()
            if not self._terminal_enqueued:
                self._terminal_enqueued = True
                should_enqueue_terminal = True
            self._state_cond.notify_all()
        if should_enqueue_terminal:
            self._inbox.put(item)

    def _on_pool_assignment_adopted(self, partitions: tuple[str | bytes, ...]) -> None:
        with self._state_cond:
            if self._is_stopping_locked():
                return
            switch_running = (
                self._pool_switch_thread is not None and self._pool_switch_thread.is_alive()
            )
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
            self._state_cond.notify_all()
            if not switch_running:
                thread = threading.Thread(
                    target=self._run_pool_switches,
                    name="ferricstore-push-pool-switch",
                    daemon=True,
                )
                self._pool_switch_thread = thread
                try:
                    thread.start()
                except RuntimeError:
                    self._pool_switch_thread = None

    def _run_pool_switches(self) -> None:
        current = threading.current_thread()
        try:
            while True:
                with self._state_cond:
                    if self._is_stopping_locked():
                        if self._pool_switch_thread is current:
                            self._pool_switch_thread = None
                        return
                    partitions = self._pending_pool_partitions
                    if partitions is None:
                        if self._pool_switch_thread is current:
                            self._pool_switch_thread = None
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
                    self.resubscribe(
                        prefer_partitions=partitions[:cap],
                        prefer_states=prefer_states or None,
                        prefer_window_ms=prefer_window_ms,
                        _wait_timeout=_resolve_pool_switch_wait_timeout(
                            self._draining_wait_timeout_s
                        ),
                        _raise_on_timeout=True,
                    )
                except Exception as exc:
                    should_log = False
                    with self._state_cond:
                        self._pending_pool_partitions = None
                        if not self._is_stopping_locked() and not self._pool_switch_warning_logged:
                            self._pool_switch_warning_logged = True
                            should_log = True
                        if self._pool_switch_thread is current:
                            self._pool_switch_thread = None
                    if should_log:
                        _logger.warning(
                            "push subscription pool resubscribe failed; keeping active "
                            "subscription and retrying on next worker heartbeat: %s",
                            exc,
                        )
                    return
                with self._state_cond:
                    self._pool_switch_warning_logged = False
        except Exception:
            _logger.exception("push subscription pool switch runner crashed unexpectedly")
        finally:
            with self._state_cond:
                if self._pool_switch_thread is current:
                    self._pool_switch_thread = None

    def resubscribe(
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

                with client.open_push_subscription(
                    "page", worker="artist-1", initial_credits=4, partition_key="ANY"
                ) as jobs:
                    jobs.resubscribe(prefer_states=["draw"])
        """
        if self._base_claim_options is None:
            raise FerricStoreError("push subscription cannot resubscribe without claim options")
        with self._resubscribe_lock:
            with self._state_cond:
                if self._is_stopping_locked():
                    return False
            new_claim_payload = build_push_claim_payload(
                **self._base_claim_options,
                prefer_partitions=prefer_partitions,
                prefer_states=prefer_states,
                prefer_window_ms=prefer_window_ms,
            )
            with self._state_cond:
                if new_claim_payload == self._claim_payload:
                    return False
            require_push_preference(self._adapter, new_claim_payload)

            wait_timeout = _resolve_draining_wait_timeout(
                self._adapter,
                _wait_timeout,
                self._draining_wait_timeout_s,
            )
            deadline = time.monotonic() + wait_timeout
            with self._state_cond:
                while True:
                    if self._is_stopping_locked():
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
                    self._state_cond.wait(timeout=remaining)

            new_sub_id = _next_push_subscription_id(self._adapter)
            max_batch = int(self._base_claim_options["max_batch"])
            body = _compact_flow_push_subscribe_payload(new_sub_id, 0, max_batch, new_claim_payload)
            if body is None:
                raise ValueError("invalid flow push subscribe parameters")
            new_sub = _PushSubState(sub_id=new_sub_id, credits=0, active=False)
            with self._state_cond:
                self._subs_by_id[new_sub_id] = new_sub
            lock, subs = sync_push_registry(self._adapter)
            with lock:
                subs[new_sub_id] = self._make_sink(new_sub_id)  # type: ignore[assignment]
            request_on_lane = getattr(self._adapter, "_request_on_lane", self._adapter._request)
            subscribe_settled = False
            try:
                response = request_on_lane(
                    _OP_FLOW_PUSH_SUBSCRIBE,
                    self._lane_id,
                    body,
                    _FLAG_CUSTOM_PAYLOAD,
                )
                self._adapter._response_value(response)
                subscribe_settled = True
            except Exception as exc:
                subscribe_settled = True
                with lock:
                    subs.pop(new_sub_id, None)
                with self._state_cond:
                    self._subs_by_id.pop(new_sub_id, None)
                if (
                    _is_unknown_subscribe_outcome(exc)
                    and not self._is_stopping()
                    and not _adapter_transport_closed(self._adapter)
                ):
                    self._enqueue_bg_op("unsub", new_sub_id)
                raise
            finally:
                if not subscribe_settled:
                    with lock:
                        subs.pop(new_sub_id, None)
                    with self._state_cond:
                        self._subs_by_id.pop(new_sub_id, None)
                    if not self._is_stopping() and not _adapter_transport_closed(self._adapter):
                        self._enqueue_bg_op("unsub", new_sub_id)

            immediate_unsub_id: int | None = None
            abort_new_sub = False
            new_sub_closed_early = False
            with self._state_cond:
                if self._is_stopping_locked():
                    abort_new_sub = True
                    new_sub.unsubscribing = True
                elif new_sub.closed_by_server:
                    new_sub_closed_early = True
                    self._subs_by_id.pop(new_sub_id, None)
                else:
                    old_sub = self._active
                    old_sub.active = False
                    new_sub.active = True
                    self._active = new_sub
                    self.subscription_id = new_sub_id
                    self._claim_payload = new_claim_payload
                    self._prefer_states = tuple(new_claim_payload.get("prefer_states", ()))
                    self._prefer_window_ms = prefer_window_ms
                    if old_sub.ready_to_unsubscribe():
                        old_sub.unsubscribing = True
                        immediate_unsub_id = old_sub.sub_id
                    elif not old_sub.closed_by_server and not old_sub.unsubscribing:
                        self._draining[old_sub.sub_id] = old_sub
                        self._ensure_bg_thread_locked()
                    elif old_sub.closed_by_server and old_sub.in_flight_grants == 0:
                        self._subs_by_id.pop(old_sub.sub_id, None)
                    self._state_cond.notify_all()
            if abort_new_sub:
                self._send_unsubscribe_and_unregister(new_sub_id)
                return False
            if new_sub_closed_early:
                sync_unregister_push_subscription(self._adapter, new_sub_id)
                raise FerricStoreError("new push subscription closed before activation")
            if immediate_unsub_id is not None:
                self._send_unsubscribe_and_unregister(immediate_unsub_id)
            return True

    def _drain_for_expiring_login(self, _event: LoginExpiringEvent) -> None:
        self.close()

    @property
    def closed(self) -> bool:
        """Whether the subscription has ended."""
        return self._closed

    def recv(self, timeout: float | None = None) -> Any | None:
        """Wait for the next Flows.

        Args:
            timeout: Wait at most this many seconds. For ever when left out.

        Returns:
            A list of claimed Flows, or ``None`` when nothing came in time.

        Raises:
            FerricStoreError: The subscription has ended: you closed it, the server did, or
                the connection was lost.

        Example:
            >>> jobs = client.open_push_subscription("resize", worker="w1", initial_credits=1)
            >>> print(jobs.recv(timeout=0.05))
            None
            >>> jobs.close()
        """
        if self._closed and self._inbox.empty():
            raise FerricStoreError("flow push subscription is closed")
        try:
            kind, payload = self._inbox.get(timeout=timeout)
        except queue.Empty:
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

    def grant_credits(self, credits: int, *, no_reply: bool = True) -> None:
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
            ...     made = client.create(f"resize-{number}", type="resize")
            >>> jobs = client.open_push_subscription("resize", worker="w1", initial_credits=1)
            >>> first = jobs.recv(timeout=5)
            >>> jobs.grant_credits(1)
            >>> second = jobs.recv(timeout=5)
            >>> len(first), len(second)
            (1, 1)
            >>> jobs.close()
        """
        if self._is_stopping():
            raise FerricStoreError("flow push subscription is closed")
        if credits <= 0:
            return
        self._grant_credits_impl(credits, no_reply=no_reply, internal_transfer=False)

    def _grant_credits_impl(
        self,
        credits: int,
        *,
        no_reply: bool,
        internal_transfer: bool,
    ) -> None:
        remaining_attempts = _MAX_GRANT_RETRY_ATTEMPTS
        while remaining_attempts > 0:
            remaining_attempts -= 1
            with self._state_cond:
                if self._is_stopping_locked():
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
                    sync_send_no_reply(
                        self._adapter,
                        _OP_FLOW_PUSH_CREDIT,
                        self._lane_id,
                        body,
                        _FLAG_CUSTOM_PAYLOAD,
                    )
                else:
                    response = self._adapter._request(
                        _OP_FLOW_PUSH_CREDIT,
                        self._lane_id,
                        body,
                        _FLAG_CUSTOM_PAYLOAD,
                    )
                    self._adapter._response_value(response)
            except Exception as exc:
                grant_settled = True
                retry_on_active = False
                unsub_id: int | None = None
                with self._state_cond:
                    target.in_flight_grants -= 1
                    if (
                        not self._is_stopping_locked()
                        and self._active is not target
                        and (
                            _is_closed_push_subscription_error(exc)
                            or (
                                target.closed_by_server
                                and isinstance(exc, FerricStoreError)
                                and not _is_transport_disconnect_error(exc)
                            )
                        )
                    ):
                        retry_on_active = True
                    if target.ready_to_unsubscribe():
                        target.unsubscribing = True
                        unsub_id = target.sub_id
                    elif target.closed_by_server and target.in_flight_grants == 0:
                        self._draining.pop(target.sub_id, None)
                        self._subs_by_id.pop(target.sub_id, None)
                    if target.in_flight_grants == 0 and (
                        (target.active and target.credits <= 0) or target.closed_by_server
                    ):
                        self._state_cond.notify_all()
                if unsub_id is not None:
                    self._enqueue_bg_op("unsub", unsub_id)
                if retry_on_active:
                    continue
                if internal_transfer:
                    _logger.warning(
                        "background credit transfer of %d credits failed for sub_id=%d",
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
                    abort_unsub_id: int | None = None
                    with self._state_cond:
                        target.in_flight_grants -= 1
                        if target.ready_to_unsubscribe():
                            target.unsubscribing = True
                            abort_unsub_id = target.sub_id
                        elif target.closed_by_server and target.in_flight_grants == 0:
                            self._draining.pop(target.sub_id, None)
                            self._subs_by_id.pop(target.sub_id, None)
                        if target.in_flight_grants == 0 and (
                            (target.active and target.credits <= 0) or target.closed_by_server
                        ):
                            self._state_cond.notify_all()
                    if abort_unsub_id is not None:
                        self._enqueue_bg_op("unsub", abort_unsub_id)

            transfer = 0
            unsub_id = None
            with self._state_cond:
                target.in_flight_grants -= 1
                target.credits += credits
                if target.closed_by_server:
                    if target.credits > 0:
                        transfer = target.credits
                        target.credits -= transfer
                    if target.in_flight_grants == 0:
                        self._draining.pop(target.sub_id, None)
                        self._subs_by_id.pop(target.sub_id, None)
                        self._state_cond.notify_all()
                elif target.ready_to_unsubscribe():
                    target.unsubscribing = True
                    unsub_id = target.sub_id
                elif target.active and target.credits <= 0 and target.in_flight_grants == 0:
                    self._state_cond.notify_all()

            if unsub_id is not None:
                self._enqueue_bg_op("unsub", unsub_id)
            if transfer > 0 and not self._is_stopping():
                if internal_transfer:
                    credits = transfer
                    continue
                self._enqueue_bg_op("transfer", transfer)
            return

    def close(self) -> None:
        """Tell the server to send no more. A second call does nothing.

        Flows you received and did not finish stay yours until their lease runs out. Hand them
        back with ``release`` when another worker should have them at once.

        Example:
            >>> jobs = client.open_push_subscription("resize", worker="w1", initial_credits=1)
            >>> jobs.close()
            >>> jobs.closed
            True
        """
        with self._state_cond:
            already_started = self._close_started
            self._close_started = True
            self._closed = True
            self._pending_pool_partitions = None
            self._state_cond.notify_all()
        if already_started:
            self._login_keeper.close()
            if self._pool_keeper is not None:
                self._pool_keeper.stop_and_leave()
            return

        remaining_unregistered: list[int] = []
        bg_thread: threading.Thread | None = None
        pool_switch_thread: threading.Thread | None = None
        with self._resubscribe_lock:
            to_unsub: list[int] = []
            with self._state_cond:
                for sub_id, sub in list(self._subs_by_id.items()):
                    if not sub.closed_by_server and not sub.unsubscribing:
                        sub.unsubscribing = True
                        to_unsub.append(sub_id)
                    elif not sub.closed_by_server:
                        remaining_unregistered.append(sub_id)
                self._bg_closed = True
                bg_thread = self._bg_thread
                pool_switch_thread = self._pool_switch_thread
                if bg_thread is not None:
                    self._bg_ops.put_nowait(None)
                self._state_cond.notify_all()
            for sub_id in to_unsub:
                self._send_unsubscribe_and_unregister(sub_id)

        if bg_thread is not None and bg_thread is not threading.current_thread():
            bg_thread.join(timeout=_BG_JOIN_TIMEOUT_S)
        if pool_switch_thread is not None and pool_switch_thread is not threading.current_thread():
            pool_switch_thread.join(timeout=_BG_JOIN_TIMEOUT_S)

        with self._state_cond:
            still_present = [sid for sid in remaining_unregistered if sid in self._subs_by_id]
            self._draining.clear()
            self._subs_by_id.clear()
        for sub_id in still_present:
            sync_unregister_push_subscription(self._adapter, sub_id)

        self._login_keeper.close()
        if self._pool_keeper is not None:
            self._pool_keeper.stop_and_leave()

    def __enter__(self) -> SyncFlowPushSubscription:
        """Give the subscription, so that ``with`` closes it at the end."""
        return self

    def __exit__(self, *_exc: object) -> None:
        """Close the subscription."""
        self.close()


__all__ = [
    "MAX_DRAINING_SUBSCRIPTIONS",
    "SyncFlowPushSubscription",
    "_is_complete_and_claim_pair",
    "_try_complete_and_claim_payload",
    "_try_execute_complete_and_claim",
    "_unpack_complete_and_claim_value",
    "adapter_supports_flow_push",
    "build_push_claim_payload",
    "push_return_mode",
    "require_push_preference",
    "sync_dispatch_push_batch",
    "sync_fail_push_subscriptions",
    "sync_handle_unsolicited",
    "sync_open_push_subscription",
    "sync_push_registry",
    "sync_send_no_reply",
    "sync_unregister_push_subscription",
]
