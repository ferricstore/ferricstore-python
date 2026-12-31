"""Push subscriptions of the blocking client: the server sends Flows without being asked."""

from __future__ import annotations

import contextlib
import queue
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import replace
from typing import Any

from ferricstore.batch_core import batch_results
from ferricstore.claim_preference import (
    _validate_window,
    max_preferred_partitions_for_states,
    validate_prefer_partitions,
    validate_prefer_states,
    validate_preference_footprint,
)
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
    _OP_FLOW_COMPLETE_AND_CLAIM,
    _OP_FLOW_PUSH_BATCH,
    _OP_FLOW_PUSH_CREDIT,
    _OP_FLOW_PUSH_SUBSCRIBE,
    _OP_FLOW_PUSH_UNSUBSCRIBE,
    _REQUEST_VERSION,
    ProtocolCommand,
    ProtocolResponse,
)
from ferricstore.protocol_flow_codec import (
    _compact_complete_and_claim_payload,
    _compact_flow_push_credit_payload,
    _compact_flow_push_subscribe_payload,
    _compact_flow_push_unsubscribe_payload,
)
from ferricstore.protocol_framing import frame_parts
from ferricstore.protocol_framing import send_frames as _send_frames
from ferricstore.protocol_negotiation import validate_request_frame_size
from ferricstore.protocol_pipeline_codec import _command_wait_s
from ferricstore.protocol_transport_commands import compact_preferred_claim_request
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


def adapter_supports_flow_push(adapter: Any) -> bool:
    """Whether the server of this connection can push Flows."""
    codecs = getattr(adapter, "_compact_response_codecs", None)
    return isinstance(codecs, dict) and codecs.get(_OP_FLOW_PUSH_BATCH) == "flow_push_batch_v1"


def require_push_preference(adapter: Any, claim_payload: dict[str, Any]) -> None:
    """Refuse a preference that the server's only subscribe form cannot carry."""
    if "prefer_partitions" in claim_payload and not getattr(adapter, "_claim_preference", False):
        raise FerricStoreError(
            "this server does not support prefer_partitions; it needs ferricstore2 0.2.12 or newer",
            retryable=False,
            safe_to_retry=False,
        )
    if "prefer_states" in claim_payload and not getattr(adapter, "_claim_state_preference", False):
        raise FerricStoreError(
            "this server does not support prefer_states; it needs ferricstore2 0.2.18 or newer",
            retryable=False,
            safe_to_retry=False,
        )


def _is_complete_and_claim_pair(commands: list[tuple[Any, ...]]) -> bool:
    if len(commands) != 2 or not commands[0] or not commands[1]:
        return False
    first = commands[0][0]
    second = commands[1][0]
    if isinstance(first, bytes):
        first = first.decode("ascii", errors="ignore")
    if isinstance(second, bytes):
        second = second.decode("ascii", errors="ignore")
    return (
        isinstance(first, str)
        and isinstance(second, str)
        and first.upper() == "FLOW.COMPLETE_MANY"
        and second.upper() == "FLOW.CLAIM_DUE"
    )


def _try_complete_and_claim_payload(
    host: Any,
    commands: list[tuple[Any, ...]],
    protocol_commands: list[ProtocolCommand] | None,
) -> bytes | None:
    if not _is_complete_and_claim_pair(commands):
        return None
    codecs = getattr(host, "_compact_response_codecs", None)
    if not isinstance(codecs, dict) or codecs.get(_OP_FLOW_COMPLETE_AND_CLAIM) != (
        "flow_complete_and_claim_v1"
    ):
        return None
    if protocol_commands is not None and len(protocol_commands) == 2:
        complete_cmd, claim_cmd = protocol_commands
    else:
        complete_cmd = host._build_protocol_command(*commands[0])
        claim_cmd = host._build_protocol_command(*commands[1])
    claim_payload, claim_flags = compact_preferred_claim_request(
        host,
        claim_cmd.opcode,
        claim_cmd.payload,
        claim_cmd.flags,
    )
    if claim_payload is not claim_cmd.payload or claim_flags != claim_cmd.flags:
        claim_cmd = replace(claim_cmd, payload=claim_payload, flags=claim_flags)
    return _compact_complete_and_claim_payload(complete_cmd, claim_cmd)


def _unpack_complete_and_claim_value(value: Any) -> tuple[Any, Any]:
    if not isinstance(value, tuple) or len(value) != 2:
        raise FerricStoreError(
            "unexpected FLOW.COMPLETE_AND_CLAIM response payload",
            raw=value,
        )
    return value[0], value[1]


def _try_execute_complete_and_claim(
    host: Any,
    request: Callable[..., ProtocolResponse],
    lane_id: int,
    commands: list[tuple[Any, ...]],
    protocol_commands: list[ProtocolCommand] | None,
    *,
    wait_s: float | None = None,
) -> list[Any] | None:
    if not _is_complete_and_claim_pair(commands):
        return None
    ensure_connected = getattr(host, "_ensure_connected", None)
    if callable(ensure_connected) and (
        hasattr(host, "_connect_lock") or "_ensure_connected" in getattr(host, "__dict__", {})
    ):
        ensure_connected()
    fused_payload = _try_complete_and_claim_payload(host, commands, protocol_commands)
    if fused_payload is None:
        return None
    effective_wait_s = _command_wait_s(commands[1]) if wait_s is None else wait_s
    if effective_wait_s:
        response = request(
            _OP_FLOW_COMPLETE_AND_CLAIM,
            lane_id,
            fused_payload,
            _FLAG_CUSTOM_PAYLOAD,
            wait_s=effective_wait_s,
        )
    else:
        response = request(
            _OP_FLOW_COMPLETE_AND_CLAIM,
            lane_id,
            fused_payload,
            _FLAG_CUSTOM_PAYLOAD,
        )
    complete_value, claim_value = _unpack_complete_and_claim_value(host._response_value(response))
    return batch_results([complete_value, claim_value])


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


def build_push_claim_payload(
    *,
    flow_type: str,
    worker: str,
    max_batch: int,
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
) -> dict[str, Any]:
    """Turn the options of a push subscription into the claim the server repeats for it."""
    claim_payload: dict[str, Any] = {
        "type": flow_type,
        "worker": worker,
        "lease_ms": lease_ms,
        "limit": max_batch,
        "return": return_mode,
        "reclaim_expired": reclaim_expired,
        "reclaim_ratio": reclaim_ratio,
    }
    if state is not None:
        claim_payload["state"] = state
    if partition_key is not None:
        claim_payload["partition_key"] = partition_key
    if partition_keys is not None:
        claim_payload["partition_keys"] = list(partition_keys)
    if priority is not None:
        claim_payload["priority"] = priority
    window = _validate_window(prefer_partitions, prefer_window_ms, prefer_states)
    preferred_partitions = (
        validate_prefer_partitions(prefer_partitions) if prefer_partitions is not None else ()
    )
    preferred_states = (
        validate_prefer_states(prefer_states, state=state) if prefer_states is not None else ()
    )
    if preferred_partitions or preferred_states:
        validate_preference_footprint(preferred_partitions, preferred_states)
        if preferred_partitions:
            claim_payload["prefer_partitions"] = list(preferred_partitions)
        if preferred_states:
            claim_payload["prefer_states"] = list(preferred_states)
        if window is not None:
            claim_payload["prefer_window_ms"] = window
    return claim_payload


def push_return_mode(*, include_state: bool, include_attributes: bool) -> str:
    """Name the row format that has the fields asked for."""
    if include_state and include_attributes:
        return "JOBS_COMPACT_STATE_ATTRS"
    if include_state:
        return "JOBS_COMPACT_STATE"
    if include_attributes:
        return "JOBS_COMPACT_ATTRS"
    return "JOBS_COMPACT"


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
    """Routes one wire subscription id into a stable subscription inbox."""

    def __init__(
        self,
        inbox: queue.Queue[tuple[str, Any]],
        sub_id: int,
        *,
        is_current: Callable[[int], bool],
        on_jobs: Callable[[int], None],
    ) -> None:
        self._inbox = inbox
        self._sub_id = sub_id
        self._is_current = is_current
        self._on_jobs = on_jobs

    def put(self, item: tuple[str, Any]) -> None:
        kind, payload = item
        if kind == "jobs":
            if isinstance(payload, Sequence):
                self._on_jobs(len(payload))
            self._inbox.put(item)
            return
        if self._is_current(self._sub_id):
            self._inbox.put(item)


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
        )
        lock, subs = sync_push_registry(adapter)
        with lock:
            subs[sub_id] = subscription._make_sink(sub_id)  # type: ignore[assignment]
        try:
            response = adapter._request(
                _OP_FLOW_PUSH_SUBSCRIBE,
                1,
                body,
                _FLAG_CUSTOM_PAYLOAD,
            )
            adapter._response_value(response)
        except Exception:
            with lock:
                subs.pop(sub_id, None)
            subscription._login_keeper.close()
            raise
        if pool_keeper is not None:
            pool_keeper._on_partitions_changed = subscription._on_pool_partitions_changed
        return subscription
    except BaseException:
        if pool_keeper is not None:
            pool_keeper.stop_and_leave()
        raise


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
        self._state_lock = threading.Lock()
        self._resubscribe_lock = threading.Lock()
        self._outstanding_credits = max(0, _initial_credits)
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
        return _SyncPushInboxSink(
            self._inbox,
            sub_id,
            is_current=self._is_current_sub_id,
            on_jobs=self._consume_credits,
        )

    def _is_current_sub_id(self, sub_id: int) -> bool:
        with self._state_lock:
            return self.subscription_id == sub_id

    def _consume_credits(self, delivered: int) -> None:
        with self._state_lock:
            self._outstanding_credits = max(0, self._outstanding_credits - delivered)

    def _on_pool_partitions_changed(self, partitions: tuple[str | bytes, ...]) -> None:
        cap = max_preferred_partitions_for_states(len(self._prefer_states))
        self.resubscribe(
            prefer_partitions=partitions[:cap],
            prefer_states=self._prefer_states or None,
            prefer_window_ms=self._prefer_window_ms,
        )

    def resubscribe(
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

                with client.open_push_subscription(
                    "page", worker="artist-1", initial_credits=4, partition_key="ANY"
                ) as jobs:
                    jobs.resubscribe(prefer_states=["draw"])
        """
        if self._base_claim_options is None:
            raise FerricStoreError("push subscription cannot resubscribe without claim options")
        with self._resubscribe_lock:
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
            with self._state_lock:
                old_sub_id = self.subscription_id
                credits = self._outstanding_credits
            new_sub_id = _next_push_subscription_id(self._adapter)
            max_batch = int(self._base_claim_options["max_batch"])
            body = _compact_flow_push_subscribe_payload(
                new_sub_id, credits, max_batch, new_claim_payload
            )
            if body is None:
                raise ValueError("invalid flow push subscribe parameters")
            lock, subs = sync_push_registry(self._adapter)
            with lock:
                subs[new_sub_id] = self._make_sink(new_sub_id)  # type: ignore[assignment]
            try:
                response = self._adapter._request(
                    _OP_FLOW_PUSH_SUBSCRIBE,
                    self._lane_id,
                    body,
                    _FLAG_CUSTOM_PAYLOAD,
                )
                self._adapter._response_value(response)
            except Exception:
                with lock:
                    subs.pop(new_sub_id, None)
                raise
            with self._state_lock:
                self.subscription_id = new_sub_id
                self._claim_payload = new_claim_payload
                self._prefer_states = tuple(new_claim_payload.get("prefer_states", ()))
                self._prefer_window_ms = prefer_window_ms
            # Unsubscribe old AFTER new succeeded; keep old sink registered until
            # UNSUBSCRIBE finishes so already-pushed Flows are never dropped.
            old_unsub = _compact_flow_push_unsubscribe_payload(old_sub_id)
            try:
                with contextlib.suppress(Exception):
                    response = self._adapter._request(
                        _OP_FLOW_PUSH_UNSUBSCRIBE,
                        self._lane_id,
                        old_unsub,
                        _FLAG_CUSTOM_PAYLOAD,
                    )
                    self._adapter._response_value(response)
            finally:
                sync_unregister_push_subscription(self._adapter, old_sub_id)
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
        if self._closed:
            raise FerricStoreError("flow push subscription is closed")
        if credits <= 0:
            return
        with self._state_lock:
            sub_id = self.subscription_id
            self._outstanding_credits += credits
        body = _compact_flow_push_credit_payload(sub_id, credits)
        if no_reply:
            sync_send_no_reply(
                self._adapter,
                _OP_FLOW_PUSH_CREDIT,
                self._lane_id,
                body,
                _FLAG_CUSTOM_PAYLOAD,
            )
            return
        response = self._adapter._request(
            _OP_FLOW_PUSH_CREDIT,
            self._lane_id,
            body,
            _FLAG_CUSTOM_PAYLOAD,
        )
        self._adapter._response_value(response)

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
        if self._closed:
            self._login_keeper.close()
            if self._pool_keeper is not None:
                self._pool_keeper.stop_and_leave()
            return
        with self._resubscribe_lock:
            if self._closed:
                return
            self._closed = True
            with self._state_lock:
                sub_id = self.subscription_id
            body = _compact_flow_push_unsubscribe_payload(sub_id)
            try:
                with contextlib.suppress(Exception):
                    response = self._adapter._request(
                        _OP_FLOW_PUSH_UNSUBSCRIBE,
                        self._lane_id,
                        body,
                        _FLAG_CUSTOM_PAYLOAD,
                    )
                    self._adapter._response_value(response)
            finally:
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
