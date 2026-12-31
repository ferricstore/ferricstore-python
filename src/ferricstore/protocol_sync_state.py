"""Options and state of one native connection."""

from __future__ import annotations

import contextlib
import socket
import ssl
import threading
import time
from collections import deque
from collections.abc import Callable
from concurrent.futures import Future
from functools import cached_property, partial
from typing import Any, TypeVar, cast

from ferricstore.config_validation import (
    validate_host,
    validate_optional_thread_wait_seconds,
    validate_port,
)
from ferricstore.errors import FerricStoreError
from ferricstore.lifecycle_core import (
    RetryableResourceSet,
    close_resources_sync,
)
from ferricstore.protocol_common import (
    _notify_event_listeners,
    _validated_route_lane,
)
from ferricstore.protocol_config import ProtocolRuntimeConfig
from ferricstore.protocol_constants import (
    _DEFAULT_MAX_DECODED_COLLECTION_ITEMS,
    _DEFAULT_MAX_DECOMPRESSED_RESPONSE_BYTES,
    _DEFAULT_MAX_EVENT_QUEUE_SIZE,
    _DEFAULT_MAX_RESPONSE_BYTES,
    _DEFAULT_MAX_RESPONSE_CHUNKS,
    _DEFAULT_PROTOCOL_LANES,
    ProtocolResponse,
)
from ferricstore.protocol_events import append_expanded_pubsub_events
from ferricstore.protocol_framing import ResponseFrameAssembler, ResponseIdentity
from ferricstore.protocol_lifecycle import (
    DEFAULT_MAX_BATCH_ITEMS,
    DEFAULT_MAX_INFLIGHT_REQUESTS,
    DEFAULT_MAX_PENDING_REQUEST_BYTES,
    PendingRequestBudget,
    SyncDeadlineScheduler,
)
from ferricstore.protocol_negotiation import reset_hello_negotiation
from ferricstore.protocol_push import (
    sync_fail_push_subscriptions,
    sync_open_push_subscription,
)
from ferricstore.protocol_sync_pending import SyncPendingRequestRegistry
from ferricstore.protocol_tls import ProtocolTLSContextMixin
from ferricstore.protocol_waiting_lanes import WaitingLanes

_StateAdapter = TypeVar("_StateAdapter", bound="_SyncProtocolStateMixin")


class _SyncProtocolStateMixin(ProtocolTLSContextMixin):
    """Connection lifecycle, event, and pending-request state for the sync adapter."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 6388,
        *,
        username: str | None = None,
        password: str | None = None,
        tls: bool = False,
        timeout: float | None = 30.0,
        client_name: str | None = "ferricstore-python",
        compression: str = "none",
        lanes: int = _DEFAULT_PROTOCOL_LANES,
        ssl_context: ssl.SSLContext | None = None,
        heartbeat_interval: float | None = 30.0,
        heartbeat_timeout: float | None = 30.0,
        max_response_bytes: int | None = _DEFAULT_MAX_RESPONSE_BYTES,
        max_response_chunks: int | None = _DEFAULT_MAX_RESPONSE_CHUNKS,
        max_decompressed_response_bytes: int | None = _DEFAULT_MAX_DECOMPRESSED_RESPONSE_BYTES,
        max_event_queue_size: int | None = _DEFAULT_MAX_EVENT_QUEUE_SIZE,
        max_decoded_collection_items: int | None = _DEFAULT_MAX_DECODED_COLLECTION_ITEMS,
        max_inflight_requests: int | None = DEFAULT_MAX_INFLIGHT_REQUESTS,
        max_pending_request_bytes: int | None = DEFAULT_MAX_PENDING_REQUEST_BYTES,
        max_batch_items: int | None = DEFAULT_MAX_BATCH_ITEMS,
        _fixed_lane_id: int | None = None,
        _is_session_adapter: bool = False,
    ) -> None:
        """Connect to a server.

        ``from_url`` does the same from an address, and is what you usually want.

        Args:
            host: The server's host name or IP address.
            port: The server's port. 6388 without TLS; servers usually offer TLS on 6389.
            username: The user to sign in as. ``"default"`` when you give only a password.
            password: The password. Without it the connection does not sign in.
            tls: ``True`` encrypts the connection and checks the server's certificate.
            timeout: How long to wait for an answer, in seconds, and for the connection to open.
                ``None`` waits for ever.
            client_name: A name for this connection, shown by the server's ``CLIENT LIST``.
            compression: ``"zlib"`` makes large requests and answers smaller at the cost of
                time. Worth it only on a slow network.
            lanes: How many queues share the connection. Requests in different queues do not wait
                for each other at the server.

            ssl_context: Your own TLS settings: a private certificate authority, or a client
                certificate. It must check the server's certificate and host name.
            heartbeat_interval: Check after this many seconds of silence that the connection
                still lives. ``None`` or ``0`` never checks.
            heartbeat_timeout: Close the connection when such a check gets no answer within this
                many seconds.
            max_response_bytes: Refuse a larger answer: protection against running out of
                memory. ``None`` accepts any size.
            max_response_chunks: Refuse an answer in more pieces than this.
            max_decompressed_response_bytes: Refuse an answer that grows larger than this when it
                is decompressed.
            max_event_queue_size: How many events to keep until ``wait_event`` takes them. One
                more ends in an error, so that a program that stopped reading notices.
            max_decoded_collection_items: Refuse an answer with more list and map items than
                this.
            max_inflight_requests: Refuse a request when this many are under way.
            max_pending_request_bytes: Refuse a request when this many bytes are under way.
            max_batch_items: Refuse a batch with more commands than this.

        Raises:
            FerricStoreError: No server answered, or it refused the user or password.
        """
        runtime_config = ProtocolRuntimeConfig.build(
            timeout=timeout,
            heartbeat_interval=heartbeat_interval,
            heartbeat_timeout=heartbeat_timeout,
            lanes=lanes,
            max_response_bytes=max_response_bytes,
            max_response_chunks=max_response_chunks,
            max_decompressed_response_bytes=max_decompressed_response_bytes,
            max_event_queue_size=max_event_queue_size,
            max_decoded_collection_items=max_decoded_collection_items,
            max_inflight_requests=max_inflight_requests,
            max_pending_request_bytes=max_pending_request_bytes,
            max_batch_items=max_batch_items,
            tls=tls,
        )
        self.host = validate_host(host)
        self.port = validate_port(port)
        self.username = username or "default"
        self.password = password
        self.tls = runtime_config.tls
        self.timeout = runtime_config.timeout
        self.client_name = client_name
        self.compression = compression
        self.lanes = runtime_config.lanes
        self.ssl_context = ssl_context
        self._default_ssl_context: ssl.SSLContext | None = None
        self.heartbeat_interval = runtime_config.heartbeat_interval
        self.heartbeat_timeout = runtime_config.heartbeat_timeout
        self._configured_max_response_bytes = runtime_config.max_response_bytes
        self.max_response_bytes = self._configured_max_response_bytes
        self.max_response_chunks = runtime_config.max_response_chunks
        self._configured_max_decompressed_response_bytes = (
            runtime_config.max_decompressed_response_bytes
        )
        self.max_decompressed_response_bytes = self._configured_max_decompressed_response_bytes
        self.max_event_queue_size = runtime_config.max_event_queue_size
        self.max_decoded_collection_items = runtime_config.max_decoded_collection_items
        self.max_inflight_requests = runtime_config.max_inflight_requests
        self.max_pending_request_bytes = runtime_config.max_pending_request_bytes
        self.max_batch_items = runtime_config.max_batch_items
        self._fixed_lane_id = _validated_route_lane(_fixed_lane_id)
        self.requires_explicit_session = not _is_session_adapter
        self.client = self
        self._lock = threading.Lock()
        self._connect_lock = threading.Lock()
        self._transport_state_lock = threading.Lock()
        self._deadline_context = threading.local()
        self._request_id = 0
        self._lane_cursor = 0
        self._waiting_lanes = WaitingLanes()
        self._sock: socket.socket | ssl.SSLSocket | None = None
        self._reader_thread: threading.Thread | None = None
        self._pending_lock = threading.Lock()
        self._pending: dict[int, Future[ProtocolResponse]] = {}
        self._pending_budget = PendingRequestBudget(
            max_requests=self.max_inflight_requests,
            max_bytes=self.max_pending_request_bytes,
        )
        self._deadline_scheduler = SyncDeadlineScheduler(
            self._expire_pending_request,
            thread_name="ferricstore-protocol-deadlines",
        )
        self._pending_traces: dict[int, dict[str, Any]] = {}
        self._pending_response_item_counts: dict[int, int] = {}
        self._pending_response_identities: dict[int, ResponseIdentity] = {}
        self._response_frame_assembler = ResponseFrameAssembler(
            max_body_bytes=self.max_response_bytes,
            max_chunks=self.max_response_chunks,
        )
        self._compact_response_codecs: dict[int, str] = {}
        self._auth_required = False
        self._authenticated = False
        self._negotiated_capabilities: Any = None
        self._server_max_frame_bytes: int | None = None
        self._compact_pipeline = True
        self._compact_pubsub_publish = self._compact_stream_xadd = False
        self._claim_preference = False
        self._claim_state_preference = False
        self._worker_heartbeat = False
        self._flow_archive = False
        self._pending_transport_bindings: dict[
            int, tuple[int, socket.socket | ssl.SSLSocket | None]
        ] = {}
        self._transport_generation = 0
        self._events: deque[Any] = deque()
        self._events_cv = threading.Condition()
        self._event_error: BaseException | None = None
        self._event_listeners: list[Callable[[], None]] = []
        self._idle_listeners: list[Callable[[], None]] = []
        self._subscription_lock = threading.Lock()
        self._flow_wake_subscriptions: list[dict[str, Any]] = []
        self._heartbeat_thread: threading.Thread | None = None
        self._heartbeat_stop: threading.Event | None = None
        self._heartbeat_pause_count = 0
        self._last_activity = time.monotonic()
        self._closed = False
        self._connecting = False
        self._connecting_thread_id: int | None = None
        self._connection_ready = False
        self._retired_sockets = RetryableResourceSet(())
        self._transport_close_lock = threading.Lock()
        self._ensure_connected()

    @property
    def events(self) -> list[Any]:
        """The events that arrived and that no ``wait_event`` has taken yet, oldest first."""
        with self._events_cv:
            return list(self._events)

    @property
    def backpressure_scope(self) -> tuple[str, bool, str, int, str]:
        """What names the server and user, so that clients of the same one slow down together."""
        return ("protocol", self.tls, self.host.lower(), self.port, self.username)

    @property
    def pending_request_count(self) -> int:
        """How many requests wait for an answer now. ``max_inflight_requests`` limits it."""
        with self._pending_state_lock():
            return self._pending_request_budget().count

    @property
    def pending_request_bytes(self) -> int:
        """How many bytes the waiting requests have. ``max_pending_request_bytes`` limits it."""
        with self._pending_state_lock():
            return self._pending_request_budget().total_bytes

    def add_event_listener(self, listener: Callable[[], None]) -> None:
        """Have a function called whenever an event arrives or the connection fails.

        Use it to wake a loop that waits for several things. Read the events themselves with
        ``wait_event``. The same function twice counts once.

        Args:
            listener: A function without arguments. It runs on the connection's own thread, so
                only set a flag in it.

        Example:
            >>> import threading
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> arrived = threading.Event()
            >>> adapter.add_event_listener(arrived.set)
            >>> adapter.remove_event_listener(arrived.set)
            >>> adapter.close()
        """
        with self._events_cv:
            if listener not in self._event_listeners:
                self._event_listeners.append(listener)

    def remove_event_listener(self, listener: Callable[[], None]) -> None:
        """Stop calling a function that ``add_event_listener`` registered.

        Args:
            listener: The same function. One that is not registered is ignored.

        Example:
            >>> import threading
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> arrived = threading.Event()
            >>> adapter.add_event_listener(arrived.set)
            >>> adapter.remove_event_listener(arrived.set)
            >>> adapter.close()
        """
        with self._events_cv, contextlib.suppress(ValueError):
            self._event_listeners.remove(listener)

    def add_idle_listener(self, listener: Callable[[], None]) -> None:
        """Have a function called whenever the last request under way has its answer.

        Topology pools use it to close a connection to a node that left, once nothing waits on
        it. The same function twice counts once.

        Args:
            listener: A function without arguments.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> quiet = []
            >>> def note():
            ...     quiet.append("nothing under way")
            >>> adapter.add_idle_listener(note)
            >>> adapter.execute_command("PING")
            b'PONG'
            >>> quiet[-1]
            'nothing under way'
            >>> adapter.close()
        """
        with self._events_cv:
            if listener not in self._idle_listeners:
                self._idle_listeners.append(listener)

    def remove_idle_listener(self, listener: Callable[[], None]) -> None:
        """Stop calling a function that ``add_idle_listener`` registered.

        Args:
            listener: The same function. One that is not registered is ignored.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> def note():
            ...     print("nothing under way")
            >>> adapter.add_idle_listener(note)
            >>> adapter.remove_idle_listener(note)
            >>> adapter.close()
        """
        with self._events_cv, contextlib.suppress(ValueError):
            self._idle_listeners.remove(listener)

    open_flow_push_subscription = sync_open_push_subscription

    def _enqueue_event(self, value: Any) -> None:
        listeners: list[Callable[[], None]]
        error: FerricStoreError | None = None
        with self._events_cv:
            limit = self.max_event_queue_size
            if not append_expanded_pubsub_events(self._events, value, limit):
                error = FerricStoreError("protocol event queue exceeds max_event_queue_size")
                self._event_error = error
            listeners = list(self._event_listeners)
            self._events_cv.notify_all()
        _notify_event_listeners(listeners)
        if error is not None:
            raise error

    def wait_event(self, timeout: float | None = None) -> Any | None:
        """Wait for the next message the server sent by itself, such as a wake-up for ready Flows.

        Args:
            timeout: Wait at most this many seconds. ``0`` only looks, and ``None`` waits for
                ever.

        Returns:
            The event, a dict with ``b"event"`` and ``b"payload"``, or ``None`` when none came in
            time.

        Raises:
            FerricStoreError: The connection was lost or closed, or more events came than
                ``max_event_queue_size``. Subscribe again, and look for work yourself once: you
                may have missed some.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> print(adapter.wait_event(timeout=0.01))
            None
            >>> adapter.close()
        """
        timeout = validate_optional_thread_wait_seconds(
            timeout,
            name="wait_event timeout",
        )
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._events_cv:
            while not self._events and self._event_error is None:
                if timeout == 0.0:
                    return None
                wait_for: float | None = None
                if deadline is not None:
                    wait_for = deadline - time.monotonic()
                    if wait_for <= 0:
                        return None
                self._events_cv.wait(wait_for)
            if self._events:
                return self._events.popleft()
            if self._event_error is not None:
                raise self._event_error
            return None

    def pause_heartbeat(self) -> None:
        """Stop checking whether the connection still lives.

        The SDK does this while a transaction is open on the connection, because the check would
        become part of it. It counts: call ``resume_heartbeat`` as often as this.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> adapter.pause_heartbeat()
            >>> adapter.resume_heartbeat()
            >>> adapter.close()
        """
        self._heartbeat_pause_count += 1

    def resume_heartbeat(self) -> None:
        """Check again whether the connection still lives, after ``pause_heartbeat``.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> adapter.pause_heartbeat()
            >>> adapter.resume_heartbeat()
            >>> adapter.close()
        """
        self._heartbeat_pause_count = max(self._heartbeat_pause_count - 1, 0)

    def close(self) -> None:
        """Close the connection for good. A second call does nothing.

        Requests still under way end in an error. Finish your work first.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> adapter.close()
        """
        try:
            self._close_transport(mark_closed=True)
        finally:
            scheduler = getattr(self, "_deadline_scheduler", None)
            if scheduler is not None:
                scheduler.close()

    def invalidate(self) -> None:
        """Drop the connection. The next command opens a new one.

        Use it when the connection may be in an unknown state, such as after a transaction that
        broke off. Requests still under way end in an error.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> adapter.invalidate()
            >>> adapter.execute_command("PING")
            b'PONG'
            >>> adapter.close()
        """
        self._close_transport(
            FerricStoreError("protocol connection was invalidated"),
            mark_closed=False,
        )

    def acquire_session(self: _StateAdapter) -> _StateAdapter:
        """Open another connection with the same settings, for you alone.

        Some commands change the connection they run on: ``WATCH`` and ``MULTI``,
        ``SUBSCRIBE``, ``CLIENT SETNAME``. Send these on a session, so that they do not touch
        others who use the adapter.

        Returns:
            A new :class:`ProtocolAdapter`. Close it when you are done.

        Raises:
            FerricStoreError: The adapter is closed, or no server answered.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> session = adapter.acquire_session()
            >>> session.execute_command("PING")
            b'PONG'
            >>> session.close()
            >>> adapter.close()
        """
        return self._new_session_adapter(fixed_lane_id=None)

    def acquire_session_on_lane(self: _StateAdapter, lane_id: int) -> _StateAdapter:
        """Open another connection for you alone that sends everything on one lane.

        A lane is one of the queues that share a connection: the server works through one lane
        in order, and through different lanes at the same time.
        The SDK uses this to route commands itself. In a program ``execute_command`` is enough.

        Args:
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A new :class:`ProtocolAdapter`. Close it when you are done.

        Raises:
            FerricStoreError: The adapter is closed, or no server answered.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> session = adapter.acquire_session_on_lane(1)
            >>> session.execute_command("PING")
            b'PONG'
            >>> session.close()
            >>> adapter.close()
        """
        return self._new_session_adapter(fixed_lane_id=lane_id)

    def _new_session_adapter(self: _StateAdapter, *, fixed_lane_id: int | None) -> _StateAdapter:
        return type(self)(
            self.host,
            self.port,
            username=self.username,
            password=self.password,
            tls=self.tls,
            timeout=self.timeout,
            client_name=self.client_name,
            compression=self.compression,
            lanes=self.lanes,
            ssl_context=self.ssl_context,
            heartbeat_interval=self.heartbeat_interval,
            heartbeat_timeout=self.heartbeat_timeout,
            max_response_bytes=self._configured_max_response_bytes,
            max_response_chunks=self.max_response_chunks,
            max_decompressed_response_bytes=self._configured_max_decompressed_response_bytes,
            max_event_queue_size=self.max_event_queue_size,
            max_decoded_collection_items=self.max_decoded_collection_items,
            max_inflight_requests=self.max_inflight_requests,
            max_pending_request_bytes=self.max_pending_request_bytes,
            max_batch_items=self.max_batch_items,
            _fixed_lane_id=fixed_lane_id,
            _is_session_adapter=True,
        )

    def _pending_state_lock(self) -> threading.Lock:
        return self._pending_registry.state_lock()

    @cached_property
    def _pending_registry(self) -> SyncPendingRequestRegistry:
        return SyncPendingRequestRegistry(self)

    def _pending_request_budget(self) -> PendingRequestBudget:
        return self._pending_registry.request_budget()

    def _pending_deadline_scheduler(self) -> SyncDeadlineScheduler:
        return self._pending_registry.deadline_scheduler()

    def _release_pending_lifecycle_locked(self, request_id: int) -> None:
        self._pending_registry.release_locked(request_id)

    def _set_pending_request_size(self, request_id: int, size: int) -> None:
        self._pending_registry.set_size(request_id, size)

    def _pending_request_body_limit(self, request_id: int) -> int | None:
        return self._pending_registry.body_limit(request_id)

    def _encode_pending_request_body(
        self,
        request_id: int,
        payload: dict[str, Any] | bytes,
        *,
        compression: str | None = None,
    ) -> tuple[bytes, bool]:
        return self._pending_registry.encode_body(
            request_id,
            payload,
            compression=compression,
        )

    def _expire_pending_request(self, request_id: int) -> None:
        self._pending_registry.expire(request_id)

    def _current_transport_binding(
        self,
    ) -> tuple[int, socket.socket | ssl.SSLSocket | None]:
        transport_state_lock = getattr(self, "_transport_state_lock", None)
        if transport_state_lock is None:
            transport_state_lock = threading.Lock()
            self._transport_state_lock = transport_state_lock
        with transport_state_lock:
            return (
                int(getattr(self, "_transport_generation", 0)),
                cast(
                    socket.socket | ssl.SSLSocket | None,
                    getattr(self, "_sock", None),
                ),
            )

    def _register_pending_request(
        self,
        request_id: int,
        future: Future[ProtocolResponse],
        *,
        expected_collection_items: int | None = None,
        client_trace: dict[str, Any] | None = None,
        binding: tuple[int, socket.socket | ssl.SSLSocket | None] | None = None,
        expires_at: float | None = None,
        response_identity: ResponseIdentity | None = None,
    ) -> tuple[int, socket.socket | ssl.SSLSocket | None]:
        return self._pending_registry.register(
            request_id,
            future,
            expected_collection_items=expected_collection_items,
            client_trace=client_trace,
            binding=binding,
            expires_at=expires_at,
            response_identity=response_identity,
        )

    def _discard_pending_request(
        self,
        request_id: int,
        *,
        expected_future: Future[ProtocolResponse] | None = None,
    ) -> tuple[Future[ProtocolResponse] | None, dict[str, Any] | None]:
        return self._pending_registry.discard(
            request_id,
            expected_future=expected_future,
        )

    def _take_pending_response(
        self,
        request_id: int,
        sock: socket.socket | ssl.SSLSocket | None,
    ) -> tuple[Future[ProtocolResponse] | None, dict[str, Any] | None]:
        return self._pending_registry.take_response(request_id, sock)

    def _pending_socket(self, request_id: int) -> socket.socket | ssl.SSLSocket:
        return self._pending_registry.pending_socket(request_id)

    def _close_transport(
        self,
        exc: BaseException | None = None,
        *,
        mark_closed: bool = False,
        expected_sock: socket.socket | ssl.SSLSocket | None = None,
    ) -> None:
        transport_state_lock = getattr(self, "_transport_state_lock", None)
        if transport_state_lock is None:
            transport_state_lock = threading.Lock()
            self._transport_state_lock = transport_state_lock
        with transport_state_lock:
            if mark_closed:
                self._closed = True
            if expected_sock is not None and self._sock is not expected_sock:
                return
            sock = self._sock
            transport_generation = int(getattr(self, "_transport_generation", 0))
            self._sock = None
            self._connection_ready = False
        reset_hello_negotiation(self)
        waiting_lanes = getattr(self, "_waiting_lanes", None)
        if waiting_lanes is not None:
            waiting_lanes.reset()
        retired_sockets = getattr(self, "_retired_sockets", None)
        if retired_sockets is None:
            retired_sockets = RetryableResourceSet(())
            self._retired_sockets = retired_sockets
        if sock is not None:
            retired_sockets.add(sock)
        heartbeat_stop = getattr(self, "_heartbeat_stop", None)
        self._heartbeat_stop = None
        if heartbeat_stop is not None:
            heartbeat_stop.set()
        listeners: list[Callable[[], None]] = []
        with self._events_cv:
            if exc is not None or mark_closed:
                self._event_error = exc or FerricStoreError("protocol connection is closed")
                listeners = list(self._event_listeners)
            self._events_cv.notify_all()
        _notify_event_listeners(listeners)
        close_error = exc or FerricStoreError("protocol connection is closed")
        sync_fail_push_subscriptions(self, close_error)

        def close_socket(resource: Any) -> None:
            with contextlib.suppress(OSError):
                resource.shutdown(socket.SHUT_RDWR)
            resource.close()
            retired_sockets.complete(resource)

        transport_close_lock = getattr(self, "_transport_close_lock", None)
        if transport_close_lock is None:
            transport_close_lock = threading.Lock()
            self._transport_close_lock = transport_close_lock

        def close_retired_sockets() -> None:
            with transport_close_lock:
                pending_sockets = retired_sockets.snapshot()
                close_resources_sync(
                    [
                        partial(close_socket, resource)
                        for resource in pending_sockets
                        if retired_sockets.contains(resource)
                    ]
                )

        try:
            close_resources_sync(
                [
                    partial(
                        self._fail_pending,
                        close_error,
                        transport_generation=None if mark_closed else transport_generation,
                    ),
                    close_retired_sockets,
                ]
            )
        finally:
            self._notify_idle_if_needed()

    def _notify_idle_if_needed(self) -> None:
        if getattr(self, "_pending", None) or getattr(self, "_connecting", False):
            return
        idle_listeners = getattr(self, "_idle_listeners", ())
        if not idle_listeners:
            return
        events_cv = getattr(self, "_events_cv", None)
        if events_cv is None:
            listeners = list(idle_listeners)
        else:
            with events_cv:
                listeners = list(idle_listeners)
        _notify_event_listeners(listeners)

    # Facade-owned hooks keep this mixin independently type-checkable.
    def _connect(self) -> None:
        raise NotImplementedError

    def _ensure_connected(self) -> None:
        raise NotImplementedError

    def _fail_pending(
        self,
        exc: BaseException,
        *,
        transport_generation: int | None = None,
    ) -> None:
        raise NotImplementedError

    def _require_socket(self) -> socket.socket | ssl.SSLSocket:
        raise NotImplementedError


__all__ = ["_SyncProtocolStateMixin"]
