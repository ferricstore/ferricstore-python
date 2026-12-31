"""Options and state of one ``async`` native connection."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import ssl
import time
from collections import deque
from collections.abc import Callable
from functools import partial
from typing import TYPE_CHECKING, Any, TypeVar, cast

from ferricstore.config_validation import (
    validate_host,
    validate_nonnegative_int,
    validate_optional_thread_wait_seconds,
    validate_port,
)
from ferricstore.errors import FerricStoreError
from ferricstore.lifecycle_core import (
    AsyncCloseCoordinator,
    RetryableResourceSet,
    close_resources_async,
    consume_async_future_exception,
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
    PendingRequestCapacityError,
)
from ferricstore.protocol_negotiation import reset_hello_negotiation
from ferricstore.protocol_push import adapter_supports_flow_push
from ferricstore.protocol_push_async import (
    AsyncFlowPushSubscription,
    async_dispatch_push_batch,
    async_fail_push_subscriptions,
    async_open_push_subscription,
    async_push_registry,
)
from ferricstore.protocol_tls import ProtocolTLSContextMixin
from ferricstore.protocol_waiting_lanes import WaitingLanes

_StateAdapter = TypeVar("_StateAdapter", bound="_AsyncProtocolStateMixin")


class _AsyncProtocolStateMixin(ProtocolTLSContextMixin):
    """Connection lifecycle, event, and pending-request state for the async adapter."""

    if TYPE_CHECKING:

        async def _publish_event_error(self, error: BaseException) -> None: ...

        def _fail_pending(self, exc: BaseException) -> None: ...

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 6388,
        *,
        username: str | None = None,
        password: str | None = None,
        tls: bool = False,
        timeout: float | None = 30.0,
        client_name: str | None = "ferricstore-python-async",
        compression: str = "none",
        lanes: int = _DEFAULT_PROTOCOL_LANES,
        write_drain_bytes: int = 1_048_576,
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
        """Describe a connection. It opens at the first command.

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
            write_drain_bytes: How many bytes to write before waiting until the network took
                them. ``0`` waits after every request.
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
            ValueError: An option is out of range.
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
        self.write_drain_bytes = validate_nonnegative_int(
            write_drain_bytes,
            name="write_drain_bytes",
        )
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
        self._connect_lock = asyncio.Lock()
        self._write_lock = asyncio.Lock()
        self._request_id = 0
        self._lane_cursor = 0
        self._waiting_lanes = WaitingLanes()
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._connection_ready = False
        self._reader_task: asyncio.Task[None] | None = None
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._pending: dict[int, asyncio.Future[ProtocolResponse]] = {}
        self._pending_budget = PendingRequestBudget(
            max_requests=self.max_inflight_requests,
            max_bytes=self.max_pending_request_bytes,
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
        self._events: deque[Any] = deque()
        self._events_cv = asyncio.Condition()
        self._event_error: BaseException | None = None
        self._event_listeners: list[Callable[[], None]] = []
        self._idle_listeners: list[Callable[[], None]] = []
        self._flow_wake_subscriptions: list[dict[str, Any]] = []
        self._queued_write_bytes = 0
        self._last_activity = time.monotonic()
        self._closed = False
        self._heartbeat_pause_count = 0
        self._close_coordinator = AsyncCloseCoordinator()
        self._retired_writers = RetryableResourceSet(())
        self._transport_close_lock = asyncio.Lock()

    @property
    def events(self) -> list[Any]:
        """The events that arrived and that no ``wait_event`` has taken yet, oldest first."""
        return list(self._events)

    @property
    def backpressure_scope(self) -> tuple[str, bool, str, int, str]:
        """What names the server and user, so that clients of the same one slow down together."""
        return ("protocol", self.tls, self.host.lower(), self.port, self.username)

    @property
    def pending_request_count(self) -> int:
        """How many requests wait for an answer now. ``max_inflight_requests`` limits it."""
        return self._pending_request_budget().count

    @property
    def pending_request_bytes(self) -> int:
        """How many bytes the waiting requests have. ``max_pending_request_bytes`` limits it."""
        return self._pending_request_budget().total_bytes

    def _pending_request_budget(self) -> PendingRequestBudget:
        budget = getattr(self, "_pending_budget", None)
        if budget is None:
            budget = PendingRequestBudget(
                max_requests=getattr(
                    self,
                    "max_inflight_requests",
                    DEFAULT_MAX_INFLIGHT_REQUESTS,
                ),
                max_bytes=getattr(
                    self,
                    "max_pending_request_bytes",
                    DEFAULT_MAX_PENDING_REQUEST_BYTES,
                ),
            )
            self._pending_budget = budget
        return cast(PendingRequestBudget, budget)

    def _reserve_pending_request(self, request_id: int) -> None:
        try:
            self._pending_request_budget().reserve(request_id)
        except PendingRequestCapacityError as exc:
            raise FerricStoreError(str(exc)) from exc

    def _set_pending_request_size(self, request_id: int, size: int) -> None:
        self._pending_request_budget().set_size(request_id, size)

    def _release_pending_request(self, request_id: int) -> None:
        self._pending_request_budget().release(request_id)

    def add_event_listener(self, listener: Callable[[], None]) -> None:
        """Have a function called whenever an event arrives or the connection fails.

        Use it to wake a loop that waits for several things. Read the events themselves with
        ``wait_event``. The same function twice counts once.

        Args:
            listener: A function without arguments. It runs in the event loop, so only set a
                flag in it.

        Example:
            >>> import asyncio
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> arrived = asyncio.Event()
            >>> adapter.add_event_listener(arrived.set)
            >>> adapter.remove_event_listener(arrived.set)
            >>> await adapter.close()
        """
        if listener not in self._event_listeners:
            self._event_listeners.append(listener)

    def remove_event_listener(self, listener: Callable[[], None]) -> None:
        """Stop calling a function that ``add_event_listener`` registered.

        Args:
            listener: The same function. One that is not registered is ignored.

        Example:
            >>> import asyncio
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> arrived = asyncio.Event()
            >>> adapter.add_event_listener(arrived.set)
            >>> adapter.remove_event_listener(arrived.set)
            >>> await adapter.close()
        """
        with contextlib.suppress(ValueError):
            self._event_listeners.remove(listener)

    def add_idle_listener(self, listener: Callable[[], None]) -> None:
        """Have a function called whenever the last request under way has its answer.

        Topology pools use it to close a connection to a node that left, once nothing waits on
        it. The same function twice counts once.

        Args:
            listener: A function without arguments.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> quiet = []
            >>> def note():
            ...     quiet.append("nothing under way")
            >>> adapter.add_idle_listener(note)
            >>> await adapter.execute_command("PING")
            b'PONG'
            >>> quiet[-1]
            'nothing under way'
            >>> await adapter.close()
        """
        if listener not in self._idle_listeners:
            self._idle_listeners.append(listener)

    def remove_idle_listener(self, listener: Callable[[], None]) -> None:
        """Stop calling a function that ``add_idle_listener`` registered.

        Args:
            listener: The same function. One that is not registered is ignored.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> def note():
            ...     print("nothing under way")
            >>> adapter.add_idle_listener(note)
            >>> adapter.remove_idle_listener(note)
            >>> await adapter.close()
        """
        with contextlib.suppress(ValueError):
            self._idle_listeners.remove(listener)

    def _unregister_push_subscription(self, subscription_id: int) -> None:
        async_push_registry(self).pop(subscription_id, None)

    def _dispatch_push_batch(self, value: Any) -> None:
        async_dispatch_push_batch(self, value)

    def _fail_push_subscriptions(self, exc: BaseException) -> None:
        async_fail_push_subscriptions(self, exc)

    async def supports_flow_push_delivery(self) -> bool:
        """Tell whether the server can send Flows to a subscriber by itself. It connects first.

        ferricstore2 can.

        Returns:
            ``True`` when ``AsyncFlowClient.open_push_subscription`` works on this server.

        Raises:
            FerricStoreError: No server answered.

        Example:
            Get Flows by push where the server can do it, and ask for them where it cannot::

                if await adapter.supports_flow_push_delivery():
                    jobs = await client.open_push_subscription(
                        "resize", worker="w1", initial_credits=8
                    )
                else:
                    claimed = await client.claim_flows("resize", worker="w1", limit=8)
        """
        await cast(Any, self)._ensure_connected()
        return adapter_supports_flow_push(self)

    async def open_flow_push_subscription(self, **kwargs: Any) -> AsyncFlowPushSubscription:
        """Open a push subscription on this connection.

        ``AsyncFlowClient.open_push_subscription`` is what a program uses: it calls this and
        turns the answers into Flows. Needs ferricstore2.

        Args:
            **kwargs: ``flow_type``, ``worker`` and ``initial_credits``, and if you like
                ``max_batch``, ``state``, ``lease_ms``, ``partition_key``, ``partition_keys``,
                ``priority``, ``prefer_partitions``, ``prefer_window_ms`` and
                ``reclaim_expired``.

        Returns:
            A subscription. Without a ``decoder`` its ``recv`` returns the server's rows.

        Raises:
            FerricStoreError: The server cannot send Flows by itself.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> jobs = await adapter.open_flow_push_subscription(
            ...     flow_type="resize", worker="w1", initial_credits=1
            ... )
            >>> await jobs.close()
            >>> await adapter.close()
        """
        return await async_open_push_subscription(self, **kwargs)

    async def _enqueue_event(self, value: Any) -> None:
        limit = self.max_event_queue_size
        error: FerricStoreError | None = None
        async with self._events_cv:
            if not append_expanded_pubsub_events(self._events, value, limit):
                error = FerricStoreError("protocol event queue exceeds max_event_queue_size")
                self._event_error = error
            self._events_cv.notify_all()
        _notify_event_listeners(list(self._event_listeners))
        if error is not None:
            raise error

    async def wait_event(self, timeout: float | None = None) -> Any | None:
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
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> print(await adapter.wait_event(timeout=0.01))
            None
            >>> await adapter.close()
        """
        timeout = validate_optional_thread_wait_seconds(
            timeout,
            name="wait_event timeout",
        )
        deadline = None if timeout is None else time.monotonic() + timeout
        async with self._events_cv:
            while not self._events and self._event_error is None:
                if timeout == 0.0:
                    return None
                try:
                    if deadline is None:
                        await self._events_cv.wait()
                    else:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            return None
                        await asyncio.wait_for(self._events_cv.wait(), remaining)
                except asyncio.TimeoutError:
                    return None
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
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> adapter.pause_heartbeat()
            >>> adapter.resume_heartbeat()
            >>> await adapter.close()
        """
        self._heartbeat_pause_count += 1

    def resume_heartbeat(self) -> None:
        """Check again whether the connection still lives, after ``pause_heartbeat``.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> adapter.pause_heartbeat()
            >>> adapter.resume_heartbeat()
            >>> await adapter.close()
        """
        self._heartbeat_pause_count = max(self._heartbeat_pause_count - 1, 0)

    async def close(self) -> None:
        """Close the connection for good. A second call does nothing.

        Requests still under way end in an error. Finish your work first.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> await adapter.close()
        """
        coordinator = getattr(self, "_close_coordinator", None)
        if coordinator is None:
            coordinator = AsyncCloseCoordinator()
            self._close_coordinator = coordinator
        await coordinator.run(self._close_once)

    async def _close_once(self) -> None:
        await self._close_transport(mark_closed=True)

    async def invalidate(self) -> None:
        """Drop the connection. The next command opens a new one.

        Use it when the connection may be in an unknown state, such as after a transaction that
        broke off. Requests still under way end in an error.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> await adapter.invalidate()
            >>> await adapter.execute_command("PING")
            b'PONG'
            >>> await adapter.close()
        """
        await self._close_transport(
            FerricStoreError("protocol connection was invalidated"),
            mark_closed=False,
        )

    async def acquire_session(self: _StateAdapter) -> _StateAdapter:
        """Open another connection with the same settings, for you alone.

        Some commands change the connection they run on: ``WATCH`` and ``MULTI``,
        ``SUBSCRIBE``, ``CLIENT SETNAME``. Send these on a session, so that they do not touch
        others who use the adapter.

        Returns:
            A new :class:`AsyncProtocolAdapter`. Close it when you are done.

        Raises:
            FerricStoreError: The adapter is closed.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> session = await adapter.acquire_session()
            >>> await session.execute_command("PING")
            b'PONG'
            >>> await session.close()
            >>> await adapter.close()
        """
        return self._new_session_adapter(fixed_lane_id=None)

    async def acquire_session_on_lane(
        self: _StateAdapter,
        lane_id: int,
    ) -> _StateAdapter:
        """Open another connection for you alone that sends everything on one lane.

        A lane is one of the queues that share a connection: the server works through one lane
        in order, and through different lanes at the same time.
        The SDK uses this to route commands itself. In a program ``execute_command`` is enough.

        Args:
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A new :class:`AsyncProtocolAdapter`. Close it when you are done.

        Raises:
            FerricStoreError: The adapter is closed.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> session = await adapter.acquire_session_on_lane(1)
            >>> await session.execute_command("PING")
            b'PONG'
            >>> await session.close()
            >>> await adapter.close()
        """
        return self._new_session_adapter(fixed_lane_id=lane_id)

    def _new_session_adapter(
        self: _StateAdapter,
        *,
        fixed_lane_id: int | None,
    ) -> _StateAdapter:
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
            write_drain_bytes=self.write_drain_bytes,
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

    async def _close_transport(
        self,
        exc: BaseException | None = None,
        *,
        mark_closed: bool = False,
        expected_reader: asyncio.StreamReader | None = None,
        expected_writer: asyncio.StreamWriter | None = None,
    ) -> None:
        if mark_closed:
            self._closed = True
            self._connection_ready = False
        if expected_reader is not None and self._reader is not expected_reader:
            return
        if expected_writer is not None and self._writer is not expected_writer:
            return
        writer = self._writer
        reader_task = self._reader_task
        heartbeat_task = self._heartbeat_task
        self._reader = None
        self._writer = None
        self._connection_ready = False
        self._reader_task = None
        self._heartbeat_task = None
        self._queued_write_bytes = 0
        reset_hello_negotiation(self)
        waiting_lanes = getattr(self, "_waiting_lanes", None)
        if waiting_lanes is not None:
            waiting_lanes.reset()
        retired_writers = getattr(self, "_retired_writers", None)
        if retired_writers is None:
            retired_writers = RetryableResourceSet(())
            self._retired_writers = retired_writers
        if writer is not None:
            retired_writers.add(writer)
        current_task = asyncio.current_task()
        if heartbeat_task is not None and heartbeat_task is not current_task:
            heartbeat_task.cancel()
        if reader_task is not None and reader_task is not current_task:
            reader_task.cancel()
        close_error = exc or FerricStoreError("protocol connection is closed")
        self._fail_push_subscriptions(close_error)
        self._fail_pending(close_error)

        cleanup_task = asyncio.create_task(
            self._finish_transport_lifecycle(
                reader_task,
                heartbeat_task,
                current_task,
                close_error,
                notify_error=exc is not None or mark_closed,
            )
        )
        try:
            await asyncio.shield(cleanup_task)
        except asyncio.CancelledError:
            cleanup_task.add_done_callback(consume_async_future_exception)
            raise

    async def _finish_transport_lifecycle(
        self,
        reader_task: asyncio.Task[None] | None,
        heartbeat_task: asyncio.Task[None] | None,
        caller_task: asyncio.Task[Any] | None,
        close_error: BaseException,
        *,
        notify_error: bool,
    ) -> None:
        lifecycle: list[Callable[[], Any]] = []
        if notify_error:
            lifecycle.append(partial(self._publish_event_error, close_error))
        lifecycle.append(
            partial(
                self._finish_transport_close,
                reader_task,
                heartbeat_task,
                caller_task,
            )
        )
        await close_resources_async(lifecycle, max_concurrency=1)

    async def _finish_transport_close(
        self,
        reader_task: asyncio.Task[None] | None,
        heartbeat_task: asyncio.Task[None] | None,
        caller_task: asyncio.Task[Any] | None,
    ) -> None:
        retired_writers = getattr(self, "_retired_writers", None)
        if retired_writers is None:
            retired_writers = RetryableResourceSet(())
            self._retired_writers = retired_writers

        async def close_writer(resource: Any) -> None:
            if not retired_writers.contains(resource):
                return
            resource.close()
            wait_closed = getattr(resource, "wait_closed", None)
            if callable(wait_closed):
                result = wait_closed()
                if inspect.isawaitable(result):
                    await result
            retired_writers.complete(resource)

        async def join_task(task: asyncio.Task[Any]) -> None:
            with contextlib.suppress(asyncio.CancelledError):
                await task

        cleanup: list[Callable[[], Any]] = [
            partial(close_writer, resource) for resource in retired_writers.snapshot()
        ]
        if reader_task is not None and reader_task is not caller_task:
            cleanup.append(partial(join_task, reader_task))
        if heartbeat_task is not None and heartbeat_task is not caller_task:
            cleanup.append(partial(join_task, heartbeat_task))
        transport_close_lock = getattr(self, "_transport_close_lock", None)
        if transport_close_lock is None:
            transport_close_lock = asyncio.Lock()
            self._transport_close_lock = transport_close_lock
        try:
            async with transport_close_lock:
                await close_resources_async(cleanup)
        finally:
            self._notify_idle_if_needed()

    def _notify_idle_if_needed(self) -> None:
        connect_lock = getattr(self, "_connect_lock", None)
        if getattr(self, "_pending", None) or (connect_lock is not None and connect_lock.locked()):
            return
        idle_listeners = getattr(self, "_idle_listeners", ())
        if idle_listeners:
            _notify_event_listeners(list(idle_listeners))


__all__ = ["_AsyncProtocolStateMixin"]
