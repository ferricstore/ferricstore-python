"""One async connection to a server over the native protocol."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Callable
from typing import Any

from ferricstore.command_waits import request_timeout
from ferricstore.errors import (
    FerricStoreError,
    InvalidCommandError,
)
from ferricstore.lifecycle_core import (
    consume_async_future_exception,
    raise_primary_with_cleanup,
)
from ferricstore.protocol_async_batch import AsyncProtocolBatchMixin
from ferricstore.protocol_async_responses import AsyncProtocolResponseMixin
from ferricstore.protocol_async_state import _AsyncProtocolStateMixin
from ferricstore.protocol_commands import (
    _compact_flow_many_payloads_from_raw,
    build_protocol_command,  # noqa: F401 - historical monkeypatch seam
)
from ferricstore.protocol_common import (
    _encode_request_body,
    _next_protocol_lane,
    _notify_event_listeners,
    _request_body_byte_limit,
    _response_identity_map,
    _response_item_count_map,
)
from ferricstore.protocol_constants import (
    _FLAG_COMPRESSED,
    _FLAG_NO_REPLY,
    _FLAG_TRACE,
    _HEADER,
    _MAGIC,
    _OP_AUTH,
    _OP_STARTUP,
    _OP_SUBSCRIBE_EVENTS,
    _OPCODES,
    _REQUEST_VERSION,
    _USE_ADAPTER_TIMEOUT,
    ProtocolCommand,
    ProtocolResponse,
)
from ferricstore.protocol_framing import ResponseIdentity
from ferricstore.protocol_lifecycle import PendingRequestCapacityError
from ferricstore.protocol_negotiation import (
    apply_hello_negotiation,
    effective_server_max_frame_bytes,
    mark_authenticated,
    validate_request_frame_size,
    validate_unauthenticated_request_size,
)
from ferricstore.protocol_pipeline_codec import _expected_payload_collection_items
from ferricstore.protocol_pipelines import AsyncProtocolPipeline
from ferricstore.protocol_planning import PreparedCommand
from ferricstore.protocol_responses import (
    _supported_compact_response_codec_names,
)
from ferricstore.protocol_retry import request_may_mutate, request_outcome_error
from ferricstore.protocol_subscriptions import AsyncProtocolSubscriptionMixin
from ferricstore.protocol_transport_commands import (
    adapter_from_url,
    build_adapter_protocol_command,
    compact_flow_many_for_adapter,
    compact_preferred_claim_request,
    prepare_adapter_protocol_command,
)
from ferricstore.protocol_waiting_lanes import select_lane


class AsyncProtocolAdapter(
    AsyncProtocolBatchMixin,
    AsyncProtocolResponseMixin,
    AsyncProtocolSubscriptionMixin,
    _AsyncProtocolStateMixin,
):
    """One connection to a server over the native protocol, ``ferric://`` or ``ferrics://``.

    :class:`AsyncFlowClient` makes one for you. Make it yourself to send commands the client has
    no method for, to try something out, or to give several clients the same connection.
    Many requests can be under way on it at once.

    It connects at the first command. When the connection is lost, the next command opens a
    new one.

    Attributes:
        client: The adapter itself. It lets the SDK treat all adapters alike.
        host: The server's host name.
        port: The server's port.
        username: The user it signs in as.
        password: The password, or ``None`` to go without signing in.
        tls: Whether the connection is encrypted.
        ssl_context: The TLS settings, or ``None`` for the system's.
        timeout: How long it waits for an answer, in seconds, or ``None`` for ever.
        client_name: The name the server shows for this connection.
        compression: ``"none"`` or ``"zlib"``.
        lanes: How many queues share the connection.
        write_drain_bytes: How many bytes it writes before it waits for the network.
        heartbeat_interval: The seconds between checks that the connection still lives.
        heartbeat_timeout: How long the answer to such a check may take, in seconds.
        max_response_bytes: The largest answer it accepts.
        max_response_chunks: The most pieces one answer may come in.
        max_decompressed_response_bytes: The largest answer after decompression.
        max_event_queue_size: How many events it keeps for ``wait_event``.
        max_decoded_collection_items: The most list and map items in one answer.
        max_inflight_requests: The most requests under way at once.
        max_pending_request_bytes: The most bytes under way at once.
        max_batch_items: The most commands in one batch.
        requires_explicit_session: Whether commands that belong to one connection, such as
            ``WATCH``, need ``acquire_session``.
        supports_concurrent_fanout: Whether it may be used for several requests at once.

    Example:
        >>> from ferricstore import AsyncProtocolAdapter
        >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
        >>> await adapter.execute_command("PING")
        b'PONG'
        >>> from ferricstore import AsyncFlowClient
        >>> flows = AsyncFlowClient(adapter)
        >>> await flows.create("order-1", type="order")
        b'OK'
        >>> await adapter.close()
    """

    client: AsyncProtocolAdapter
    requires_explicit_session = True
    supports_concurrent_fanout = True
    _request_ensures_connection = True
    _supports_native_flow_query_options = True

    def _build_protocol_command(self, *args: Any) -> ProtocolCommand:
        return build_adapter_protocol_command(self, args)

    def _prepare_protocol_command(self, args: tuple[Any, ...]) -> PreparedCommand:
        return prepare_adapter_protocol_command(self, args)

    def _compact_flow_many_payloads(
        self,
        commands: list[tuple[Any, ...]],
        protocol_commands: list[ProtocolCommand] | None,
    ) -> list[tuple[int, bytes, int]] | None:
        return compact_flow_many_for_adapter(
            self,
            _compact_flow_many_payloads_from_raw,
            commands,
            protocol_commands,
        )

    @classmethod
    def from_url(cls, url: str, **kwargs: Any) -> AsyncProtocolAdapter:
        """Describe a connection to the server at an address. It opens at the first command.

        Args:
            url: ``ferric://host:port``, or ``ferrics://host:port`` for TLS. A user and password
                may stand in it: ``ferrics://user:password@host:port``. Port 6388 for
                ``ferric`` and 6389 for ``ferrics`` when you leave it out.
            **kwargs: Every option of ``AsyncProtocolAdapter``. ``socket_timeout`` works as another
                name for ``timeout``, and ``health_check_interval`` for
                ``heartbeat_interval``.

        Returns:
            The adapter.

        Raises:
            ValueError: The address is not one of these.
            TypeError: There is no such option.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388", timeout=5)
            >>> adapter.host, adapter.timeout
            ('127.0.0.1', 5.0)
            >>> await adapter.close()
        """
        return adapter_from_url(cls, url, kwargs)

    def pipeline(self, transaction: bool = False) -> AsyncProtocolPipeline:
        """Collect commands and send them in one go.

        ``execute_batch`` does the same with a list you made yourself.

        Args:
            transaction: Only ``False``. For all or nothing use ``FlowClient.transaction``, on a
                FerricStore server.

        Returns:
            An :class:`AsyncProtocolPipeline`.

        Raises:
            InvalidCommandError: ``transaction`` is ``True``.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> pipeline = adapter.pipeline()
            >>> for number in range(2):
            ...     mail = f"mail-{number}"
            ...     queued = pipeline.execute_command(
            ...         "FLOW.CREATE", mail, "TYPE", "mail", "STATE", "queued"
            ...     )
            >>> await pipeline.execute()
            [b'OK', b'OK']
            >>> await adapter.close()
        """
        if transaction:
            raise InvalidCommandError("protocol pipeline does not support transaction mode")
        return AsyncProtocolPipeline(self)

    async def execute_command(self, *args: Any) -> Any:
        """Send one command and wait for its answer.

        Use it for a command the client has no method for. The arguments are those of the
        server's command reference, in the same order.

        Args:
            *args: The command's name, then its arguments, as texts, bytes or numbers.

        Returns:
            The answer as the server sent it: texts and the keys of maps are ``bytes``.

        Raises:
            FerricStoreError: The server refused the command, or the connection is closed.
                ``FlowNotFoundError``, ``StaleLeaseError`` and others say more.
            InvalidCommandError: The SDK could not read the command. Nothing was sent.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> await adapter.execute_command(
            ...     "FLOW.CREATE", "order-1", "TYPE", "order", "STATE", "queued"
            ... )
            b'OK'
            >>> flow = await adapter.execute_command("FLOW.GET", "order-1")
            >>> flow[b"state"]
            b'queued'
            >>> await adapter.close()
        """
        return await self.execute_prepared_command(self._prepare_protocol_command(args))

    async def execute_prepared_command(self, prepared: PreparedCommand) -> Any:
        """Send a command the SDK has already read, and wait for its answer.

        The SDK reads a command once and then uses it several times, for example to route it
        and to send it. In a program ``execute_command`` is enough.

        Args:
            prepared: The command as ``prepare_protocol_command`` returns it.

        Returns:
            The answer as the server sent it.

        Raises:
            FerricStoreError: The server refused the command, or the connection is closed.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> await adapter.execute_prepared_command(ping)
            b'PONG'
            >>> await adapter.close()
        """
        command = prepared.command
        response = await self._request(
            command.opcode,
            command.lane_id,
            command.payload,
            command.flags,
            wait_s=prepared.wait_s,
            expected_collection_items=prepared.expected_collection_items,
        )
        return self._response_value(response)

    async def execute_command_on_lane(self, args: tuple[Any, ...], lane_id: int) -> Any:
        """Send one command on a lane you choose, and wait for its answer.

        A lane is one of the queues that share a connection: the server works through one lane
        in order, and through different lanes at the same time.
        The SDK uses this to route commands itself. In a program ``execute_command`` is enough.

        Args:
            args: The command and its arguments, as one tuple.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            The answer as the server sent it.

        Raises:
            FerricStoreError: The server refused the command, or the connection is closed.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> await adapter.execute_command_on_lane(("PING",), 1)
            b'PONG'
            >>> await adapter.close()
        """
        return await self.execute_prepared_command_on_lane(
            self._prepare_protocol_command(args),
            lane_id,
        )

    async def execute_prepared_command_on_lane(
        self,
        prepared: PreparedCommand,
        lane_id: int,
    ) -> Any:
        """Send a command the SDK has already read on a lane you choose, and wait for its answer.

        The SDK reads a command once and then uses it several times, for example to route it
        and to send it. In a program ``execute_command`` is enough.

        Args:
            prepared: The command as ``prepare_protocol_command`` returns it.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            The answer as the server sent it.

        Raises:
            FerricStoreError: The server refused the command, or the connection is closed.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> await adapter.execute_prepared_command_on_lane(ping, 1)
            b'PONG'
            >>> await adapter.close()
        """
        command = prepared.command
        response = await self._request_on_lane(
            command.opcode,
            lane_id,
            command.payload,
            command.flags,
            wait_s=prepared.wait_s,
            expected_collection_items=prepared.expected_collection_items,
        )
        return self._response_value(response)

    async def execute_command_with_trace(self, *args: Any) -> dict[str, Any]:
        """Send one command and learn where its time went.

        Use it when a command is slower than you expect: the trace tells waiting for the
        connection, sending and waiting for the server apart.

        Needs ferricstore2, or a FerricStore server
        with ``FERRICSTORE_NATIVE_TRACE_ENABLED=true``.

        Args:
            *args: The command's name, then its arguments.

        Returns:
            A dict with the answer as ``value`` and the times as ``trace``.
            ``trace["client"]`` holds microseconds: ``encode_us`` and ``socket_write_us``.
            Read them with ``get``: one is missing when the answer came before the client
            had noted it.

        Raises:
            FerricStoreError: The server refused the command, or does not allow traces.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> answer = await adapter.execute_command_with_trace("PING")
            >>> answer["value"], answer["trace"]["client"].get("encode_us", 0) >= 0
            (b'PONG', True)
            >>> await adapter.close()
        """
        return await self.execute_prepared_command_with_trace(self._prepare_protocol_command(args))

    async def execute_prepared_command_with_trace(
        self,
        prepared: PreparedCommand,
    ) -> dict[str, Any]:
        """Send a command the SDK has already read, and learn where its time went.

        Needs ferricstore2, or a FerricStore server
        with ``FERRICSTORE_NATIVE_TRACE_ENABLED=true``.

        The SDK reads a command once and then uses it several times, for example to route it
        and to send it. In a program ``execute_command`` is enough.

        Args:
            prepared: The command as ``prepare_protocol_command`` returns it.

        Returns:
            A dict with the answer as ``value`` and the times as ``trace``.

        Raises:
            FerricStoreError: The server refused the command, or does not allow traces.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> answer = await adapter.execute_prepared_command_with_trace(ping)
            >>> answer["value"]
            b'PONG'
            >>> await adapter.close()
        """
        command = prepared.command
        response = await self._request(
            command.opcode,
            command.lane_id,
            command.payload,
            command.flags | _FLAG_TRACE,
            wait_s=prepared.wait_s,
            expected_collection_items=prepared.expected_collection_items,
        )
        return {"value": self._response_value(response), "trace": response.trace or {}}

    async def execute_command_with_trace_on_lane(
        self,
        args: tuple[Any, ...],
        lane_id: int,
    ) -> dict[str, Any]:
        """Send one command on a lane you choose, and learn where its time went.

        Needs ferricstore2, or a FerricStore server
        with ``FERRICSTORE_NATIVE_TRACE_ENABLED=true``.

        A lane is one of the queues that share a connection: the server works through one lane
        in order, and through different lanes at the same time.
        The SDK uses this to route commands itself. In a program ``execute_command`` is enough.

        Args:
            args: The command and its arguments, as one tuple.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A dict with the answer as ``value`` and the times as ``trace``.

        Raises:
            FerricStoreError: The server refused the command, or does not allow traces.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> answer = await adapter.execute_command_with_trace_on_lane(("PING",), 1)
            >>> answer["value"]
            b'PONG'
            >>> await adapter.close()
        """
        return await self.execute_prepared_command_with_trace_on_lane(
            self._prepare_protocol_command(args),
            lane_id,
        )

    async def execute_prepared_command_with_trace_on_lane(
        self,
        prepared: PreparedCommand,
        lane_id: int,
    ) -> dict[str, Any]:
        """Send a command the SDK has already read on a lane, and learn where its time went.

        Needs ferricstore2, or a FerricStore server
        with ``FERRICSTORE_NATIVE_TRACE_ENABLED=true``.

        The SDK reads a command once and then uses it several times, for example to route it
        and to send it. In a program ``execute_command`` is enough.

        Args:
            prepared: The command as ``prepare_protocol_command`` returns it.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A dict with the answer as ``value`` and the times as ``trace``.

        Raises:
            FerricStoreError: The server refused the command, or does not allow traces.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> answer = await adapter.execute_prepared_command_with_trace_on_lane(ping, 1)
            >>> answer["value"]
            b'PONG'
            >>> await adapter.close()
        """
        command = prepared.command
        response = await self._request_on_lane(
            command.opcode,
            lane_id,
            command.payload,
            command.flags | _FLAG_TRACE,
            wait_s=prepared.wait_s,
            expected_collection_items=prepared.expected_collection_items,
        )
        return {"value": self._response_value(response), "trace": response.trace or {}}

    async def _ensure_connected(self) -> None:
        try:
            await self._ensure_connected_without_idle_notification()
        finally:
            self._notify_idle_if_needed()

    async def _ensure_connected_without_idle_notification(self) -> None:
        connection_ready = bool(getattr(self, "_connection_ready", self._writer is not None))
        if self._writer is not None and not self._writer.is_closing() and connection_ready:
            return
        if getattr(self, "_closed", False):
            raise FerricStoreError("protocol connection is closed")

        connect = self._ensure_connected_without_timeout()
        if self.timeout is None:
            await connect
            return
        try:
            await asyncio.wait_for(connect, self.timeout)
        except asyncio.TimeoutError as exc:
            error = FerricStoreError("protocol connection timed out")
            await self._publish_event_error(error)
            raise error from exc

    async def _publish_event_error(self, error: BaseException) -> None:
        async with self._events_cv:
            self._event_error = error
            self._events_cv.notify_all()
        _notify_event_listeners(list(self._event_listeners))

    async def _ensure_connected_without_timeout(self) -> None:
        async with self._connect_lock:
            connection_ready = bool(getattr(self, "_connection_ready", self._writer is not None))
            if self._writer is not None and not self._writer.is_closing() and connection_ready:
                return
            if self._closed:
                raise FerricStoreError("protocol connection is closed")
            if self._writer is not None:
                await self._close_transport(mark_closed=False)

            reader: asyncio.StreamReader | None = None
            writer: asyncio.StreamWriter | None = None
            self._connection_ready = False
            try:
                for startup_attempt in range(2):
                    reader = None
                    writer = None
                    context = self._tls_context()
                    reader, writer = await asyncio.open_connection(
                        self.host,
                        self.port,
                        ssl=context,
                        server_hostname=self.host if self.tls else None,
                    )
                    if self._closed:
                        writer.close()
                        with contextlib.suppress(Exception):
                            await writer.wait_closed()
                        raise FerricStoreError("protocol connection is closed")
                    self._reader, self._writer = reader, writer
                    self._reader_task = asyncio.create_task(self._reader_loop(reader, writer))

                    hello: dict[str, Any] = {"compression": self.compression}
                    if self.client_name is not None:
                        hello["client_name"] = self.client_name
                    hello_value = self._response_value(
                        await self._request(
                            _OPCODES["HELLO"],
                            0,
                            hello,
                            _skip_connect=True,
                        )
                    )
                    negotiated = apply_hello_negotiation(self, hello_value)

                    startup: dict[str, Any] = {
                        "compression": self.compression,
                        "compact_flow_responses": True,
                        "compact_response_codecs": _supported_compact_response_codec_names(
                            negotiated.compact_response_codecs
                        ),
                    }
                    if self.client_name is not None:
                        startup["client_name"] = self.client_name
                        startup["driver_name"] = self.client_name

                    startup_value = self._response_value(
                        await self._request(
                            _OP_STARTUP,
                            0,
                            startup,
                            _skip_connect=True,
                        )
                    )
                    apply_hello_negotiation(self, startup_value)

                    if self.password is not None:
                        self._response_value(
                            await self._request(
                                _OP_AUTH,
                                0,
                                {"username": self.username, "password": self.password},
                                _skip_connect=True,
                            )
                        )
                        mark_authenticated(self)
                    for payload in list(self._flow_wake_subscriptions):
                        self._response_value(
                            await self._request(
                                _OP_SUBSCRIBE_EVENTS,
                                0,
                                payload,
                                _skip_connect=True,
                            )
                        )
                    if self._closed:
                        raise FerricStoreError("protocol connection is closed")
                    async with self._events_cv:
                        self._event_error = None
                    if self._writer is writer and not writer.is_closing():
                        self._connection_ready = True
                        self._start_heartbeat()
                        return
                    if startup_attempt == 0:
                        await self._close_transport(
                            FerricStoreError("protocol connection closed during startup"),
                            mark_closed=False,
                            expected_reader=reader,
                            expected_writer=writer,
                        )
                        continue
                    raise FerricStoreError("protocol connection is closed")
            except BaseException as exc:
                published_error = (
                    FerricStoreError("protocol connection attempt cancelled", raw=exc)
                    if isinstance(exc, asyncio.CancelledError)
                    else exc
                )
                if isinstance(exc, asyncio.CancelledError):
                    cleanup_task = asyncio.create_task(
                        self._close_transport(
                            published_error,
                            mark_closed=False,
                            expected_reader=reader,
                            expected_writer=writer,
                        )
                    )
                    cleanup_task.add_done_callback(consume_async_future_exception)
                    raise
                await self._close_transport(
                    published_error,
                    mark_closed=False,
                    expected_reader=reader,
                    expected_writer=writer,
                )
                raise

    def _start_heartbeat(self) -> None:
        if self.heartbeat_interval is None or self.heartbeat_interval <= 0:
            return
        old_task = self._heartbeat_task
        if old_task is not None and old_task is not asyncio.current_task() and not old_task.done():
            old_task.cancel()
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop(self._writer))

    async def _heartbeat_loop(self, writer: asyncio.StreamWriter | None = None) -> None:
        if writer is None:
            writer = self._writer
        interval = float(self.heartbeat_interval or 0)
        timeout = self.heartbeat_timeout
        try:
            while interval > 0 and self._writer is writer and writer is not None:
                await asyncio.sleep(interval)
                if self._writer is not writer:
                    return
                if getattr(self, "_heartbeat_pause_count", 0) > 0:
                    continue
                if time.monotonic() - self._last_activity < interval:
                    continue
                try:
                    request = self._request(_OPCODES["PING"], 0, {})
                    if timeout is None:
                        await request
                    else:
                        await asyncio.wait_for(request, timeout=timeout)
                except Exception as exc:
                    await self._close_transport(
                        FerricStoreError("protocol heartbeat failed", raw=exc),
                        mark_closed=False,
                        expected_writer=writer,
                    )
                    return
        except asyncio.CancelledError:
            raise

    def _next_request_id(self) -> int:
        self._request_id = (self._request_id + 1) & 0xFFFFFFFFFFFFFFFF
        if self._request_id == 0:
            self._request_id = 1
        return self._request_id

    def _next_lane_id(self, lane_id: int) -> int:
        return _next_protocol_lane(self, lane_id)

    async def _send(
        self,
        opcode: int,
        lane_id: int,
        request_id: int,
        payload: dict[str, Any] | bytes,
        extra_flags: int = 0,
    ) -> dict[str, Any] | None:
        writer = self._require_writer()
        trace_enabled = bool(extra_flags & _FLAG_TRACE)
        encode_started_ns = time.perf_counter_ns() if trace_enabled else 0
        pending_budget = self._pending_request_budget()
        body, compressed = _encode_request_body(
            payload,
            # Compression is negotiated by STARTUP itself.  KV correctly
            # rejects compressed frames until that request succeeds.
            compression=(
                "none"
                if opcode in {_OPCODES["HELLO"], _OP_STARTUP}
                or (
                    getattr(self, "_auth_required", False)
                    and not getattr(self, "_authenticated", False)
                )
                else self.compression
            ),
            max_body_bytes=_request_body_byte_limit(pending_budget, request_id),
            pending_limit=getattr(
                self,
                "max_pending_request_bytes",
                pending_budget.max_bytes,
            ),
            max_frame_bytes=effective_server_max_frame_bytes(self),
        )
        validate_unauthenticated_request_size(self, len(body))
        flags = extra_flags
        if compressed:
            flags |= _FLAG_COMPRESSED
        header = _HEADER.pack(
            _MAGIC, _REQUEST_VERSION, flags, lane_id, opcode, request_id, len(body)
        )
        validate_request_frame_size(self, len(header) + len(body))
        self._set_pending_request_size(request_id, len(header) + len(body))
        writer.write(header)
        if body:
            writer.write(body)
        self._queued_write_bytes += len(header) + len(body)
        self._last_activity = time.monotonic()
        encode_done_ns = time.perf_counter_ns() if trace_enabled else 0
        write_started_ns = encode_done_ns
        if self.write_drain_bytes == 0 or self._queued_write_bytes >= self.write_drain_bytes:
            self._queued_write_bytes = 0
            await writer.drain()
        if not trace_enabled:
            return None
        write_done_ns = time.perf_counter_ns()
        return {
            "encode_us": (encode_done_ns - encode_started_ns) // 1000,
            "socket_write_us": (write_done_ns - write_started_ns) // 1000,
        }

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
        wait_s: float = 0.0,
        _skip_connect: bool = False,
    ) -> ProtocolResponse:
        request = self._request_without_timeout(
            opcode,
            lane_id,
            payload,
            flags,
            exact_lane=exact_lane,
            expected_collection_items=expected_collection_items,
            wait_s=wait_s,
            _skip_connect=_skip_connect,
        )
        effective_timeout = request_timeout(self, timeout, wait_s)
        if effective_timeout is None:
            return await request
        try:
            return await asyncio.wait_for(request, effective_timeout)
        except asyncio.TimeoutError as exc:
            raise request_outcome_error(
                opcode,
                exc,
                payload=payload,
                message="protocol request timed out",
            ) from exc

    async def _request_on_lane(
        self,
        opcode: int,
        lane_id: int,
        payload: dict[str, Any] | bytes,
        flags: int = 0,
        *,
        timeout: float | object | None = _USE_ADAPTER_TIMEOUT,
        expected_collection_items: int | None = None,
        wait_s: float = 0.0,
    ) -> ProtocolResponse:
        return await self._request(
            opcode,
            lane_id,
            payload,
            flags,
            timeout=timeout,
            exact_lane=True,
            expected_collection_items=expected_collection_items,
            wait_s=wait_s,
        )

    async def _request_without_timeout(
        self,
        opcode: int,
        lane_id: int,
        payload: dict[str, Any] | bytes,
        flags: int = 0,
        *,
        exact_lane: bool = False,
        expected_collection_items: int | None = None,
        wait_s: float = 0.0,
        _skip_connect: bool = False,
    ) -> ProtocolResponse:
        if not _skip_connect and hasattr(self, "_connect_lock"):
            await self._ensure_connected()
        loop = asyncio.get_running_loop()
        request_id: int | None = None
        future: asyncio.Future[ProtocolResponse] | None = None
        give_back: Callable[[], None] | None = None
        try:
            async with self._write_lock:
                payload, flags = compact_preferred_claim_request(self, opcode, payload, flags)
                request_id = self._next_request_id()
                self._reserve_pending_request(request_id)
                lane_id, give_back = select_lane(
                    self, lane_id, exact_lane=exact_lane, wait_s=wait_s
                )
                future = loop.create_future()
                self._pending[request_id] = future
                _response_identity_map(self)[request_id] = ResponseIdentity(
                    lane_id=lane_id,
                    opcode=opcode,
                    request_id=request_id,
                    may_mutate=request_may_mutate(opcode, payload),
                )
                if expected_collection_items is None:
                    expected_collection_items = _expected_payload_collection_items(opcode, payload)
                if expected_collection_items is not None:
                    _response_item_count_map(self)[request_id] = expected_collection_items
                trace_enabled = bool(flags & _FLAG_TRACE)
                client_trace: dict[str, Any] = {}
                if trace_enabled:
                    self._pending_traces[request_id] = client_trace
                writer = getattr(self, "_writer", None)
                try:
                    trace = await self._send(opcode, lane_id, request_id, payload, flags)
                except PendingRequestCapacityError as capacity_error:
                    raise FerricStoreError(str(capacity_error)) from capacity_error
                except InvalidCommandError:
                    raise
                except BaseException as write_error:
                    if isinstance(write_error, asyncio.CancelledError):
                        if writer is not None:
                            cleanup_task = asyncio.create_task(
                                self._close_transport(
                                    FerricStoreError(
                                        "protocol write cancelled",
                                        raw=write_error,
                                    ),
                                    mark_closed=False,
                                    expected_writer=writer,
                                )
                            )
                            cleanup_task.add_done_callback(consume_async_future_exception)
                        raise
                    cleanup_error: BaseException | None = None
                    if writer is not None:
                        try:
                            await self._close_transport(
                                FerricStoreError("protocol write failed", raw=write_error),
                                mark_closed=False,
                                expected_writer=writer,
                            )
                        except BaseException as exc:
                            cleanup_error = exc
                    if future.done() and not future.cancelled():
                        future.exception()
                    if cleanup_error is not None:
                        outcome_error = request_outcome_error(
                            opcode,
                            write_error,
                            payload=payload,
                            message="protocol write failed",
                        )
                        raise_primary_with_cleanup(
                            outcome_error,
                            outcome_error.__traceback__,
                            cleanup_error,
                        )
                    raise request_outcome_error(
                        opcode,
                        write_error,
                        payload=payload,
                        message="protocol write failed",
                    ) from write_error
                if trace_enabled and trace is not None:
                    client_trace.update(trace)
            return await future
        finally:
            if (
                give_back is not None
                and future is not None
                and future.done()
                and not future.cancelled()
                and future.exception() is None
            ):
                give_back()
            if request_id is not None:
                self._pending.pop(request_id, None)
                self._pending_traces.pop(request_id, None)
                _response_item_count_map(self).pop(request_id, None)
                _response_identity_map(self).pop(request_id, None)
                self._release_pending_request(request_id)
                self._notify_idle_if_needed()

    async def _send_no_reply(
        self,
        opcode: int,
        lane_id: int,
        payload: bytes,
        flags: int = 0,
    ) -> None:
        if hasattr(self, "_connect_lock"):
            await self._ensure_connected()
        async with self._write_lock:
            writer = self._require_writer()
            request_id = self._next_request_id()
            header = _HEADER.pack(
                _MAGIC,
                _REQUEST_VERSION,
                flags | _FLAG_NO_REPLY,
                lane_id,
                opcode,
                request_id,
                len(payload),
            )
            validate_request_frame_size(self, len(header) + len(payload))
            writer.write(header)
            if payload:
                writer.write(payload)
            self._queued_write_bytes += len(header) + len(payload)
            self._last_activity = time.monotonic()
            if self.write_drain_bytes == 0 or self._queued_write_bytes >= self.write_drain_bytes:
                self._queued_write_bytes = 0
                await writer.drain()

    def _require_writer(self) -> asyncio.StreamWriter:
        if self._writer is None:
            raise FerricStoreError("protocol connection is closed")
        return self._writer


__all__ = [
    "AsyncProtocolAdapter",
    "AsyncProtocolPipeline",
]
