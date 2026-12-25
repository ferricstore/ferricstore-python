"""One connection to a server over the native protocol."""

from __future__ import annotations

from collections.abc import Sequence
from concurrent.futures import Future
from dataclasses import replace
from typing import Any

from ferricstore.config_validation import validate_nonnegative_int
from ferricstore.errors import (
    InvalidCommandError,
)
from ferricstore.protocol_commands import (
    _compact_flow_many_payloads_from_raw,
    build_protocol_command,  # noqa: F401 - historical monkeypatch seam
)
from ferricstore.protocol_common import (
    _command_name,
)
from ferricstore.protocol_compact_budget import transport_compact_encoding_policy
from ferricstore.protocol_constants import (
    _FLAG_CUSTOM_PAYLOAD,
    _OP_AUTH,
    _OP_FLOW_VALUE_MGET,
    _OP_MGET,
    _OPCODES,
    ProtocolCommand,
    ProtocolResponse,
)
from ferricstore.protocol_lifecycle import DEFAULT_MAX_PENDING_REQUEST_BYTES
from ferricstore.protocol_mset import (
    _validate_compact_mset_payload,
    _validate_mset_keys,
)
from ferricstore.protocol_negotiation import mark_authenticated
from ferricstore.protocol_pipeline_codec import (
    _command_wait_s,
    _compact_kv_keys_payload,
    _compact_kv_set_keys_value_payload,
    _expected_command_collection_items,
)
from ferricstore.protocol_pipelines import ProtocolPipeline
from ferricstore.protocol_planning import PreparedCommand
from ferricstore.protocol_responses import (
    _batch_item_value,
    _response_value,
)
from ferricstore.protocol_subscriptions import SyncProtocolSubscriptionMixin
from ferricstore.protocol_sync_batch import SyncProtocolBatchMixin
from ferricstore.protocol_sync_prepared import SyncPreparedCommandMixin
from ferricstore.protocol_sync_transport import SyncProtocolTransportMixin
from ferricstore.protocol_transport_commands import (
    adapter_from_url,
    build_adapter_protocol_command,
    compact_flow_many_for_adapter,
    prepare_adapter_protocol_command,
)


class ProtocolAdapter(
    SyncProtocolBatchMixin,
    SyncProtocolSubscriptionMixin,
    SyncProtocolTransportMixin,
    SyncPreparedCommandMixin,
):
    """One connection to a server over the native protocol, ``ferric://`` or ``ferrics://``.

    :class:`FlowClient` makes one for you. Make it yourself to send commands the client has
    no method for, to try something out, or to give several clients the same connection.
    Many requests can be under way on it at once, from any number of threads.

    It connects when you make it. When the connection is lost, the next command opens a new
    one.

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
        >>> from ferricstore import ProtocolAdapter
        >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
        >>> adapter.execute_command("PING")
        b'PONG'
        >>> from ferricstore import FlowClient
        >>> flows = FlowClient(adapter)
        >>> flows.create("order-1", type="order")
        b'OK'
        >>> adapter.close()
    """

    client: ProtocolAdapter
    requires_explicit_session = True
    supports_concurrent_fanout = True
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
    def from_url(cls, url: str, **kwargs: Any) -> ProtocolAdapter:
        """Connect to the server at an address.

        Args:
            url: ``ferric://host:port``, or ``ferrics://host:port`` for TLS. A user and password
                may stand in it: ``ferrics://user:password@host:port``. Port 6388 for
                ``ferric`` and 6389 for ``ferrics`` when you leave it out.
            **kwargs: Every option of ``ProtocolAdapter``. ``socket_timeout`` works as another
                name for ``timeout``, and ``health_check_interval`` for
                ``heartbeat_interval``.

        Returns:
            The adapter.

        Raises:
            ValueError: The address is not one of these.
            FerricStoreError: No server answered, or it refused the user or password.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388", timeout=5)
            >>> adapter.host, adapter.timeout
            ('127.0.0.1', 5.0)
            >>> adapter.close()
        """
        return adapter_from_url(cls, url, kwargs)

    def pipeline(self, transaction: bool = False) -> ProtocolPipeline:
        """Collect commands and send them in one go.

        ``execute_batch`` does the same with a list you made yourself.

        Args:
            transaction: Only ``False``. For all or nothing use ``FlowClient.transaction``, on a
                FerricStore server.

        Returns:
            A :class:`ProtocolPipeline`.

        Raises:
            InvalidCommandError: ``transaction`` is ``True``.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> pipeline = adapter.pipeline()
            >>> for number in range(2):
            ...     mail = f"mail-{number}"
            ...     queued = pipeline.execute_command(
            ...         "FLOW.CREATE", mail, "TYPE", "mail", "STATE", "queued"
            ...     )
            >>> pipeline.execute()
            [b'OK', b'OK']
            >>> adapter.close()
        """
        if transaction:
            raise InvalidCommandError("protocol pipeline does not support transaction mode")
        return ProtocolPipeline(self)

    def execute_command(self, *args: Any) -> Any:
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
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> adapter.execute_command(
            ...     "FLOW.CREATE", "order-1", "TYPE", "order", "STATE", "queued"
            ... )
            b'OK'
            >>> flow = adapter.execute_command("FLOW.GET", "order-1")
            >>> flow[b"state"]
            b'queued'
            >>> adapter.close()
        """
        fast = self._fast_bulk_kv_request(args)
        if fast is not None:
            opcode, payload, flags = fast
            response = self._request(
                opcode,
                1,
                payload,
                flags,
                expected_collection_items=_expected_command_collection_items(args),
            )
            return self._response_value(response)
        return self.execute_prepared_command(self._prepare_protocol_command(args))

    def execute_command_on_lane(self, args: tuple[Any, ...], lane_id: int) -> Any:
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
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> adapter.execute_command_on_lane(("PING",), 1)
            b'PONG'
            >>> adapter.close()
        """
        fast = self._fast_bulk_kv_request(args)
        if fast is not None:
            opcode, payload, flags = fast
            return self._response_value(
                self._request_on_lane(
                    opcode,
                    lane_id,
                    payload,
                    flags,
                    expected_collection_items=_expected_command_collection_items(args),
                )
            )
        return self.execute_prepared_command_on_lane(self._prepare_protocol_command(args), lane_id)

    def execute_command_with_trace(self, *args: Any) -> dict[str, Any]:
        """Send one command and learn where its time went.

        Use it when a command is slower than you expect: the trace tells waiting for the
        connection, sending and waiting for the server apart.

        Needs ferricstore2, or a FerricStore server
        with ``FERRICSTORE_NATIVE_TRACE_ENABLED=true``.

        Args:
            *args: The command's name, then its arguments.

        Returns:
            A dict with the answer as ``value`` and the times as ``trace``. ``trace["client"]``
            holds microseconds, such as ``request_total_us``. Read them with ``get``: one is missing
            when the answer came before the client had noted it.

        Raises:
            FerricStoreError: The server refused the command, or does not allow traces.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> answer = adapter.execute_command_with_trace("PING")
            >>> answer["value"], answer["trace"]["client"].get("encode_us", 0) >= 0
            (b'PONG', True)
            >>> adapter.close()
        """
        return self.execute_prepared_command_with_trace(self._prepare_protocol_command(args))

    def execute_command_with_trace_on_lane(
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
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> answer = adapter.execute_command_with_trace_on_lane(("PING",), 1)
            >>> answer["value"]
            b'PONG'
            >>> adapter.close()
        """
        return self.execute_prepared_command_with_trace_on_lane(
            self._prepare_protocol_command(args),
            lane_id,
        )

    def submit_command(self, *args: Any) -> Future[Any]:
        """Send one command without waiting for its answer.

        Use it to have several commands under way from one thread: send them all, then collect
        the answers.

        Args:
            *args: The command's name, then its arguments.

        Returns:
            A ``concurrent.futures.Future``. Its ``result(timeout=...)`` waits for the answer and
            raises the error the command got.

        Raises:
            FerricStoreError: The connection is closed, or too many requests are under way.
            InvalidCommandError: The SDK could not read the command. Nothing was sent.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> waiting = [
            ...     adapter.submit_command(
            ...         "FLOW.CREATE", f"mail-{n}", "TYPE", "mail", "STATE", "queued"
            ...     )
            ...     for n in range(3)
            ... ]
            >>> [future.result(timeout=5) for future in waiting]
            [b'OK', b'OK', b'OK']
            >>> adapter.close()
        """
        fast = self._fast_bulk_kv_request(args)
        if fast is not None:
            opcode, payload, flags = fast
            _request_id, response_future = self._submit_request(
                opcode,
                1,
                payload,
                flags,
                expected_collection_items=_expected_command_collection_items(args),
                wait_s=_command_wait_s(args),
            )
            return self._value_future(response_future)
        return self.submit_prepared_command(self._prepare_protocol_command(args))

    def submit_command_on_lane(
        self,
        args: tuple[Any, ...],
        lane_id: int,
    ) -> Future[Any]:
        """Send one command on a lane you choose, without waiting for its answer.

        A lane is one of the queues that share a connection: the server works through one lane
        in order, and through different lanes at the same time.
        The SDK uses this to route commands itself. In a program ``execute_command`` is enough.

        Args:
            args: The command and its arguments, as one tuple.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A ``concurrent.futures.Future``. Its ``result(timeout=...)`` waits for the answer and
            raises the error the command got.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> adapter.submit_command_on_lane(("PING",), 1).result(timeout=5)
            b'PONG'
            >>> adapter.close()
        """
        fast = self._fast_bulk_kv_request(args)
        if fast is not None:
            opcode, payload, flags = fast
            _request_id, response_future = self._submit_request_on_lane(
                opcode,
                lane_id,
                payload,
                flags,
                expected_collection_items=_expected_command_collection_items(args),
                wait_s=_command_wait_s(args),
            )
            return self._value_future(response_future)
        return self.submit_prepared_command_on_lane(self._prepare_protocol_command(args), lane_id)

    def submit_mget(self, keys: Sequence[Any]) -> Future[Any]:
        """Read many keys without waiting for the answer.

        Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
        ``FlowClient.mget`` waits and runs the values through the codec.

        Args:
            keys: The keys. They must be on one shard: give them the same part in braces, such
                as ``"{shop}:a"``.

        Returns:
            A ``concurrent.futures.Future`` of the list of values, as ``bytes``, with ``None``
            for a key that does not exist.

        Raises:
            InvalidCommandError: The keys are on different shards.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> adapter.execute_command("MSET", "{shop}:open", "9", "{shop}:close", "18")
            b'OK'
            >>> adapter.submit_mget(["{shop}:open", "{shop}:close", "{shop}:lunch"]).result(
            ...     timeout=5
            ... )
            [b'9', b'18', None]
            >>> adapter.close()
        """
        with transport_compact_encoding_policy(
            getattr(
                self,
                "max_pending_request_bytes",
                DEFAULT_MAX_PENDING_REQUEST_BYTES,
            ),
            getattr(self, "compression", "none"),
        ):
            payload = _compact_kv_keys_payload(keys, 2)
        if payload is None:
            return self.submit_command("MGET", *keys)
        return self.submit_mget_payload(payload)

    def submit_mget_payload(self, payload: bytes) -> Future[Any]:
        """Send the bytes of an ``MGET`` that was built before, without waiting.

        Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
        For programs that send the same bytes often, such as a benchmark.

        Args:
            payload: The body of the command, from ``build_protocol_command``.

        Returns:
            A ``concurrent.futures.Future`` of the list of values.

        Raises:
            InvalidCommandError: The payload is empty or not ``bytes``.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> from ferricstore.protocol import build_protocol_command
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> payload = build_protocol_command("MGET", "{shop}:open", "{shop}:close").payload
            >>> adapter.submit_mget_payload(payload).result(timeout=5)
            [None, None]
            >>> adapter.close()
        """
        if not isinstance(payload, bytes) or not payload:
            raise InvalidCommandError("MGET payload must be a non-empty compact binary payload")
        _request_id, response_future = self._submit_request(
            _OP_MGET, 1, payload, _FLAG_CUSTOM_PAYLOAD
        )
        return self._value_future(response_future)

    def submit_flow_value_mget_payload(self, payload: bytes) -> Future[Any]:
        """Send the bytes of a ``FLOW.VALUE.MGET`` that was built before, without waiting.

        For programs that send the same bytes often, such as a benchmark.
        ``FlowClient.value_mget`` is what a program usually needs.

        Args:
            payload: The body of the command, from ``build_protocol_command``.

        Returns:
            A ``concurrent.futures.Future`` of the list of values, as ``bytes``.

        Raises:
            InvalidCommandError: The payload is empty or not ``bytes``.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> from ferricstore.protocol import build_protocol_command
            >>> stored = adapter.execute_command(
            ...     "FLOW.VALUE.PUT", b"1 Main St", "PARTITION", "shop"
            ... )
            >>> payload = build_protocol_command("FLOW.VALUE.MGET", stored[b"ref"]).payload
            >>> adapter.submit_flow_value_mget_payload(payload).result(timeout=5)
            [b'1 Main St']
            >>> adapter.close()
        """
        if not isinstance(payload, bytes) or not payload:
            raise InvalidCommandError(
                "FLOW.VALUE.MGET payload must be a non-empty compact binary payload"
            )
        _request_id, response_future = self._submit_request(
            _OP_FLOW_VALUE_MGET, 1, payload, _FLAG_CUSTOM_PAYLOAD
        )
        return self._value_future(response_future)

    def submit_flow_value_mget_payload_on_lane(
        self,
        payload: bytes,
        lane_id: int,
    ) -> Future[Any]:
        """Send the bytes of a ``FLOW.VALUE.MGET`` that was built before on a lane you choose.

        For programs that send the same bytes often, such as a benchmark.

        Args:
            payload: The body of the command, from ``build_protocol_command``.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A ``concurrent.futures.Future`` of the list of values, as ``bytes``.

        Raises:
            InvalidCommandError: The payload is empty or not ``bytes``.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> from ferricstore.protocol import build_protocol_command
            >>> stored = adapter.execute_command(
            ...     "FLOW.VALUE.PUT", b"1 Main St", "PARTITION", "shop"
            ... )
            >>> payload = build_protocol_command("FLOW.VALUE.MGET", stored[b"ref"]).payload
            >>> adapter.submit_flow_value_mget_payload_on_lane(payload, 1).result(timeout=5)
            [b'1 Main St']
            >>> adapter.close()
        """
        if not isinstance(payload, bytes) or not payload:
            raise InvalidCommandError(
                "FLOW.VALUE.MGET payload must be a non-empty compact binary payload"
            )
        _request_id, response_future = self._submit_request_on_lane(
            _OP_FLOW_VALUE_MGET,
            lane_id,
            payload,
            _FLAG_CUSTOM_PAYLOAD,
        )
        return self._value_future(response_future)

    def submit_mset_same_value(self, keys: Sequence[Any], value: Any) -> Future[Any]:
        """Write the same value to many keys without waiting for the answer.

        Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
        The value is sent once, whatever the number of keys. Use it to reset many counters.

        Args:
            keys: The keys. They must be on one shard: give them the same part in braces, such
                as ``"{shop}:a"``.
            value: The value, as text or ``bytes``.

        Returns:
            A ``concurrent.futures.Future`` of ``b"OK"``.

        Raises:
            InvalidCommandError: The keys are on different shards.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> counters = ["{shop}:visits", "{shop}:orders"]
            >>> adapter.submit_mset_same_value(counters, "0").result(timeout=5)
            b'OK'
            >>> adapter.execute_command("MGET", *counters)
            [b'0', b'0']
            >>> adapter.close()
        """
        _validate_mset_keys(keys)
        with transport_compact_encoding_policy(
            getattr(
                self,
                "max_pending_request_bytes",
                DEFAULT_MAX_PENDING_REQUEST_BYTES,
            ),
            getattr(self, "compression", "none"),
        ):
            payload = _compact_kv_set_keys_value_payload(keys, value)
        if payload is None:
            args = tuple(item for key in keys for item in (key, value))
            return self.submit_command("MSET", *args)
        return self._submit_validated_mset_payload(payload)

    def submit_mset_payload(self, payload: bytes) -> Future[Any]:
        """Send the bytes of an ``MSET`` that was built before, without waiting.

        Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
        For programs that send the same bytes often, such as a benchmark.

        Args:
            payload: The body of the command, from ``build_protocol_command``.

        Returns:
            A ``concurrent.futures.Future`` of ``b"OK"``.

        Raises:
            InvalidCommandError: The payload is not that of an ``MSET``, or its keys are on
                different shards.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> from ferricstore.protocol import build_protocol_command
            >>> payload = build_protocol_command(
            ...     "MSET", "{shop}:open", "9", "{shop}:close", "18"
            ... ).payload
            >>> adapter.submit_mset_payload(payload).result(timeout=5)
            b'OK'
            >>> adapter.close()
        """
        _validate_compact_mset_payload(payload)
        return self._submit_validated_mset_payload(payload)

    def _submit_validated_mset_payload(self, payload: bytes) -> Future[Any]:
        _request_id, response_future = self._submit_request(
            _OPCODES["MSET"], 1, payload, _FLAG_CUSTOM_PAYLOAD
        )
        return self._value_future(response_future)

    def submit_mset_payload_on_lane(self, payload: bytes, lane_id: int) -> Future[Any]:
        """Send the bytes of an ``MSET`` that was built before on a lane you choose.

        Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
        For programs that send the same bytes often, such as a benchmark.

        Args:
            payload: The body of the command, from ``build_protocol_command``.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A ``concurrent.futures.Future`` of ``b"OK"``.

        Raises:
            InvalidCommandError: The payload is not that of an ``MSET``, or its keys are on
                different shards.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> from ferricstore.protocol import build_protocol_command
            >>> payload = build_protocol_command(
            ...     "MSET", "{shop}:open", "9", "{shop}:close", "18"
            ... ).payload
            >>> adapter.submit_mset_payload_on_lane(payload, 1).result(timeout=5)
            b'OK'
            >>> adapter.close()
        """
        _validate_compact_mset_payload(payload)
        return self._submit_validated_mset_payload_on_lane(payload, lane_id)

    def _submit_validated_mset_payload_on_lane(
        self,
        payload: bytes,
        lane_id: int,
    ) -> Future[Any]:
        _request_id, response_future = self._submit_request_on_lane(
            _OPCODES["MSET"],
            lane_id,
            payload,
            _FLAG_CUSTOM_PAYLOAD,
        )
        return self._value_future(response_future)

    def submit_pipeline_payload(self, payload: bytes, count: int) -> Future[list[Any]]:
        """Send the bytes of a batch that was built before, without waiting.

        For the SDK's own benchmarks: no public function builds these bytes, and ferricstore2
        refuses them. Use ``submit_batch``, which builds and sends them in one call.

        Args:
            payload: The body of the batch.
            count: How many commands it holds.

        Returns:
            A ``concurrent.futures.Future`` of the list of answers, one for each command.

        Raises:
            InvalidCommandError: The payload is empty or not ``bytes``.

        Example:
            The same with ``submit_batch``:

            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> adapter.submit_batch([("PING",), ("PING",)]).result(timeout=5)
            [b'PONG', b'PONG']
            >>> adapter.close()
        """
        if not isinstance(payload, bytes) or not payload:
            raise InvalidCommandError("PIPELINE payload must be a non-empty compact binary payload")
        count = validate_nonnegative_int(count, name="count")

        future: Future[list[Any]] = Future()
        future.set_running_or_notify_cancel()
        response_future = self._submit_pipeline_payload(payload, count)
        self._complete_batch_future(response_future, count, future)
        return future

    def submit_pipeline_payload_on_lane(
        self,
        payload: bytes,
        count: int,
        lane_id: int,
    ) -> Future[list[Any]]:
        """Send the bytes of a batch that was built before on a lane you choose, without waiting.

        For the SDK's own benchmarks: no public function builds these bytes, and ferricstore2
        refuses them. Use ``submit_batch_on_lane``, which builds and sends them in one call.

        Args:
            payload: The body of the batch.
            count: How many commands it holds.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A ``concurrent.futures.Future`` of the list of answers, one for each command.

        Raises:
            InvalidCommandError: The payload is empty or not ``bytes``.

        Example:
            The same with ``submit_batch_on_lane``:

            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> adapter.submit_batch_on_lane([("PING",), ("PING",)], 1).result(timeout=5)
            [b'PONG', b'PONG']
            >>> adapter.close()
        """
        if not isinstance(payload, bytes) or not payload:
            raise InvalidCommandError("PIPELINE payload must be a non-empty compact binary payload")
        count = validate_nonnegative_int(count, name="count")
        future: Future[list[Any]] = Future()
        future.set_running_or_notify_cancel()
        response_future = self._submit_pipeline_payload(
            payload,
            count,
            routed_lane=lane_id,
        )
        self._complete_batch_future(response_future, count, future)
        return future

    def submit_flow_many_payload(
        self, command: str, payload: bytes, count: int
    ) -> Future[list[Any]]:
        """Send the bytes of a Flow command for many Flows that was built before, without waiting.

        For programs that send the same bytes often, such as a benchmark.
        ``FlowClient.complete_many`` and its siblings are what a program usually
        needs.

        Args:
            command: ``FLOW.CREATE_MANY``, ``FLOW.COMPLETE_MANY``, ``FLOW.TRANSITION_MANY``,
                ``FLOW.RETRY_MANY``, ``FLOW.FAIL_MANY`` or ``FLOW.CANCEL_MANY``.
            payload: The body of the command, from ``build_protocol_command``.
            count: How many Flows it names.

        Returns:
            A ``concurrent.futures.Future`` of the list of answers, one for each Flow.

        Raises:
            InvalidCommandError: It is another command, or the payload is empty or not ``bytes``.

        Example:
            >>> import time
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> from ferricstore.protocol import build_protocol_command
            >>> made = client.create("mail-1", type="mail", partition_key="shop")
            >>> [job] = client.claim_flows("mail", worker="w1", partition_key="shop")
            >>> done = build_protocol_command(
            ...     *("FLOW.COMPLETE_MANY", "MIXED", "NOW", int(time.time() * 1000)),
            ...     *("INDEPENDENT", "true", "RETURN", "OK_ON_SUCCESS", "ITEMS"),
            ...     *(job.id, "shop", job.lease_token, job.fencing_token),
            ... )
            >>> adapter.submit_flow_many_payload("FLOW.COMPLETE_MANY", done.payload, 1).result(
            ...     timeout=5
            ... )
            [b'OK']
            >>> adapter.close()
        """
        if not isinstance(payload, bytes) or not payload:
            raise InvalidCommandError(
                "Flow many payload must be a non-empty compact binary payload"
            )
        count = validate_nonnegative_int(count, name="count")

        name = _command_name(command)
        if name not in {
            "FLOW.CREATE_MANY",
            "FLOW.COMPLETE_MANY",
            "FLOW.TRANSITION_MANY",
            "FLOW.RETRY_MANY",
            "FLOW.FAIL_MANY",
            "FLOW.CANCEL_MANY",
        }:
            raise InvalidCommandError(f"{name} does not support direct Flow many payload submit")

        future: Future[list[Any]] = Future()
        future.set_running_or_notify_cancel()
        self._submit_flow_many_batch([(_OPCODES[name], payload, count)], count, future)
        return future

    def submit_flow_many_payload_on_lane(
        self,
        command: str,
        payload: bytes,
        count: int,
        lane_id: int,
    ) -> Future[list[Any]]:
        """Send the bytes of a command for many Flows that was built before, on a lane.

        For programs that send the same bytes often, such as a benchmark.

        Args:
            command: The command, as for ``submit_flow_many_payload``.
            payload: The body of the command, from ``build_protocol_command``.
            count: How many Flows it names.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A ``concurrent.futures.Future`` of the list of answers, one for each Flow.

        Raises:
            InvalidCommandError: It is another command, or the payload is empty or not ``bytes``.

        Example:
            >>> import time
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> from ferricstore.protocol import build_protocol_command
            >>> made = client.create("mail-1", type="mail", partition_key="shop")
            >>> [job] = client.claim_flows("mail", worker="w1", partition_key="shop")
            >>> done = build_protocol_command(
            ...     *("FLOW.COMPLETE_MANY", "MIXED", "NOW", int(time.time() * 1000)),
            ...     *("INDEPENDENT", "true", "RETURN", "OK_ON_SUCCESS", "ITEMS"),
            ...     *(job.id, "shop", job.lease_token, job.fencing_token),
            ... )
            >>> adapter.submit_flow_many_payload_on_lane(
            ...     "FLOW.COMPLETE_MANY", done.payload, 1, 1
            ... ).result(timeout=5)
            [b'OK']
            >>> adapter.close()
        """
        if not isinstance(payload, bytes) or not payload:
            raise InvalidCommandError(
                "Flow many payload must be a non-empty compact binary payload"
            )
        count = validate_nonnegative_int(count, name="count")
        name = _command_name(command)
        if name not in {
            "FLOW.CREATE_MANY",
            "FLOW.COMPLETE_MANY",
            "FLOW.TRANSITION_MANY",
            "FLOW.RETRY_MANY",
            "FLOW.FAIL_MANY",
            "FLOW.CANCEL_MANY",
        }:
            raise InvalidCommandError(f"{name} does not support direct Flow many payload submit")
        future: Future[list[Any]] = Future()
        future.set_running_or_notify_cancel()
        self._submit_flow_many_batch(
            [(_OPCODES[name], payload, count)],
            count,
            future,
            routed_lane=lane_id,
        )
        return future

    def _fast_bulk_kv_request(self, args: tuple[Any, ...]) -> tuple[int, bytes, int] | None:
        if not args:
            return None

        try:
            name = _command_name(args[0])
        except Exception:
            return None
        if name not in {"MGET", "MSET"}:
            return None
        command = self._build_protocol_command(*args)
        if isinstance(command.payload, bytes) and command.flags == _FLAG_CUSTOM_PAYLOAD:
            return command.opcode, command.payload, command.flags
        return None

    def _response_value(self, response: ProtocolResponse) -> Any:
        value = _response_value(response)
        if getattr(response, "opcode", None) == _OP_AUTH:
            mark_authenticated(self)
        return value

    def _attach_client_trace(
        self, response: ProtocolResponse, client_trace: dict[str, Any] | None
    ) -> ProtocolResponse:
        if client_trace is None:
            return response
        trace = dict(response.trace or {})
        for name, value in (trace.get("client") or {}).items():
            client_trace.setdefault(name, value)
        # The same dict: an answer can come before the sender has noted its own times.
        trace["client"] = client_trace
        return replace(response, trace=trace)

    def _batch_item_value(self, item: Any) -> Any:
        return _batch_item_value(item)


__all__ = [
    "ProtocolAdapter",
    "ProtocolPipeline",
]
