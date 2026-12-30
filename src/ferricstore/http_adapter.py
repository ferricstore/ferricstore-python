"""Commands over HTTP, for programs that cannot use the native protocol."""

from __future__ import annotations

import asyncio
import base64
import json
import math
import threading
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from typing import Any, cast

import ferricstore.http_command_policy as _http_command_policy
from ferricstore.batch_core import batch_results
from ferricstore.command_grammar import split_flow_value_mget
from ferricstore.errors import (
    FerricStoreError,
    HttpError,
    InvalidCommandError,
    OverloadedError,
    classify_server_error,
)
from ferricstore.flow_options import FlowOptionPlan
from ferricstore.flow_query_request import _with_flow_query_command_options
from ferricstore.http_coalescing import CommandCoalescer
from ferricstore.http_transport import (
    JsonHttpTransport,
    _HttpDeadline,
)
from ferricstore.http_validation import _optional_retry_after_ms
from ferricstore.protocol_commands import build_protocol_command
from ferricstore.protocol_constants import _OP_COMMAND_EXEC

_command_name = _http_command_policy.command_name
_command_values = _http_command_policy.command_values
_effective_command_values = _http_command_policy.effective_command_values
_effective_timeout = _http_command_policy.effective_timeout
_is_blocking_command = _http_command_policy.is_blocking_command
_require_http_command = _http_command_policy.require_http_command
_unwrapped_command_values = _http_command_policy.unwrapped_command_values

_HTTP_STRUCTURED_FLOW_COMMANDS = frozenset(
    {
        "FLOW.CREATE",
        "FLOW.POLICY.SET",
        "FLOW.QUERY",
        "FLOW.VALUE.MGET",
        "FLOW.STEP_CONTINUE",
        "FLOW.START_AND_CLAIM",
        "FLOW.RUN_STEPS_MANY",
        "FLOW.SPAWN_CHILDREN",
        "FLOW.SCHEDULE.CREATE",
        "FLOW.SCHEDULE.GET",
        "FLOW.SCHEDULE.DELETE",
        "FLOW.SCHEDULE.FIRE_DUE",
        "FLOW.SCHEDULE.LIST",
        "FLOW.SCHEDULE.FIRE",
        "FLOW.SCHEDULE.PAUSE",
        "FLOW.SCHEDULE.RESUME",
        "FLOW.EFFECT.RESERVE",
        "FLOW.EFFECT.CONFIRM",
        "FLOW.EFFECT.FAIL",
        "FLOW.EFFECT.COMPENSATE",
        "FLOW.EFFECT.GET",
        "FLOW.GOVERNANCE.LEDGER",
        "FLOW.GOVERNANCE.OVERVIEW",
        "FLOW.APPROVAL.REQUEST",
        "FLOW.APPROVAL.APPROVE",
        "FLOW.APPROVAL.REJECT",
        "FLOW.APPROVAL.GET",
        "FLOW.APPROVAL.LIST",
        "FLOW.CIRCUIT.OPEN",
        "FLOW.CIRCUIT.CLOSE",
        "FLOW.CIRCUIT.GET",
        "FLOW.BUDGET.RESERVE",
        "FLOW.BUDGET.COMMIT",
        "FLOW.BUDGET.RELEASE",
        "FLOW.BUDGET.GET",
        "FLOW.BUDGET.LIST",
        "FLOW.LIMIT.LEASE",
        "FLOW.LIMIT.SPEND",
        "FLOW.LIMIT.RELEASE",
        "FLOW.LIMIT.GET",
        "FLOW.LIMIT.LIST",
    }
)

_BINARY_ENCODING = "ferricstore-json-v1"
_COMPACT_ENCODING = "ferricstore-msgpack-v1"
_BYTES_TAG = "$ferricstore_bytes"
_MAP_TAG = "$ferricstore_map"


class HttpAdapter:
    """Send commands over ``https://`` instead of the native protocol.

    ``FlowClient.from_url("https://...")`` makes one for you, and the methods of the client stay
    the same. Use it where only HTTP gets through: behind a gateway or a load balancer, or in
    a function that lives for one request. Elsewhere the native protocol is faster.

    HTTP keeps no connection of yours, so what needs one does not work: transactions,
    subscriptions, and Flows the server sends by itself.


    Attributes:
        client: The adapter itself. It lets the SDK treat all adapters alike.
        max_connections: The most connections it keeps open.
        max_concurrent_requests: The most requests under way at once.
        max_batch_items: The most commands in one request.
        coalesce_window_ms: How long a command waits for others to travel with, in
            milliseconds.
        coalesce_max_items: The most commands that travel together this way.
        compact: Whether requests are in MessagePack instead of JSON.
        requires_explicit_session: Always ``True``. There are no sessions over HTTP.
        supports_concurrent_fanout: Always ``True``: it may be used for several requests at
            once.

    Example:
        >>> from ferricstore import HttpAdapter
        >>> adapter = HttpAdapter(
        ...     "https://flows.example.com", username="app", password="change-me"
        ... )
        >>> adapter.execute_command("PING")
        b'PONG'
        >>> adapter.close()
    """

    client: HttpAdapter
    requires_explicit_session = True
    supports_concurrent_fanout = True
    _supports_native_flow_query_options = False

    def __init__(
        self,
        url: str,
        *,
        bearer_token: str | None = None,
        username: str | None = None,
        password: str | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float | None = 30.0,
        max_connections: int = 1,
        max_concurrent_requests: int | None = None,
        http2: bool = False,
        compact: bool = False,
        coalesce_window_ms: float = 0,
        coalesce_max_items: int | None = None,
        max_request_bytes: int = 1024 * 1024,
        max_response_bytes: int = 16 * 1024 * 1024,
        max_batch_items: int = 1_000,
        ssl_context: Any = None,
    ) -> None:
        """Describe a server. Nothing is sent until the first command.

        Args:
            url: The server's address, such as ``https://flows.example.com``. ``http://`` works
                for a gateway on the same machine.
            bearer_token: A token for a gateway in front of the server, sent as
                ``Authorization: Bearer``.
            username: The user to sign in as. Needs ``https://``.
            password: Its password.
            headers: More headers for every request, such as one your gateway asks for.
            timeout: How long to wait for an answer, in seconds. ``None`` waits for ever.
            max_connections: The most connections to keep open.
            max_concurrent_requests: The most requests under way at once. The number of
                connections when left out, or 100 with ``http2``.
            http2: ``True`` sends many requests over one connection. Install
                ``ferricstore[http2]`` for it.
            compact: ``True`` sends MessagePack instead of JSON: smaller when payloads are
                bytes. Install ``ferricstore[compact]`` for it.
            coalesce_window_ms: Hold a command back up to this many milliseconds, so that
                commands of other threads travel in the same request. ``0`` sends at once.
            coalesce_max_items: Send when this many are together. 64 when left out.
            max_request_bytes: Refuse a larger request. The server has a limit too, 1 MiB
                unless it was changed.
            max_response_bytes: Refuse a larger answer.
            max_batch_items: Refuse a batch with more commands. The server has a limit too, 1,000
                unless it was changed.
            ssl_context: Your own TLS settings, such as a private certificate authority.

        Raises:
            ValueError: The address or an option is not valid, or a password was given for an
                address without TLS.
        """
        self.max_connections = _positive_int(max_connections, name="max_connections")
        if not isinstance(http2, bool):
            raise TypeError("http2 must be a boolean")
        if not isinstance(compact, bool):
            raise TypeError("compact must be a boolean")
        self.compact = compact
        default_concurrency = 100 if http2 else self.max_connections
        self.max_concurrent_requests = _positive_int(
            default_concurrency if max_concurrent_requests is None else max_concurrent_requests,
            name="max_concurrent_requests",
        )
        self.max_batch_items = _positive_int(max_batch_items, name="max_batch_items")
        self.coalesce_window_ms = _nonnegative_number(
            coalesce_window_ms,
            name="coalesce_window_ms",
        )
        self.coalesce_max_items = _positive_int(
            min(64, self.max_batch_items) if coalesce_max_items is None else coalesce_max_items,
            name="coalesce_max_items",
        )
        if self.coalesce_max_items > self.max_batch_items:
            raise ValueError("coalesce_max_items cannot exceed max_batch_items")
        self._transport = JsonHttpTransport(
            url,
            bearer_token=bearer_token,
            username=username,
            password=password,
            headers=headers,
            timeout=timeout,
            max_request_bytes=max_request_bytes,
            max_response_bytes=max_response_bytes,
            max_connections=self.max_connections,
            http2=http2,
            messagepack=compact,
            ssl_context=ssl_context,
        )
        self._slots = threading.BoundedSemaphore(self.max_concurrent_requests)
        self._request_slots_redundant = (
            not http2 and self.max_concurrent_requests >= self.max_connections
        )
        self._closed = False
        self._state_lock = threading.Lock()
        self.client = self
        self._coalescer = (
            CommandCoalescer(
                self,
                window_ms=self.coalesce_window_ms,
                max_items=self.coalesce_max_items,
                max_bytes=max_request_bytes,
                command_result=_command_result,
            )
            if self.coalesce_window_ms > 0 and self.coalesce_max_items > 1
            else None
        )

    @classmethod
    def from_url(cls, url: str, **kwargs: Any) -> HttpAdapter:
        """Describe a server by its address. The same as calling the class.

        Args:
            url: The address, ``https://`` or ``http://``.
            **kwargs: Every option of :class:`HttpAdapter`.

        Returns:
            The adapter.

        Raises:
            ValueError: The address or an option is not valid, or a password was given for an
                address without TLS.

        Example:
            >>> from ferricstore import HttpAdapter
            >>> adapter = HttpAdapter.from_url("https://flows.example.com", timeout=5)
            >>> adapter.close()
        """
        return cls(url, **kwargs)

    @property
    def username(self) -> str | None:
        """The HTTP Basic authentication username configured for this adapter, if any."""
        return self._transport.username

    @property
    def _server_clock_sample(self) -> tuple[int, int, int] | None:
        return self._transport._last_server_clock_sample

    @property
    def backpressure_scope(self) -> tuple[str, str]:
        """What names the server, so that clients of the same one slow down together."""
        return ("http", self._transport.base_url)

    def execute_command(self, *args: Any) -> Any:
        """Send one command and wait for its answer.

        Use it for a command the client has no method for.

        Args:
            *args: The command's name, then its arguments, as texts, bytes or numbers.

        Returns:
            The answer as the server sent it: texts and the keys of maps are ``bytes``.

        Raises:
            HttpError: The request itself failed: ``status_code`` is 401 for a wrong password, and
                ``None`` when no answer came.
            FerricStoreError: The server refused the command.
            InvalidCommandError: The command needs a connection of its own, such as ``WATCH``.
            RequestOutcomeUnknownError: No answer came after the command was sent. It may have
                been carried out: look before you send it again.

        Example:
            >>> from ferricstore import HttpAdapter
            >>> adapter = HttpAdapter(
            ...     "https://flows.example.com", username="app", password="change-me"
            ... )
            >>> adapter.execute_command(
            ...     "FLOW.CREATE", "order-1", "TYPE", "order", "STATE", "queued"
            ... )
            b'OK'
            >>> adapter.close()
        """
        return self._execute_command_with_deadline(args, self._command_deadline([args]))

    def execute_flow_query_command(
        self,
        *args: Any,
        deadline_ms: int | None = None,
        routing_key: str | bytes | None = None,
    ) -> Any:
        """Send a query. ``FlowClient.query`` uses this and is what a program needs.

        Args:
            *args: ``"FLOW.QUERY"``, ``"FQL1"``, the query's text, then name and value of each
                parameter.
            deadline_ms: Give up at this time, in milliseconds since 1970. When left out, the
                server's own time limit holds.
            routing_key: Accepted as on the native protocol. Over HTTP the server finds the node.

        Returns:
            The answer as the server sent it.

        Raises:
            FerricStoreError: The server refused the query, or ``deadline_ms`` passed first.
            HttpError: The request itself failed.

        Example:
            >>> import time
            >>> from ferricstore import HttpAdapter
            >>> adapter = HttpAdapter(
            ...     "https://flows.example.com", username="app", password="change-me"
            ... )
            >>> answer = adapter.execute_flow_query_command(
            ...     "FLOW.QUERY",
            ...     "FQL1",
            ...     "FROM runs WHERE partition_key = @shop AND run_id = @id RETURN RECORD (state)",
            ...     *("shop", "shop", "id", "order-1"),
            ...     deadline_ms=int(time.time() * 1000) + 2_000,
            ... )
            >>> adapter.close()
        """
        command = _with_flow_query_command_options(
            args,
            deadline_ms=deadline_ms,
            routing_key=routing_key,
        )
        return self.execute_command(*command)

    def _execute_command_with_deadline(
        self,
        command: tuple[Any, ...],
        deadline: _HttpDeadline,
        cancelled: threading.Event | None = None,
    ) -> Any:
        if self._coalescer is not None and not _is_blocking_command(command):
            return self._coalescer.execute(command, deadline, cancelled)
        return self._execute_batch_with_deadline([command], deadline)[0]

    def execute_batch(self, commands: Sequence[Sequence[Any]]) -> list[Any]:
        """Send many commands in one request and wait for all the answers.

        The server carries them out one after the other. They are not one transaction: when one
        fails, the others are carried out all the same.

        Args:
            commands: The commands, each a sequence of its name and arguments.

        Returns:
            The answers, in the same order. ``[]`` when there are no commands.

        Raises:
            FerricStoreError: The first command that failed, after all were carried out, or the
                list is longer than ``max_batch_items``, and then nothing was sent.
            HttpError: The request itself failed.

        Example:
            >>> from ferricstore import HttpAdapter
            >>> adapter = HttpAdapter(
            ...     "https://flows.example.com", username="app", password="change-me"
            ... )
            >>> adapter.execute_batch(
            ...     [
            ...         ("FLOW.CREATE", "mail-1", "TYPE", "mail", "STATE", "queued"),
            ...         ("FLOW.CREATE", "mail-2", "TYPE", "mail", "STATE", "queued"),
            ...     ]
            ... )
            [b'OK', b'OK']
            >>> adapter.close()
        """
        command_list = list(commands)
        return self._execute_batch_with_deadline(
            command_list,
            self._command_deadline(command_list),
        )

    def _execute_batch_with_deadline(
        self,
        commands: Sequence[Sequence[Any]],
        deadline: _HttpDeadline,
    ) -> list[Any]:
        results, binary = self._request_batch_with_deadline(commands, deadline)
        try:
            for result in results:
                _validate_json_value(result)
            return batch_results([_command_answer(result, binary=binary) for result in results])
        except (
            MemoryError,
            RecursionError,
            UnicodeError,
            TypeError,
            ValueError,
            OverflowError,
        ) as exc:
            raise HttpError(
                "FerricStore HTTP endpoint returned an invalid command result",
                status_code=200,
                error_code="invalid_response",
                raw=results,
                retryable=False,
                safe_to_retry=False,
            ) from exc

    def _request_batch_with_deadline(
        self,
        commands: Sequence[Sequence[Any]],
        deadline: _HttpDeadline,
    ) -> tuple[list[Any], bool]:
        command_list = list(commands)
        if not command_list:
            return [], False
        if len(command_list) > self.max_batch_items:
            raise FerricStoreError(
                f"HTTP command batch exceeds max_batch_items={self.max_batch_items}"
            )
        encoded = [
            self._encode_command(command, index) for index, command in enumerate(command_list)
        ]
        request_body = self._request_body(encoded)
        acquired_slot = False
        if not self._request_slots_redundant:
            if not self._acquire_slot(deadline):
                raise _capacity_timeout_error()
            acquired_slot = True
        try:
            self._require_open()
            if self.compact:
                _status, envelope = self._transport.request_messagepack(
                    "POST",
                    "/v1/commands",
                    body=request_body,
                    _deadline=deadline,
                )
            else:
                _status, envelope = self._transport.request_json(
                    "POST",
                    "/v1/commands",
                    body=request_body,
                    _deadline=deadline,
                )
        finally:
            if acquired_slot:
                self._slots.release()
        results = envelope.get("results")
        if not isinstance(results, list):
            raise HttpError(
                "FerricStore HTTP endpoint response is missing results",
                status_code=200,
                error_code="invalid_response",
                raw=envelope,
                retryable=False,
                safe_to_retry=False,
            )
        if len(results) != len(command_list):
            raise HttpError(
                f"FerricStore HTTP endpoint returned {len(results)} results; "
                f"expected {len(command_list)}",
                status_code=200,
                error_code="invalid_response",
                raw=envelope,
                retryable=False,
                safe_to_retry=False,
            )
        response_encoding = envelope.get("encoding")
        expected_encoding = _COMPACT_ENCODING if self.compact else _BINARY_ENCODING
        if response_encoding not in {None, expected_encoding}:
            raise HttpError(
                "FerricStore HTTP endpoint returned an unknown command encoding",
                status_code=200,
                error_code="invalid_response",
                raw=envelope,
                retryable=False,
                safe_to_retry=False,
            )
        return results, not self.compact and response_encoding == _BINARY_ENCODING

    def _encode_command(self, command: Sequence[Any], index: int) -> Any:
        values = _command_values(command, index)
        name = _command_name(values[0], index).upper()
        effective_values = _effective_command_values(values, index)
        effective_name = _command_name(effective_values[0], index).upper()
        _require_http_command(effective_name)
        if name == "COMMAND_EXEC":
            return _structured_command_exec(values, index, compact=self.compact)
        if name in _HTTP_STRUCTURED_FLOW_COMMANDS:
            return _structured_flow_command(values, index, compact=self.compact)
        if name == "FLOW.COMPLETE_MANY":
            values = _without_native_hint(values)
        if self.compact:
            return _compact_command(values, index)
        return _json_command(values, index)

    def _request_body(self, encoded: list[Any]) -> dict[str, Any]:
        return {
            "commands": encoded,
            "encoding": _COMPACT_ENCODING if self.compact else _BINARY_ENCODING,
        }

    def _request_body_size(self, encoded: list[Any]) -> int:
        body = self._request_body(encoded)
        if self.compact:
            return self._transport.messagepack_size(body)
        return len(_encode_json_bytes(body))

    def _validate_single_command_size(self, args: Sequence[Any]) -> None:
        encoded = self._encode_command(args, 0)
        if self._request_body_size([encoded]) > self._transport.max_request_bytes:
            raise HttpError(
                "FerricStore HTTP endpoint request exceeds max_request_bytes",
                error_code="request_too_large",
                retryable=False,
                safe_to_retry=False,
            )

    def execute_batch_ordered(self, commands: Sequence[Sequence[Any]]) -> list[Any]:
        """The same as ``execute_batch``: over HTTP the order is always kept.

        Args:
            commands: The commands, each a sequence of its name and arguments.

        Returns:
            The answers, in the same order.

        Raises:
            FerricStoreError: The first command that failed, or the list is too long.
            HttpError: The request itself failed.

        Example:
            >>> from ferricstore import HttpAdapter
            >>> adapter = HttpAdapter(
            ...     "https://flows.example.com", username="app", password="change-me"
            ... )
            >>> adapter.execute_batch_ordered([("PING",), ("PING",)])
            [b'PONG', b'PONG']
            >>> adapter.close()
        """
        return self.execute_batch(commands)

    def close(self) -> None:
        """Close the connections. A second call does nothing, and later commands raise.

        Example:
            >>> from ferricstore import HttpAdapter
            >>> adapter = HttpAdapter("https://flows.example.com")
            >>> adapter.close()
        """
        with self._state_lock:
            if self._closed:
                return
            self._closed = True
        self._transport.close()

    def invalidate(self) -> None:
        """Do nothing: a request over HTTP leaves nothing behind that must be dropped.

        It is here because the native adapters have it.

        Example:
            >>> from ferricstore import HttpAdapter
            >>> adapter = HttpAdapter("https://flows.example.com")
            >>> adapter.invalidate()
            >>> adapter.close()
        """
        # HTTP requests do not retain command-affine server state.
        return None

    def _require_open(self) -> None:
        with self._state_lock:
            if self._closed:
                raise FerricStoreError("HTTP adapter is closed")

    def _acquire_slot(self, deadline: _HttpDeadline) -> bool:
        try:
            remaining = deadline.remaining()
        except TimeoutError:
            return False
        if remaining is None:
            return self._slots.acquire()
        return self._slots.acquire(timeout=remaining)

    def _command_deadline(self, commands: Sequence[Sequence[Any]]) -> _HttpDeadline:
        timeout = _effective_timeout(commands, self._transport.timeout)
        if timeout is not None:
            timeout = min(timeout, threading.TIMEOUT_MAX)
        return _HttpDeadline(timeout)


class AsyncHttpAdapter:
    """Send commands over ``https://`` instead of the native protocol.

    ``AsyncFlowClient.from_url("https://...")`` makes one for you, and the methods of
    the client stay the same. Use it where only HTTP gets through: behind a gateway or a
    load balancer, or in a function that lives for one request. Elsewhere the native
    protocol is faster.

    HTTP keeps no connection of yours, so what needs one does not work: transactions,
    subscriptions, and Flows the server sends by itself.

    Requests run in threads of the adapter's own, at most ``max_concurrent_requests`` at once.

    Attributes:
        client: The adapter itself. It lets the SDK treat all adapters alike.
        requires_explicit_session: Always ``True``. There are no sessions over HTTP.
        supports_concurrent_fanout: Always ``True``: it may be used for several requests at
            once.

    Example:
        >>> from ferricstore import AsyncHttpAdapter
        >>> adapter = AsyncHttpAdapter(
        ...     "https://flows.example.com", username="app", password="change-me"
        ... )
        >>> await adapter.execute_command("PING")
        b'PONG'
        >>> await adapter.close()
    """

    client: AsyncHttpAdapter
    requires_explicit_session = True
    supports_concurrent_fanout = True
    _supports_native_flow_query_options = False

    def __init__(self, url: str, **kwargs: Any) -> None:
        """Describe a server. Nothing is sent until the first command.

        Args:
            url: The server's address, such as ``https://flows.example.com``. ``http://`` works
                for a gateway on the same machine.
            **kwargs: Every option of :class:`HttpAdapter`: ``username`` and ``password``,
                ``timeout``, ``max_connections``, ``http2`` and others.

        Raises:
            ValueError: The address or an option is not valid, or a password was given for an
                address without TLS.
        """
        self._sync = HttpAdapter(url, **kwargs)
        self._slots = asyncio.Semaphore(self._sync.max_concurrent_requests)
        self._executor = ThreadPoolExecutor(
            max_workers=self._sync.max_concurrent_requests,
            thread_name_prefix="ferricstore-http",
        )
        self._submission_lock = threading.Lock()
        self._close_lock = asyncio.Lock()
        self._closed = False
        self._shutdown_complete = False
        self.client = self

    @classmethod
    def from_url(cls, url: str, **kwargs: Any) -> AsyncHttpAdapter:
        """Describe a server by its address. The same as calling the class.

        Args:
            url: The address, ``https://`` or ``http://``.
            **kwargs: Every option of :class:`HttpAdapter`.

        Returns:
            The adapter.

        Raises:
            ValueError: The address or an option is not valid, or a password was given for an
                address without TLS.

        Example:
            >>> from ferricstore import AsyncHttpAdapter
            >>> adapter = AsyncHttpAdapter.from_url("https://flows.example.com", timeout=5)
            >>> await adapter.close()
        """
        return cls(url, **kwargs)

    @property
    def username(self) -> str | None:
        """The HTTP Basic authentication username configured for this adapter, if any."""
        return self._sync.username

    @property
    def _server_clock_sample(self) -> tuple[int, int, int] | None:
        return self._sync._server_clock_sample

    @property
    def backpressure_scope(self) -> tuple[str, str]:
        """What names the server, so that clients of the same one slow down together."""
        return ("async-http", self._sync._transport.base_url)

    async def execute_command(self, *args: Any) -> Any:
        """Send one command and wait for its answer.

        Use it for a command the client has no method for.

        Args:
            *args: The command's name, then its arguments, as texts, bytes or numbers.

        Returns:
            The answer as the server sent it: texts and the keys of maps are ``bytes``.

        Raises:
            HttpError: The request itself failed: ``status_code`` is 401 for a wrong password, and
                ``None`` when no answer came.
            FerricStoreError: The server refused the command.
            InvalidCommandError: The command needs a connection of its own, such as ``WATCH``.
            RequestOutcomeUnknownError: No answer came after the command was sent. It may have
                been carried out: look before you send it again.

        Example:
            >>> from ferricstore import AsyncHttpAdapter
            >>> adapter = AsyncHttpAdapter(
            ...     "https://flows.example.com", username="app", password="change-me"
            ... )
            >>> await adapter.execute_command(
            ...     "FLOW.CREATE", "order-1", "TYPE", "order", "STATE", "queued"
            ... )
            b'OK'
            >>> await adapter.close()
        """
        if self._sync._coalescer is None or _is_blocking_command(args):
            return (await self.execute_batch([args]))[0]
        deadline = self._sync._command_deadline([args])
        cancelled = threading.Event()
        self._require_open()
        await self._acquire_slot(deadline)
        return await self._submit(
            self._sync._execute_command_with_deadline,
            args,
            deadline,
            cancelled,
            _cancelled=cancelled,
        )

    async def execute_flow_query_command(
        self,
        *args: Any,
        deadline_ms: int | None = None,
        routing_key: str | bytes | None = None,
    ) -> Any:
        """Send a query. ``AsyncFlowClient.query`` uses this and is what a program needs.

        Args:
            *args: ``"FLOW.QUERY"``, ``"FQL1"``, the query's text, then name and value of each
                parameter.
            deadline_ms: Give up at this time, in milliseconds since 1970. When left out, the
                server's own time limit holds.
            routing_key: Accepted as on the native protocol. Over HTTP the server finds the node.

        Returns:
            The answer as the server sent it.

        Raises:
            FerricStoreError: The server refused the query, or ``deadline_ms`` passed first.
            HttpError: The request itself failed.

        Example:
            >>> import time
            >>> from ferricstore import AsyncHttpAdapter
            >>> adapter = AsyncHttpAdapter(
            ...     "https://flows.example.com", username="app", password="change-me"
            ... )
            >>> answer = await adapter.execute_flow_query_command(
            ...     "FLOW.QUERY",
            ...     "FQL1",
            ...     "FROM runs WHERE partition_key = @shop AND run_id = @id RETURN RECORD (state)",
            ...     *("shop", "shop", "id", "order-1"),
            ...     deadline_ms=int(time.time() * 1000) + 2_000,
            ... )
            >>> await adapter.close()
        """
        command = _with_flow_query_command_options(
            args,
            deadline_ms=deadline_ms,
            routing_key=routing_key,
        )
        return await self.execute_command(*command)

    async def execute_batch(self, commands: Sequence[Sequence[Any]]) -> list[Any]:
        """Send many commands in one request and wait for all the answers.

        The server carries them out one after the other. They are not one transaction: when one
        fails, the others are carried out all the same.

        Args:
            commands: The commands, each a sequence of its name and arguments.

        Returns:
            The answers, in the same order. ``[]`` when there are no commands.

        Raises:
            FerricStoreError: The first command that failed, after all were carried out, or the
                list is longer than ``max_batch_items``, and then nothing was sent.
            HttpError: The request itself failed.

        Example:
            >>> from ferricstore import AsyncHttpAdapter
            >>> adapter = AsyncHttpAdapter(
            ...     "https://flows.example.com", username="app", password="change-me"
            ... )
            >>> await adapter.execute_batch(
            ...     [
            ...         ("FLOW.CREATE", "mail-1", "TYPE", "mail", "STATE", "queued"),
            ...         ("FLOW.CREATE", "mail-2", "TYPE", "mail", "STATE", "queued"),
            ...     ]
            ... )
            [b'OK', b'OK']
            >>> await adapter.close()
        """
        command_list = list(commands)
        if not command_list:
            return []
        deadline = self._sync._command_deadline(command_list)
        self._require_open()
        await self._acquire_slot(deadline)
        return cast(
            list[Any],
            await self._submit(
                self._sync._execute_batch_with_deadline,
                command_list,
                deadline,
            ),
        )

    async def execute_batch_ordered(self, commands: Sequence[Sequence[Any]]) -> list[Any]:
        """The same as ``execute_batch``: over HTTP the order is always kept.

        Args:
            commands: The commands, each a sequence of its name and arguments.

        Returns:
            The answers, in the same order.

        Raises:
            FerricStoreError: The first command that failed, or the list is too long.
            HttpError: The request itself failed.

        Example:
            >>> from ferricstore import AsyncHttpAdapter
            >>> adapter = AsyncHttpAdapter(
            ...     "https://flows.example.com", username="app", password="change-me"
            ... )
            >>> await adapter.execute_batch_ordered([("PING",), ("PING",)])
            [b'PONG', b'PONG']
            >>> await adapter.close()
        """
        return await self.execute_batch(commands)

    async def close(self) -> None:
        """Close the connections. A second call does nothing, and later commands raise.

        Requests that a thread has started already are finished first.

        Example:
            >>> from ferricstore import AsyncHttpAdapter
            >>> adapter = AsyncHttpAdapter("https://flows.example.com")
            >>> await adapter.close()
        """
        async with self._close_lock:
            if self._shutdown_complete:
                return
            with self._submission_lock:
                self._closed = True

            shutdown = asyncio.create_task(
                asyncio.to_thread(self._executor.shutdown, wait=True, cancel_futures=False)
            )
            cancellation: asyncio.CancelledError | None = None
            try:
                await asyncio.shield(shutdown)
            except asyncio.CancelledError as exc:
                cancellation = exc
                await shutdown
            finally:
                self._sync.close()
                self._shutdown_complete = True
            if cancellation is not None:
                raise cancellation

    async def invalidate(self) -> None:
        """Do nothing: a request over HTTP leaves nothing behind that must be dropped.

        It is here because the native adapters have it.

        Example:
            >>> from ferricstore import AsyncHttpAdapter
            >>> adapter = AsyncHttpAdapter("https://flows.example.com")
            >>> await adapter.invalidate()
            >>> await adapter.close()
        """
        self._sync.invalidate()

    async def _acquire_slot(self, deadline: _HttpDeadline) -> None:
        try:
            remaining = deadline.remaining()
            if remaining is None:
                await self._slots.acquire()
            else:
                await asyncio.wait_for(self._slots.acquire(), timeout=remaining)
        except (TimeoutError, asyncio.TimeoutError) as exc:
            raise _capacity_timeout_error() from exc

    async def _submit(
        self,
        operation: Callable[..., Any],
        *args: Any,
        _cancelled: threading.Event | None = None,
    ) -> Any:
        release_slot = True
        try:
            with self._submission_lock:
                self._require_open()
                future = self._executor.submit(partial(operation, *args))
            try:
                return await asyncio.wrap_future(future)
            except asyncio.CancelledError:
                if _cancelled is not None:
                    _cancelled.set()
                if not future.done():
                    release_slot = False
                    loop = asyncio.get_running_loop()
                    future.add_done_callback(
                        lambda _future: loop.call_soon_threadsafe(self._slots.release)
                    )
                raise
        finally:
            if release_slot:
                self._slots.release()

    def _require_open(self) -> None:
        if self._closed:
            raise FerricStoreError("HTTP adapter is closed")


def _capacity_timeout_error() -> HttpError:
    return HttpError(
        "FerricStore HTTP request timed out waiting for client capacity",
        error_code="transport_timeout",
        retryable=True,
        safe_to_retry=True,
    )


def _positive_int(value: int, *, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


def _nonnegative_number(value: float, *, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a non-negative number")
    try:
        normalized = float(value)
    except OverflowError:
        raise ValueError(f"{name} must be a non-negative number") from None
    if normalized < 0 or not math.isfinite(normalized):
        raise ValueError(f"{name} must be a non-negative number")
    if normalized / 1_000.0 > threading.TIMEOUT_MAX:
        raise ValueError(f"{name} exceeds platform wait limit")
    return normalized


def _encode_json_bytes(value: Any) -> bytes:
    return json.dumps(
        value,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode()


def _without_native_hint(values: list[Any]) -> list[Any]:
    """Drop TERMINAL_LOCAL_ONLY, which only the native protocol has a form for."""
    plan = FlowOptionPlan(values)
    index = 2
    while index < len(values):
        if plan.tokens[index] == "TERMINAL_LOCAL_ONLY":
            return [*values[:index], *values[index + 2 :]]
        width = plan.option_width(index)
        if width is None:
            break
        index += width
    return values


def _json_command(command: Sequence[Any], index: int) -> list[Any]:
    values = _command_values(command, index)
    encoded = [_command_name(values[0], index)] + [_json_value(value) for value in values[1:]]
    if not isinstance(encoded[0], str) or not encoded[0]:
        raise TypeError(f"HTTP command {index} name must be text")
    _require_http_command(encoded[0].upper())
    return encoded


def _compact_command(command: Sequence[Any], index: int) -> list[Any]:
    values = _command_values(command, index)
    encoded = [_command_name(values[0], index)] + [_compact_value(value) for value in values[1:]]
    _require_http_command(encoded[0].upper())
    return encoded


def _structured_command_exec(values: list[Any], index: int, *, compact: bool) -> dict[str, Any]:
    unwrapped = _unwrapped_command_values(values, index)
    protocol_command = build_protocol_command("COMMAND_EXEC", *unwrapped)
    if not isinstance(protocol_command.payload, Mapping):
        raise InvalidCommandError("COMMAND_EXEC requires a structured native payload over HTTP")
    encode = _compact_value if compact else _json_value
    return {
        "command": "COMMAND_EXEC",
        "opcode": protocol_command.opcode,
        "payload": encode(protocol_command.payload),
    }


def _structured_flow_command(values: list[Any], index: int, *, compact: bool) -> dict[str, Any]:
    name = _command_name(values[0], index).upper()
    if name == "FLOW.VALUE.MGET":
        refs, max_bytes = split_flow_value_mget(values[1:])
        payload: Mapping[str, Any] = {"refs": list(refs)}
        if max_bytes is not None:
            payload = {**payload, "max_bytes": max_bytes}
        opcode = build_protocol_command(name, *values[1:]).opcode
    else:
        protocol_command = build_protocol_command(name, *values[1:])
        if protocol_command.opcode == _OP_COMMAND_EXEC:
            if not isinstance(protocol_command.payload, Mapping):
                raise InvalidCommandError(
                    "COMMAND_EXEC requires a structured native payload over HTTP"
                )
            encode = _compact_value if compact else _json_value
            return {
                "command": "COMMAND_EXEC",
                "opcode": protocol_command.opcode,
                "payload": encode(protocol_command.payload),
            }
        if not isinstance(protocol_command.payload, Mapping):
            raise InvalidCommandError(f"{name} cannot use a compact native payload over HTTP")
        payload = protocol_command.payload
        opcode = protocol_command.opcode
    encode = _compact_value if compact else _json_value
    return {
        "command": name,
        "opcode": opcode,
        "payload": encode(payload),
    }


def _json_value(value: Any) -> Any:
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("HTTP command floats must be finite")
        return value
    if isinstance(value, (bytes, bytearray)):
        return {_BYTES_TAG: base64.b64encode(bytes(value)).decode("ascii")}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    if isinstance(value, Mapping):
        return {_MAP_TAG: [[_json_value(key), _json_value(item)] for key, item in value.items()]}
    raise TypeError(f"HTTP command value is not JSON-compatible: {type(value).__name__}")


def _compact_value(value: Any) -> Any:
    if value is None or isinstance(value, (str, bytes, bool, int)):
        return value
    if isinstance(value, bytearray):
        return bytes(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("HTTP command floats must be finite")
        return value
    if isinstance(value, (list, tuple)):
        return [_compact_value(item) for item in value]
    if isinstance(value, Mapping):
        decoded: dict[Any, Any] = {}
        for key, item in value.items():
            compact_key = _compact_value(key)
            try:
                hash(compact_key)
            except TypeError as exc:
                raise TypeError("compact HTTP map keys must remain hashable") from exc
            decoded[compact_key] = _compact_value(item)
        return decoded
    raise TypeError(f"HTTP command value is not MessagePack-compatible: {type(value).__name__}")


def _native_value(value: Any) -> Any:
    if isinstance(value, str):
        return value.encode()
    if isinstance(value, list):
        return [_native_value(item) for item in value]
    if isinstance(value, dict):
        return {
            (key.encode() if isinstance(key, str) else key): _native_value(item)
            for key, item in value.items()
        }
    return value


def _validate_json_value(value: Any) -> None:
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("HTTP JSON response contains a non-finite number")
    if isinstance(value, list):
        for item in value:
            _validate_json_value(item)
    elif isinstance(value, dict):
        for item in value.values():
            _validate_json_value(item)


def _command_answer(result: Any, *, binary: bool) -> Any:
    """The command's value, or the error it was refused with."""
    try:
        return _command_result(result, binary=binary)
    except FerricStoreError as error:
        return error


def _command_result(result: Any, *, binary: bool = False) -> Any:
    if not isinstance(result, dict):
        raise HttpError(
            "FerricStore HTTP endpoint command result is not an object",
            status_code=200,
            error_code="invalid_response",
            raw=result,
            retryable=False,
            safe_to_retry=False,
        )
    status = result.get("status")
    if not isinstance(status, str):
        raise HttpError(
            "FerricStore HTTP endpoint command result has an invalid status",
            status_code=200,
            error_code="invalid_response",
            raw=result,
            retryable=False,
            safe_to_retry=False,
        )
    if status == "ok":
        value = result.get("value")
        if binary:
            try:
                value = _decode_binary_value(value)
            except (TypeError, ValueError) as exc:
                raise HttpError(
                    "FerricStore HTTP endpoint returned a malformed binary value",
                    status_code=200,
                    error_code="invalid_response",
                    raw=result,
                    retryable=False,
                    safe_to_retry=False,
                ) from exc
        return _native_value(value)
    error = result.get("error")
    details = error if isinstance(error, dict) else {}
    code_value = details.get("code")
    code = code_value if isinstance(code_value, str) else "upstream_error"
    message_value = details.get("message")
    message = message_value if isinstance(message_value, str) else code.replace("_", " ")
    retry_after_ms = _optional_retry_after_ms(details.get("retry_after_ms"))
    retryable = details.get("retryable") is True
    safe_to_retry = details.get("safe_to_retry") is True
    if code in {"overload", "overloaded"}:
        raise OverloadedError(
            message,
            raw=result,
            retry_after_ms=retry_after_ms,
            reason=code,
            retryable=True,
            safe_to_retry=True,
        )
    if status == "forbidden" or code == "forbidden":
        raise HttpError(
            message,
            status_code=200,
            error_code=code,
            raw=result,
            retryable=False,
            safe_to_retry=False,
        )
    raise classify_server_error(
        message,
        raw=result,
        retryable=retryable,
        safe_to_retry=safe_to_retry,
        retry_after_ms=retry_after_ms,
    )


def _decode_binary_value(value: Any) -> Any:
    if isinstance(value, list):
        return [_decode_binary_value(item) for item in value]
    if isinstance(value, dict):
        if set(value) == {_BYTES_TAG}:
            encoded = value[_BYTES_TAG]
            if not isinstance(encoded, str):
                raise TypeError("binary marker payload must be text")
            return base64.b64decode(encoded, validate=True)
        if set(value) == {_MAP_TAG}:
            pairs = value[_MAP_TAG]
            if not isinstance(pairs, list):
                raise TypeError("map marker payload must be a list")
            decoded: dict[Any, Any] = {}
            for pair in pairs:
                if not isinstance(pair, list) or len(pair) != 2:
                    raise TypeError("map marker entries must be key/value pairs")
                key = _decode_binary_value(pair[0])
                decoded[key] = _decode_binary_value(pair[1])
            return decoded
        return {key: _decode_binary_value(item) for key, item in value.items()}
    return value


__all__ = ["AsyncHttpAdapter", "HttpAdapter"]
