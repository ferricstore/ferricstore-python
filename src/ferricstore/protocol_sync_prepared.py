"""Sends a prepared command on a native connection."""

from __future__ import annotations

from abc import ABC, abstractmethod
from concurrent.futures import Future
from typing import Any

from ferricstore.protocol_constants import (
    _FLAG_TRACE,
    _USE_ADAPTER_TIMEOUT,
    ProtocolResponse,
)
from ferricstore.protocol_planning import PreparedCommand


class SyncPreparedCommandMixin(ABC):
    """Execute an already parsed command without rebuilding transport metadata."""

    @abstractmethod
    def _request(
        self,
        opcode: int,
        lane_id: int,
        payload: dict[str, Any] | bytes,
        flags: int = 0,
        *,
        timeout: float | object | None = _USE_ADAPTER_TIMEOUT,
        exact_lane: bool = False,
        expected_collection_items: int | None = None,
    ) -> ProtocolResponse: ...

    @abstractmethod
    def _request_on_lane(
        self,
        opcode: int,
        lane_id: int,
        payload: dict[str, Any] | bytes,
        flags: int = 0,
        *,
        timeout: float | object | None = _USE_ADAPTER_TIMEOUT,
        expected_collection_items: int | None = None,
    ) -> ProtocolResponse: ...

    @abstractmethod
    def _submit_request(
        self,
        opcode: int,
        lane_id: int,
        payload: dict[str, Any] | bytes,
        flags: int = 0,
        *,
        exact_lane: bool = False,
        expected_collection_items: int | None = None,
        _deadline: float | None = None,
        _expire_at_adapter_timeout: bool = True,
    ) -> tuple[int, Future[ProtocolResponse]]: ...

    @abstractmethod
    def _submit_request_on_lane(
        self,
        opcode: int,
        lane_id: int,
        payload: dict[str, Any] | bytes,
        flags: int = 0,
        *,
        expected_collection_items: int | None = None,
        _expire_at_adapter_timeout: bool = True,
    ) -> tuple[int, Future[ProtocolResponse]]: ...

    @abstractmethod
    def _value_future(self, response_future: Future[ProtocolResponse]) -> Future[Any]: ...

    @abstractmethod
    def _response_value(self, response: ProtocolResponse) -> Any: ...

    def execute_prepared_command(self, prepared: PreparedCommand) -> Any:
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
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> adapter.execute_prepared_command(ping)
            b'PONG'
            >>> adapter.close()
        """
        command = prepared.command
        response = self._request(
            command.opcode,
            command.lane_id,
            command.payload,
            command.flags,
            timeout=None if prepared.blocks_forever else _USE_ADAPTER_TIMEOUT,
            expected_collection_items=prepared.expected_collection_items,
        )
        return self._response_value(response)

    def execute_prepared_command_on_lane(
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
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> adapter.execute_prepared_command_on_lane(ping, 1)
            b'PONG'
            >>> adapter.close()
        """
        command = prepared.command
        response = self._request_on_lane(
            command.opcode,
            lane_id,
            command.payload,
            command.flags,
            timeout=None if prepared.blocks_forever else _USE_ADAPTER_TIMEOUT,
            expected_collection_items=prepared.expected_collection_items,
        )
        return self._response_value(response)

    def execute_prepared_command_with_trace(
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
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> answer = adapter.execute_prepared_command_with_trace(ping)
            >>> answer["value"]
            b'PONG'
            >>> adapter.close()
        """
        command = prepared.command
        response = self._request(
            command.opcode,
            command.lane_id,
            command.payload,
            command.flags | _FLAG_TRACE,
            timeout=None if prepared.blocks_forever else _USE_ADAPTER_TIMEOUT,
            expected_collection_items=prepared.expected_collection_items,
        )
        return {"value": self._response_value(response), "trace": response.trace or {}}

    def execute_prepared_command_with_trace_on_lane(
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
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> answer = adapter.execute_prepared_command_with_trace_on_lane(ping, 1)
            >>> answer["value"]
            b'PONG'
            >>> adapter.close()
        """
        command = prepared.command
        response = self._request_on_lane(
            command.opcode,
            lane_id,
            command.payload,
            command.flags | _FLAG_TRACE,
            timeout=None if prepared.blocks_forever else _USE_ADAPTER_TIMEOUT,
            expected_collection_items=prepared.expected_collection_items,
        )
        return {"value": self._response_value(response), "trace": response.trace or {}}

    def submit_prepared_command(
        self,
        prepared: PreparedCommand,
    ) -> Future[Any]:
        """Send a command the SDK has already read, without waiting for its answer.

        The SDK reads a command once and then uses it several times, for example to route it
        and to send it. In a program ``execute_command`` is enough.

        Args:
            prepared: The command as ``prepare_protocol_command`` returns it.

        Returns:
            A ``concurrent.futures.Future``. Its ``result(timeout=...)`` waits for the answer and
            raises the error the command got.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> adapter.submit_prepared_command(ping).result(timeout=5)
            b'PONG'
            >>> adapter.close()
        """
        command = prepared.command
        _request_id, response_future = self._submit_request(
            command.opcode,
            command.lane_id,
            command.payload,
            command.flags,
            expected_collection_items=prepared.expected_collection_items,
            _expire_at_adapter_timeout=not prepared.blocks_forever,
        )
        return self._value_future(response_future)

    def submit_prepared_command_on_lane(
        self,
        prepared: PreparedCommand,
        lane_id: int,
    ) -> Future[Any]:
        """Send a command the SDK has already read on a lane you choose, without waiting.

        The SDK reads a command once and then uses it several times, for example to route it
        and to send it. In a program ``execute_command`` is enough.

        Args:
            prepared: The command as ``prepare_protocol_command`` returns it.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A ``concurrent.futures.Future``. Its ``result(timeout=...)`` waits for the answer and
            raises the error the command got.

        Example:
            >>> from ferricstore import ProtocolAdapter
            >>> adapter = ProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> adapter.submit_prepared_command_on_lane(ping, 1).result(timeout=5)
            b'PONG'
            >>> adapter.close()
        """
        command = prepared.command
        _request_id, response_future = self._submit_request_on_lane(
            command.opcode,
            lane_id,
            command.payload,
            command.flags,
            expected_collection_items=prepared.expected_collection_items,
            _expire_at_adapter_timeout=not prepared.blocks_forever,
        )
        return self._value_future(response_future)


__all__ = ["SyncPreparedCommandMixin"]
