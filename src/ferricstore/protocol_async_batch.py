"""Batches and pipelines on the ``async`` native connections."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ferricstore.batch_core import batch_results, require_batch_items, run_async_fanout
from ferricstore.errors import FerricStoreError, RequestOutcomeUnknownError
from ferricstore.protocol_commands import (
    _compact_pipeline_payload_from_raw,
)
from ferricstore.protocol_common import _compact_payload_budget
from ferricstore.protocol_constants import (
    _ASYNC_ADAPTER_FANOUT_LIMIT,
    _FLAG_CUSTOM_PAYLOAD,
    _OP_FLOW_COMPLETE_AND_CLAIM,
    _OP_PIPELINE,
    _USE_ADAPTER_TIMEOUT,
    ProtocolCommand,
    ProtocolResponse,
)
from ferricstore.protocol_lifecycle import (
    DEFAULT_MAX_BATCH_ITEMS,
    DEFAULT_MAX_PENDING_REQUEST_BYTES,
    PendingRequestCapacityError,
    check_batch_item_limit,
)
from ferricstore.protocol_pipeline_codec import _command_wait_s, _pipeline_frame_supported
from ferricstore.protocol_planning import PreparedCommand
from ferricstore.protocol_push import (
    _is_complete_and_claim_pair,
    _try_complete_and_claim_payload,
    _unpack_complete_and_claim_value,
)
from ferricstore.protocol_response_values import _batch_answers, _flow_many_group_answers
from ferricstore.protocol_responses import _pipeline_pair_list


class AsyncProtocolBatchMixin:
    """Batch execution policy for an async protocol transport host."""

    if TYPE_CHECKING:
        compression: str
        max_batch_items: int | None
        max_pending_request_bytes: int | None

        async def execute_command(self, *args: Any) -> Any:
            """Given by the adapter this is mixed into."""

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
        ) -> ProtocolResponse: ...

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
        ) -> ProtocolResponse: ...

        def _response_value(self, response: ProtocolResponse) -> Any: ...

        def _build_protocol_command(self, *args: Any) -> ProtocolCommand: ...

        def _batch_item_value(self, item: Any) -> Any: ...

        def _compact_flow_many_payloads(
            self,
            commands: list[tuple[Any, ...]],
            protocol_commands: list[ProtocolCommand] | None,
        ) -> list[tuple[int, bytes, int]] | None: ...

    def _check_batch_item_count(self, count: int) -> None:
        try:
            check_batch_item_limit(
                count,
                getattr(self, "max_batch_items", DEFAULT_MAX_BATCH_ITEMS),
            )
        except PendingRequestCapacityError as exc:
            raise FerricStoreError(str(exc)) from exc

    def _build_compact_raw_pipeline(
        self,
        commands: list[tuple[Any, ...]],
        *,
        values_only: bool,
        protocol_commands: list[ProtocolCommand] | None = None,
    ) -> bytes | None:
        pending_limit = getattr(
            self,
            "max_pending_request_bytes",
            DEFAULT_MAX_PENDING_REQUEST_BYTES,
        )
        enabled, max_payload_bytes = _compact_payload_budget(
            pending_limit,
            getattr(self, "compression", "none"),
        )
        if not enabled or not getattr(self, "_compact_pipeline", True):
            return None
        try:
            return _compact_pipeline_payload_from_raw(
                commands,
                values_only=values_only,
                protocol_commands=protocol_commands,
                max_payload_bytes=max_payload_bytes,
                pending_limit=pending_limit,
                allow_stream_xadd=getattr(self, "_compact_stream_xadd", False),
                allow_pubsub_publish=getattr(self, "_compact_pubsub_publish", False),
            )
        except PendingRequestCapacityError as exc:
            raise FerricStoreError(str(exc)) from exc

    async def execute_batch(self, commands: list[tuple[Any, ...]]) -> list[Any]:
        """Send many commands in one go and wait for all the answers.

        It saves a round trip for each command. The commands are not one transaction: when one
        fails, the others are carried out all the same. ``pipeline`` does the same step by step.

        Args:
            commands: The commands, each a tuple of its name and arguments.

        Returns:
            The answers, in the same order. ``[]`` when there are no commands.

        Raises:
            FerricStoreError: The first command that failed, after all were carried out, or the
                list is longer than ``max_batch_items``, and then nothing was sent.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> await adapter.execute_batch(
            ...     [
            ...         ("FLOW.CREATE", "mail-1", "TYPE", "mail", "STATE", "queued"),
            ...         ("FLOW.CREATE", "mail-2", "TYPE", "mail", "STATE", "queued"),
            ...     ]
            ... )
            [b'OK', b'OK']
            >>> await adapter.close()
        """
        return await self._execute_batch(
            commands,
            routed_lane=None,
            concurrent_flow_many=True,
        )

    async def execute_batch_ordered(self, commands: list[tuple[Any, ...]]) -> list[Any]:
        """Send many commands in one go, to be carried out one after the other.

        Use it when a later command needs what an earlier one wrote. ``execute_batch`` may put
        commands of one kind together. The commands are still not one transaction.

        Args:
            commands: The commands, each a tuple of its name and arguments.

        Returns:
            The answers, in the same order. ``[]`` when there are no commands.

        Raises:
            FerricStoreError: The first command that failed, or the list is longer than
                ``max_batch_items``, and then nothing was sent.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> answers = await adapter.execute_batch_ordered(
            ...     [
            ...         ("FLOW.CREATE", "mail-1", "TYPE", "mail", "STATE", "queued"),
            ...         ("FLOW.CANCEL", "mail-1", "FENCING", 0),
            ...     ]
            ... )
            >>> answers
            [b'OK', b'OK']
            >>> await adapter.close()
        """
        return await self._execute_batch(
            commands,
            routed_lane=None,
            concurrent_flow_many=False,
        )

    async def execute_batch_on_lane(
        self,
        commands: list[tuple[Any, ...]],
        lane_id: int,
    ) -> list[Any]:
        """Send many commands on a lane you choose and wait for all the answers.

        A lane is one of the queues that share a connection: the server works through one lane
        in order, and through different lanes at the same time.
        The SDK uses this to route commands itself. In a program ``execute_command`` is enough.

        Args:
            commands: The commands, each a tuple of its name and arguments.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            The answers, in the same order.

        Raises:
            FerricStoreError: The first command that failed, or the list is longer than
                ``max_batch_items``.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> await adapter.execute_batch_on_lane([("PING",), ("PING",)], 1)
            [b'PONG', b'PONG']
            >>> await adapter.close()
        """
        return await self._execute_batch(
            commands,
            routed_lane=lane_id,
            concurrent_flow_many=True,
        )

    async def execute_batch_ordered_on_lane(
        self,
        commands: list[tuple[Any, ...]],
        lane_id: int,
    ) -> list[Any]:
        """Send many commands on a lane you choose, to be carried out one after the other.

        A lane is one of the queues that share a connection: the server works through one lane
        in order, and through different lanes at the same time.
        The SDK uses this to route commands itself. In a program ``execute_command`` is enough.

        Args:
            commands: The commands, each a tuple of its name and arguments.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            The answers, in the same order.

        Raises:
            FerricStoreError: The first command that failed, or the list is longer than
                ``max_batch_items``.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> await adapter.execute_batch_ordered_on_lane([("PING",), ("PING",)], 1)
            [b'PONG', b'PONG']
            >>> await adapter.close()
        """
        return await self._execute_batch(
            commands,
            routed_lane=lane_id,
            concurrent_flow_many=False,
        )

    async def execute_prepared_batch_on_lane(
        self,
        prepared_commands: list[PreparedCommand],
        lane_id: int,
        *,
        ordered: bool = False,
    ) -> list[Any]:
        """Send commands the SDK has already read on a lane you choose, and wait for the answers.

        The SDK reads a command once and then uses it several times, for example to route it
        and to send it. In a program ``execute_command`` is enough.

        Args:
            prepared_commands: The commands as ``prepare_protocol_command`` returns them.
            lane_id: The lane, from ``route`` of a topology pool.
            ordered: ``True`` has them carried out one after the other.

        Returns:
            The answers, in the same order.

        Raises:
            FerricStoreError: The first command that failed, or the list is longer than
                ``max_batch_items``.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import AsyncProtocolAdapter
            >>> adapter = AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388")
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> await adapter.execute_prepared_batch_on_lane([ping, ping], 1)
            [b'PONG', b'PONG']
            >>> await adapter.close()
        """
        self._check_batch_item_count(len(prepared_commands))
        return await self._execute_batch(
            [prepared.args for prepared in prepared_commands],
            routed_lane=lane_id,
            concurrent_flow_many=not ordered,
            prepared_commands=prepared_commands,
        )

    async def _execute_batch(
        self,
        commands: list[tuple[Any, ...]],
        *,
        routed_lane: int | None,
        concurrent_flow_many: bool,
        prepared_commands: list[PreparedCommand] | None = None,
    ) -> list[Any]:
        if not commands:
            return []
        self._check_batch_item_count(len(commands))
        ensure_connected = getattr(self, "_ensure_connected", None)
        if callable(ensure_connected) and (
            hasattr(self, "_connect_lock") or "_ensure_connected" in getattr(self, "__dict__", {})
        ):
            await ensure_connected()

        lane_id = 1 if routed_lane is None else routed_lane
        request = self._request if routed_lane is None else self._request_on_lane

        protocol_commands = (
            [prepared.command for prepared in prepared_commands]
            if prepared_commands is not None
            else None
        )
        if _is_complete_and_claim_pair(commands):
            fused_payload = _try_complete_and_claim_payload(self, commands, protocol_commands)
            if fused_payload is not None:
                wait_s = (
                    prepared_commands[1].wait_s
                    if prepared_commands is not None and len(prepared_commands) == 2
                    else _command_wait_s(commands[1])
                )
                if wait_s:
                    response = await request(
                        _OP_FLOW_COMPLETE_AND_CLAIM,
                        lane_id,
                        fused_payload,
                        _FLAG_CUSTOM_PAYLOAD,
                        wait_s=wait_s,
                    )
                else:
                    response = await request(
                        _OP_FLOW_COMPLETE_AND_CLAIM,
                        lane_id,
                        fused_payload,
                        _FLAG_CUSTOM_PAYLOAD,
                    )
                complete_value, claim_value = _unpack_complete_and_claim_value(
                    self._response_value(response)
                )
                return batch_results([complete_value, claim_value])

        flow_many_payloads = self._compact_flow_many_payloads(commands, protocol_commands)
        if flow_many_payloads is not None:

            async def request_group(group: tuple[int, bytes, int]) -> list[Any]:
                opcode, payload, count = group
                response = await request(
                    opcode,
                    lane_id,
                    payload,
                    _FLAG_CUSTOM_PAYLOAD,
                )
                return _flow_many_group_answers(response, self._response_value, count)

            groups = await run_async_fanout(
                flow_many_payloads,
                request_group,
                concurrent=concurrent_flow_many,
                max_concurrency=_ASYNC_ADAPTER_FANOUT_LIMIT,
            )
            return batch_results([answer for group in groups for answer in group])

        batch_wait_s = _batch_wait_s(commands, prepared_commands)
        compact_payload = self._build_compact_raw_pipeline(
            commands,
            values_only=True,
            protocol_commands=protocol_commands,
        )
        if compact_payload is not None:
            if batch_wait_s:
                response = await request(
                    _OP_PIPELINE,
                    lane_id,
                    compact_payload,
                    _FLAG_CUSTOM_PAYLOAD,
                    wait_s=batch_wait_s,
                )
            else:
                response = await request(
                    _OP_PIPELINE,
                    lane_id,
                    compact_payload,
                    _FLAG_CUSTOM_PAYLOAD,
                )
            values = require_batch_items(
                self._response_value(response),
                len(commands),
                operation="protocol PIPELINE",
            )
            if _pipeline_pair_list(values):
                return batch_results(_batch_answers(values, self._batch_item_value))
            return values

        if protocol_commands is None:
            protocol_commands = [self._build_protocol_command(*command) for command in commands]
        if not _pipeline_frame_supported(protocol_commands):
            return await _execute_async_batch_sequential(
                self,
                request,
                commands,
                protocol_commands,
                routed_lane=routed_lane,
                prepared_commands=prepared_commands,
            )

        batch_commands = [
            {
                "opcode": command.opcode,
                "lane_id": command.lane_id if routed_lane is None else routed_lane,
                "request_id": idx + 1,
                "body": command.payload,
            }
            for idx, command in enumerate(protocol_commands)
        ]
        pipeline_body = {"atomicity": "none", "commands": batch_commands, "return": "compact"}
        if batch_wait_s:
            response = await request(_OP_PIPELINE, lane_id, pipeline_body, wait_s=batch_wait_s)
        else:
            response = await request(_OP_PIPELINE, lane_id, pipeline_body)

        values = require_batch_items(
            self._response_value(response),
            len(commands),
            operation="protocol PIPELINE",
        )

        return batch_results(_batch_answers(values, self._batch_item_value))


def _batch_wait_s(
    commands: list[tuple[Any, ...]],
    prepared_commands: list[PreparedCommand] | None = None,
) -> float:
    if prepared_commands is not None and len(prepared_commands) == len(commands):
        return sum(prepared.wait_s for prepared in prepared_commands)
    return sum(_command_wait_s(command) for command in commands)


async def _execute_async_batch_sequential(
    host: Any,
    request: Any,
    commands: list[tuple[Any, ...]],
    protocol_commands: list[ProtocolCommand],
    *,
    routed_lane: int | None,
    prepared_commands: list[PreparedCommand] | None,
) -> list[Any]:
    values: list[Any] = []
    if routed_lane is None:
        for command in commands:
            try:
                values.append(await host.execute_command(*command))
            except RequestOutcomeUnknownError:
                raise
            except FerricStoreError as error:
                values.append(error)
        return batch_results(values)
    for index, (raw_command, proto_command) in enumerate(
        zip(commands, protocol_commands, strict=True)
    ):
        wait_s = (
            prepared_commands[index].wait_s
            if prepared_commands is not None
            else _command_wait_s(raw_command)
        )
        try:
            if wait_s:
                response = await request(
                    proto_command.opcode,
                    routed_lane,
                    proto_command.payload,
                    proto_command.flags,
                    wait_s=wait_s,
                )
            else:
                response = await request(
                    proto_command.opcode,
                    routed_lane,
                    proto_command.payload,
                    proto_command.flags,
                )
            values.append(host._response_value(response))
        except RequestOutcomeUnknownError:
            raise
        except FerricStoreError as error:
            values.append(error)
    return batch_results(values)


__all__ = ["AsyncProtocolBatchMixin"]
