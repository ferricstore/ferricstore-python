"""Which commands HTTP can carry, and how long a waiting one may take."""

from __future__ import annotations

import math
import threading
from collections.abc import Sequence
from typing import Any, cast

from ferricstore.command_grammar import command_token
from ferricstore.command_waits import (
    WAITING_COMMANDS,
    current_command_timeout_override,
    server_wait_s,
    timeout_with_wait,
)
from ferricstore.errors import InvalidCommandError
from ferricstore.protocol_constants import _USE_ADAPTER_TIMEOUT

HTTP_UNSUPPORTED_COMMANDS = frozenset(
    {
        "ASKING",
        "AUTH",
        "BACKPRESSURE",
        "CLIENT",
        "CLIENT.INFO",
        "CLIENT.SETNAME",
        "DISCARD",
        "EVENT",
        "EXEC",
        "FETCH_OR_COMPUTE",
        "FETCH_OR_COMPUTE_ERROR",
        "FETCH_OR_COMPUTE_RESULT",
        "GOAWAY",
        "HELLO",
        "MONITOR",
        "MULTI",
        "OPTIONS",
        "PIPELINE",
        "PSUBSCRIBE",
        "PSYNC",
        "PUNSUBSCRIBE",
        "QUIT",
        "READONLY",
        "READWRITE",
        "REPLCONF",
        "RESET",
        "ROUTE",
        "ROUTE_BATCH",
        "SANDBOX",
        "SELECT",
        "SHARDS",
        "SSUBSCRIBE",
        "STARTUP",
        "SUBSCRIBE",
        "SUBSCRIBE_EVENTS",
        "SUNSUBSCRIBE",
        "SYNC",
        "UNSUBSCRIBE",
        "UNSUBSCRIBE_EVENTS",
        "UNWATCH",
        "WATCH",
        "WINDOW_UPDATE",
    }
)

_MAX_COMMAND_EXEC_DEPTH = 8


def command_values(command: Sequence[Any], index: int) -> list[Any]:
    if isinstance(command, (str, bytes, bytearray)):
        raise TypeError(f"HTTP command {index} must be a sequence of command arguments")
    values = list(command)
    if not values:
        raise ValueError(f"HTTP command {index} cannot be empty")
    return values


def command_name(value: Any, index: int) -> str:
    if isinstance(value, str) and value:
        return value
    if isinstance(value, (bytes, bytearray)):
        try:
            decoded = bytes(value).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise TypeError(f"HTTP command {index} name must be UTF-8 text") from exc
        if decoded:
            return decoded
    raise TypeError(f"HTTP command {index} name must be text")


def require_http_command(command_name: str) -> None:
    if command_name in HTTP_UNSUPPORTED_COMMANDS:
        raise InvalidCommandError(
            f"{command_name} requires a connection-affine native transport and "
            "is not supported through the HTTP transport"
        )


def unwrapped_command_values(values: Sequence[Any], index: int) -> list[Any]:
    unwrapped = list(values)
    offset = 0
    while command_name(unwrapped[offset], index).upper() == "COMMAND_EXEC":
        offset += 1
        if offset > _MAX_COMMAND_EXEC_DEPTH:
            raise InvalidCommandError("COMMAND_EXEC nesting exceeds the HTTP transport limit")
        if offset >= len(unwrapped):
            raise InvalidCommandError("COMMAND_EXEC requires a command name")
    return unwrapped[offset:]


def effective_command_values(values: Sequence[Any], index: int) -> list[Any]:
    effective = unwrapped_command_values(values, index)
    if len(effective) >= 3 and command_token(effective[-2]) == "REQUEST_CONTEXT":
        return effective[:-2]
    return effective


def is_blocking_command(command: Sequence[Any]) -> bool:
    values = effective_command_values(command_values(command, 0), 0)
    return command_name(values[0], 0).upper() in WAITING_COMMANDS


def effective_timeout(
    commands: Sequence[Sequence[Any]],
    base_timeout: float | None,
) -> float | None:
    override = current_command_timeout_override()
    if override is not _USE_ADAPTER_TIMEOUT:
        base_timeout = cast(float | None, override)
    wait_s = 0.0
    for command in commands:
        values = effective_command_values(command_values(command, 0), 0)
        command_wait_s = server_wait_s(command_name(values[0], 0).upper(), values[1:])
        if math.isinf(command_wait_s):
            return None
        wait_s = min(wait_s + command_wait_s, threading.TIMEOUT_MAX)
    return timeout_with_wait(base_timeout, wait_s)


__all__ = [
    "HTTP_UNSUPPORTED_COMMANDS",
    "command_name",
    "command_values",
    "effective_command_values",
    "effective_timeout",
    "is_blocking_command",
    "require_http_command",
    "unwrapped_command_values",
]
