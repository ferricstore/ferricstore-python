"""How long the server may hold the answer of a command that waits for something."""

from __future__ import annotations

import contextlib
import math
import threading
from collections.abc import Iterator, Sequence
from contextvars import ContextVar
from typing import Any, cast

from ferricstore.command_grammar import command_token, parse_stream_read
from ferricstore.flow_options import FlowOptionPlan
from ferricstore.protocol_constants import _USE_ADAPTER_TIMEOUT

_REQUEST_TIMEOUT_OVERRIDE: ContextVar[float | object | None] = ContextVar(
    "ferricstore_request_timeout_override",
    default=_USE_ADAPTER_TIMEOUT,
)

WAITING_COMMANDS = frozenset(
    {
        "BLPOP",
        "BRPOP",
        "BLMOVE",
        "BRPOPLPUSH",
        "BZPOPMIN",
        "BZPOPMAX",
        "BLMPOP",
        "BZMPOP",
        "XREAD",
        "XREADGROUP",
        "WAIT",
        "WAITAOF",
        "FLOW.CLAIM_DUE",
        "FLOW.SCHEDULE.FIRE_DUE",
    }
)


def server_wait_s(name: str, args: Sequence[Any]) -> float:
    """Return how many seconds the server may wait before it answers.

    ``0.0`` means that it answers at once, ``math.inf`` that it waits as long as it takes.

    Args:
        name: The name of the command, in capitals.
        args: What follows the name.
    """
    if name not in WAITING_COMMANDS:
        return 0.0
    if len(args) >= 2 and command_token(args[-2]) == "REQUEST_CONTEXT":
        args = args[:-2]
    candidate: Any = None
    unit = 0.001
    if name in {"BLMPOP", "BZMPOP"}:
        candidate, unit = args[0] if args else None, 1.0
    elif name in {"XREAD", "XREADGROUP"}:
        parsed = parse_stream_read(args, read_group=name == "XREADGROUP")
        candidate = parsed.block if parsed.valid else None
    elif name in {"WAIT", "WAITAOF"}:
        candidate = args[-1] if args else None
    elif name in {"FLOW.CLAIM_DUE", "FLOW.SCHEDULE.FIRE_DUE"}:
        candidate = _block_option(args, 1 if name == "FLOW.CLAIM_DUE" else 0)
    else:
        candidate, unit = args[-1] if args else None, 1.0

    duration = _duration(candidate, unit)
    if duration == 0:
        return math.inf
    return duration or 0.0


def timeout_with_wait(timeout: float | None, wait_s: float) -> float | None:
    """Return how long the client waits for the answer: ``None`` for as long as it takes.

    ``timeout`` counts from the moment at which the server must have answered.
    """
    if timeout is None or math.isinf(wait_s):
        return None
    return min(timeout + wait_s, threading.TIMEOUT_MAX)


@contextlib.contextmanager
def command_timeout_override(timeout: float | None) -> Iterator[None]:
    """Override the per-request wait timeout for commands executed inside this block."""
    token = _REQUEST_TIMEOUT_OVERRIDE.set(timeout)
    try:
        yield
    finally:
        _REQUEST_TIMEOUT_OVERRIDE.reset(token)


@contextlib.contextmanager
def _clear_command_timeout_override() -> Iterator[None]:
    """Temporarily clear any per-request timeout override so adapter defaults apply."""
    token = _REQUEST_TIMEOUT_OVERRIDE.set(_USE_ADAPTER_TIMEOUT)
    try:
        yield
    finally:
        _REQUEST_TIMEOUT_OVERRIDE.reset(token)


def current_command_timeout_override() -> float | object | None:
    """Return the active per-request timeout override, or ``_USE_ADAPTER_TIMEOUT``."""
    return _REQUEST_TIMEOUT_OVERRIDE.get()


def request_timeout(adapter: Any, timeout: float | object | None, wait_s: float) -> float | None:
    """Return how long to wait for one request: ``timeout``, or the adapter's with ``wait_s``."""
    if timeout is not _USE_ADAPTER_TIMEOUT:
        return cast(float | None, timeout)
    override = _REQUEST_TIMEOUT_OVERRIDE.get()
    if override is not _USE_ADAPTER_TIMEOUT:
        return timeout_with_wait(cast(float | None, override), wait_s)
    return timeout_with_wait(getattr(adapter, "timeout", None), wait_s)


def _block_option(args: Sequence[Any], start: int) -> Any:
    plan = FlowOptionPlan(args)
    index = start
    while index < len(args):
        width = plan.option_width(index)
        if width is None:
            return None
        if width == 2 and command_token(args[index]) == "BLOCK":
            return args[index + 1]
        index += width
    return None


def _duration(value: Any, unit: float) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (bytes, bytearray)):
        try:
            value = bytes(value).decode("ascii")
        except UnicodeDecodeError:
            return None
    try:
        number = float(value)
    except (OverflowError, TypeError, ValueError):
        return None
    if not math.isfinite(number) or number < 0:
        return None
    return number * unit


__all__ = [
    "WAITING_COMMANDS",
    "command_timeout_override",
    "current_command_timeout_override",
    "request_timeout",
    "server_wait_s",
    "timeout_with_wait",
]
