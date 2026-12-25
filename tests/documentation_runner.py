"""Run the examples of the comments and the guides against a real server.

A session is run as doctest would, with two differences: its lines may ``await``, and it gets a
``client``, and a ``ctx`` where the comment is about a handler's context. A guide's blocks are run
one after the other, like the cells of a notebook.
"""

from __future__ import annotations

import ast
import asyncio
import contextlib
import doctest
import gc
import inspect
import io
import re
import signal
import time
import traceback
from collections.abc import Awaitable, Iterator
from typing import Any
from urllib.parse import urlsplit

import ferricstore
from ferricstore import AsyncFlowClient, AsyncWorkflowClient, FlowClient, WorkflowClient
from ferricstore.async_workflow_context import AsyncWorkflowContext
from tests.documentation_examples import CONTEXT_MODULES, Example

DOCUMENTED_URL = "ferric://127.0.0.1:6388"
DOCUMENTED_HTTP_URL = "https://flows.example.com"
_DOCUMENTED_HOST = "127.0.0.1"

# How a server says that it does not have what an example shows.
_NOT_ON_THIS_SERVER = re.compile(
    r"unsupported opcode|unknown flow option|trace flag is disabled"
    r"|does not support flow_push_batch_v1|(?:is|are) not supported by this server"
)
# What a FerricStore server may answer a moment behind the writes.
_MAY_LAG = re.compile(
    r"\.(?:query|explain_analyze|list|search|terminals|failures|stuck|by_\w+|attributes"
    r"|attribute_values|stats|info|claim_\w+|run_once)\("
)
_CHANGES = re.compile(r"\.(?:claim_\w+|run_once)\(")
_WRITES = re.compile(
    r"\.(?:create|enqueue|start|signal|transition|complete|cancel|rewind|fork|install|value_put"
    r"|schedule_|command|kv_|h?set|flushdb)\w*\("
)
_LAG_SECONDS = 5
_FLAGS = doctest.ELLIPSIS | doctest.NORMALIZE_WHITESPACE
_SECONDS = 40


class NotOnThisServerError(Exception):
    """The server refused an example because it is made for the other one, or for a newer one."""


def run_session(example: Example, url: str, *, http_url: str = "", pause: float = 0) -> str | None:
    """Run the ``>>>`` lines of a comment, and say what went wrong.

    ``pause`` is how long to wait before each line whose answer may lag behind the writes.
    """
    addresses = {DOCUMENTED_URL: url, DOCUMENTED_HTTP_URL: http_url}
    with _time_limit(), _event_loop() as loop:
        return loop.run_until_complete(_run_session(example, addresses, pause))


async def _run_session(example: Example, addresses: dict[str, str], pause: float) -> str | None:
    url = addresses[DOCUMENTED_URL]
    client: Any = (AsyncFlowClient if example.is_async else FlowClient).from_url(url, timeout=30)
    names: dict[str, Any] = {"client": client, "ferricstore": ferricstore}
    try:
        if example.module in CONTEXT_MODULES and re.search(r"\bctx\b", example.code):
            names["ctx"] = await _context(client)
        for line in example.results:
            source = _with_addresses(line.source, addresses)
            want = line.want.replace(_DOCUMENTED_HOST, urlsplit(url).hostname or "")
            may_lag = _MAY_LAG.search(source) is not None
            if may_lag:
                await asyncio.sleep(pause)
            problem = await _run_line(line, source, want, names)
            deadline = time.monotonic() + _LAG_SECONDS
            while problem and may_lag and not _CHANGES.search(source):
                if time.monotonic() > deadline:
                    break
                await asyncio.sleep(0.05)
                problem = await _run_line(line, source, want, names)
            if problem:
                return f"{example.where}\n    >>> {line.source.strip()}\n{problem}"
        return None
    finally:
        await _settled(client.close())


async def _run_line(
    line: doctest.Example, source: str, want: str, names: dict[str, Any]
) -> str | None:
    flags = ast.PyCF_ALLOW_TOP_LEVEL_AWAIT
    code = compile(source, "<example>", "single", flags=flags, dont_inherit=True)
    error = None
    with contextlib.redirect_stdout(io.StringIO()) as output:
        try:
            await _settled(eval(code, names))
        except Exception as raised:
            error = raised
    return _compare(line, want, output.getvalue(), error)


def _compare(line: doctest.Example, want: str, output: str, error: Exception | None) -> str | None:
    if error is None:
        if doctest.OutputChecker().check_output(want, output, _FLAGS):
            return None
        return f"  shown:\n    {want.strip()}\n  got:\n    {output.strip()}"
    if line.exc_msg and line.exc_msg.split(":")[0].split(".")[-1] == type(error).__name__:
        return None
    if _NOT_ON_THIS_SERVER.search(str(error)):
        raise NotOnThisServerError(str(error))
    return f"  raised {type(error).__name__}: {error}"


async def _context(client: Any) -> Any:
    """The context of a handler that works on a paid order, as the comments describe it."""
    order: dict[str, Any] = {
        "type": "order",
        "state": "charge",
        "partition_key": "shop",
        "payload": "3 books",
        "values": {"address": "1 Main St"},
        "correlation_id": "basket-7",
    }
    claim: dict[str, Any] = {
        "state": "charge",
        "worker": "w1",
        "partition_key": "shop",
        "include_state": True,
    }
    if isinstance(client, AsyncFlowClient):
        orders = AsyncWorkflowClient(client).workflow(
            type="order", initial_state="charge", states=["charge", "ship"]
        )
        await client.create("order-1", **order)
        [job] = await client.claim_due("order", **claim)
        return AsyncWorkflowContext(orders, job, "charge")
    client.create("order-1", **order)
    [job] = client.claim_due("order", **claim)
    return WorkflowClient(client).workflow(type="order", initial_state="charge").context(job)


def run_guide(
    examples: list[Example], url: str, *, http_url: str = "", pause: float = 0
) -> str | None:
    """Run the blocks of a guide from top to bottom, and say what went wrong first.

    ``pause`` is the time between two blocks. A reader takes longer to copy the next one. The
    guide ends at a block that says it needs a newer server, when the server does not know it.
    """
    addresses = {DOCUMENTED_URL: url, DOCUMENTED_HTTP_URL: http_url}
    with _time_limit(), _event_loop() as loop:
        try:
            return _run_blocks(examples, addresses, pause, loop)
        finally:
            _close_clients(loop)


def _run_blocks(
    examples: list[Example],
    addresses: dict[str, str],
    pause: float,
    loop: asyncio.AbstractEventLoop,
) -> str | None:
    names: dict[str, Any] = {"__name__": "__main__"}
    for example in examples:
        if not example.runs:
            continue
        time.sleep(pause)
        source = "\n" * (example.line - 1) + _with_addresses(example.code, addresses)
        only_reads = _MAY_LAG.search(source) and not re.search(
            f"{_CHANGES.pattern}|{_WRITES.pattern}", source
        )
        deadline = time.monotonic() + (_LAG_SECONDS if only_reads else 0)
        while problem := _run_block(example, source, names, loop):
            if example.may_be_refused and _NOT_ON_THIS_SERVER.search(problem):
                return None
            if time.monotonic() > deadline:
                return f"{example.where}\n{problem}"
            time.sleep(0.1)
    return None


def _close_clients(loop: asyncio.AbstractEventLoop) -> None:
    """Close what a guide left open. A server allows a limited number of connections."""
    for client in gc.get_objects():
        if issubclass(type(client), (FlowClient, AsyncFlowClient)):
            loop.run_until_complete(_settled(client.close()))


def _run_block(
    example: Example, source: str, names: dict[str, Any], loop: asyncio.AbstractEventLoop
) -> str | None:
    flags = ast.PyCF_ALLOW_TOP_LEVEL_AWAIT
    code = compile(source, example.path.name, "exec", flags=flags, dont_inherit=True)
    with contextlib.redirect_stdout(io.StringIO()) as output:
        try:
            if code.co_flags & inspect.CO_COROUTINE:
                loop.run_until_complete(_settled(eval(code, names)))
            else:
                exec(code, names)
        except Exception:
            return traceback.format_exc()
    if example.output is None or doctest.OutputChecker().check_output(
        example.output, output.getvalue(), _FLAGS
    ):
        return None
    return f"  shown:\n{example.output}\n  got:\n{output.getvalue()}"


def _with_addresses(source: str, addresses: dict[str, str]) -> str:
    for documented, real in addresses.items():
        if real:
            source = source.replace(documented, real)
    return source


async def _settled(value: Any) -> Any:
    return await value if isinstance(value, Awaitable) else value


@contextlib.contextmanager
def _event_loop() -> Iterator[asyncio.AbstractEventLoop]:
    loop = asyncio.new_event_loop()
    try:
        yield loop
        loop.run_until_complete(loop.shutdown_asyncgens())
    finally:
        loop.close()


@contextlib.contextmanager
def _time_limit() -> Iterator[None]:
    def stop(*_: object) -> None:
        raise TimeoutError(f"an example took more than {_SECONDS} seconds")

    before = signal.signal(signal.SIGALRM, stop)
    signal.alarm(_SECONDS)
    try:
        yield
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, before)


def empty(url: str) -> None:
    """Remove everything a FerricStore server holds."""
    client = FlowClient.from_url(url, timeout=60)
    try:
        client.flushdb()
    finally:
        client.close()
