"""What a client does inside a transaction, where the server only says ``QUEUED``."""

from __future__ import annotations

import copy
import functools
import inspect
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from ferricstore.async_client_core import AsyncFlowClient
    from ferricstore.client_core import FlowClient


class CommandQueued(Exception):
    """The server queued the command. Ends the method that waits for a real answer."""

    def __init__(self, answer: str | bytes) -> None:
        """Keep the answer, which is what the method then returns."""
        super().__init__(answer)
        self.answer = answer


class _TransactionExecutor:
    def __init__(self, client: Any) -> None:
        self._client = client
        self._mapped = client.executor
        self._executor = getattr(client.executor, "_executor", client.executor)

    def _check(self, answer: Any) -> Any:
        if self._client._transaction_mode and answer in (b"QUEUED", "QUEUED"):
            raise CommandQueued(answer)
        return answer

    def execute_command(self, *args: Any) -> Any:
        return self._check(self._mapped.execute_command(*args))

    def __getattr__(self, name: str) -> Any:
        return getattr(self._mapped, name)


class _AsyncTransactionExecutor(_TransactionExecutor):
    async def execute_command(self, *args: Any) -> Any:
        return self._check(await self._mapped.execute_command(*args))


class _TransactionCalls:
    """A client whose methods return ``QUEUED`` as it is, and do not try to read it."""

    def __init__(self, client: Any) -> None:
        self._client = client

    def __getattr__(self, name: str) -> Any:
        found = getattr(self._client, name)
        if not inspect.ismethod(found):
            return found
        if inspect.iscoroutinefunction(found):
            return _async_until_queued(found)
        return _until_queued(found)


def _until_queued(method: Callable[..., Any]) -> Callable[..., Any]:
    @functools.wraps(method)
    def call(*args: Any, **kwargs: Any) -> Any:
        try:
            return method(*args, **kwargs)
        except CommandQueued as queued:
            return queued.answer

    return call


def _async_until_queued(method: Callable[..., Any]) -> Callable[..., Any]:
    @functools.wraps(method)
    async def call(*args: Any, **kwargs: Any) -> Any:
        try:
            return await method(*args, **kwargs)
        except CommandQueued as queued:
            return queued.answer

    return call


def transaction_client(client: FlowClient) -> tuple[FlowClient, FlowClient]:
    """Return the client that runs the transaction, and the one to give to the caller."""
    own = copy.copy(client)
    own.executor = cast(Any, _TransactionExecutor(own))
    return own, cast("FlowClient", _TransactionCalls(own))


def async_transaction_client(client: AsyncFlowClient) -> tuple[AsyncFlowClient, AsyncFlowClient]:
    """Return the client that runs the transaction, and the one to give to the caller."""
    own = copy.copy(client)
    own.executor = cast(Any, _AsyncTransactionExecutor(own))
    return own, cast("AsyncFlowClient", _TransactionCalls(own))


__all__ = ["async_transaction_client", "transaction_client"]
