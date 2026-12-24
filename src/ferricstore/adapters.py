"""What a client needs from the object that sends its commands."""

from __future__ import annotations

from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class CommandExecutor(Protocol):
    """What a client needs to send commands: one method.

    Write a class with it to log, count or fake commands, and give it to a client in place of
    an address. The adapters of this package have it too.

    Example:
        Count the commands a program sends:

        >>> from ferricstore import CommandExecutor, FlowClient, ProtocolAdapter
        >>> class Counting:
        ...     def __init__(self, inner):
        ...         self.inner, self.sent = inner, 0
        ...
        ...     def execute_command(self, *args):
        ...         self.sent += 1
        ...         return self.inner.execute_command(*args)
        >>> counting = Counting(ProtocolAdapter.from_url("ferric://127.0.0.1:6388"))
        >>> isinstance(counting, CommandExecutor)
        True
        >>> flows = FlowClient(counting)
        >>> flows.create("order-1", type="order")
        b'OK'
        >>> counting.sent
        1
        >>> counting.inner.close()
    """

    def execute_command(self, *args: Any) -> Any:
        """Send one command and return its answer.

        Args:
            *args: The command's name, then its arguments.

        Returns:
            The answer as the server sent it: texts and the keys of maps are ``bytes``.

        Raises:
            FerricStoreError: Raise this, or a class made from it, when the server refuses.

        Example:
            >>> from ferricstore import FlowClient
            >>> class Fake:
            ...     def execute_command(self, *args):
            ...         return b"PONG" if args == ("PING",) else b"OK"
            >>> FlowClient(Fake()).create("order-1", type="order")
            b'OK'
        """


@runtime_checkable
class AsyncCommandExecutor(Protocol):
    """What a client needs to send commands: one method.

    Write a class with it to log, count or fake commands, and give it to a client in place of
    an address. The adapters of this package have it too.

    Example:
        Count the commands a program sends:

        >>> from ferricstore import AsyncCommandExecutor, AsyncFlowClient, AsyncProtocolAdapter
        >>> class Counting:
        ...     def __init__(self, inner):
        ...         self.inner, self.sent = inner, 0
        ...
        ...     async def execute_command(self, *args):
        ...         self.sent += 1
        ...         return await self.inner.execute_command(*args)
        >>> counting = Counting(AsyncProtocolAdapter.from_url("ferric://127.0.0.1:6388"))
        >>> isinstance(counting, AsyncCommandExecutor)
        True
        >>> flows = AsyncFlowClient(counting)
        >>> await flows.create("order-1", type="order")
        b'OK'
        >>> counting.sent
        1
        >>> await counting.inner.close()
    """

    async def execute_command(self, *args: Any) -> Any:
        """Send one command and return its answer.

        Args:
            *args: The command's name, then its arguments.

        Returns:
            The answer as the server sent it: texts and the keys of maps are ``bytes``.

        Raises:
            FerricStoreError: Raise this, or a class made from it, when the server refuses.

        Example:
            >>> from ferricstore import AsyncFlowClient
            >>> class Fake:
            ...     async def execute_command(self, *args):
            ...         return b"PONG" if args == ("PING",) else b"OK"
            >>> await AsyncFlowClient(Fake()).create("order-1", type="order")
            b'OK'
        """


@runtime_checkable
class FlowQueryCommandExecutor(CommandExecutor, Protocol):
    """What a client needs for queries with a time limit: ``execute_command`` and one method more.

    Without it a query works too, but ``deadline_ms`` and the choice of the node cannot be
    passed on.

    Example:
        >>> from ferricstore import HttpAdapter
        >>> from ferricstore.adapters import FlowQueryCommandExecutor
        >>> adapter = HttpAdapter("https://flows.example.com")
        >>> isinstance(adapter, FlowQueryCommandExecutor)
        True
        >>> adapter.close()
    """

    def execute_flow_query_command(
        self,
        *args: Any,
        deadline_ms: int | None = None,
        routing_key: str | bytes | None = None,
    ) -> Any:
        """Send a query, with what the server should know beside it.

        Args:
            *args: ``"FLOW.QUERY"``, ``"FQL1"``, the query's text, then name and value of each
                parameter.
            deadline_ms: Give up at this time, in milliseconds since 1970.
            routing_key: The key that decides which node gets it.

        Returns:
            The answer as the server sent it.

        Example:
            >>> from ferricstore import FlowClient
            >>> class Fake:
            ...     def execute_command(self, *args):
            ...         return b"OK"
            ...
            ...     def execute_flow_query_command(self, *args, deadline_ms=None, routing_key=None):
            ...         return self.execute_command(*args)
        """


@runtime_checkable
class AsyncFlowQueryCommandExecutor(AsyncCommandExecutor, Protocol):
    """What a client needs for queries with a time limit: ``execute_command`` and one method more.

    Without it a query works too, but ``deadline_ms`` and the choice of the node cannot be
    passed on.

    Example:
        >>> from ferricstore import AsyncHttpAdapter
        >>> from ferricstore.adapters import AsyncFlowQueryCommandExecutor
        >>> adapter = AsyncHttpAdapter("https://flows.example.com")
        >>> isinstance(adapter, AsyncFlowQueryCommandExecutor)
        True
        >>> await adapter.close()
    """

    async def execute_flow_query_command(
        self,
        *args: Any,
        deadline_ms: int | None = None,
        routing_key: str | bytes | None = None,
    ) -> Any:
        """Send a query, with what the server should know beside it.

        Args:
            *args: ``"FLOW.QUERY"``, ``"FQL1"``, the query's text, then name and value of each
                parameter.
            deadline_ms: Give up at this time, in milliseconds since 1970.
            routing_key: The key that decides which node gets it.

        Returns:
            The answer as the server sent it.

        Example:
            >>> from ferricstore import AsyncFlowClient
            >>> class Fake:
            ...     async def execute_command(self, *args):
            ...         return b"OK"
            ...
            ...     async def execute_flow_query_command(
            ...         self, *args, deadline_ms=None, routing_key=None
            ...     ):
            ...         return await self.execute_command(*args)
        """
