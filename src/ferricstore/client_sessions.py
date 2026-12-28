"""Pipelines, transactions and pub/sub sessions."""

from __future__ import annotations

import builtins
import contextlib
from collections.abc import Iterator, Sequence
from typing import TYPE_CHECKING, Any

from ferricstore.adapters import CommandExecutor
from ferricstore.batch_core import (
    require_batch_items,
)
from ferricstore.config_validation import validate_string_sequence
from ferricstore.errors import TransactionAbortedError, map_exception
from ferricstore.flow_query_request import _with_flow_query_command_options
from ferricstore.lifecycle_core import (
    raise_primary_with_cleanup,
)
from ferricstore.transaction_core import transaction_client
from ferricstore.types import (
    PubSubMessage,
)

if TYPE_CHECKING:
    from ferricstore.client_core import FlowClient


class _ErrorMappingExecutor:
    def __init__(self, executor: CommandExecutor) -> None:
        self._executor = executor

    def execute_command(self, *args: Any) -> Any:
        try:
            return self._executor.execute_command(*args)
        except Exception as exc:
            mapped = map_exception(exc)
            if mapped is exc:
                raise
            raise mapped from exc

    def execute_flow_query_command(
        self,
        *args: Any,
        deadline_ms: int | None = None,
        routing_key: str | bytes | None = None,
    ) -> Any:
        execute = getattr(self._executor, "execute_flow_query_command", None)
        if not callable(execute):
            if getattr(self._executor, "_supports_native_flow_query_options", False):
                command = _with_flow_query_command_options(
                    args,
                    deadline_ms=deadline_ms,
                    routing_key=routing_key,
                )
                return self.execute_command(*command)
            if deadline_ms is not None:
                raise TypeError(
                    "custom executors must implement execute_flow_query_command() "
                    "to support FLOW.QUERY deadline_ms"
                )
            return self.execute_command(*args)
        try:
            return execute(
                *args,
                deadline_ms=deadline_ms,
                routing_key=routing_key,
            )
        except Exception as exc:
            mapped = map_exception(exc)
            if mapped is exc:
                raise
            raise mapped from exc

    def __getattr__(self, name: str) -> Any:
        return getattr(self._executor, name)


class CommandPipeline:
    """Collects commands and sends them together. Made by ``client.pipeline()``.

    Nothing is sent until ``execute``, or the end of a ``with`` block. If the block
    raises, nothing is sent at all.

    ferricstore2 0.2.11 refuses a pipeline that holds nothing but ``FLOW.GET`` commands. Read
    several Flows there with ``query``, or one by one.

    Example:
        Queue two e-mails with one round trip:

        >>> pipe = client.pipeline()
        >>> pipe.command("FLOW.CREATE", "mail-1", "TYPE", "email")
        <...>
        >>> pipe.command("FLOW.CREATE", "mail-2", "TYPE", "email")
        <...>
        >>> pipe.execute()
        [b'OK', b'OK']
    """

    def __init__(self, client: FlowClient) -> None:
        """Start an empty pipeline. Use ``client.pipeline()`` instead.

        Args:
            client: The client to send with.
        """
        self.client = client
        self.commands: builtins.list[tuple[Any, ...]] = []
        self.results: builtins.list[Any] | None = None

    def __enter__(self) -> CommandPipeline:
        """Start a block that sends the commands when it ends."""
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Send what was collected, unless the block raised or ``execute`` was called already."""
        if exc_type is None and self.results is None:
            self.execute()

    def command(self, *args: Any) -> CommandPipeline:
        """Add a command. It is not sent yet.

        Args:
            *args: The command's name and its arguments, sent as they are.

        Returns:
            The pipeline, so that calls can be chained.

        Example:
            >>> pipe = client.pipeline().command("PING").command("CLUSTER.ROLE")
            >>> len(pipe.commands)
            2
        """
        self.commands.append(args)
        return self

    def execute(self) -> builtins.list[Any]:
        """Send the collected commands and wait for all the answers.

        Returns:
            The answers, in the order of the commands. They are also kept in ``results``.

        Raises:
            FerricStoreError: One of the commands was refused. The others may have been
                done, and their answers are lost: send commands that can fail by
                themselves.

        Example:
            >>> client.pipeline().command("PING").command("PING").execute()
            [b'PONG', b'PONG']
        """
        raw_executor = getattr(self.client.executor, "_executor", self.client.executor)
        execute_batch = getattr(raw_executor, "execute_batch", None)
        if callable(execute_batch):
            try:
                self.results = require_batch_items(
                    execute_batch(self.commands),
                    len(self.commands),
                    operation="executor batch",
                )
            except Exception as exc:
                mapped = map_exception(exc)
                if mapped is exc:
                    raise
                raise mapped from exc
            return self.results

        self.results = [self.client.command(*command) for command in self.commands]
        return self.results


class PubSubSession:
    """Receives published messages. Made by ``client.pubsub_session()``.

    It takes a connection of its own at the first subscription, so the client stays
    free for other work. Close it to give that back.

    Legacy command, kept for compatibility: ferricstore2 does not support it.

    Example:
        Show price changes until none came for a second:

        >>> session = client.pubsub_session()
        >>> subscribed = session.subscribe("prices")
        >>> receivers = client.publish("prices", "tea 3.20")
        >>> for change in session.listen(timeout=1):
        ...     print(change.channel, change.message)
        prices b'tea 3.20'
        >>> session.close()
    """

    def __init__(self, client: FlowClient) -> None:
        """Prepare a session. Use ``client.pubsub_session()`` instead.

        Args:
            client: The client whose connection settings and codec to use.
        """
        self.client = client
        self._active_client: FlowClient | None = None
        self._owns_client = False
        # Closing sends SUNSUBSCRIBE only after an SSUBSCRIBE, so sessions on
        # servers without sharded Pub/Sub still close cleanly.
        self._shard_subscribed = False

    def _session_client(self) -> FlowClient:
        if self._active_client is None:
            self._active_client, self._owns_client = self.client._acquire_session_client()
        return self._active_client

    def subscribe(self, *channels: str) -> Any:
        """Start to receive what is published on these channels.

        Args:
            *channels: The names. Messages sent before this call do not come.

        Returns:
            The server's confirmation.

        Example:
            >>> session = client.pubsub_session()
            >>> confirmed = session.subscribe("orders", "refunds")
            >>> client.publish("refunds", "order-7")
            1
            >>> session.get_message(timeout=2).channel
            'refunds'
            >>> session.close()
        """
        return self._session_client().subscribe(*channels)

    def unsubscribe(self, *channels: str) -> Any:
        """Stop receiving from these channels.

        Args:
            *channels: The names. All of them when you give none.

        Returns:
            The server's confirmation.

        Example:
            >>> session = client.pubsub_session()
            >>> confirmed = session.subscribe("orders")
            >>> confirmed = session.unsubscribe("orders")
            >>> client.publish("orders", "order-7")
            0
            >>> session.close()
        """
        return self._session_client().unsubscribe(*channels)

    def psubscribe(self, *patterns: str) -> Any:
        """Start to receive from every channel whose name fits a pattern.

        Args:
            *patterns: ``*`` stands for any text and ``?`` for one character, as in
                ``"orders:*"``.

        Returns:
            The server's confirmation.

        Example:
            >>> session = client.pubsub_session()
            >>> confirmed = session.psubscribe("orders:*")
            >>> client.publish("orders:eu", "order-7")
            1
            >>> message = session.get_message(timeout=2)
            >>> message.pattern, message.channel
            ('orders:*', 'orders:eu')
            >>> session.close()
        """
        return self._session_client().psubscribe(*patterns)

    def punsubscribe(self, *patterns: str) -> Any:
        """Stop receiving through these patterns.

        Args:
            *patterns: The patterns you gave to ``psubscribe``. All when you give none.

        Returns:
            The server's confirmation.

        Example:
            >>> session = client.pubsub_session()
            >>> confirmed = session.psubscribe("orders:*")
            >>> confirmed = session.punsubscribe("orders:*")
            >>> client.publish("orders:eu", "order-7")
            0
            >>> session.close()
        """
        return self._session_client().punsubscribe(*patterns)

    def ssubscribe(self, *channels: str) -> Any:
        """Start to receive from sharded channels, which ``spublish`` sends to.

        In a cluster such a message stays on the shard of the channel's name instead of
        going to every server, which helps when you publish very much. All names must share
        a slot.

        Args:
            *channels: The names.

        Returns:
            The server's confirmation.

        Example:
            ::

                session.ssubscribe("{acme}:orders")
                message = session.get_message(timeout=5)
        """
        session_client = self._session_client()
        self._shard_subscribed = True
        return session_client.ssubscribe(*channels)

    def sunsubscribe(self, *channels: str) -> Any:
        """Stop receiving from these sharded channels.

        Args:
            *channels: The names you gave to ``ssubscribe``. All when you give none.

        Returns:
            The server's confirmation.

        Example:
            ::

                session.sunsubscribe("{acme}:orders")
        """
        return self._session_client().sunsubscribe(*channels)

    def get_message(
        self,
        *,
        timeout: float | None = None,
        decode: bool = True,
    ) -> PubSubMessage | None:
        """Wait for the next message.

        Args:
            timeout: How long to wait, in seconds. ``None`` waits without end.
            decode: ``False`` leaves the message as bytes instead of using the client's
                codec.

        Returns:
            A :class:`PubSubMessage`, or ``None`` when none came in time.

        Example:
            >>> session = client.pubsub_session()
            >>> confirmed = session.subscribe("orders")
            >>> session.get_message(timeout=0.1) is None
            True
            >>> session.close()
        """
        session_client = self._session_client()
        event = session_client.wait_event(timeout=timeout)
        if event is None:
            return None
        decoder = session_client.codec.decode if decode else None
        return PubSubMessage.from_event(event, decode=decoder)

    def listen(
        self,
        *,
        timeout: float | None = None,
        decode: bool = True,
    ) -> Iterator[PubSubMessage]:
        """Go through the messages as they come, in a loop.

        Args:
            timeout: End the loop when no message came for this many seconds. ``None``
                never ends it.
            decode: ``False`` leaves the messages as bytes instead of using the client's
                codec.

        Returns:
            An iterator of :class:`PubSubMessage`.

        Example:
            ::

                session.subscribe("orders")
                for message in session.listen():
                    print("changed:", message.message)
        """
        while True:
            message = self.get_message(timeout=timeout, decode=decode)
            if message is None:
                return
            yield message

    def close(self) -> None:
        """Stop all subscriptions and give the connection back. Calling it twice is fine.

        Example:
            >>> session = client.pubsub_session()
            >>> confirmed = session.subscribe("orders")
            >>> session.close()
        """
        if self._active_client is None:
            return
        error: BaseException | None = None
        cleanups = [self.unsubscribe, self.punsubscribe]
        if self._shard_subscribed:
            cleanups.append(self.sunsubscribe)
        for cleanup in cleanups:
            try:
                cleanup()
            except BaseException as exc:
                if error is None:
                    error = exc
        if error is not None:
            with contextlib.suppress(BaseException):
                self._active_client._invalidate_connection()
        try:
            if self._owns_client:
                self._active_client.close()
        except BaseException as exc:
            if error is None:
                error = exc
        finally:
            self._active_client = None
            self._owns_client = False
            self._shard_subscribed = False
        if error is not None:
            raise error


class TransactionSession:
    """Several key-value commands that happen as one. Made by ``client.transaction()``.

    Use it as a ``with`` block: the end of the block does everything that was queued in
    it, and an exception in the block does nothing. The answers are in ``results``
    afterwards. When a watched key changed, nothing is done, and the end of the block raises
    ``TransactionAbortedError``.

    Legacy command, kept for compatibility: ferricstore2 does not support it.

    Example:
        Pay for an order only when no one changed it in the meantime:

        >>> client.set("{order-7}:state", "open")
        b'OK'
        >>> session = client.transaction(watch=["{order-7}:state"], multi=False)
        >>> with session as tx:
        ...     if tx.kv_get("{order-7}:state") == b"open":
        ...         started = tx.multi()
        ...         queued = tx.kv_set("{order-7}:state", "paid")
        ...         queued = tx.incr("{order-7}:payments")
        >>> session.results
        [b'OK', 1]
    """

    def __init__(
        self,
        client: FlowClient,
        *,
        key: str | bytes | None = None,
        watch: Sequence[str] | None = None,
        multi: bool = True,
    ) -> None:
        """Prepare a transaction. Use ``client.transaction()`` instead.

        Args:
            client: The client whose connection settings and codec to use.
            key: One of the keys you will use.
            watch: Keys that must not change before the commands are done.
            multi: ``False`` leaves it to you to call ``multi``, after you read the watched
                keys.
        """
        self.client = client
        self.key = key
        self.watch_keys = (
            list(validate_string_sequence(watch, name="watch")) if watch is not None else []
        )
        self._active_client: FlowClient | None = None
        self._owns_client = False
        self._multi = multi
        self.closed = False
        #: The answers, once the transaction ended. ``None`` when nothing was done.
        self.results: Any = None

    def __enter__(self) -> FlowClient:
        """Watch the keys, start to queue commands, and return the client to queue them with."""
        if self.closed:
            raise RuntimeError("transaction session cannot be reused")
        if self._active_client is not None:
            raise RuntimeError("transaction session is already active")
        session_keys = ((self.key,) if self.key is not None else ()) + tuple(self.watch_keys)
        session_client, owns_client = self.client._acquire_session_client(session_keys)
        session_client, calls = transaction_client(session_client)
        self._active_client = session_client
        self._owns_client = owns_client
        try:
            if self.watch_keys:
                session_client.watch(*self.watch_keys)
            if self._multi:
                session_client.multi()
        except BaseException as primary:
            if self.watch_keys:
                with contextlib.suppress(BaseException):
                    session_client.unwatch()
            cleanup_error: BaseException | None = None
            try:
                self._release(invalidate=True)
            except BaseException as cleanup:
                cleanup_error = cleanup
            raise_primary_with_cleanup(primary, primary.__traceback__, cleanup_error)
        return calls

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Do the queued commands, or drop them when the block raised."""
        if self.closed:
            return
        if exc_type is None and self._queueing():
            if self.execute() is None:
                raise TransactionAbortedError("a watched key changed, so nothing was done")
        else:
            try:
                self.discard()
            except BaseException as cleanup:
                if exc is None:
                    raise
                raise_primary_with_cleanup(exc, tb, cleanup)

    def execute(self) -> Any:
        """Do everything that was queued, and end the transaction.

        Returns:
            The answers, in the order of the commands. ``None`` when a watched key had
            changed: nothing was done, so read the keys again and retry.

        Raises:
            RuntimeError: The transaction is not open, or was ended already.

        Example:
            >>> session = client.transaction("counter")
            >>> with session as tx:
            ...     queued = tx.command("INCR", "counter")
            ...     answers = session.execute()
            >>> answers
            [1]
        """
        if self._active_client is None:
            raise RuntimeError("transaction session is not active")
        if not self._queueing():
            raise RuntimeError("call multi() before execute(): nothing was queued yet")
        self.closed = True
        session_client = self._active_client
        try:
            result = session_client.transaction_exec()
        except BaseException as primary:
            cleanup_error: BaseException | None = None
            try:
                session_client.discard()
            except BaseException as cleanup:
                cleanup_error = cleanup
            try:
                self._release(invalidate=True)
            except BaseException as cleanup:
                if cleanup_error is None:
                    cleanup_error = cleanup
            raise_primary_with_cleanup(primary, primary.__traceback__, cleanup_error)
        self._release()
        self.results = result
        return result

    def discard(self) -> Any:
        """Drop everything that was queued, and end the transaction.

        Returns:
            ``b"OK"``.

        Raises:
            RuntimeError: The transaction is not open, or was ended already.

        Example:
            >>> session = client.transaction("counter")
            >>> with session as tx:
            ...     queued = tx.command("INCR", "counter")
            ...     dropped = session.discard()
            >>> client.kv_get("counter") is None
            True
        """
        if self._active_client is None:
            raise RuntimeError("transaction session is not active")
        self.closed = True
        session_client = self._active_client
        try:
            result = session_client.discard() if self._queueing() else session_client.unwatch()
        except BaseException as primary:
            cleanup_error: BaseException | None = None
            try:
                self._release(invalidate=True)
            except BaseException as cleanup:
                cleanup_error = cleanup
            raise_primary_with_cleanup(primary, primary.__traceback__, cleanup_error)
        self._release()
        return result

    def _queueing(self) -> bool:
        return self._active_client is not None and self._active_client._transaction_mode

    def _release(self, *, invalidate: bool = False) -> None:
        active_client = self._active_client
        owns_client = self._owns_client
        self._active_client = None
        self._owns_client = False
        if invalidate and active_client is not None:
            with contextlib.suppress(BaseException):
                active_client._invalidate_connection()
        if active_client is not None and owns_client:
            active_client.close()
