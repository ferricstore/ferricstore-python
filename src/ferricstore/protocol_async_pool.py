"""Several async connections to one server, used in turn."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import time
from collections.abc import Callable, Sequence
from functools import partial
from typing import TYPE_CHECKING, Any, cast

from ferricstore.async_ownership import rollback_async_resources
from ferricstore.batch_core import (
    run_async_fanout,
)
from ferricstore.config_validation import validate_optional_thread_wait_seconds
from ferricstore.errors import (
    FerricStoreError,
    InvalidCommandError,
)
from ferricstore.lifecycle_core import (
    AsyncCloseCoordinator,
    RetryableResourceSet,
    await_cancellation_safe,
    close_resources_async,
    consume_async_future_exception,
    register_event_listener_transactionally,
)
from ferricstore.protocol_async import (
    AsyncProtocolAdapter,
    AsyncProtocolPipeline,
)
from ferricstore.protocol_common import (
    _async_adapter_outer_fanout_limit,
    _close_adapter_async,
    _notify_event_listeners,
    _pool_topology_options,
    _protocol_connection_count,
)
from ferricstore.protocol_constants import (
    _ASYNC_ADAPTER_FANOUT_LIMIT,
)
from ferricstore.protocol_planning import PreparedCommand

if TYPE_CHECKING:
    from ferricstore.protocol_async_topology import AsyncTopologyProtocolAdapterPool


class AsyncProtocolAdapterPool:
    """Several connections to one server, used in turn.

    ``FlowClient.from_url(url, max_connections=4)`` makes one for you. One connection already
    carries many requests at once: take more only when a claim that waits, or a very large
    answer, holds up the rest.

    Attributes:
        client: The pool itself. It lets the SDK treat all adapters alike.
        adapters: The connections.
        requires_explicit_session: Always ``True``: commands that belong to one connection,
            such as ``WATCH``, need ``acquire_session``.
        supports_concurrent_fanout: Always ``True``: it may be used for several requests at
            once.

    Example:
        >>> from ferricstore import AsyncProtocolAdapterPool
        >>> adapter = AsyncProtocolAdapterPool.from_url(
        ...     "ferric://127.0.0.1:6388", max_connections=2
        ... )
        >>> len(adapter.adapters)
        2
        >>> await adapter.execute_command("PING")
        b'PONG'
        >>> await adapter.close()
    """

    client: AsyncProtocolAdapterPool
    requires_explicit_session = True
    supports_concurrent_fanout = True
    _supports_native_flow_query_options = True

    def __init__(self, adapters: list[AsyncProtocolAdapter]) -> None:
        """Use connections you made yourself. ``from_url`` makes them for you.

        Args:
            adapters: The connections, at least one, all to the same server. The pool closes them.

        Raises:
            ValueError: The list is empty.
        """
        if not adapters:
            raise ValueError("AsyncProtocolAdapterPool requires at least one adapter")
        self.adapters = adapters
        self.client = self
        self._condition = asyncio.Condition()
        self._cursor = 0
        self._leased: set[int] = set()
        self._active = [0] * len(adapters)
        self._closed = False
        self._session_waiters = 0
        self._broadcasting = False
        self._event_ready = asyncio.Event()
        self._event_listener = self._event_ready.set
        self._idle_listeners: list[Callable[[], None]] = []
        self._event_poll_fallback = False
        self._close_coordinator = AsyncCloseCoordinator()
        self._close_adapters = RetryableResourceSet(adapters)
        self._event_poll_fallback = register_event_listener_transactionally(
            adapters,
            self._event_listener,
        )

    @classmethod
    def from_url(
        cls, url: str, **kwargs: Any
    ) -> AsyncProtocolAdapterPool | AsyncProtocolAdapter | AsyncTopologyProtocolAdapterPool:
        """Describe as many connections to a server as you ask for. They open when used.

        Args:
            url: The address, as for ``AsyncProtocolAdapter.from_url``.
            **kwargs: ``max_connections``, 1 when left out, and every option of
                ``AsyncProtocolAdapter``. With ``ha_routing=True``, or ``seeds``, a list of more
                addresses, it finds the other nodes of a group too; then the options of
                ``AsyncTopologyProtocolAdapterPool`` count as well.

        Returns:
            The pool. With one connection it is a plain ``AsyncProtocolAdapter``, and with
            ``ha_routing`` or ``seeds`` a ``AsyncTopologyProtocolAdapterPool``.

        Raises:
            ValueError: The address or an option is not valid.
            TypeError: There is no such option.

        Example:
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> await adapter.execute_command("PING")
            b'PONG'
            >>> await adapter.close()
        """
        seeds, ha_routing = _pool_topology_options(kwargs)
        if seeds is not None or ha_routing:
            urls = [url]
            if seeds is not None:
                urls.extend(list(seeds))
            return cls.from_urls(urls, **kwargs)

        max_connections = _protocol_connection_count(kwargs.pop("max_connections", 1))
        if max_connections <= 1:
            return AsyncProtocolAdapter.from_url(url, **kwargs)
        adapters: list[AsyncProtocolAdapter] = []
        try:
            adapters.extend(
                AsyncProtocolAdapter.from_url(url, **kwargs) for _ in range(max_connections)
            )
            return cls(adapters)
        except BaseException:
            rollback_async_resources(adapters)
            raise

    @classmethod
    def from_urls(cls, urls: Sequence[str], **kwargs: Any) -> AsyncTopologyProtocolAdapterPool:
        """Connect to a group of nodes, and send each command to the node responsible for it.

        Args:
            urls: The addresses of some nodes. One that answers is enough: it names the others.
            **kwargs: Every option of ``AsyncTopologyProtocolAdapterPool``.

        Returns:
            A ``AsyncTopologyProtocolAdapterPool``.

        Raises:
            ValueError: The list is empty, or an address is not valid.
            TypeError: There is no such option.

        Example:
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> nodes = ["ferric://127.0.0.1:6388"]
            >>> adapter = AsyncProtocolAdapterPool.from_urls(nodes)
            >>> await adapter.execute_command("PING")
            b'PONG'
            >>> await adapter.close()
        """
        from ferricstore.protocol_async_topology import AsyncTopologyProtocolAdapterPool

        return AsyncTopologyProtocolAdapterPool(list(urls), **kwargs)

    @property
    def events(self) -> list[Any]:
        """The events that arrived and that no ``wait_event`` has taken yet, oldest first."""
        events: list[Any] = []
        for index, adapter in enumerate(self.adapters):
            if index in self._leased:
                continue
            events.extend(adapter.events)
        return events

    @property
    def username(self) -> str | None:
        """The configured username shared by the connections in this pool, if any."""
        for adapter in self.adapters:
            user = getattr(adapter, "username", None)
            if isinstance(user, str) and user:
                return user
        return None

    @property
    def _server_clock_sample(self) -> tuple[int, int, int] | None:
        newest: tuple[int, int, int] | None = None
        for adapter in self.adapters:
            sample = getattr(adapter, "_server_clock_sample", None)
            if sample is not None and (newest is None or sample[1] > newest[1]):
                newest = sample
        return newest

    @property
    def backpressure_scope(self) -> Any:
        """What names the server and user, so that clients of the same one slow down together."""
        scopes = tuple(
            getattr(adapter, "backpressure_scope", id(adapter)) for adapter in self.adapters
        )
        return ("async-protocol-pool", scopes)

    def add_event_listener(self, listener: Callable[[], None]) -> None:
        """Have a function called whenever an event arrives or the connection fails.

        Use it to wake a loop that waits for several things. Read the events themselves with
        ``wait_event``. The same function twice counts once.

        Args:
            listener: A function without arguments. It runs in the event loop, so only set a
                flag in it.

        Example:
            >>> import asyncio
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> arrived = asyncio.Event()
            >>> adapter.add_event_listener(arrived.set)
            >>> adapter.remove_event_listener(arrived.set)
            >>> await adapter.close()
        """
        for adapter in self.adapters:
            add_listener = getattr(adapter, "add_event_listener", None)
            if callable(add_listener):
                add_listener(listener)

    def remove_event_listener(self, listener: Callable[[], None]) -> None:
        """Stop calling a function that ``add_event_listener`` registered.

        Args:
            listener: The same function. One that is not registered is ignored.

        Example:
            >>> import asyncio
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> arrived = asyncio.Event()
            >>> adapter.add_event_listener(arrived.set)
            >>> adapter.remove_event_listener(arrived.set)
            >>> await adapter.close()
        """
        for adapter in self.adapters:
            remove_listener = getattr(adapter, "remove_event_listener", None)
            if callable(remove_listener):
                remove_listener(listener)

    def add_idle_listener(self, listener: Callable[[], None]) -> None:
        """Have a function called whenever the last request under way has its answer.

        Topology pools use it to close a connection to a node that left, once nothing waits on
        it. The same function twice counts once.

        Args:
            listener: A function without arguments.

        Example:
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> quiet = []
            >>> def note():
            ...     quiet.append("nothing under way")
            >>> adapter.add_idle_listener(note)
            >>> await adapter.execute_command("PING")
            b'PONG'
            >>> quiet[-1]
            'nothing under way'
            >>> await adapter.close()
        """
        if listener not in self._idle_listeners:
            self._idle_listeners.append(listener)

    def remove_idle_listener(self, listener: Callable[[], None]) -> None:
        """Stop calling a function that ``add_idle_listener`` registered.

        Args:
            listener: The same function. One that is not registered is ignored.

        Example:
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> def note():
            ...     print("nothing under way")
            >>> adapter.add_idle_listener(note)
            >>> adapter.remove_idle_listener(note)
            >>> await adapter.close()
        """
        with contextlib.suppress(ValueError):
            self._idle_listeners.remove(listener)

    def _idle_listeners_if_idle(self) -> list[Callable[[], None]]:
        if any(self._active) or self._leased or self._broadcasting:
            return []
        return list(self._idle_listeners)

    async def wait_event(self, timeout: float | None = None) -> Any | None:
        """Wait for the next message the server sent by itself, such as a wake-up for ready Flows.

        Args:
            timeout: Wait at most this many seconds. ``0`` only looks, and ``None`` waits for
                ever.

        Returns:
            The event, a dict with ``b"event"`` and ``b"payload"``, or ``None`` when none came in
            time.

        Raises:
            FerricStoreError: The connection was lost or closed, or more events came than
                ``max_event_queue_size``. Subscribe again, and look for work yourself once: you
                may have missed some.

        Example:
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> print(await adapter.wait_event(timeout=0.01))
            None
            >>> await adapter.close()
        """
        timeout = validate_optional_thread_wait_seconds(
            timeout,
            name="wait_event timeout",
        )
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            if self._closed:
                raise FerricStoreError("protocol pool is closed")
            event = await self._take_available_event()
            if event is not None:
                return event
            if timeout == 0.0:
                return None
            self._event_ready.clear()
            if self._closed:
                raise FerricStoreError("protocol pool is closed")
            event = await self._take_available_event()
            if event is not None:
                return event
            wait_for: float | None = None
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                wait_for = remaining
            if self._event_poll_fallback:
                wait_for = 0.05 if wait_for is None else min(wait_for, 0.05)
            try:
                if wait_for is None:
                    await self._event_ready.wait()
                else:
                    await asyncio.wait_for(self._event_ready.wait(), wait_for)
            except asyncio.TimeoutError:
                if deadline is not None and time.monotonic() >= deadline:
                    return None

    async def _take_available_event(self) -> Any | None:
        checked: set[int] = set()
        while True:
            reserved = await self._reserve_event_adapter(checked)
            if reserved is None:
                return None
            index, adapter = reserved
            checked.add(index)
            try:
                event = await adapter.wait_event(timeout=0.0)
            finally:
                await self._release_adapter(index)
            if event is not None:
                return event

    async def _reserve_event_adapter(
        self,
        excluded: set[int],
    ) -> tuple[int, AsyncProtocolAdapter] | None:
        async with self._condition:
            if self._closed or self._session_waiters:
                return None
            for index, adapter in enumerate(self.adapters):
                if index in excluded or index in self._leased:
                    continue
                self._active[index] += 1
                return index, adapter
        return None

    async def close(self) -> None:
        """Close every connection for good. A second call does nothing.

        Requests still under way end in an error. Finish your work first.

        Example:
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> await adapter.close()
        """
        await self._close_coordinator.run(self._close_once)

    async def _close_once(self) -> None:
        async with self._condition:
            if not self._closed:
                self._closed = True
                self._condition.notify_all()
        self._event_ready.set()
        pending = self._close_adapters.snapshot()

        async def close_adapter(adapter: Any) -> None:
            await _close_adapter_async(adapter, self._event_listener)
            self._close_adapters.complete(adapter)

        await close_resources_async(
            [partial(close_adapter, adapter) for adapter in pending],
            max_concurrency=_async_adapter_outer_fanout_limit(pending),
        )

    async def _ensure_connected(self) -> None:
        if self._closed:
            raise FerricStoreError("protocol pool is closed")

        async def connect(adapter: AsyncProtocolAdapter) -> None:
            await adapter._ensure_connected()

        await run_async_fanout(self.adapters, connect, concurrent=True)

    def pipeline(self, transaction: bool = False) -> AsyncProtocolPipeline:
        """Collect commands and send them in one go.

        ``execute_batch`` does the same with a list you made yourself.

        Args:
            transaction: Only ``False``. ferricstore2 has no transactions.

        Returns:
            An :class:`AsyncProtocolPipeline`.

        Raises:
            InvalidCommandError: ``transaction`` is ``True``.

        Example:
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> pipeline = adapter.pipeline()
            >>> for number in range(2):
            ...     mail = f"mail-{number}"
            ...     queued = pipeline.execute_command(
            ...         "FLOW.CREATE", mail, "TYPE", "mail", "STATE", "queued"
            ...     )
            >>> await pipeline.execute()
            [b'OK', b'OK']
            >>> await adapter.close()
        """
        if transaction:
            raise InvalidCommandError("protocol pipeline does not support transaction mode")
        return AsyncProtocolPipeline(self)

    async def execute_command(self, *args: Any) -> Any:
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
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> await adapter.execute_command(
            ...     "FLOW.CREATE", "order-1", "TYPE", "order", "STATE", "queued"
            ... )
            b'OK'
            >>> flow = await adapter.execute_command("FLOW.GET", "order-1")
            >>> flow[b"state"]
            b'queued'
            >>> await adapter.close()
        """
        index, adapter = await self._acquire_adapter()
        try:
            return await adapter.execute_command(*args)
        finally:
            await self._release_adapter(index)

    async def execute_command_on_lane(self, args: tuple[Any, ...], lane_id: int) -> Any:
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
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> await adapter.execute_command_on_lane(("PING",), 1)
            b'PONG'
            >>> await adapter.close()
        """
        index, adapter = await self._acquire_adapter()
        try:
            return await adapter.execute_command_on_lane(args, lane_id)
        finally:
            await self._release_adapter(index)

    async def execute_prepared_command_on_lane(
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
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> await adapter.execute_prepared_command_on_lane(ping, 1)
            b'PONG'
            >>> await adapter.close()
        """
        index, adapter = await self._acquire_adapter()
        try:
            execute_prepared = getattr(adapter, "execute_prepared_command_on_lane", None)
            if callable(execute_prepared):
                return await execute_prepared(prepared, lane_id)
            return await adapter.execute_command_on_lane(prepared.args, lane_id)
        finally:
            await self._release_adapter(index)

    async def execute_command_with_trace(self, *args: Any) -> dict[str, Any]:
        """Send one command and learn where its time went.

        Use it when a command is slower than you expect: the trace tells waiting for the
        connection, sending and waiting for the server apart.

        Args:
            *args: The command's name, then its arguments.

        Returns:
            A dict with the answer as ``value`` and the times as ``trace``.
            ``trace["client"]`` holds microseconds: ``encode_us`` and ``socket_write_us``.
            Read them with ``get``: one is missing when the answer came before the client
            had noted it.

        Raises:
            FerricStoreError: The server refused the command, or does not allow traces.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> answer = await adapter.execute_command_with_trace("PING")
            >>> answer["value"], answer["trace"]["client"].get("encode_us", 0) >= 0
            (b'PONG', True)
            >>> await adapter.close()
        """
        index, adapter = await self._acquire_adapter()
        try:
            return await adapter.execute_command_with_trace(*args)
        finally:
            await self._release_adapter(index)

    async def execute_command_with_trace_on_lane(
        self,
        args: tuple[Any, ...],
        lane_id: int,
    ) -> dict[str, Any]:
        """Send one command on a lane you choose, and learn where its time went.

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
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> answer = await adapter.execute_command_with_trace_on_lane(("PING",), 1)
            >>> answer["value"]
            b'PONG'
            >>> await adapter.close()
        """
        index, adapter = await self._acquire_adapter()
        try:
            return await adapter.execute_command_with_trace_on_lane(args, lane_id)
        finally:
            await self._release_adapter(index)

    async def execute_prepared_command_with_trace_on_lane(
        self,
        prepared: PreparedCommand,
        lane_id: int,
    ) -> dict[str, Any]:
        """Send a command the SDK has already read on a lane, and learn where its time went.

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
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> answer = await adapter.execute_prepared_command_with_trace_on_lane(ping, 1)
            >>> answer["value"]
            b'PONG'
            >>> await adapter.close()
        """
        index, adapter = await self._acquire_adapter()
        try:
            execute_prepared = getattr(
                adapter,
                "execute_prepared_command_with_trace_on_lane",
                None,
            )
            if callable(execute_prepared):
                return cast(dict[str, Any], await execute_prepared(prepared, lane_id))
            return await adapter.execute_command_with_trace_on_lane(prepared.args, lane_id)
        finally:
            await self._release_adapter(index)

    async def subscribe_flow_wake(self, *args: Any, **kwargs: Any) -> Any:
        """Ask the server to say when Flows are ready, and read that with ``wait_event``.

        An event is only a hint: claim afterwards. ``FlowClient.subscribe_flow_wake`` is the same.
        Kept for compatibility: ferricstore2 does not support it. Use ``block_ms`` on a claim,
        or a push subscription.

        One adapter has one such request: a new call replaces the old one. After a lost
        connection it is made again by itself.

        Args:
            *args: The type of Flow.
            **kwargs: What to narrow it to: ``state`` or ``states``, ``partition_key`` or
                ``partition_keys``, ``priority`` (0 when left out, ``None`` for every one) and
                ``limit``, how many ready Flows you can take.

        Returns:
            What the server subscribed. With several connections a list, one answer for each.

        Raises:
            FerricStoreError: The server does not know wake-ups, or the connection is closed.

        Example:
            Be told as soon as an order waits::

                from ferricstore import AsyncProtocolAdapterPool

                adapter = AsyncProtocolAdapterPool.from_url(
                    "ferric://127.0.0.1:6388", max_connections=2
                )
                await adapter.subscribe_flow_wake("order", state="queued", limit=10)
                event = await adapter.wait_event(timeout=30)
        """
        async with self._condition:
            while (self._leased or self._broadcasting) and not self._closed:
                await self._condition.wait()
            if self._closed:
                raise FerricStoreError("protocol pool is closed")
            self._broadcasting = True
            adapters = list(self.adapters)
        try:

            async def subscribe(adapter: AsyncProtocolAdapter) -> Any:
                return await adapter.subscribe_flow_wake(*args, **kwargs)

            replies = await run_async_fanout(
                adapters,
                subscribe,
                concurrent=True,
                max_concurrency=_ASYNC_ADAPTER_FANOUT_LIMIT,
            )
            return replies[0] if len(replies) == 1 else replies
        finally:
            listeners: list[Callable[[], None]]
            async with self._condition:
                self._broadcasting = False
                listeners = self._idle_listeners_if_idle()
                self._condition.notify_all()
            _notify_event_listeners(listeners)

    def register_flow_wake_subscription(self, *args: Any, **kwargs: Any) -> None:
        """Remember what to ask for the next time a connection opens, without asking now.

        The pools use it for connections that are not open yet. In a program
        ``subscribe_flow_wake`` is enough: it asks now and remembers too.

        Args:
            *args: The type of Flow.
            **kwargs: What to narrow it to: ``state`` or ``states``, ``partition_key`` or
                ``partition_keys``, ``priority`` (0 when left out, ``None`` for every one) and
                ``limit``, how many ready Flows you can take.

        Example:
            Ask on every connection that opens from now on::

                from ferricstore import AsyncProtocolAdapterPool

                adapter = AsyncProtocolAdapterPool.from_url(
                    "ferric://127.0.0.1:6388", max_connections=2
                )
                adapter.register_flow_wake_subscription("order", state="queued", limit=10)
        """
        for adapter in self.adapters:
            adapter.register_flow_wake_subscription(*args, **kwargs)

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
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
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
        index, adapter = await self._acquire_adapter()
        try:
            return await adapter.execute_batch(commands)
        finally:
            await self._release_adapter(index)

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
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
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
        index, adapter = await self._acquire_adapter()
        try:
            return await adapter.execute_batch_ordered(commands)
        finally:
            await self._release_adapter(index)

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
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> await adapter.execute_batch_on_lane([("PING",), ("PING",)], 1)
            [b'PONG', b'PONG']
            >>> await adapter.close()
        """
        index, adapter = await self._acquire_adapter()
        try:
            return await adapter.execute_batch_on_lane(commands, lane_id)
        finally:
            await self._release_adapter(index)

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
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> await adapter.execute_batch_ordered_on_lane([("PING",), ("PING",)], 1)
            [b'PONG', b'PONG']
            >>> await adapter.close()
        """
        index, adapter = await self._acquire_adapter()
        try:
            return await adapter.execute_batch_ordered_on_lane(commands, lane_id)
        finally:
            await self._release_adapter(index)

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
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> await adapter.execute_prepared_batch_on_lane([ping, ping], 1)
            [b'PONG', b'PONG']
            >>> await adapter.close()
        """
        index, adapter = await self._acquire_adapter()
        try:
            execute_prepared = getattr(adapter, "execute_prepared_batch_on_lane", None)
            if callable(execute_prepared):
                return cast(
                    list[Any],
                    await execute_prepared(
                        prepared_commands,
                        lane_id,
                        ordered=ordered,
                    ),
                )
            raw_commands = [prepared.args for prepared in prepared_commands]
            if ordered:
                return await adapter.execute_batch_ordered_on_lane(raw_commands, lane_id)
            return await adapter.execute_batch_on_lane(raw_commands, lane_id)
        finally:
            await self._release_adapter(index)

    async def acquire_session(self) -> _AsyncProtocolAdapterSession:
        """Borrow one of the connections for you alone. Wait for one when all are in use.

        Some commands change the connection they run on: ``WATCH`` and ``MULTI``,
        ``SUBSCRIBE``. Send these on a session. The pool has one connection less until you close
        the session: with none left, everything else waits.

        Returns:
            A session with the methods of ``AsyncProtocolAdapter``. ``close`` gives the connection
            back; ``invalidate`` before it makes the pool open a fresh one.

        Raises:
            FerricStoreError: The pool is closed.

        Example:
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> session = await adapter.acquire_session()
            >>> await session.execute_command("PING")
            b'PONG'
            >>> await session.close()
            >>> await adapter.close()
        """
        async with self._condition:
            if self._closed:
                raise FerricStoreError("protocol pool is closed")
            self._session_waiters += 1
            try:
                while True:
                    if self._closed:
                        raise FerricStoreError("protocol pool is closed")
                    if not self._broadcasting:
                        for offset in range(len(self.adapters)):
                            index = (self._cursor + offset) % len(self.adapters)
                            if index not in self._leased and self._active[index] == 0:
                                self._leased.add(index)
                                self._cursor = index + 1
                                return _AsyncProtocolAdapterSession(
                                    self, index, self.adapters[index]
                                )
                    await self._condition.wait()
            finally:
                self._session_waiters -= 1
                if self._session_waiters == 0:
                    self._event_ready.set()
                self._condition.notify_all()

    async def acquire_dedicated_session(self) -> AsyncProtocolAdapter:
        """Open another connection for you alone, outside the pool.

        Use it for something that lasts, such as a subscription: the pool keeps all of its own
        connections.

        Returns:
            A new ``AsyncProtocolAdapter``. Close it when you are done.

        Raises:
            FerricStoreError: The pool is closed.

        Example:
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> session = await adapter.acquire_dedicated_session()
            >>> await session.execute_command("PING")
            b'PONG'
            >>> await session.close()
            >>> await adapter.close()
        """
        index, adapter = await self._acquire_adapter()
        try:
            return await adapter.acquire_session()
        finally:
            await self._release_adapter(index)

    async def acquire_session_on_lane(self, lane_id: int) -> AsyncProtocolAdapter:
        """Open another connection for you alone that sends everything on one lane.

        A lane is one of the queues that share a connection: the server works through one lane
        in order, and through different lanes at the same time.
        The SDK uses this to route commands itself. In a program ``execute_command`` is enough.

        Args:
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A new ``AsyncProtocolAdapter``. Close it when you are done.

        Raises:
            FerricStoreError: The pool is closed.

        Example:
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> session = await adapter.acquire_session_on_lane(1)
            >>> await session.execute_command("PING")
            b'PONG'
            >>> await session.close()
            >>> await adapter.close()
        """
        index, adapter = await self._acquire_adapter()
        try:
            return await adapter.acquire_session_on_lane(lane_id)
        finally:
            await self._release_adapter(index)

    async def acquire_session_for_key(self, _key: str | bytes) -> _AsyncProtocolAdapterSession:
        """The same as ``acquire_session``: all connections of this pool lead to one server.

        It is here so that a program works with a topology pool as well, where the key decides
        the node.

        Args:
            _key: Not used.

        Returns:
            A session. ``close`` gives the connection back.

        Raises:
            FerricStoreError: The pool is closed.

        Example:
            >>> from ferricstore import AsyncProtocolAdapterPool
            >>> adapter = AsyncProtocolAdapterPool.from_url(
            ...     "ferric://127.0.0.1:6388", max_connections=2
            ... )
            >>> session = await adapter.acquire_session_for_key("order-1")
            >>> await session.close()
            >>> await adapter.close()
        """
        return await self.acquire_session()

    async def _acquire_adapter(self) -> tuple[int, AsyncProtocolAdapter]:
        async with self._condition:
            while True:
                if self._closed:
                    raise FerricStoreError("protocol pool is closed")
                if self._session_waiters == 0:
                    for offset in range(len(self.adapters)):
                        index = (self._cursor + offset) % len(self.adapters)
                        if index not in self._leased:
                            self._active[index] += 1
                            self._cursor = index + 1
                            return index, self.adapters[index]
                await self._condition.wait()

    async def _release_adapter(self, index: int) -> None:
        async def release() -> None:
            listeners: list[Callable[[], None]]
            async with self._condition:
                self._active[index] -= 1
                listeners = self._idle_listeners_if_idle()
                self._condition.notify_all()
            _notify_event_listeners(listeners)

        await await_cancellation_safe(release())

    async def _release_session(self, index: int) -> None:
        async def release() -> None:
            listeners: list[Callable[[], None]]
            async with self._condition:
                self._leased.discard(index)
                self._event_ready.set()
                listeners = self._idle_listeners_if_idle()
                self._condition.notify_all()
            _notify_event_listeners(listeners)

        await await_cancellation_safe(release())


class _AsyncProtocolAdapterSession:
    requires_explicit_session = False

    def __init__(
        self,
        pool: AsyncProtocolAdapterPool,
        index: int,
        adapter: AsyncProtocolAdapter,
    ) -> None:
        self._pool = pool
        self._index = index
        self._adapter = adapter
        self._closed = False
        self._invalid = False
        self._close_task: asyncio.Task[None] | None = None
        self.client = self

    def invalidate(self) -> None:
        self._invalid = True

    async def close(self) -> None:
        close_task = self._close_task
        if close_task is None:
            self._closed = True
            close_task = asyncio.create_task(self._finish_close())
            self._close_task = close_task
        try:
            await asyncio.shield(close_task)
        except asyncio.CancelledError:
            close_task.add_done_callback(consume_async_future_exception)
            raise

    async def _finish_close(self) -> None:
        try:
            if self._invalid:
                invalidate = getattr(self._adapter, "invalidate", None)
                if callable(invalidate):
                    result = invalidate()
                    if inspect.isawaitable(result):
                        await result
                else:
                    await self._adapter.close()
        finally:
            await self._pool._release_session(self._index)

    def __getattr__(self, name: str) -> Any:
        if self._closed:
            raise FerricStoreError("protocol session is closed")
        return getattr(self._adapter, name)


__all__ = [
    "AsyncProtocolAdapterPool",
    "_AsyncProtocolAdapterSession",
]
