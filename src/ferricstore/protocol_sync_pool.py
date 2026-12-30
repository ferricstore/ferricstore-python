"""Several connections to one server, used in turn."""

from __future__ import annotations

import contextlib
import threading
import time
from collections.abc import Callable, Sequence
from concurrent.futures import Future
from functools import partial
from typing import TYPE_CHECKING, Any, cast

from ferricstore.config_validation import validate_optional_thread_wait_seconds
from ferricstore.errors import (
    FerricStoreError,
    InvalidCommandError,
)
from ferricstore.lifecycle_core import (
    RetryableResourceSet,
    SyncCloseCoordinator,
    close_resources_sync,
    register_event_listener_transactionally,
)
from ferricstore.protocol_common import (
    _close_adapter_sync,
    _notify_event_listeners,
    _pool_topology_options,
    _protocol_connection_count,
)
from ferricstore.protocol_planning import PreparedCommand
from ferricstore.protocol_sync import (
    ProtocolAdapter,
    ProtocolPipeline,
)

if TYPE_CHECKING:
    from ferricstore.protocol_sync_topology import TopologyProtocolAdapterPool


class ProtocolAdapterPool:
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
        >>> from ferricstore import ProtocolAdapterPool
        >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
        >>> len(adapter.adapters)
        2
        >>> adapter.execute_command("PING")
        b'PONG'
        >>> adapter.close()
    """

    client: ProtocolAdapterPool
    requires_explicit_session = True
    supports_concurrent_fanout = True
    _supports_native_flow_query_options = True

    def __init__(self, adapters: list[ProtocolAdapter]) -> None:
        """Use connections you made yourself. ``from_url`` makes them for you.

        Args:
            adapters: The connections, at least one, all to the same server. The pool closes them.

        Raises:
            ValueError: The list is empty.
        """
        if not adapters:
            raise ValueError("ProtocolAdapterPool requires at least one adapter")
        self.adapters = adapters
        self.client = self
        self._lock = threading.Lock()
        self._condition = threading.Condition(self._lock)
        self._cursor = 0
        self._leased: set[int] = set()
        self._active = [0] * len(adapters)
        self._closed = False
        self._session_waiters = 0
        self._broadcasting = False
        self._event_ready = threading.Event()
        self._event_listener = self._event_ready.set
        self._idle_listeners: list[Callable[[], None]] = []
        self._event_poll_fallback = False
        self._close_coordinator = SyncCloseCoordinator()
        self._close_adapters = RetryableResourceSet(adapters)
        self._event_poll_fallback = register_event_listener_transactionally(
            adapters,
            self._event_listener,
        )

    @classmethod
    def from_url(
        cls, url: str, **kwargs: Any
    ) -> ProtocolAdapterPool | ProtocolAdapter | TopologyProtocolAdapterPool:
        """Connect to a server, with as many connections as you ask for.

        Args:
            url: The address, as for ``ProtocolAdapter.from_url``.
            **kwargs: ``max_connections``, 1 when left out, and every option of
                ``ProtocolAdapter``. With ``ha_routing=True``, or ``seeds``, a list of more
                addresses, it finds the other nodes of a group too; then the options of
                ``TopologyProtocolAdapterPool`` count as well.

        Returns:
            The pool. With one connection it is a plain ``ProtocolAdapter``, and with
            ``ha_routing`` or ``seeds`` a ``TopologyProtocolAdapterPool``.

        Raises:
            ValueError: The address or an option is not valid.
            FerricStoreError: No server answered, or it refused the user or password.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> adapter.execute_command("PING")
            b'PONG'
            >>> adapter.close()
        """
        seeds, ha_routing = _pool_topology_options(kwargs)
        if seeds is not None or ha_routing:
            urls = [url]
            if seeds is not None:
                urls.extend(list(seeds))
            return cls.from_urls(urls, **kwargs)

        max_connections = _protocol_connection_count(kwargs.pop("max_connections", 1))
        if max_connections <= 1:
            return ProtocolAdapter.from_url(url, **kwargs)
        adapters: list[ProtocolAdapter] = []
        try:
            adapters.extend(ProtocolAdapter.from_url(url, **kwargs) for _ in range(max_connections))
            return cls(adapters)
        except BaseException:
            for adapter in reversed(adapters):
                with contextlib.suppress(BaseException):
                    adapter.close()
            raise

    @classmethod
    def from_urls(cls, urls: Sequence[str], **kwargs: Any) -> TopologyProtocolAdapterPool:
        """Connect to a group of nodes, and send each command to the node responsible for it.

        Args:
            urls: The addresses of some nodes. One that answers is enough: it names the others.
            **kwargs: Every option of ``TopologyProtocolAdapterPool``.

        Returns:
            A ``TopologyProtocolAdapterPool``.

        Raises:
            ValueError: The list is empty, or an address is not valid.
            FerricStoreError: No node answered.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> nodes = ["ferric://127.0.0.1:6388"]
            >>> adapter = ProtocolAdapterPool.from_urls(nodes)
            >>> adapter.execute_command("PING")
            b'PONG'
            >>> adapter.close()
        """
        from ferricstore.protocol_sync_topology import TopologyProtocolAdapterPool

        return TopologyProtocolAdapterPool(list(urls), **kwargs)

    @property
    def events(self) -> list[Any]:
        """The events that arrived and that no ``wait_event`` has taken yet, oldest first."""
        events: list[Any] = []
        for adapter in self._available_adapters():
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
        return ("protocol-pool", scopes)

    def add_event_listener(self, listener: Callable[[], None]) -> None:
        """Have a function called whenever an event arrives or the connection fails.

        Use it to wake a loop that waits for several things. Read the events themselves with
        ``wait_event``. The same function twice counts once.

        Args:
            listener: A function without arguments. It runs on the connection's own thread, so
                only set a flag in it.

        Example:
            >>> import threading
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> arrived = threading.Event()
            >>> adapter.add_event_listener(arrived.set)
            >>> adapter.remove_event_listener(arrived.set)
            >>> adapter.close()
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
            >>> import threading
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> arrived = threading.Event()
            >>> adapter.add_event_listener(arrived.set)
            >>> adapter.remove_event_listener(arrived.set)
            >>> adapter.close()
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
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> quiet = []
            >>> def note():
            ...     quiet.append("nothing under way")
            >>> adapter.add_idle_listener(note)
            >>> adapter.execute_command("PING")
            b'PONG'
            >>> quiet[-1]
            'nothing under way'
            >>> adapter.close()
        """
        with self._condition:
            if listener not in self._idle_listeners:
                self._idle_listeners.append(listener)

    def remove_idle_listener(self, listener: Callable[[], None]) -> None:
        """Stop calling a function that ``add_idle_listener`` registered.

        Args:
            listener: The same function. One that is not registered is ignored.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> def note():
            ...     print("nothing under way")
            >>> adapter.add_idle_listener(note)
            >>> adapter.remove_idle_listener(note)
            >>> adapter.close()
        """
        with self._condition, contextlib.suppress(ValueError):
            self._idle_listeners.remove(listener)

    def _idle_listeners_if_idle_locked(self) -> list[Callable[[], None]]:
        if any(self._active) or self._leased or self._broadcasting:
            return []
        return list(self._idle_listeners)

    def wait_event(self, timeout: float | None = None) -> Any | None:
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
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> print(adapter.wait_event(timeout=0.01))
            None
            >>> adapter.close()
        """
        timeout = validate_optional_thread_wait_seconds(
            timeout,
            name="wait_event timeout",
        )
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            with self._condition:
                if self._closed:
                    raise FerricStoreError("protocol pool is closed")
            event = self._take_available_event()
            if event is not None:
                return event
            if timeout == 0.0:
                return None
            self._event_ready.clear()
            with self._condition:
                if self._closed:
                    raise FerricStoreError("protocol pool is closed")
            event = self._take_available_event()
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
            if not self._event_ready.wait(wait_for) and deadline is not None:
                return None

    def _take_available_event(self) -> Any | None:
        checked: set[int] = set()
        while True:
            reserved = self._reserve_event_adapter(checked)
            if reserved is None:
                return None
            index, adapter = reserved
            checked.add(index)
            try:
                event = adapter.wait_event(timeout=0.0)
            finally:
                self._release_adapter(index)
            if event is not None:
                return event

    def _reserve_event_adapter(
        self,
        excluded: set[int],
    ) -> tuple[int, ProtocolAdapter] | None:
        with self._condition:
            if self._closed or self._session_waiters:
                return None
            for index, adapter in enumerate(self.adapters):
                if index in excluded or index in self._leased:
                    continue
                self._active[index] += 1
                return index, adapter
        return None

    def close(self) -> None:
        """Close every connection for good. A second call does nothing.

        Requests still under way end in an error. Finish your work first.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> adapter.close()
        """
        self._close_coordinator.run(self._close_once)

    def _close_once(self) -> None:
        with self._condition:
            if not self._closed:
                self._closed = True
                self._condition.notify_all()
        self._event_ready.set()
        pending = self._close_adapters.snapshot()

        def close_adapter(adapter: Any) -> None:
            _close_adapter_sync(adapter, self._event_listener)
            self._close_adapters.complete(adapter)

        close_resources_sync([partial(close_adapter, adapter) for adapter in pending])

    def pipeline(self, transaction: bool = False) -> ProtocolPipeline:
        """Collect commands and send them in one go.

        ``execute_batch`` does the same with a list you made yourself.

        Args:
            transaction: Only ``False``. ferricstore2 has no transactions.

        Returns:
            A :class:`ProtocolPipeline`.

        Raises:
            InvalidCommandError: ``transaction`` is ``True``.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> pipeline = adapter.pipeline()
            >>> for number in range(2):
            ...     mail = f"mail-{number}"
            ...     queued = pipeline.execute_command(
            ...         "FLOW.CREATE", mail, "TYPE", "mail", "STATE", "queued"
            ...     )
            >>> pipeline.execute()
            [b'OK', b'OK']
            >>> adapter.close()
        """
        if transaction:
            raise InvalidCommandError("protocol pipeline does not support transaction mode")
        return ProtocolPipeline(self)

    def execute_command(self, *args: Any) -> Any:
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
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> adapter.execute_command(
            ...     "FLOW.CREATE", "order-1", "TYPE", "order", "STATE", "queued"
            ... )
            b'OK'
            >>> flow = adapter.execute_command("FLOW.GET", "order-1")
            >>> flow[b"state"]
            b'queued'
            >>> adapter.close()
        """
        index, adapter = self._acquire_adapter()
        try:
            return adapter.execute_command(*args)
        finally:
            self._release_adapter(index)

    def execute_command_on_lane(self, args: tuple[Any, ...], lane_id: int) -> Any:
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
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> adapter.execute_command_on_lane(("PING",), 1)
            b'PONG'
            >>> adapter.close()
        """
        index, adapter = self._acquire_adapter()
        try:
            return adapter.execute_command_on_lane(args, lane_id)
        finally:
            self._release_adapter(index)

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
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> adapter.execute_prepared_command_on_lane(ping, 1)
            b'PONG'
            >>> adapter.close()
        """
        index, adapter = self._acquire_adapter()
        try:
            execute_prepared = getattr(adapter, "execute_prepared_command_on_lane", None)
            if callable(execute_prepared):
                return execute_prepared(prepared, lane_id)
            return adapter.execute_command_on_lane(prepared.args, lane_id)
        finally:
            self._release_adapter(index)

    def execute_command_with_trace(self, *args: Any) -> dict[str, Any]:
        """Send one command and learn where its time went.

        Use it when a command is slower than you expect: the trace tells waiting for the
        connection, sending and waiting for the server apart.

        Args:
            *args: The command's name, then its arguments.

        Returns:
            A dict with the answer as ``value`` and the times as ``trace``. ``trace["client"]``
            holds microseconds, such as ``request_total_us``. Read them with ``get``: one is missing
            when the answer came before the client had noted it.

        Raises:
            FerricStoreError: The server refused the command, or does not allow traces.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> answer = adapter.execute_command_with_trace("PING")
            >>> answer["value"], answer["trace"]["client"].get("encode_us", 0) >= 0
            (b'PONG', True)
            >>> adapter.close()
        """
        index, adapter = self._acquire_adapter()
        try:
            return adapter.execute_command_with_trace(*args)
        finally:
            self._release_adapter(index)

    def execute_command_with_trace_on_lane(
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
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> answer = adapter.execute_command_with_trace_on_lane(("PING",), 1)
            >>> answer["value"]
            b'PONG'
            >>> adapter.close()
        """
        index, adapter = self._acquire_adapter()
        try:
            return adapter.execute_command_with_trace_on_lane(args, lane_id)
        finally:
            self._release_adapter(index)

    def execute_prepared_command_with_trace_on_lane(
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
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> answer = adapter.execute_prepared_command_with_trace_on_lane(ping, 1)
            >>> answer["value"]
            b'PONG'
            >>> adapter.close()
        """
        index, adapter = self._acquire_adapter()
        try:
            execute_prepared = getattr(
                adapter,
                "execute_prepared_command_with_trace_on_lane",
                None,
            )
            if callable(execute_prepared):
                return cast(dict[str, Any], execute_prepared(prepared, lane_id))
            return adapter.execute_command_with_trace_on_lane(prepared.args, lane_id)
        finally:
            self._release_adapter(index)

    def submit_command(self, *args: Any) -> Future[Any]:
        """Send one command without waiting for its answer.

        Use it to have several commands under way from one thread: send them all, then collect
        the answers.

        Args:
            *args: The command's name, then its arguments.

        Returns:
            A ``concurrent.futures.Future``. Its ``result(timeout=...)`` waits for the answer and
            raises the error the command got.

        Raises:
            FerricStoreError: The connection is closed, or too many requests are under way.
            InvalidCommandError: The SDK could not read the command. Nothing was sent.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> waiting = [
            ...     adapter.submit_command(
            ...         "FLOW.CREATE", f"mail-{n}", "TYPE", "mail", "STATE", "queued"
            ...     )
            ...     for n in range(3)
            ... ]
            >>> [future.result(timeout=5) for future in waiting]
            [b'OK', b'OK', b'OK']
            >>> adapter.close()
        """
        return self._submit_tracked(lambda adapter: adapter.submit_command(*args))

    def submit_command_on_lane(
        self,
        args: tuple[Any, ...],
        lane_id: int,
    ) -> Future[Any]:
        """Send one command on a lane you choose, without waiting for its answer.

        A lane is one of the queues that share a connection: the server works through one lane
        in order, and through different lanes at the same time.
        The SDK uses this to route commands itself. In a program ``execute_command`` is enough.

        Args:
            args: The command and its arguments, as one tuple.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A ``concurrent.futures.Future``. Its ``result(timeout=...)`` waits for the answer and
            raises the error the command got.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> adapter.submit_command_on_lane(("PING",), 1).result(timeout=5)
            b'PONG'
            >>> adapter.close()
        """
        return self._submit_tracked(lambda adapter: adapter.submit_command_on_lane(args, lane_id))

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
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> adapter.submit_prepared_command_on_lane(ping, 1).result(timeout=5)
            b'PONG'
            >>> adapter.close()
        """
        return self._submit_tracked(
            lambda adapter: (
                adapter.submit_prepared_command_on_lane(prepared, lane_id)
                if callable(getattr(adapter, "submit_prepared_command_on_lane", None))
                else adapter.submit_command_on_lane(prepared.args, lane_id)
            )
        )

    def submit_commands(self, commands: list[tuple[Any, ...]]) -> list[Future[Any]]:
        """Send many commands in one go and get a future for each.

        Use it when different parts of your program wait for different answers.

        The commands usually travel as one request. Each future has the answer to its own
        command: when the server refuses one, only that future raises.

        Args:
            commands: The commands, each a tuple of its name and arguments.

        Returns:
            One ``concurrent.futures.Future`` for each command, in the same order. ``[]`` when
            there are none.

        Raises:
            FerricStoreError: The list is longer than ``max_batch_items``. Nothing was sent.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> order, mail = adapter.submit_commands(
            ...     [
            ...         ("FLOW.CREATE", "order-1", "TYPE", "order", "STATE", "queued"),
            ...         ("FLOW.CREATE", "mail-1", "TYPE", "mail", "STATE", "queued"),
            ...     ]
            ... )
            >>> order.result(timeout=5), mail.result(timeout=5)
            (b'OK', b'OK')
            >>> adapter.close()
        """
        index, adapter = self._acquire_adapter()
        try:
            futures = adapter.submit_commands(commands)
        except BaseException:
            self._release_adapter(index)
            raise
        self._track_futures(index, self._wire_futures(futures))
        return futures

    def submit_commands_on_lane(
        self,
        commands: list[tuple[Any, ...]],
        lane_id: int,
    ) -> list[Future[Any]]:
        """Send many commands on a lane you choose and get a future for each.

        A lane is one of the queues that share a connection: the server works through one lane
        in order, and through different lanes at the same time.
        The SDK uses this to route commands itself. In a program ``execute_command`` is enough.

        Args:
            commands: The commands, each a tuple of its name and arguments.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            One ``concurrent.futures.Future`` for each command, in the same order.

        Raises:
            FerricStoreError: The list is longer than ``max_batch_items``. Nothing was sent.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> [
            ...     future.result(5)
            ...     for future in adapter.submit_commands_on_lane([("PING",), ("PING",)], 1)
            ... ]
            [b'PONG', b'PONG']
            >>> adapter.close()
        """
        index, adapter = self._acquire_adapter()
        try:
            futures = adapter.submit_commands_on_lane(commands, lane_id)
        except BaseException:
            self._release_adapter(index)
            raise
        self._track_futures(index, self._wire_futures(futures))
        return futures

    def submit_prepared_commands_on_lane(
        self,
        prepared_commands: list[PreparedCommand],
        lane_id: int,
    ) -> list[Future[Any]]:
        """Send commands the SDK has already read on a lane you choose, and get a future for each.

        The SDK reads a command once and then uses it several times, for example to route it
        and to send it. In a program ``execute_command`` is enough.

        Args:
            prepared_commands: The commands as ``prepare_protocol_command`` returns them.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            One ``concurrent.futures.Future`` for each command, in the same order.

        Raises:
            FerricStoreError: The list is longer than ``max_batch_items``. Nothing was sent.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> [
            ...     future.result(5)
            ...     for future in adapter.submit_prepared_commands_on_lane([ping, ping], 1)
            ... ]
            [b'PONG', b'PONG']
            >>> adapter.close()
        """
        index, adapter = self._acquire_adapter()
        try:
            submit_prepared = getattr(adapter, "submit_prepared_commands_on_lane", None)
            futures = (
                submit_prepared(prepared_commands, lane_id)
                if callable(submit_prepared)
                else adapter.submit_commands_on_lane(
                    [prepared.args for prepared in prepared_commands],
                    lane_id,
                )
            )
        except BaseException:
            self._release_adapter(index)
            raise
        self._track_futures(index, self._wire_futures(futures))
        return futures

    def submit_batch(self, commands: list[tuple[Any, ...]]) -> Future[list[Any]]:
        """Send many commands in one go, without waiting, and get one future for all the answers.

        Args:
            commands: The commands, each a tuple of its name and arguments.

        Returns:
            A ``concurrent.futures.Future`` of the list of answers, in the same order. Its
            ``result()`` raises the first error, and the other commands were carried out all
            the same.

        Raises:
            FerricStoreError: The list is longer than ``max_batch_items``. Nothing was sent.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> answers = adapter.submit_batch([("PING",), ("PING",)])
            >>> answers.result(timeout=5)
            [b'PONG', b'PONG']
            >>> adapter.close()
        """
        return cast(
            Future[list[Any]],
            self._submit_tracked(lambda adapter: adapter.submit_batch(commands)),
        )

    def submit_prepared_batch_on_lane(
        self,
        prepared_commands: list[PreparedCommand],
        lane_id: int,
    ) -> Future[list[Any]]:
        """Send commands the SDK has already read on a lane you choose, and get one future for all.

        The SDK reads a command once and then uses it several times, for example to route it
        and to send it. In a program ``execute_command`` is enough.

        Args:
            prepared_commands: The commands as ``prepare_protocol_command`` returns them.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A ``concurrent.futures.Future`` of the list of answers, in the same order.

        Raises:
            FerricStoreError: The list is longer than ``max_batch_items``. Nothing was sent.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> adapter.submit_prepared_batch_on_lane([ping, ping], 1).result(timeout=5)
            [b'PONG', b'PONG']
            >>> adapter.close()
        """
        return cast(
            Future[list[Any]],
            self._submit_tracked(
                lambda adapter: (
                    adapter.submit_prepared_batch_on_lane(prepared_commands, lane_id)
                    if callable(getattr(adapter, "submit_prepared_batch_on_lane", None))
                    else adapter.submit_batch_on_lane(
                        [prepared.args for prepared in prepared_commands],
                        lane_id,
                    )
                )
            ),
        )

    def submit_batch_on_lane(
        self,
        commands: list[tuple[Any, ...]],
        lane_id: int,
    ) -> Future[list[Any]]:
        """Send many commands on a lane you choose, and get one future for all the answers.

        A lane is one of the queues that share a connection: the server works through one lane
        in order, and through different lanes at the same time.
        The SDK uses this to route commands itself. In a program ``execute_command`` is enough.

        Args:
            commands: The commands, each a tuple of its name and arguments.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A ``concurrent.futures.Future`` of the list of answers, in the same order.

        Raises:
            FerricStoreError: The list is longer than ``max_batch_items``. Nothing was sent.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> adapter.submit_batch_on_lane([("PING",), ("PING",)], 1).result(timeout=5)
            [b'PONG', b'PONG']
            >>> adapter.close()
        """
        return cast(
            Future[list[Any]],
            self._submit_tracked(lambda adapter: adapter.submit_batch_on_lane(commands, lane_id)),
        )

    def submit_mget(self, keys: Sequence[Any]) -> Future[Any]:
        """Read many keys without waiting for the answer.

        Legacy command, kept for compatibility: ferricstore2 does not support it.
        ``FlowClient.mget`` waits and runs the values through the codec.

        Args:
            keys: The keys. They must be on one shard: give them the same part in braces, such
                as ``"{shop}:a"``.

        Returns:
            A ``concurrent.futures.Future`` of the list of values, as ``bytes``, with ``None``
            for a key that does not exist.

        Raises:
            InvalidCommandError: The keys are on different shards.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> adapter.execute_command("MSET", "{shop}:open", "9", "{shop}:close", "18")
            b'OK'
            >>> adapter.submit_mget(["{shop}:open", "{shop}:close", "{shop}:lunch"]).result(
            ...     timeout=5
            ... )
            [b'9', b'18', None]
            >>> adapter.close()
        """
        return self._submit_tracked(lambda adapter: adapter.submit_mget(keys))

    def submit_mset_same_value(self, keys: Sequence[Any], value: Any) -> Future[Any]:
        """Write the same value to many keys without waiting for the answer.

        Legacy command, kept for compatibility: ferricstore2 does not support it. The value is
        sent once, whatever the number of keys. Use it to reset many counters.

        Args:
            keys: The keys. They must be on one shard: give them the same part in braces, such
                as ``"{shop}:a"``.
            value: The value, as text or ``bytes``.

        Returns:
            A ``concurrent.futures.Future`` of ``b"OK"``.

        Raises:
            InvalidCommandError: The keys are on different shards.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> counters = ["{shop}:visits", "{shop}:orders"]
            >>> adapter.submit_mset_same_value(counters, "0").result(timeout=5)
            b'OK'
            >>> adapter.execute_command("MGET", *counters)
            [b'0', b'0']
            >>> adapter.close()
        """
        return self._submit_tracked(lambda adapter: adapter.submit_mset_same_value(keys, value))

    def submit_mset_payload(self, payload: bytes) -> Future[Any]:
        """Send the bytes of an ``MSET`` that was built before, without waiting.

        Legacy command, kept for compatibility: ferricstore2 does not support it. For programs
        that send the same bytes often, such as a benchmark.

        Args:
            payload: The body of the command, from ``build_protocol_command``.

        Returns:
            A ``concurrent.futures.Future`` of ``b"OK"``.

        Raises:
            InvalidCommandError: The payload is not that of an ``MSET``, or its keys are on
                different shards.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> from ferricstore.protocol import build_protocol_command
            >>> payload = build_protocol_command(
            ...     "MSET", "{shop}:open", "9", "{shop}:close", "18"
            ... ).payload
            >>> adapter.submit_mset_payload(payload).result(timeout=5)
            b'OK'
            >>> adapter.close()
        """
        return self._submit_tracked(lambda adapter: adapter.submit_mset_payload(payload))

    def submit_mset_payload_on_lane(self, payload: bytes, lane_id: int) -> Future[Any]:
        """Send the bytes of an ``MSET`` that was built before on a lane you choose.

        Legacy command, kept for compatibility: ferricstore2 does not support it. For programs
        that send the same bytes often, such as a benchmark.

        Args:
            payload: The body of the command, from ``build_protocol_command``.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A ``concurrent.futures.Future`` of ``b"OK"``.

        Raises:
            InvalidCommandError: The payload is not that of an ``MSET``, or its keys are on
                different shards.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> from ferricstore.protocol import build_protocol_command
            >>> payload = build_protocol_command(
            ...     "MSET", "{shop}:open", "9", "{shop}:close", "18"
            ... ).payload
            >>> adapter.submit_mset_payload_on_lane(payload, 1).result(timeout=5)
            b'OK'
            >>> adapter.close()
        """
        return self._submit_tracked(
            lambda adapter: adapter.submit_mset_payload_on_lane(payload, lane_id)
        )

    def _submit_validated_mset_payload_on_lane(
        self,
        payload: bytes,
        lane_id: int,
    ) -> Future[Any]:
        return self._submit_tracked(
            lambda adapter: adapter._submit_validated_mset_payload_on_lane(payload, lane_id)
        )

    def submit_pipeline_payload(self, payload: bytes, count: int) -> Future[list[Any]]:
        """Send the bytes of a batch that was built before, without waiting.

        For the SDK's own benchmarks: no public function builds these bytes, and ferricstore2
        refuses them. Use ``submit_batch``, which builds and sends them in one call.

        Args:
            payload: The body of the batch.
            count: How many commands it holds.

        Returns:
            A ``concurrent.futures.Future`` of the list of answers, one for each command.

        Raises:
            InvalidCommandError: The payload is empty or not ``bytes``.

        Example:
            The same with ``submit_batch``:

            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> adapter.submit_batch([("PING",), ("PING",)]).result(timeout=5)
            [b'PONG', b'PONG']
            >>> adapter.close()
        """
        return cast(
            Future[list[Any]],
            self._submit_tracked(lambda adapter: adapter.submit_pipeline_payload(payload, count)),
        )

    def submit_pipeline_payload_on_lane(
        self,
        payload: bytes,
        count: int,
        lane_id: int,
    ) -> Future[list[Any]]:
        """Send the bytes of a batch that was built before on a lane you choose, without waiting.

        For the SDK's own benchmarks: no public function builds these bytes, and ferricstore2
        refuses them. Use ``submit_batch_on_lane``, which builds and sends them in one call.

        Args:
            payload: The body of the batch.
            count: How many commands it holds.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A ``concurrent.futures.Future`` of the list of answers, one for each command.

        Raises:
            InvalidCommandError: The payload is empty or not ``bytes``.

        Example:
            The same with ``submit_batch_on_lane``:

            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> adapter.submit_batch_on_lane([("PING",), ("PING",)], 1).result(timeout=5)
            [b'PONG', b'PONG']
            >>> adapter.close()
        """
        return cast(
            Future[list[Any]],
            self._submit_tracked(
                lambda adapter: adapter.submit_pipeline_payload_on_lane(payload, count, lane_id)
            ),
        )

    def submit_flow_many_payload(
        self, command: str, payload: bytes, count: int
    ) -> Future[list[Any]]:
        """Send the bytes of a Flow command for many Flows that was built before, without waiting.

        For programs that send the same bytes often, such as a benchmark.
        ``FlowClient.complete_many`` and its siblings are what a program usually
        needs.

        Args:
            command: ``FLOW.CREATE_MANY``, ``FLOW.COMPLETE_MANY``, ``FLOW.TRANSITION_MANY``,
                ``FLOW.RETRY_MANY``, ``FLOW.FAIL_MANY`` or ``FLOW.CANCEL_MANY``.
            payload: The body of the command, from ``build_protocol_command``.
            count: How many Flows it names.

        Returns:
            A ``concurrent.futures.Future`` of the list of answers, one for each Flow.

        Raises:
            InvalidCommandError: It is another command, or the payload is empty or not ``bytes``.

        Example:
            >>> import time
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> from ferricstore.protocol import build_protocol_command
            >>> made = client.create("mail-1", type="mail", partition_key="shop")
            >>> [job] = client.claim_flows("mail", worker="w1", partition_key="shop")
            >>> done = build_protocol_command(
            ...     *("FLOW.COMPLETE_MANY", "MIXED", "NOW", int(time.time() * 1000)),
            ...     *("INDEPENDENT", "true", "RETURN", "OK_ON_SUCCESS", "ITEMS"),
            ...     *(job.id, "shop", job.lease_token, job.fencing_token),
            ... )
            >>> adapter.submit_flow_many_payload("FLOW.COMPLETE_MANY", done.payload, 1).result(
            ...     timeout=5
            ... )
            [b'OK']
            >>> adapter.close()
        """
        return cast(
            Future[list[Any]],
            self._submit_tracked(
                lambda adapter: adapter.submit_flow_many_payload(command, payload, count)
            ),
        )

    def submit_flow_many_payload_on_lane(
        self,
        command: str,
        payload: bytes,
        count: int,
        lane_id: int,
    ) -> Future[list[Any]]:
        """Send the bytes of a command for many Flows that was built before, on a lane.

        For programs that send the same bytes often, such as a benchmark.

        Args:
            command: The command, as for ``submit_flow_many_payload``.
            payload: The body of the command, from ``build_protocol_command``.
            count: How many Flows it names.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A ``concurrent.futures.Future`` of the list of answers, one for each Flow.

        Raises:
            InvalidCommandError: It is another command, or the payload is empty or not ``bytes``.

        Example:
            >>> import time
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> from ferricstore.protocol import build_protocol_command
            >>> made = client.create("mail-1", type="mail", partition_key="shop")
            >>> [job] = client.claim_flows("mail", worker="w1", partition_key="shop")
            >>> done = build_protocol_command(
            ...     *("FLOW.COMPLETE_MANY", "MIXED", "NOW", int(time.time() * 1000)),
            ...     *("INDEPENDENT", "true", "RETURN", "OK_ON_SUCCESS", "ITEMS"),
            ...     *(job.id, "shop", job.lease_token, job.fencing_token),
            ... )
            >>> adapter.submit_flow_many_payload_on_lane(
            ...     "FLOW.COMPLETE_MANY", done.payload, 1, 1
            ... ).result(timeout=5)
            [b'OK']
            >>> adapter.close()
        """
        return cast(
            Future[list[Any]],
            self._submit_tracked(
                lambda adapter: adapter.submit_flow_many_payload_on_lane(
                    command,
                    payload,
                    count,
                    lane_id,
                )
            ),
        )

    def submit_flow_value_mget_payload(self, payload: bytes) -> Future[Any]:
        """Send the bytes of a ``FLOW.VALUE.MGET`` that was built before, without waiting.

        For programs that send the same bytes often, such as a benchmark.
        ``FlowClient.value_mget`` is what a program usually needs.

        Args:
            payload: The body of the command, from ``build_protocol_command``.

        Returns:
            A ``concurrent.futures.Future`` of the list of values, as ``bytes``.

        Raises:
            InvalidCommandError: The payload is empty or not ``bytes``.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> from ferricstore.protocol import build_protocol_command
            >>> stored = adapter.execute_command(
            ...     "FLOW.VALUE.PUT", b"1 Main St", "PARTITION", "shop"
            ... )
            >>> payload = build_protocol_command("FLOW.VALUE.MGET", stored[b"ref"]).payload
            >>> adapter.submit_flow_value_mget_payload(payload).result(timeout=5)
            [b'1 Main St']
            >>> adapter.close()
        """
        return self._submit_tracked(lambda adapter: adapter.submit_flow_value_mget_payload(payload))

    def submit_flow_value_mget_payload_on_lane(
        self,
        payload: bytes,
        lane_id: int,
    ) -> Future[Any]:
        """Send the bytes of a ``FLOW.VALUE.MGET`` that was built before on a lane you choose.

        For programs that send the same bytes often, such as a benchmark.

        Args:
            payload: The body of the command, from ``build_protocol_command``.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A ``concurrent.futures.Future`` of the list of values, as ``bytes``.

        Raises:
            InvalidCommandError: The payload is empty or not ``bytes``.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> from ferricstore.protocol import build_protocol_command
            >>> stored = adapter.execute_command(
            ...     "FLOW.VALUE.PUT", b"1 Main St", "PARTITION", "shop"
            ... )
            >>> payload = build_protocol_command("FLOW.VALUE.MGET", stored[b"ref"]).payload
            >>> adapter.submit_flow_value_mget_payload_on_lane(payload, 1).result(timeout=5)
            [b'1 Main St']
            >>> adapter.close()
        """
        return self._submit_tracked(
            lambda adapter: adapter.submit_flow_value_mget_payload_on_lane(payload, lane_id)
        )

    def _submit_tracked(
        self,
        submit: Callable[[ProtocolAdapter], Future[Any]],
    ) -> Future[Any]:
        index, adapter = self._acquire_adapter()
        try:
            future = submit(adapter)
        except BaseException:
            self._release_adapter(index)
            raise
        self._track_futures(index, self._wire_futures((future,)))
        return future

    def _track_futures(self, index: int, futures: Sequence[Future[Any]]) -> None:
        if not futures:
            self._release_adapter(index)
            return
        remaining = len(futures)
        lock = threading.Lock()

        def done(_future: Future[Any]) -> None:
            nonlocal remaining
            with lock:
                remaining -= 1
                release = remaining == 0
            if release:
                self._release_adapter(index)

        for future in futures:
            future.add_done_callback(done)

    @staticmethod
    def _wire_futures(futures: Sequence[Future[Any]]) -> list[Future[Any]]:
        sources: list[Future[Any]] = []
        seen: set[int] = set()
        for future in futures:
            raw_sources = getattr(future, "_ferricstore_sources", (future,))
            for source in raw_sources:
                if not isinstance(source, Future) or id(source) in seen:
                    continue
                seen.add(id(source))
                sources.append(source)
        return sources

    def subscribe_flow_wake(self, *args: Any, **kwargs: Any) -> Any:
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

                from ferricstore import ProtocolAdapterPool

                adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
                adapter.subscribe_flow_wake("order", state="queued", limit=10)
                event = adapter.wait_event(timeout=30)
        """
        with self._condition:
            while (self._leased or self._broadcasting) and not self._closed:
                self._condition.wait()
            if self._closed:
                raise FerricStoreError("protocol pool is closed")
            self._broadcasting = True
            adapters = list(self.adapters)
        try:
            replies = [adapter.subscribe_flow_wake(*args, **kwargs) for adapter in adapters]
            return replies[0] if len(replies) == 1 else replies
        finally:
            listeners: list[Callable[[], None]]
            with self._condition:
                self._broadcasting = False
                listeners = self._idle_listeners_if_idle_locked()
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

                from ferricstore import ProtocolAdapterPool

                adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
                adapter.register_flow_wake_subscription("order", state="queued", limit=10)
        """
        for adapter in self.adapters:
            adapter.register_flow_wake_subscription(*args, **kwargs)

    def execute_batch(self, commands: list[tuple[Any, ...]]) -> list[Any]:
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
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> adapter.execute_batch(
            ...     [
            ...         ("FLOW.CREATE", "mail-1", "TYPE", "mail", "STATE", "queued"),
            ...         ("FLOW.CREATE", "mail-2", "TYPE", "mail", "STATE", "queued"),
            ...     ]
            ... )
            [b'OK', b'OK']
            >>> adapter.close()
        """
        index, adapter = self._acquire_adapter()
        try:
            return adapter.execute_batch(commands)
        finally:
            self._release_adapter(index)

    def execute_batch_on_lane(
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
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> adapter.execute_batch_on_lane([("PING",), ("PING",)], 1)
            [b'PONG', b'PONG']
            >>> adapter.close()
        """
        index, adapter = self._acquire_adapter()
        try:
            return adapter.execute_batch_on_lane(commands, lane_id)
        finally:
            self._release_adapter(index)

    def execute_prepared_batch_on_lane(
        self,
        prepared_commands: list[PreparedCommand],
        lane_id: int,
    ) -> list[Any]:
        """Send commands the SDK has already read on a lane you choose, and wait for the answers.

        The SDK reads a command once and then uses it several times, for example to route it
        and to send it. In a program ``execute_command`` is enough.

        Args:
            prepared_commands: The commands as ``prepare_protocol_command`` returns them.
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            The answers, in the same order.

        Raises:
            FerricStoreError: The first command that failed, or the list is longer than
                ``max_batch_items``.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> from ferricstore.protocol_planning import prepare_protocol_command
            >>> ping = prepare_protocol_command(("PING",))
            >>> adapter.execute_prepared_batch_on_lane([ping, ping], 1)
            [b'PONG', b'PONG']
            >>> adapter.close()
        """
        index, adapter = self._acquire_adapter()
        try:
            execute_prepared = getattr(adapter, "execute_prepared_batch_on_lane", None)
            if callable(execute_prepared):
                return cast(list[Any], execute_prepared(prepared_commands, lane_id))
            return adapter.execute_batch_on_lane(
                [prepared.args for prepared in prepared_commands],
                lane_id,
            )
        finally:
            self._release_adapter(index)

    def acquire_session(self) -> _ProtocolAdapterSession:
        """Borrow one of the connections for you alone. Wait for one when all are in use.

        Some commands change the connection they run on: ``WATCH`` and ``MULTI``,
        ``SUBSCRIBE``. Send these on a session. The pool has one connection less until you close
        the session: with none left, everything else waits.

        Returns:
            A session with the methods of ``ProtocolAdapter``. ``close`` gives the connection
            back; ``invalidate`` before it makes the pool open a fresh one.

        Raises:
            FerricStoreError: The pool is closed.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> session = adapter.acquire_session()
            >>> session.execute_command("PING")
            b'PONG'
            >>> session.close()
            >>> adapter.close()
        """
        with self._condition:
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
                                return _ProtocolAdapterSession(self, index, self.adapters[index])
                    self._condition.wait()
            finally:
                self._session_waiters -= 1
                if self._session_waiters == 0:
                    self._event_ready.set()
                self._condition.notify_all()

    def acquire_dedicated_session(self) -> ProtocolAdapter:
        """Open another connection for you alone, outside the pool.

        Use it for something that lasts, such as a subscription: the pool keeps all of its own
        connections.

        Returns:
            A new ``ProtocolAdapter``. Close it when you are done.

        Raises:
            FerricStoreError: The pool is closed, or no server answered.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> session = adapter.acquire_dedicated_session()
            >>> session.execute_command("PING")
            b'PONG'
            >>> session.close()
            >>> adapter.close()
        """
        index, adapter = self._acquire_adapter()
        try:
            return adapter.acquire_session()
        finally:
            self._release_adapter(index)

    def acquire_session_on_lane(self, lane_id: int) -> ProtocolAdapter:
        """Open another connection for you alone that sends everything on one lane.

        A lane is one of the queues that share a connection: the server works through one lane
        in order, and through different lanes at the same time.
        The SDK uses this to route commands itself. In a program ``execute_command`` is enough.

        Args:
            lane_id: The lane, from ``route`` of a topology pool.

        Returns:
            A new ``ProtocolAdapter``. Close it when you are done.

        Raises:
            FerricStoreError: The pool is closed, or no server answered.

        Example:
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> session = adapter.acquire_session_on_lane(1)
            >>> session.execute_command("PING")
            b'PONG'
            >>> session.close()
            >>> adapter.close()
        """
        index, adapter = self._acquire_adapter()
        try:
            return adapter.acquire_session_on_lane(lane_id)
        finally:
            self._release_adapter(index)

    def acquire_session_for_key(self, _key: str | bytes) -> _ProtocolAdapterSession:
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
            >>> from ferricstore import ProtocolAdapterPool
            >>> adapter = ProtocolAdapterPool.from_url("ferric://127.0.0.1:6388", max_connections=2)
            >>> session = adapter.acquire_session_for_key("order-1")
            >>> session.close()
            >>> adapter.close()
        """
        return self.acquire_session()

    def _acquire_adapter(self) -> tuple[int, ProtocolAdapter]:
        with self._condition:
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
                self._condition.wait()

    def _release_adapter(self, index: int) -> None:
        listeners: list[Callable[[], None]]
        with self._condition:
            self._active[index] -= 1
            listeners = self._idle_listeners_if_idle_locked()
            self._condition.notify_all()
        _notify_event_listeners(listeners)

    def _release_session(self, index: int) -> None:
        listeners: list[Callable[[], None]]
        with self._condition:
            self._leased.discard(index)
            self._event_ready.set()
            listeners = self._idle_listeners_if_idle_locked()
            self._condition.notify_all()
        _notify_event_listeners(listeners)

    def _available_adapters(self) -> list[ProtocolAdapter]:
        with self._condition:
            return [
                adapter for index, adapter in enumerate(self.adapters) if index not in self._leased
            ]


class _ProtocolAdapterSession:
    requires_explicit_session = False

    def __init__(
        self,
        pool: ProtocolAdapterPool,
        index: int,
        adapter: ProtocolAdapter,
    ) -> None:
        self._pool = pool
        self._index = index
        self._adapter = adapter
        self._closed = False
        self._invalid = False
        self.client = self

    def invalidate(self) -> None:
        self._invalid = True

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            if self._invalid:
                invalidate = getattr(self._adapter, "invalidate", None)
                if callable(invalidate):
                    invalidate()
                else:
                    self._adapter.close()
        finally:
            self._pool._release_session(self._index)

    def __getattr__(self, name: str) -> Any:
        if self._closed:
            raise FerricStoreError("protocol session is closed")
        return getattr(self._adapter, name)


__all__ = [
    "ProtocolAdapterPool",
    "_ProtocolAdapterSession",
]
