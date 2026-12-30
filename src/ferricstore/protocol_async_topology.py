"""Async connections to every node of a group, with each command sent to the right one."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import time
from collections.abc import Callable, Mapping, Sequence
from functools import partial
from typing import Any, cast
from urllib.parse import urlparse

from ferricstore.batch_core import (
    batch_results,
    refused_batch_results,
    run_async_fanout,
)
from ferricstore.config_validation import (
    validate_optional_positive_int,
    validate_optional_thread_wait_seconds,
)
from ferricstore.errors import (
    FerricStoreError,
    InvalidCommandError,
    RequestOutcomeUnknownError,
)
from ferricstore.lifecycle_core import (
    AsyncCloseCoordinator,
    RetryableResourceSet,
    close_resources_async,
)
from ferricstore.protocol_async import (
    AsyncProtocolPipeline,
)
from ferricstore.protocol_async_endpoints import AsyncTopologyEndpointMixin
from ferricstore.protocol_async_topology_retry import AsyncTopologyRetryMixin
from ferricstore.protocol_commands import (
    build_protocol_command,  # noqa: F401 - historical monkeypatch seam
)
from ferricstore.protocol_common import (
    RoutingTopology,
    _async_adapter_outer_fanout_limit,
    _close_adapter_async,
    _command_name,
    _connection_endpoint_key,
    _endpoint_adapter_is_idle,
    _is_retryable_route_error,
    _protocol_connection_count,
)
from ferricstore.protocol_constants import (
    _ASYNC_ADAPTER_FANOUT_LIMIT,
    _CONTROL_OPCODES,
    _FLAG_TRACE,
    _TLS_SCHEMES,
)
from ferricstore.protocol_lifecycle import (
    DEFAULT_MAX_BATCH_ITEMS,
    PendingRequestCapacityError,
    check_batch_item_limit,
)
from ferricstore.protocol_planning import PreparedCommand
from ferricstore.topology_core import (
    ControlEndpointSelector,
    FlowWakeSubscriptionRegistry,
    RouteBatchPlan,
    RoutedBatchTarget,
    route_for_command,
    route_for_keys,
    validate_single_slot,
)
from ferricstore.topology_lifecycle import (
    AsyncSingleFlight,
    EndpointAdapterLease,
    EndpointAdapterLifecycle,
)
from ferricstore.topology_security import (
    TopologyEndpointTrust,
    TopologyRuntimeConfig,
    configured_seed_username,
    sanitize_url_for_scope,
    seed_urls_by_endpoint,
    validate_seed_credential_consistency,
    validate_topology_configuration,
)


class AsyncTopologyProtocolAdapterPool(
    AsyncTopologyRetryMixin,
    AsyncTopologyEndpointMixin,
):
    """Connections to every node of a group, with each command sent to the node responsible.

    It asks the server which node leads which part of the keys, and sends a command straight
    there: one hop less than through a node that passes it on. ``FlowClient.from_url`` with
    ``ha_routing=True`` makes one for you.

    The addresses the server gives must be reachable from where the program runs. When they
    are names inside a cluster only, use a plain adapter.

    Attributes:
        client: The pool itself. It lets the SDK treat all adapters alike.
        topology: Which node leads what: a :class:`RoutingTopology`.
        seed_urls: The addresses you gave.
        endpoint_policy: Which learned addresses it trusts.
        endpoint_validator: Your own check of an address, or ``None``.
        warm_connections: Whether it connects to every node as soon as it knows them.
        max_batch_items: The most commands in one batch.
        requires_explicit_session: Always ``True``: commands that belong to one connection,
            such as ``WATCH``, need ``acquire_session_for_key``.
        supports_concurrent_fanout: Always ``True``: it may be used for several requests at
            once.

    Example:
        >>> from ferricstore import AsyncTopologyProtocolAdapterPool
        >>> adapter = AsyncTopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
        >>> await adapter.execute_command(
        ...     "FLOW.CREATE", "order-1", "TYPE", "order", "STATE", "queued"
        ... )
        b'OK'
        >>> len(adapter.topology.slots)
        1024
        >>> await adapter.close()
    """

    client: AsyncTopologyProtocolAdapterPool
    requires_explicit_session = True
    supports_concurrent_fanout = True
    _supports_native_flow_query_options = True

    def __init__(
        self,
        urls: Sequence[str],
        *,
        endpoint_policy: str | tuple[str, Sequence[str]] = "seed_hosts",
        trusted_hosts: Sequence[str] | None = None,
        endpoint_validator: Callable[[Mapping[str, Any]], bool | None] | None = None,
        warm_connections: bool = False,
        **kwargs: Any,
    ) -> None:
        """Describe a group of nodes. The first command asks who leads what.

        Args:
            urls: The addresses of some nodes. One that answers is enough: it names the others.
            endpoint_policy: Which addresses to trust that the server names, because the
                password goes there. ``"seed_hosts"`` is the default: the nodes in ``urls`` and
                ``trusted_hosts``. ``"none"``: only the nodes in ``urls``. ``("allow_hosts",
                [...])``: these host names. ``"any"``: all; for tests only.
            trusted_hosts: More host names to trust.
            endpoint_validator: Your own check. It gets the address as a dict; ``False`` refuses
                it.
            warm_connections: ``True`` connects to every node at once instead of at the first
                command for it.
            **kwargs: ``max_connections`` for each node, 1 when left out, and every option of
                ``AsyncProtocolAdapter``.

        Raises:
            ValueError: ``urls`` is empty or not valid, or two of them name one node with
                different passwords.
            TypeError: An option has the wrong type.
        """
        if not urls:
            raise ValueError("AsyncTopologyProtocolAdapterPool requires at least one seed URL")
        validate_topology_configuration(urls, endpoint_policy)
        runtime_config = TopologyRuntimeConfig.build(
            warm_connections=warm_connections,
            trusted_hosts=trusted_hosts,
            endpoint_validator=endpoint_validator,
            tls=kwargs.get("tls", False),
        )
        self.seed_urls = list(urls)
        self.client = self
        self.endpoint_policy = endpoint_policy
        self.endpoint_validator = runtime_config.endpoint_validator
        self.warm_connections = runtime_config.warm_connections
        self._max_connections = _protocol_connection_count(kwargs.pop("max_connections", 1))
        self._tls = runtime_config.tls or any(
            urlparse(url).scheme.lower() in _TLS_SCHEMES for url in self.seed_urls
        )
        self.max_batch_items = validate_optional_positive_int(
            kwargs.get("max_batch_items", DEFAULT_MAX_BATCH_ITEMS),
            name="max_batch_items",
        )
        self._adapter_kwargs = dict(kwargs)
        validate_seed_credential_consistency(self.seed_urls, self._adapter_kwargs)
        self._seed_urls_by_endpoint = seed_urls_by_endpoint(self.seed_urls)
        self._seed_endpoint_keys = set(self._seed_urls_by_endpoint)
        self._endpoint_trust = TopologyEndpointTrust(
            policy=endpoint_policy,
            seed_endpoint_keys=self._seed_endpoint_keys,
            trusted_hosts=runtime_config.trusted_hosts,
            tls=self._tls,
            validator=runtime_config.endpoint_validator,
        )
        self._trusted_hosts = set(self._endpoint_trust.trusted_hosts)
        self._endpoint_lifecycle = EndpointAdapterLifecycle[tuple[str, int]](
            is_idle=_endpoint_adapter_is_idle
        )
        self._adapters = self._endpoint_lifecycle.active
        self._retired_adapters = self._endpoint_lifecycle.retired
        self._topology_generation = 0
        self._lock = asyncio.Lock()
        self._closed = False
        self._close_coordinator = AsyncCloseCoordinator()
        self._refresh_singleflight = AsyncSingleFlight[RoutingTopology]()
        self._close_adapters_snapshot: list[Any] | None = None
        self._cleanup_adapters = RetryableResourceSet(())
        self._event_ready = asyncio.Event()
        self._event_listener = self._event_ready.set
        self._event_poll_fallback = False
        self._subscription_registry = FlowWakeSubscriptionRegistry()
        self._subscription_update_lock = asyncio.Lock()
        self._subscription_generation = 0
        self._control_endpoints = ControlEndpointSelector(self.seed_urls)
        self._cleanup_tasks: set[asyncio.Task[None]] = set()
        self._cleanup_tasks_by_adapter: dict[int, asyncio.Task[None]] = {}
        self._cleanup_retry_requested: set[int] = set()
        self._warm_semaphore = asyncio.Semaphore(_ASYNC_ADAPTER_FANOUT_LIMIT)
        self.topology = RoutingTopology.empty()

    @property
    def events(self) -> list[Any]:
        """The events that arrived and that no ``wait_event`` has taken yet, oldest first."""
        events: list[Any] = []
        for adapter in list(self._adapters.values()):
            events.extend(getattr(adapter, "events", []))
        return events

    @property
    def username(self) -> str | None:
        """The configured username shared across this topology pool's endpoints, if any."""
        configured = configured_seed_username(self.seed_urls, getattr(self, "_adapter_kwargs", {}))
        if configured is not None:
            return configured
        for adapter in list(getattr(self, "_adapters", {}).values()):
            user = getattr(adapter, "username", None)
            if isinstance(user, str) and user:
                return user
        return None

    @property
    def _server_clock_sample(self) -> tuple[int, int, int] | None:
        newest: tuple[int, int, int] | None = None
        for adapter in list(getattr(self, "_adapters", {}).values()):
            sample = getattr(adapter, "_server_clock_sample", None)
            if sample is not None and (newest is None or sample[1] > newest[1]):
                newest = sample
        return newest

    @property
    def backpressure_scope(self) -> Any:
        """What names the server and user, so that clients of the same one slow down together."""
        return (
            "async-topology-protocol",
            tuple(sorted(sanitize_url_for_scope(url) for url in self.seed_urls)),
        )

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
            >>> from ferricstore import AsyncTopologyProtocolAdapterPool
            >>> adapter = AsyncTopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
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
                raise FerricStoreError("protocol topology pool is closed")
            event = await self._take_event()
            if event is not None:
                return event
            if timeout == 0.0:
                return None
            self._event_ready.clear()
            if self._closed:
                raise FerricStoreError("protocol topology pool is closed")
            event = await self._take_event()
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

    async def _take_event(self) -> Any | None:
        lifecycle = getattr(self, "_endpoint_lifecycle", None)
        leases: list[EndpointAdapterLease[tuple[str, int]]] = []
        if lifecycle is None:
            adapters = list(self._adapters.values())
        else:
            for key, adapter in self._adapters.items():
                lease = lifecycle.acquire(key, adapter)
                if lease is not None:
                    leases.append(lease)
            adapters = [lease.adapter for lease in leases]
        try:
            for adapter in adapters:
                wait_event = getattr(adapter, "wait_event", None)
                if not callable(wait_event):
                    continue
                event = wait_event(timeout=0.0)
                if inspect.isawaitable(event):
                    event = await event
                if event is not None:
                    return event
            return None
        finally:
            for lease in reversed(leases):
                self._release_adapter_lease(lease)

    async def close(self) -> None:
        """Close every connection for good. A second call does nothing.

        Requests still under way end in an error. Finish your work first.

        Example:
            >>> from ferricstore import AsyncTopologyProtocolAdapterPool
            >>> adapter = AsyncTopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> await adapter.close()
        """
        coordinator = getattr(self, "_close_coordinator", None)
        if coordinator is None:
            coordinator = AsyncCloseCoordinator()
            self._close_coordinator = coordinator
        await coordinator.run(self._close_once)

    async def _close_once(self) -> None:
        async with self._lock:
            adapters = getattr(self, "_close_adapters_snapshot", None)
            if adapters is None:
                self._closed = True
                lifecycle = getattr(self, "_endpoint_lifecycle", None)
                if lifecycle is not None:
                    owned = lifecycle.drain()
                else:
                    retired = getattr(self, "_retired_adapters", {})
                    owned = [
                        *self._adapters.values(),
                        *(adapter for adapter, _generation in retired.values()),
                    ]
                    self._adapters.clear()
                    retired.clear()
                cleanup_adapters = getattr(self, "_cleanup_adapters", None)
                if cleanup_adapters is None:
                    cleanup_adapters = RetryableResourceSet(owned)
                    self._cleanup_adapters = cleanup_adapters
                else:
                    for adapter in owned:
                        cleanup_adapters.add(adapter)
            cleanup_tasks = list(self._cleanup_tasks)
        self._event_ready.set()

        if cleanup_tasks:
            await asyncio.gather(*cleanup_tasks, return_exceptions=True)

        async with self._lock:
            adapters = getattr(self, "_close_adapters_snapshot", None)
            if adapters is None:
                adapters = list(self._cleanup_adapters.snapshot())
                self._close_adapters_snapshot = adapters
            adapters = list(adapters)

        async def close_adapter(adapter: Any) -> None:
            await _close_adapter_async(adapter, self._event_listener)
            self._cleanup_adapters.complete(adapter)
            async with self._lock:
                snapshot = self._close_adapters_snapshot
                if snapshot is not None:
                    snapshot[:] = [candidate for candidate in snapshot if candidate is not adapter]

        error: BaseException | None = None
        try:
            await close_resources_async(
                [partial(close_adapter, adapter) for adapter in adapters],
                max_concurrency=_async_adapter_outer_fanout_limit(adapters),
            )
        except BaseException as exc:
            error = exc
        if error is not None:
            raise error

    async def acquire_session(self) -> Any:
        """Open another connection for you alone, to any node.

        For commands that belong to one connection and name no key, such as ``SUBSCRIBE``. For a
        transaction use ``acquire_session_for_keys``.

        Returns:
            A session with the methods of ``AsyncProtocolAdapter``. Close it when you are done.

        Raises:
            FerricStoreError: The pool is closed, or no node answered.

        Example:
            >>> from ferricstore import AsyncTopologyProtocolAdapterPool
            >>> adapter = AsyncTopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> session = await adapter.acquire_session()
            >>> await session.execute_command("PING")
            b'PONG'
            >>> await session.close()
            >>> await adapter.close()
        """
        if self._closed:
            raise FerricStoreError("protocol topology pool is closed")
        adapter = self._control_adapter()
        acquire_session = getattr(adapter, "acquire_session", None)
        if not callable(acquire_session):
            raise FerricStoreError("protocol adapter does not support affine sessions")
        session = acquire_session()
        if inspect.isawaitable(session):
            session = await session
        return session

    async def acquire_session_for_key(self, key: str | bytes) -> Any:
        """Open another connection for you alone, to the node that leads a key.

        Args:
            key: The key, or a Flow's partition.

        Returns:
            A session with the methods of ``AsyncProtocolAdapter``. Close it when you are done.

        Raises:
            FerricStoreError: The pool is closed, or the node did not answer.

        Example:
            >>> from ferricstore import AsyncTopologyProtocolAdapterPool
            >>> adapter = AsyncTopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> session = await adapter.acquire_session_for_key("shop")
            >>> await session.execute_command("PING")
            b'PONG'
            >>> await session.close()
            >>> await adapter.close()
        """
        return await self.acquire_session_for_keys((key,))

    async def acquire_session_for_keys(self, keys: Sequence[str | bytes]) -> Any:
        """Open another connection for you alone, to the node that leads all of some keys.

        Use it for a transaction over several keys.

        Args:
            keys: The keys. Give them the same part in braces, such as ``"{ann}:cart"``, so that
                one node leads them all. An empty list means any node.

        Returns:
            A session with the methods of ``AsyncProtocolAdapter``. Close it when you are done.

        Raises:
            InvalidCommandError: The keys are on different shards.
            FerricStoreError: The pool is closed, or the node did not answer.

        Example:
            >>> from ferricstore import AsyncTopologyProtocolAdapterPool
            >>> adapter = AsyncTopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> session = await adapter.acquire_session_for_keys(["{ann}:cart", "{ann}:orders"])
            >>> await session.execute_command("PING")
            b'PONG'
            >>> await session.close()
            >>> await adapter.close()
        """
        key = validate_single_slot(keys, slot_for_key=RoutingTopology.slot_for_key)
        if key is None:
            return await self.acquire_session()
        route = await self.route(key)
        lease: EndpointAdapterLease[tuple[str, int]] | None = None
        try:
            lease = self._leased_adapter_for_endpoint(route["endpoint"])
            adapter = lease.adapter
            acquire_session = getattr(adapter, "acquire_session_on_lane", None)
            if callable(acquire_session):
                session = acquire_session(int(route["lane_id"]))
                if inspect.isawaitable(session):
                    session = await session
                return session
            acquire_session = getattr(adapter, "acquire_session", None)
            if not callable(acquire_session):
                raise FerricStoreError("protocol adapter does not support affine sessions")
            session = acquire_session()
            if inspect.isawaitable(session):
                session = await session
            return session
        except Exception as exc:
            if _is_retryable_route_error(exc):
                with contextlib.suppress(Exception):
                    await self.refresh_topology()
            raise
        finally:
            if lease is not None:
                self._release_adapter_lease(lease)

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
            >>> from ferricstore import AsyncTopologyProtocolAdapterPool
            >>> adapter = AsyncTopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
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

    async def refresh_topology(self) -> RoutingTopology:
        """Ask the servers again which node leads what.

        The pool does this by itself after an error that says the layout has changed. Calls at the
        same time share one request.

        Returns:
            The new :class:`RoutingTopology`.

        Raises:
            FerricStoreError: The pool is closed, or no node answered.

        Example:
            >>> from ferricstore import AsyncTopologyProtocolAdapterPool
            >>> adapter = AsyncTopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> layout = await adapter.refresh_topology()
            >>> len(layout.slots)
            1024
            >>> await adapter.close()
        """
        singleflight = getattr(self, "_refresh_singleflight", None)
        if singleflight is None:
            singleflight = AsyncSingleFlight[RoutingTopology]()
            self._refresh_singleflight = singleflight
        return await singleflight.run(self._refresh_topology_once)

    async def _refresh_topology_once(self) -> RoutingTopology:
        last_error: BaseException | None = None
        async with self._lock:
            if self._closed:
                raise FerricStoreError("protocol topology pool is closed")
            candidate_urls = self._refresh_candidate_urls()
        for url in candidate_urls:
            try:
                adapter = self._adapter_for_url(url)
                topology = RoutingTopology.build(await adapter.execute_command("SHARDS"))
                async with self._lock:
                    if self._closed:
                        raise FerricStoreError("protocol topology pool is closed")
                    self._install_topology(topology)
                    self._control_endpoints.mark_success(url)
                self._schedule_retained_adapter_cleanup()
                if self.warm_connections:
                    await run_async_fanout(
                        tuple(topology.endpoints.values()),
                        self._safe_warm_endpoint,
                        concurrent=True,
                    )
                return topology
            except Exception as exc:
                last_error = exc
                continue
        raise FerricStoreError("no FerricStore topology endpoint reachable", raw=last_error)

    async def route(self, key: str | bytes) -> dict[str, Any]:
        """Tell which node leads a key.

        Use it to find out why commands for one key are slow, or which node to look at.

        Args:
            key: The key, or a Flow's partition.

        Returns:
            A dict with ``slot``, ``shard``, ``lane_id``, ``leader_node`` and ``endpoint``, a dict
            with the ``host`` and ``native_port``.

        Raises:
            FerricStoreError: The pool is closed, no node answered, or the node's address is not
                trusted.

        Example:
            >>> from ferricstore import AsyncTopologyProtocolAdapterPool
            >>> adapter = AsyncTopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> route = await adapter.route("shop")
            >>> route["endpoint"]["host"]
            '127.0.0.1'
            >>> await adapter.close()
        """
        if self._closed:
            raise FerricStoreError("protocol topology pool is closed")
        if not self.topology.endpoints:
            await self.refresh_topology()
        route = self.topology.route_key(key)
        self._validate_endpoint(route["endpoint"])
        return route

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
            >>> from ferricstore import AsyncTopologyProtocolAdapterPool
            >>> adapter = AsyncTopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> answer = await adapter.execute_command_with_trace("PING")
            >>> answer["value"], answer["trace"]["client"].get("encode_us", 0) >= 0
            (b'PONG', True)
            >>> await adapter.close()
        """
        route_data = await self._route_data(args)
        if route_data is None:
            return cast(
                dict[str, Any],
                await self._execute_control_method("execute_command_with_trace", args),
            )

        prepared, route = route_data
        command = prepared.command
        lease: EndpointAdapterLease[tuple[str, int]] | None = None
        try:
            lease = self._leased_adapter_for_endpoint(route["endpoint"])
            adapter = lease.adapter
            execute_prepared = getattr(
                adapter,
                "execute_prepared_command_with_trace_on_lane",
                None,
            )
            if callable(execute_prepared):
                result = execute_prepared(prepared, int(route["lane_id"]))
                return cast(
                    dict[str, Any],
                    await result if inspect.isawaitable(result) else result,
                )
            execute_on_lane = getattr(adapter, "execute_command_with_trace_on_lane", None)
            if callable(execute_on_lane):
                result = execute_on_lane(args, int(route["lane_id"]))
                return cast(
                    dict[str, Any],
                    await result if inspect.isawaitable(result) else result,
                )
            if not hasattr(adapter, "_request"):
                execute_with_trace = getattr(adapter, "execute_command_with_trace", None)
                if callable(execute_with_trace):
                    return cast(dict[str, Any], await execute_with_trace(*args))
                return {"value": await adapter.execute_command(*args), "trace": {}}
            await self._ensure_legacy_adapter_connected(adapter)
            request_on_lane = getattr(adapter, "_request_on_lane", adapter._request)
            response = await request_on_lane(
                command.opcode,
                int(route["lane_id"]),
                command.payload,
                command.flags | _FLAG_TRACE,
            )
            return {"value": adapter._response_value(response), "trace": response.trace or {}}
        except Exception as exc:
            if _is_retryable_route_error(exc):
                with contextlib.suppress(Exception):
                    await self.refresh_topology()
            raise
        finally:
            if lease is not None:
                self._release_adapter_lease(lease)

    async def execute_batch(self, commands: list[tuple[Any, ...]]) -> list[Any]:
        """Send many commands in one go, each to the node that is responsible for its key.

        The pool splits the list by node and sends the parts at the same time, so commands for
        different keys may be carried out in another order. The commands are not one
        transaction: when one fails, others are carried out all the same.

        Args:
            commands: The commands, each a tuple of its name and arguments.

        Returns:
            The answers, in the order of ``commands``. ``[]`` when there are none.

        Raises:
            FerricStoreError: A command failed, or the list is longer than
                ``max_batch_items``, and then nothing was sent.
            RequestOutcomeUnknownError: The connection was lost, or ``timeout`` passed, after the
                command was sent. It may have been carried out: look before you send it again.

        Example:
            >>> from ferricstore import AsyncTopologyProtocolAdapterPool
            >>> adapter = AsyncTopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> await adapter.execute_batch(
            ...     [
            ...         ("FLOW.CREATE", "mail-1", "TYPE", "mail", "STATE", "queued"),
            ...         ("FLOW.CREATE", "mail-2", "TYPE", "mail", "STATE", "queued"),
            ...     ]
            ... )
            [b'OK', b'OK']
            >>> await adapter.close()
        """
        return await self._execute_batch(commands, ordered=False)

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
            >>> from ferricstore import AsyncTopologyProtocolAdapterPool
            >>> adapter = AsyncTopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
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
        return await self._execute_batch(commands, ordered=True)

    async def _execute_batch(
        self,
        commands: list[tuple[Any, ...]],
        *,
        ordered: bool,
    ) -> list[Any]:
        if not commands:
            return []

        async def execute_group(
            target: RoutedBatchTarget[Any],
            group_commands: list[PreparedCommand],
        ) -> list[Any]:
            execute_prepared = (
                getattr(target.adapter, "execute_prepared_batch_on_lane", None)
                if target.lane_id is not None
                else None
            )
            if callable(execute_prepared):
                values = execute_prepared(
                    group_commands,
                    target.lane_id,
                    ordered=ordered,
                )
                if inspect.isawaitable(values):
                    values = await values
                return list(values)
            raw_commands = [prepared.args for prepared in group_commands]
            execute_batch = None
            if target.lane_id is not None:
                method_name = (
                    "execute_batch_ordered_on_lane" if ordered else "execute_batch_on_lane"
                )
                execute_batch = getattr(target.adapter, method_name, None)
            if callable(execute_batch):
                values = execute_batch(raw_commands, target.lane_id)
                if inspect.isawaitable(values):
                    values = await values
                return list(values)
            method_name = "execute_batch_ordered" if ordered else "execute_batch"
            execute_batch = getattr(target.adapter, method_name, None)
            if callable(execute_batch):
                values = execute_batch(raw_commands)
                if inspect.isawaitable(values):
                    values = await values
                return list(values)
            values_list: list[Any] = []
            for args in raw_commands:
                try:
                    values_list.append(await target.adapter.execute_command(*args))
                except RequestOutcomeUnknownError:
                    raise
                except FerricStoreError as error:
                    values_list.append(error)
            return batch_results(values_list)

        async def execute_planned_group(group: Any) -> list[Any]:
            try:
                return await execute_group(group.target, group.commands)
            except FerricStoreError as error:
                if (
                    error.results is None
                    and len(group.commands) == 1
                    and not isinstance(error, RequestOutcomeUnknownError)
                ):
                    return [error]
                return refused_batch_results(error, len(group.commands))

        leases: list[EndpointAdapterLease[tuple[str, int]]] = []
        try:
            routed_commands, leases = await self._prepare_routed_batch(commands)
            plan = RouteBatchPlan.build(
                routed_commands,
                group_key=lambda target: (id(target.adapter), target.lane_id),
            )
            group_values = await run_async_fanout(
                plan.groups,
                execute_planned_group,
                concurrent=True,
            )
            return batch_results(plan.merge(group_values))
        except Exception as exc:
            if _is_retryable_route_error(exc):
                with contextlib.suppress(Exception):
                    await self.refresh_topology()
            raise
        finally:
            for lease in reversed(leases):
                self._release_adapter_lease(lease)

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

                from ferricstore import AsyncTopologyProtocolAdapterPool

                adapter = AsyncTopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
                await adapter.subscribe_flow_wake("order", state="queued", limit=10)
                event = await adapter.wait_event(timeout=30)
        """
        update_lock = getattr(self, "_subscription_update_lock", None)
        if update_lock is None:
            update_lock = asyncio.Lock()
            self._subscription_update_lock = update_lock
        async with update_lock:
            if self._closed:
                raise FerricStoreError("protocol topology pool is closed")
            self._subscription_registry.remember(args, kwargs)
            self._subscription_generation = int(getattr(self, "_subscription_generation", 0)) + 1
            adapters = list(self._adapters.values()) or [self._control_adapter()]
            adapters = [
                adapter
                for adapter in adapters
                if callable(getattr(adapter, "subscribe_flow_wake", None))
            ]

            async def subscribe(adapter: Any) -> Any:
                subscribe = getattr(adapter, "subscribe_flow_wake", None)
                if not callable(subscribe):
                    return None
                result = subscribe(*args, **kwargs)
                return await result if inspect.isawaitable(result) else result

            replies = await run_async_fanout(
                adapters,
                subscribe,
                concurrent=True,
                max_concurrency=_async_adapter_outer_fanout_limit(adapters),
            )
            return replies[0] if len(replies) == 1 else replies

    async def _execute_protocol_command(
        self,
        adapter: Any,
        prepared: PreparedCommand,
        lane_id: int,
    ) -> Any:
        execute_prepared = getattr(adapter, "execute_prepared_command_on_lane", None)
        if callable(execute_prepared):
            result = execute_prepared(prepared, int(lane_id))
            return await result if inspect.isawaitable(result) else result
        args = prepared.args
        command = prepared.command
        execute_on_lane = getattr(adapter, "execute_command_on_lane", None)
        if callable(execute_on_lane):
            result = execute_on_lane(args, int(lane_id))
            return await result if inspect.isawaitable(result) else result
        if not hasattr(adapter, "_request") or not hasattr(adapter, "_response_value"):
            return await adapter.execute_command(*args)
        await self._ensure_legacy_adapter_connected(adapter)
        request_on_lane = getattr(adapter, "_request_on_lane", adapter._request)
        response = await request_on_lane(
            command.opcode,
            int(lane_id),
            command.payload,
            command.flags,
        )
        return adapter._response_value(response)

    @staticmethod
    async def _ensure_legacy_adapter_connected(adapter: Any) -> None:
        if getattr(adapter, "_request_ensures_connection", False):
            return
        ensure_connected = getattr(adapter, "_ensure_connected", None)
        if not callable(ensure_connected):
            return
        result = ensure_connected()
        if inspect.isawaitable(result):
            await result

    async def _route_data(
        self, args: tuple[Any, ...]
    ) -> tuple[PreparedCommand, dict[str, Any]] | None:
        if not args:
            return None
        prepared = self._prepare_routed_command(args)
        route = await self._route_prepared(prepared)
        return None if route is None else (prepared, route)

    async def _route_prepared(self, prepared: PreparedCommand) -> dict[str, Any] | None:
        command = prepared.command
        decision = route_for_command(
            prepared.args,
            opcode=command.opcode,
            payload=command.payload,
            control_opcodes=_CONTROL_OPCODES,
            command_name=_command_name,
            slot_for_key=RoutingTopology.slot_for_key,
        )
        key = decision.require_routable_key()
        if key is None:
            return None
        route = dict(await self.route(key))
        route["_sdk_generation"] = self._topology_generation
        return route

    async def _prepare_routed_batch(
        self,
        commands: Sequence[tuple[Any, ...]],
    ) -> tuple[
        list[tuple[RoutedBatchTarget[Any], PreparedCommand]],
        list[EndpointAdapterLease[tuple[str, int]]],
    ]:
        try:
            check_batch_item_limit(len(commands), self.max_batch_items)
        except PendingRequestCapacityError as exc:
            raise FerricStoreError(str(exc)) from exc
        prepared_commands = [self._prepare_routed_command(args) for args in commands]
        while True:
            generation = self._topology_generation
            routed_commands: list[tuple[RoutedBatchTarget[Any], PreparedCommand]] = []
            leases: list[EndpointAdapterLease[tuple[str, int]]] = []
            leases_by_endpoint: dict[tuple[str, int], EndpointAdapterLease[tuple[str, int]]] = {}
            try:
                for prepared in prepared_commands:
                    route = await self._route_prepared(prepared)
                    if route is None:
                        target = RoutedBatchTarget(self._control_adapter(), None)
                    elif int(route["_sdk_generation"]) != generation:
                        break
                    else:
                        key = _connection_endpoint_key(route["endpoint"], tls=self._tls)
                        lease = leases_by_endpoint.get(key)
                        if lease is None:
                            lease = self._leased_adapter_for_endpoint(route["endpoint"])
                            leases_by_endpoint[key] = lease
                            leases.append(lease)
                        target = RoutedBatchTarget(lease.adapter, int(route["lane_id"]))
                    routed_commands.append((target, prepared))
                if (
                    len(routed_commands) == len(prepared_commands)
                    and generation == self._topology_generation
                ):
                    return routed_commands, leases
            except BaseException:
                for lease in reversed(leases):
                    self._release_adapter_lease(lease)
                raise
            for lease in reversed(leases):
                self._release_adapter_lease(lease)

    def _single_shard_key(self, keys: Sequence[Any]) -> str | bytes | None:
        decision = route_for_keys(keys, slot_for_key=RoutingTopology.slot_for_key)
        return decision.require_routable_key()

    async def _adapter_for_command(self, args: tuple[Any, ...]) -> Any:
        route_data = await self._route_data(args)
        if route_data is None:
            return self._control_adapter()
        return self._adapter_for_endpoint(route_data[1]["endpoint"])

    async def _batch_target_for_command(
        self,
        args: tuple[Any, ...],
    ) -> RoutedBatchTarget[Any]:
        route_data = await self._route_data(args)
        if route_data is None:
            return RoutedBatchTarget(self._control_adapter(), None)
        route = route_data[1]
        return RoutedBatchTarget(
            self._adapter_for_endpoint(route["endpoint"]),
            int(route["lane_id"]),
        )


__all__ = [
    "AsyncTopologyProtocolAdapterPool",
]
