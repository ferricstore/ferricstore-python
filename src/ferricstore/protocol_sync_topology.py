"""Connections to every node of a group, with each command sent to the right one."""

from __future__ import annotations

import contextlib
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import Future
from functools import partial
from typing import Any, cast
from urllib.parse import urlparse

from ferricstore.batch_core import (
    SyncFanoutExecutor,
    batch_results,
    refused_batch_results,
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
    RetryableResourceSet,
    SyncCloseCoordinator,
    close_resources_sync,
    try_set_future_exception,
    try_set_future_result,
)
from ferricstore.protocol_commands import (
    build_protocol_command,  # noqa: F401 - historical monkeypatch seam
)
from ferricstore.protocol_common import (
    RoutingTopology,
    _close_adapter_sync,
    _endpoint_adapter_is_idle,
    _is_retryable_route_error,
    _protocol_connection_count,
    _set_wire_future_sources,
    _unique_adapters,
)
from ferricstore.protocol_constants import (
    _FLAG_TRACE,
    _TLS_SCHEMES,
)
from ferricstore.protocol_lifecycle import (
    DEFAULT_MAX_BATCH_ITEMS,
)
from ferricstore.protocol_planning import PreparedCommand
from ferricstore.protocol_sync import (
    ProtocolPipeline,
)
from ferricstore.protocol_sync_endpoints import SyncTopologyEndpointMixin
from ferricstore.protocol_sync_routing import (
    SyncTopologyRoutingMixin,
    _TopologyGenerationChanged,
)
from ferricstore.protocol_sync_topology_mset import SyncTopologyMsetMixin
from ferricstore.protocol_sync_topology_retry import SyncTopologyRetryMixin
from ferricstore.topology_core import (
    ControlEndpointSelector,
    FlowWakeSubscriptionRegistry,
    RouteBatchPlan,
    validate_single_slot,
)
from ferricstore.topology_lifecycle import (
    EndpointAdapterLease,
    EndpointAdapterLifecycle,
    SyncSingleFlight,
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


def _group_answers(source: Future[list[Any]], count: int) -> list[Any]:
    """What one server answered to its part of a batch, a refusal as its error."""
    try:
        return list(source.result())
    except FerricStoreError as error:
        if (
            error.results is None
            and count == 1
            and not isinstance(error, RequestOutcomeUnknownError)
        ):
            return [error]
        return refused_batch_results(error, count)


class TopologyProtocolAdapterPool(
    SyncTopologyRetryMixin,
    SyncTopologyMsetMixin,
    SyncTopologyEndpointMixin,
    SyncTopologyRoutingMixin,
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
        >>> from ferricstore import TopologyProtocolAdapterPool
        >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
        >>> adapter.execute_command("FLOW.CREATE", "order-1", "TYPE", "order", "STATE", "queued")
        b'OK'
        >>> len(adapter.topology.slots)
        1024
        >>> adapter.close()
    """

    client: TopologyProtocolAdapterPool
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
        """Connect to a group of nodes and ask who leads what.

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
                ``ProtocolAdapter``.

        Raises:
            ValueError: ``urls`` is empty or not valid, or two of them name one node with
                different passwords.
            FerricStoreError: No node answered.
        """
        if not urls:
            raise ValueError("TopologyProtocolAdapterPool requires at least one seed URL")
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
        self._lock = threading.RLock()
        self._adapter_creation_cv = threading.Condition(self._lock)
        self._adapter_creations: dict[tuple[str, int], Future[Any]] = {}
        self._closed = False
        self._close_coordinator = SyncCloseCoordinator()
        self._refresh_singleflight = SyncSingleFlight[RoutingTopology]()
        self._close_adapters_snapshot: list[Any] | None = None
        self._cleanup_adapters = RetryableResourceSet(())
        self._adapter_cleanup_lock = threading.Lock()
        self._batch_fanout = SyncFanoutExecutor(thread_name_prefix="ferricstore-topology-fanout")
        self._event_ready = threading.Event()
        self._event_listener = self._event_ready.set
        self._event_poll_fallback = False
        self._subscription_registry = FlowWakeSubscriptionRegistry()
        self._subscription_update_lock = threading.Lock()
        self._subscription_generation = 0
        self._control_endpoints = ControlEndpointSelector(self.seed_urls)
        self.topology = RoutingTopology.empty()
        try:
            self.refresh_topology()
        except BaseException:
            with contextlib.suppress(BaseException):
                self.close()
            raise

    @property
    def events(self) -> list[Any]:
        """The events that arrived and that no ``wait_event`` has taken yet, oldest first."""
        with self._lock:
            adapters = list(self._adapters.values())
        events: list[Any] = []
        for adapter in adapters:
            adapter_events = getattr(adapter, "events", [])
            events.extend(adapter_events)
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
            "topology-protocol",
            tuple(sorted(sanitize_url_for_scope(url) for url in self.seed_urls)),
        )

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
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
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
            if self._closed:
                raise FerricStoreError("protocol topology pool is closed")
            event = self._take_event()
            if event is not None:
                return event
            if timeout == 0.0:
                return None
            self._event_ready.clear()
            if self._closed:
                raise FerricStoreError("protocol topology pool is closed")
            event = self._take_event()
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

    def _take_event(self) -> Any | None:
        leases: list[EndpointAdapterLease[tuple[str, int]]] = []
        with self._lock:
            lifecycle = getattr(self, "_endpoint_lifecycle", None)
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
                if event is not None:
                    return event
            return None
        finally:
            for lease in reversed(leases):
                self._release_adapter_lease(lease)

    def close(self) -> None:
        """Close every connection for good. A second call does nothing.

        Requests still under way end in an error. Finish your work first.

        Example:
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> adapter.close()
        """
        coordinator = getattr(self, "_close_coordinator", None)
        if coordinator is None:
            coordinator = SyncCloseCoordinator()
            self._close_coordinator = coordinator
        coordinator.run(self._close_once)

    def _close_once(self) -> None:
        with self._lock:
            adapters = getattr(self, "_close_adapters_snapshot", None)
            if adapters is None:
                self._closed = True
                adapter_creations = getattr(self, "_adapter_creations", None)
                creation_cv = getattr(self, "_adapter_creation_cv", None)
                if adapter_creations is not None and creation_cv is not None:
                    while adapter_creations:
                        creation_cv.wait()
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
                    cleanup_adapters = RetryableResourceSet(())
                    self._cleanup_adapters = cleanup_adapters
                for adapter in owned:
                    cleanup_adapters.add(adapter)
                owned.extend(cleanup_adapters.snapshot())
                adapters = _unique_adapters(owned)
                self._close_adapters_snapshot = adapters
            adapters = list(adapters)
        self._event_ready.set()
        self._close_cleanup_retry_scheduler()

        def close_adapter(adapter: Any) -> None:
            cleanup_adapters = getattr(self, "_cleanup_adapters", None)
            cleanup_lock = getattr(self, "_adapter_cleanup_lock", None)
            if cleanup_lock is None:
                cleanup_lock = threading.Lock()
                self._adapter_cleanup_lock = cleanup_lock
            with cleanup_lock:
                if cleanup_adapters is None or not cleanup_adapters.contains(adapter):
                    pass
                else:
                    _close_adapter_sync(adapter, self._event_listener)
                    cleanup_adapters.complete(adapter)
            with self._lock:
                snapshot = self._close_adapters_snapshot
                if snapshot is not None:
                    snapshot[:] = [candidate for candidate in snapshot if candidate is not adapter]

        resources: list[Callable[[], Any]] = []
        batch_fanout = getattr(self, "_batch_fanout", None)
        if batch_fanout is not None:
            resources.append(batch_fanout.close)
        resources.extend(partial(close_adapter, adapter) for adapter in adapters)
        close_resources_sync(resources)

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
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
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

    def acquire_session(self) -> Any:
        """Open another connection for you alone, to any node.

        For commands that belong to one connection and name no key, such as ``SUBSCRIBE``. For a
        transaction use ``acquire_session_for_keys``.

        Returns:
            A session with the methods of ``ProtocolAdapter``. Close it when you are done.

        Raises:
            FerricStoreError: The pool is closed, or no node answered.

        Example:
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> session = adapter.acquire_session()
            >>> session.execute_command("PING")
            b'PONG'
            >>> session.close()
            >>> adapter.close()
        """
        if self._closed:
            raise FerricStoreError("protocol topology pool is closed")
        adapter = self._control_adapter()
        acquire_session = getattr(adapter, "acquire_session", None)
        if not callable(acquire_session):
            raise FerricStoreError("protocol adapter does not support affine sessions")
        return acquire_session()

    def acquire_session_for_key(self, key: str | bytes) -> Any:
        """Open another connection for you alone, to the node that leads a key.

        Args:
            key: The key, or a Flow's partition.

        Returns:
            A session with the methods of ``ProtocolAdapter``. Close it when you are done.

        Raises:
            FerricStoreError: The pool is closed, or the node did not answer.

        Example:
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> session = adapter.acquire_session_for_key("shop")
            >>> session.execute_command("PING")
            b'PONG'
            >>> session.close()
            >>> adapter.close()
        """
        return self.acquire_session_for_keys((key,))

    def acquire_session_for_keys(self, keys: Sequence[str | bytes]) -> Any:
        """Open another connection for you alone, to the node that leads all of some keys.

        Use it for a transaction over several keys.

        Args:
            keys: The keys. Give them the same part in braces, such as ``"{ann}:cart"``, so that
                one node leads them all. An empty list means any node.

        Returns:
            A session with the methods of ``ProtocolAdapter``. Close it when you are done.

        Raises:
            InvalidCommandError: The keys are on different shards.
            FerricStoreError: The pool is closed, or the node did not answer.

        Example:
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> session = adapter.acquire_session_for_keys(["{ann}:cart", "{ann}:orders"])
            >>> session.execute_command("PING")
            b'PONG'
            >>> session.close()
            >>> adapter.close()
        """
        key = validate_single_slot(keys, slot_for_key=RoutingTopology.slot_for_key)
        if key is None:
            return self.acquire_session()
        lease: EndpointAdapterLease[tuple[str, int]] | None = None
        try:
            while True:
                with self._lock:
                    route = dict(self.route(key))
                    generation = self._topology_generation
                try:
                    lease = self._leased_adapter_for_endpoint(
                        route["endpoint"],
                        generation=generation,
                    )
                except _TopologyGenerationChanged:
                    continue
                break
            adapter = lease.adapter
            acquire_session = getattr(adapter, "acquire_session_on_lane", None)
            if callable(acquire_session):
                return acquire_session(int(route["lane_id"]))
            acquire_session = getattr(adapter, "acquire_session", None)
            if not callable(acquire_session):
                raise FerricStoreError("protocol adapter does not support affine sessions")
            return acquire_session()
        except Exception as exc:
            if _is_retryable_route_error(exc):
                with contextlib.suppress(Exception):
                    self.refresh_topology()
            raise
        finally:
            if lease is not None:
                self._release_adapter_lease(lease)

    def refresh_topology(self) -> RoutingTopology:
        """Ask the servers again which node leads what.

        The pool does this by itself after an error that says the layout has changed. Calls at the
        same time share one request.

        Returns:
            The new :class:`RoutingTopology`.

        Raises:
            FerricStoreError: The pool is closed, or no node answered.

        Example:
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> layout = adapter.refresh_topology()
            >>> len(layout.slots)
            1024
            >>> adapter.close()
        """
        singleflight = getattr(self, "_refresh_singleflight", None)
        if singleflight is None:
            singleflight = SyncSingleFlight[RoutingTopology]()
            self._refresh_singleflight = singleflight
        return singleflight.run(self._refresh_topology_once)

    def _refresh_topology_once(self) -> RoutingTopology:
        last_error: BaseException | None = None
        with self._lock:
            if self._closed:
                raise FerricStoreError("protocol topology pool is closed")
            candidate_urls = self._refresh_candidate_urls()
        for url in candidate_urls:
            try:
                adapter = self._adapter_for_url(url)
                topology = RoutingTopology.build(adapter.execute_command("SHARDS"))
                with self._lock:
                    if self._closed:
                        raise FerricStoreError("protocol topology pool is closed")
                    ready = self._install_topology(topology)
                    self._control_endpoints.mark_success(url)
                self._cleanup_retired_adapters(ready)
                if self.warm_connections:
                    for endpoint in topology.endpoints.values():
                        with contextlib.suppress(Exception):
                            self._adapter_for_endpoint(endpoint)
                return topology
            except Exception as exc:
                last_error = exc
                continue
        raise FerricStoreError("no FerricStore topology endpoint reachable", raw=last_error)

    def route(self, key: str | bytes) -> dict[str, Any]:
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
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> route = adapter.route("shop")
            >>> route["endpoint"]["host"]
            '127.0.0.1'
            >>> adapter.close()
        """
        if self._closed:
            raise FerricStoreError("protocol topology pool is closed")
        route = self.topology.route_key(key)
        self._validate_endpoint(route["endpoint"])
        return route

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
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> answer = adapter.execute_command_with_trace("PING")
            >>> answer["value"], answer["trace"]["client"].get("encode_us", 0) >= 0
            (b'PONG', True)
            >>> adapter.close()
        """
        lease: EndpointAdapterLease[tuple[str, int]] | None = None
        try:
            while True:
                route_data = self._route_data(args)
                if route_data is None:
                    return cast(
                        dict[str, Any],
                        self._execute_control_method("execute_command_with_trace", args),
                    )
                prepared, route = route_data
                try:
                    lease = self._leased_adapter_for_endpoint(
                        route["endpoint"],
                        generation=int(route["_sdk_generation"]),
                    )
                except _TopologyGenerationChanged:
                    continue
                break
            command = prepared.command
            adapter = lease.adapter
            execute_prepared = getattr(
                adapter,
                "execute_prepared_command_with_trace_on_lane",
                None,
            )
            if callable(execute_prepared):
                return cast(
                    dict[str, Any],
                    execute_prepared(prepared, int(route["lane_id"])),
                )
            execute_on_lane = getattr(adapter, "execute_command_with_trace_on_lane", None)
            if callable(execute_on_lane):
                return cast(
                    dict[str, Any],
                    execute_on_lane(args, int(route["lane_id"])),
                )
            if not hasattr(adapter, "_request"):
                execute_with_trace = getattr(adapter, "execute_command_with_trace", None)
                if callable(execute_with_trace):
                    return cast(dict[str, Any], execute_with_trace(*args))
                return {"value": adapter.execute_command(*args), "trace": {}}
            request_on_lane = getattr(adapter, "_request_on_lane", adapter._request)
            response = request_on_lane(
                command.opcode,
                int(route["lane_id"]),
                command.payload,
                command.flags | _FLAG_TRACE,
            )
            return {"value": adapter._response_value(response), "trace": response.trace or {}}
        except Exception as exc:
            if _is_retryable_route_error(exc):
                with contextlib.suppress(Exception):
                    self.refresh_topology()
            raise
        finally:
            if lease is not None:
                self._release_adapter_lease(lease)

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
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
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
        lease: EndpointAdapterLease[tuple[str, int]] | None = None
        try:
            while True:
                route_data = self._route_data(args)
                if route_data is None:
                    return cast(Future[Any], self._control_adapter().submit_command(*args))
                prepared, route = route_data
                try:
                    lease = self._leased_adapter_for_endpoint(
                        route["endpoint"],
                        generation=int(route["_sdk_generation"]),
                    )
                except _TopologyGenerationChanged:
                    continue
                break
            command = prepared.command
            adapter = lease.adapter
            submit_prepared = getattr(adapter, "submit_prepared_command_on_lane", None)
            if callable(submit_prepared):
                return cast(
                    Future[Any],
                    submit_prepared(prepared, int(route["lane_id"])),
                )
            submit_on_lane = getattr(adapter, "submit_command_on_lane", None)
            if callable(submit_on_lane):
                return cast(Future[Any], submit_on_lane(args, int(route["lane_id"])))
            if hasattr(adapter, "_submit_request") and hasattr(adapter, "_value_future"):
                submit_on_lane = getattr(
                    adapter,
                    "_submit_request_on_lane",
                    adapter._submit_request,
                )
                _request_id, response_future = submit_on_lane(
                    command.opcode,
                    int(route["lane_id"]),
                    command.payload,
                    command.flags,
                    expected_collection_items=prepared.expected_collection_items,
                    wait_s=prepared.wait_s,
                )
                return cast(Future[Any], adapter._value_future(response_future))
            return cast(Future[Any], adapter.submit_command(*args))
        except Exception as exc:
            if _is_retryable_route_error(exc):
                with contextlib.suppress(Exception):
                    self.refresh_topology()
            raise
        finally:
            if lease is not None:
                self._release_adapter_lease(lease)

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
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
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
        if not commands:
            return []
        leases: list[EndpointAdapterLease[tuple[str, int]]] = []
        try:
            routed_commands, leases = self._prepare_routed_batch(commands)
            plan = RouteBatchPlan.build(
                routed_commands,
                group_key=lambda target: (id(target.adapter), target.lane_id),
            )
            group_futures: list[list[Future[Any]]] = []
            for group in plan.groups:
                target = group.target
                submit_prepared = (
                    getattr(target.adapter, "submit_prepared_commands_on_lane", None)
                    if target.lane_id is not None
                    else None
                )
                if callable(submit_prepared):
                    futures = list(submit_prepared(group.commands, target.lane_id))
                    group_futures.append(futures)
                    continue
                raw_commands = [prepared.args for prepared in group.commands]
                submit_commands = (
                    getattr(target.adapter, "submit_commands_on_lane", None)
                    if target.lane_id is not None
                    else None
                )
                if callable(submit_commands):
                    futures = list(submit_commands(raw_commands, target.lane_id))
                    group_futures.append(futures)
                    continue
                submit_commands = getattr(target.adapter, "submit_commands", None)
                if callable(submit_commands):
                    futures = list(submit_commands(raw_commands))
                else:
                    futures = [target.adapter.submit_command(*args) for args in raw_commands]
                group_futures.append(futures)
            return cast(list[Future[Any]], plan.merge(group_futures))
        except Exception as exc:
            if _is_retryable_route_error(exc):
                with contextlib.suppress(Exception):
                    self.refresh_topology()
            raise
        finally:
            for lease in reversed(leases):
                self._release_adapter_lease(lease)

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
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> answers = adapter.submit_batch([("PING",), ("PING",)])
            >>> answers.result(timeout=5)
            [b'PONG', b'PONG']
            >>> adapter.close()
        """
        future: Future[list[Any]] = Future()
        if not commands:
            future.set_result([])
            return future
        future.set_running_or_notify_cancel()
        leases: list[EndpointAdapterLease[tuple[str, int]]] = []
        try:
            routed_commands, leases = self._prepare_routed_batch(commands)
            plan = RouteBatchPlan.build(
                routed_commands,
                group_key=lambda target: (id(target.adapter), target.lane_id),
            )
            group_futures: list[Future[list[Any]]] = []
            for group in plan.groups:
                target = group.target
                submit_prepared = (
                    getattr(target.adapter, "submit_prepared_batch_on_lane", None)
                    if target.lane_id is not None
                    else None
                )
                if callable(submit_prepared):
                    group_future = submit_prepared(group.commands, target.lane_id)
                    group_futures.append(cast(Future[list[Any]], group_future))
                    continue
                raw_commands = [prepared.args for prepared in group.commands]
                submit_batch = (
                    getattr(target.adapter, "submit_batch_on_lane", None)
                    if target.lane_id is not None
                    else None
                )
                if callable(submit_batch):
                    group_future = submit_batch(raw_commands, target.lane_id)
                else:
                    group_future = target.adapter.submit_batch(raw_commands)
                group_futures.append(cast(Future[list[Any]], group_future))
        except Exception as exc:
            if _is_retryable_route_error(exc):
                with contextlib.suppress(Exception):
                    self.refresh_topology()
            raise
        finally:
            for lease in reversed(leases):
                self._release_adapter_lease(lease)
        _set_wire_future_sources(
            future,
            [
                source
                for group_future in group_futures
                for source in getattr(group_future, "_ferricstore_sources", (group_future,))
            ],
        )
        lock = threading.Lock()
        group_values: list[list[Any] | None] = [None] * len(group_futures)
        remaining = len(group_futures)

        def complete_group(index: int, source: Future[list[Any]]) -> None:
            nonlocal remaining
            try:
                values = _group_answers(source, len(plan.groups[index].commands))
            except Exception as exc:
                with lock:
                    try_set_future_exception(future, exc)
                return
            with lock:
                if future.done():
                    return
                group_values[index] = values
                remaining -= 1
                if remaining == 0:
                    try:
                        merged = batch_results(plan.merge(cast(list[list[Any]], group_values)))
                    except Exception as exc:
                        try_set_future_exception(future, exc)
                    else:
                        try_set_future_result(future, merged)

        for index, group_future in enumerate(group_futures):
            group_future.add_done_callback(partial(complete_group, index))
        return future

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
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> adapter.execute_command("MSET", "{shop}:open", "9", "{shop}:close", "18")
            b'OK'
            >>> adapter.submit_mget(["{shop}:open", "{shop}:close", "{shop}:lunch"]).result(
            ...     timeout=5
            ... )
            [b'9', b'18', None]
            >>> adapter.close()
        """
        target, lease = self._leased_batch_target_for_keys(keys)
        try:
            submit_on_lane = getattr(target.adapter, "submit_command_on_lane", None)
            if target.lane_id is not None and callable(submit_on_lane):
                return cast(
                    Future[Any],
                    submit_on_lane(("MGET", *keys), target.lane_id),
                )
            return cast(Future[Any], target.adapter.submit_mget(keys))
        finally:
            if lease is not None:
                self._release_adapter_lease(lease)

    def submit_pipeline_payload(self, payload: bytes, count: int) -> Future[list[Any]]:
        """Send the bytes of a batch that was built before, to a group of one shard.

        For the SDK's own benchmarks: no public function builds these bytes, and ferricstore2
        refuses them. Use ``submit_batch``, which also sends each command to the right node.

        Args:
            payload: The body of the batch.
            count: How many commands it holds.

        Returns:
            A ``concurrent.futures.Future`` of the list of answers, one for each command.

        Raises:
            InvalidCommandError: The group has more than one shard, or the payload is empty or not
                ``bytes``.

        Example:
            The same with ``submit_batch``:

            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> adapter.submit_batch([("PING",), ("PING",)]).result(timeout=5)
            [b'PONG', b'PONG']
            >>> adapter.close()
        """
        target, lease = self._leased_opaque_payload_target()
        try:
            submit_on_lane = getattr(target.adapter, "submit_pipeline_payload_on_lane", None)
            if callable(submit_on_lane):
                return cast(Future[list[Any]], submit_on_lane(payload, count, target.lane_id))
            return cast(Future[list[Any]], target.adapter.submit_pipeline_payload(payload, count))
        finally:
            self._release_adapter_lease(lease)

    def submit_flow_many_payload(
        self, command: str, payload: bytes, count: int
    ) -> Future[list[Any]]:
        """Send the bytes of a command for many Flows, built before, to a group of one shard.

        The pool cannot read these bytes, so it cannot tell which node should get them. With more
        than one shard it refuses: use ``FlowClient.complete_many`` and its siblings, as in the
        example.

        Args:
            command: ``FLOW.CREATE_MANY``, ``FLOW.COMPLETE_MANY``, ``FLOW.TRANSITION_MANY``,
                ``FLOW.RETRY_MANY``, ``FLOW.FAIL_MANY`` or ``FLOW.CANCEL_MANY``.
            payload: The body of the command, from ``build_protocol_command``.
            count: How many Flows it names.

        Returns:
            A ``concurrent.futures.Future`` of the list of answers, one for each Flow.

        Raises:
            InvalidCommandError: The group has more than one shard, it is another command, or the
                payload is empty or not ``bytes``.

        Example:
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> from ferricstore import CreateItem, FlowClient
            >>> flows = FlowClient(adapter)
            >>> flows.create_many("shop", [CreateItem("mail-1"), CreateItem("mail-2")], type="mail")
            b'OK'
            >>> adapter.close()
        """
        target, lease = self._leased_opaque_payload_target()
        try:
            submit_on_lane = getattr(target.adapter, "submit_flow_many_payload_on_lane", None)
            if callable(submit_on_lane):
                return cast(
                    Future[list[Any]],
                    submit_on_lane(command, payload, count, target.lane_id),
                )
            return cast(
                Future[list[Any]],
                target.adapter.submit_flow_many_payload(command, payload, count),
            )
        finally:
            self._release_adapter_lease(lease)

    def submit_flow_value_mget_payload(self, payload: bytes) -> Future[Any]:
        """Send the bytes of a ``FLOW.VALUE.MGET`` that was built before, to a group of one shard.

        The pool cannot read these bytes, so it cannot tell which node should get them. With more
        than one shard it refuses: use ``submit_command("FLOW.VALUE.MGET", ...)`` instead, as in
        the example.

        Args:
            payload: The body of the command, from ``build_protocol_command``.

        Returns:
            A ``concurrent.futures.Future`` of the list of values, as ``bytes``.

        Raises:
            InvalidCommandError: The group has more than one shard, or the payload is empty or not
                ``bytes``.

        Example:
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> stored = adapter.execute_command(
            ...     "FLOW.VALUE.PUT", b"1 Main St", "PARTITION", "shop"
            ... )
            >>> adapter.submit_command("FLOW.VALUE.MGET", stored[b"ref"]).result(timeout=5)
            [b'1 Main St']
            >>> adapter.close()
        """
        target, lease = self._leased_opaque_payload_target()
        try:
            submit_on_lane = getattr(
                target.adapter,
                "submit_flow_value_mget_payload_on_lane",
                None,
            )
            if callable(submit_on_lane):
                return cast(Future[Any], submit_on_lane(payload, target.lane_id))
            return cast(Future[Any], target.adapter.submit_flow_value_mget_payload(payload))
        finally:
            self._release_adapter_lease(lease)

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

                from ferricstore import TopologyProtocolAdapterPool

                adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
                adapter.subscribe_flow_wake("order", state="queued", limit=10)
                event = adapter.wait_event(timeout=30)
        """
        update_lock = getattr(self, "_subscription_update_lock", None)
        if update_lock is None:
            update_lock = threading.Lock()
            self._subscription_update_lock = update_lock
        with update_lock:
            with self._lock:
                if self._closed:
                    raise FerricStoreError("protocol topology pool is closed")
                self._subscription_registry.remember(args, kwargs)
                self._subscription_generation += 1
                adapters = list(self._adapters.values())
            replies = []
            for adapter in adapters or [self._control_adapter()]:
                subscribe = getattr(adapter, "subscribe_flow_wake", None)
                if callable(subscribe):
                    replies.append(subscribe(*args, **kwargs))
            return replies[0] if len(replies) == 1 else replies

    def execute_batch(self, commands: list[tuple[Any, ...]]) -> list[Any]:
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
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> adapter.execute_batch(
            ...     [
            ...         ("FLOW.CREATE", "mail-1", "TYPE", "mail", "STATE", "queued"),
            ...         ("FLOW.CREATE", "mail-2", "TYPE", "mail", "STATE", "queued"),
            ...     ]
            ... )
            [b'OK', b'OK']
            >>> adapter.close()
        """
        if not commands:
            return []

        def execute_group(group: Any) -> list[Any]:
            target = group.target
            execute_prepared = (
                getattr(target.adapter, "execute_prepared_batch_on_lane", None)
                if target.lane_id is not None
                else None
            )
            if callable(execute_prepared):
                return list(execute_prepared(group.commands, target.lane_id))
            raw_commands = [prepared.args for prepared in group.commands]
            execute_batch = (
                getattr(target.adapter, "execute_batch_on_lane", None)
                if target.lane_id is not None
                else None
            )
            if callable(execute_batch):
                return list(execute_batch(raw_commands, target.lane_id))
            execute_batch = getattr(target.adapter, "execute_batch", None)
            if callable(execute_batch):
                return list(execute_batch(raw_commands))
            values: list[Any] = []
            for args in raw_commands:
                try:
                    values.append(target.adapter.execute_command(*args))
                except RequestOutcomeUnknownError:
                    raise
                except FerricStoreError as error:
                    values.append(error)
            return batch_results(values)

        def group_answers(group: Any) -> list[Any]:
            try:
                return execute_group(group)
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
            routed_commands, leases = self._prepare_routed_batch(commands)
            plan = RouteBatchPlan.build(
                routed_commands,
                group_key=lambda target: (id(target.adapter), target.lane_id),
            )
            group_values = self._batch_fanout.run(
                plan.groups,
                group_answers,
                concurrent=True,
            )
            return batch_results(plan.merge(group_values))
        except Exception as exc:
            if _is_retryable_route_error(exc):
                with contextlib.suppress(Exception):
                    self.refresh_topology()
            raise
        finally:
            for lease in reversed(leases):
                self._release_adapter_lease(lease)

    def _execute_protocol_command(
        self,
        adapter: Any,
        prepared: PreparedCommand,
        lane_id: int,
    ) -> Any:
        execute_prepared = getattr(adapter, "execute_prepared_command_on_lane", None)
        if callable(execute_prepared):
            return execute_prepared(prepared, int(lane_id))
        args = prepared.args
        command = prepared.command
        execute_on_lane = getattr(adapter, "execute_command_on_lane", None)
        if callable(execute_on_lane):
            return execute_on_lane(args, int(lane_id))
        if not hasattr(adapter, "_request") or not hasattr(adapter, "_response_value"):
            return adapter.execute_command(*args)
        request_on_lane = getattr(adapter, "_request_on_lane", adapter._request)
        response = request_on_lane(
            command.opcode,
            int(lane_id),
            command.payload,
            command.flags,
        )
        return adapter._response_value(response)


__all__ = [
    "RoutingTopology",
    "TopologyProtocolAdapterPool",
]
