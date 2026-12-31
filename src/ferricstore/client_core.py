"""The client itself: making one, closing it, and sending commands."""

from __future__ import annotations

import builtins
from collections.abc import Callable, Sequence
from typing import Any, cast
from urllib.parse import urlparse

from ferricstore.adapters import CommandExecutor
from ferricstore.backpressure import (
    BackpressureController,
    BackpressurePolicy,
    backpressure_scope_for,
)
from ferricstore.batch_core import (
    SyncFanoutExecutor,
)
from ferricstore.client_archive import _ClientArchiveMixin
from ferricstore.client_autobatch import AutobatchFlowClient
from ferricstore.client_claims import _ClientClaimsMixin
from ferricstore.client_effects import _ClientEffectsMixin
from ferricstore.client_governance import _ClientGovernanceMixin
from ferricstore.client_management import _ClientManagementMixin
from ferricstore.client_markers import SyncFlowClientMarker
from ferricstore.client_mutations import _ClientMutationsMixin
from ferricstore.client_producer import _ClientProducerMixin
from ferricstore.client_push import _ClientPushMixin
from ferricstore.client_queries import _ClientQueriesMixin
from ferricstore.client_releases import _ClientReleasesMixin
from ferricstore.client_schedules import _ClientSchedulesMixin
from ferricstore.client_sessions import (
    CommandPipeline,
    PubSubSession,
    TransactionSession,
    _ErrorMappingExecutor,
)
from ferricstore.client_state import _ClientMixinBase
from ferricstore.client_support import _ClientSupportMixin
from ferricstore.client_values import _ClientValuesMixin
from ferricstore.client_workers import _ClientWorkersMixin
from ferricstore.codecs import Codec, RawCodec
from ferricstore.command_core import normalize_command_name
from ferricstore.commands import DataCommandsMixin
from ferricstore.config_validation import validate_string_sequence
from ferricstore.errors import InvalidCommandError
from ferricstore.lifecycle_core import (
    close_resources_sync,
)


class _ClientCoreMixin(_ClientMixinBase):
    def __init__(
        self,
        executor: CommandExecutor,
        codec: Codec | None = None,
        *,
        backpressure: BackpressurePolicy | None = None,
    ) -> None:
        """Make a client over a connection you built yourself.

        Most programs use ``from_url``. Use this in tests, with an executor that records
        the commands, or for a connection with settings of its own.

        Args:
            executor: Anything with an ``execute_command(*args)`` method. See
                :class:`CommandExecutor`.
            codec: How values become bytes and back. :class:`RawCodec` when left out: it
                takes text and bytes and returns bytes. Use :class:`JsonCodec` for dicts.
            backpressure: What to do when the server says it is busy. See
                :class:`BackpressurePolicy`.
        """
        self.executor = _ErrorMappingExecutor(executor)
        self.codec = codec if codec is not None else RawCodec()
        self.backpressure = BackpressureController(
            backpressure,
            scope=backpressure_scope_for(executor),
        )
        self._transaction_mode = False
        self._fanout_executor = SyncFanoutExecutor(thread_name_prefix="ferricstore-client-fanout")

    @classmethod
    def from_url(
        cls,
        url: str,
        *,
        codec: Codec | None = None,
        backpressure: BackpressurePolicy | None = None,
        **kwargs: Any,
    ) -> FlowClient:
        """Connect to one server.

        The start of the address chooses how: ``ferric://`` is the native protocol (port
        6388), ``ferrics://`` the same with TLS (port 6389), and ``http://`` or
        ``https://`` a server's HTTP port.

        Args:
            url: The address, such as ``ferric://127.0.0.1:6388``. A native address may
                hold the login: ``ferrics://mailer:secret@db.example.com``.
            codec: How values become bytes and back. :class:`RawCodec` when left out: it
                takes text and bytes and returns bytes. Use :class:`JsonCodec` for dicts.
            backpressure: What to do when the server says it is busy. See
                :class:`BackpressurePolicy`.
            **kwargs: How to connect. For ``ferric://`` the usual ones are ``timeout``
                (seconds to wait for an answer, 30), ``max_connections`` (1), ``username``
                and ``password``, and ``ssl_context``; all are listed at
                :class:`ProtocolAdapter`. For ``http://`` see
                :class:`HttpAdapter`.

        Returns:
            The client. The connection is open.

        Raises:
            ValueError: The address starts with something else, or an option is not
                valid.
            FerricStoreError: The server cannot be reached, or refuses the login.

        Example:
            Keep payloads as dicts, and wait at most five seconds for an answer:

            >>> from ferricstore import FlowClient, JsonCodec
            >>> client = FlowClient.from_url(
            ...     "ferric://127.0.0.1:6388", codec=JsonCodec(), timeout=5
            ... )
            >>> client.create("order-1", type="order", payload={"total": 99})
            b'OK'
            >>> [job] = client.claim_due("order", worker="billing-1")
            >>> job.payload
            {'total': 99}
            >>> client.close()
        """
        scheme = urlparse(url).scheme.lower()
        if scheme in {"http", "https"}:
            from ferricstore.http_adapter import HttpAdapter

            return cast(
                FlowClient,
                cls(
                    HttpAdapter.from_url(url, **kwargs),
                    codec=codec,
                    backpressure=backpressure,
                ),
            )
        if scheme not in {"ferric", "ferrics"}:
            raise ValueError(
                "FerricStore SDK URLs must use ferric://, ferrics://, http://, or https://"
            )

        from ferricstore.protocol import ProtocolAdapterPool

        return cast(
            FlowClient,
            cls(
                ProtocolAdapterPool.from_url(url, **kwargs),
                codec=codec,
                backpressure=backpressure,
            ),
        )

    @classmethod
    def from_urls(
        cls,
        urls: Sequence[str],
        *,
        codec: Codec | None = None,
        backpressure: BackpressurePolicy | None = None,
        **kwargs: Any,
    ) -> FlowClient:
        """Connect to a cluster, and send each command to the server that leads its shard.

        The client asks the first address that answers which servers there are, and asks
        again when the lead moves. For a single server use ``from_url``.

        Args:
            urls: One or more native addresses of members. They must all be ``ferric://`` or
                all ``ferrics://``.
            codec: How values become bytes and back. :class:`RawCodec` when left out: it
                takes text and bytes and returns bytes. Use :class:`JsonCodec` for dicts.
            backpressure: What to do when the server says it is busy. See
                :class:`BackpressurePolicy`.
            **kwargs: The options of ``from_url``, and ``endpoint_policy``: which servers
                the client may connect to when a member names them. ``"seed_hosts"`` (the
                default) allows the addresses you gave, and hosts in ``trusted_hosts``;
                ``("allow_hosts", [...])`` the hosts you list; ``"any"`` all of them.

        Returns:
            The client. ``max_connections`` counts for each server, not in total.

        Raises:
            ValueError: An address is not a native one, or the list is empty.
            FerricStoreError: No address answered. ``unsafe learned endpoint`` later on
                means a member named a server that ``endpoint_policy`` does not allow.

        Example:
            ::

                from ferricstore import FlowClient

                client = FlowClient.from_urls(
                    ["ferrics://db-1.example.com", "ferrics://db-2.example.com"],
                    trusted_hosts=["db-3.example.com"],
                    username="mailer",
                    password=password,
                )
        """
        resolved_urls = validate_string_sequence(urls, name="urls", allow_empty=False)
        for url in resolved_urls:
            if urlparse(url).scheme.lower() not in {"ferric", "ferrics"}:
                raise ValueError(
                    "from_urls() supports native ferric:// or ferrics:// topology seeds; "
                    "use from_url() for one HTTP endpoint"
                )

        from ferricstore.protocol import ProtocolAdapterPool

        return cast(
            FlowClient,
            cls(
                ProtocolAdapterPool.from_urls(list(resolved_urls), **kwargs),
                codec=codec,
                backpressure=backpressure,
            ),
        )

    def autobatch(
        self,
        *,
        max_batch: int = 100,
        max_delay_ms: float = 1.0,
        max_pending: int = 10_000,
    ) -> AutobatchFlowClient:
        """Wrap this client so that writes from many threads share round trips.

        For a web server or a worker with many threads that each make or finish one Flow at
        a time. When you have all the Flows at hand, ``create_many`` does more with less.

        Args:
            max_batch: Send as soon as this many are waiting, up to 1,000.
            max_delay_ms: Send after this many milliseconds even when fewer wait. This is
                what a single call may cost extra.
            max_pending: How many may wait in total. A call beyond that blocks until there
                is room.

        Returns:
            An :class:`AutobatchFlowClient`. Close it before you close this client.

        Example:
            >>> batching = client.autobatch(max_delay_ms=2)
            >>> batching.create("mail-1", type="email", payload="to ann@example.com")
            b'OK'
            >>> batching.close()
        """
        return AutobatchFlowClient(
            cast(FlowClient, self),
            max_batch=max_batch,
            max_delay_ms=max_delay_ms,
            max_pending=max_pending,
        )

    def command(self, *args: Any) -> Any:
        """Send a command by its name, for one that has no method here.

        Args:
            *args: The command's name and its arguments, as the server's reference lists
                them. They are sent as they are: the client's codec is not used.

        Returns:
            The server's answer, not turned into a typed result: names and texts are
            ``bytes``.

        Raises:
            InvalidCommandError: The command is not complete, or it is one of ``MULTI``,
                ``EXEC``, ``DISCARD`` and ``WATCH``: use ``transaction()`` for those.

        Example:
            >>> client.command("PING")
            b'PONG'
        """
        if not args:
            return self.executor.execute_command(*args)

        name = normalize_command_name(args[0])
        tx_control = name in {"MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH"}
        raw_executor = getattr(self.executor, "_executor", self.executor)
        if tx_control and getattr(raw_executor, "requires_explicit_session", False):
            raise InvalidCommandError(
                "connection-affine transaction commands require client.transaction()"
            )
        starting_transaction = name == "MULTI" and not self._transaction_mode
        ending_transaction = name in {"EXEC", "DISCARD"} and self._transaction_mode

        if starting_transaction:
            self._pause_heartbeat()

        try:
            if self._transaction_mode and not tx_control:
                result = self.executor.execute_command("COMMAND_EXEC", args[0], *args[1:])
            else:
                result = self.executor.execute_command(*args)
        except BaseException:
            if starting_transaction:
                self._resume_heartbeat()
            raise
        finally:
            if name in {"EXEC", "DISCARD"}:
                self._transaction_mode = False
                if ending_transaction:
                    self._resume_heartbeat()

        if name == "MULTI":
            self._transaction_mode = True

        return result

    def _pause_heartbeat(self) -> None:
        pause = getattr(self.executor, "pause_heartbeat", None)
        if callable(pause):
            pause()

    def _resume_heartbeat(self) -> None:
        resume = getattr(self.executor, "resume_heartbeat", None)
        if callable(resume):
            resume()

    def refresh_topology(self) -> Any:
        """Ask the cluster again which server leads which shard.

        The client does this by itself when a server says that the lead moved. Call it
        after you changed the cluster, so that the first command does not find out.

        Returns:
            The new map of shards and servers.

        Raises:
            RuntimeError: The client was not made with ``from_urls`` (or
                ``ha_routing=True``), so there is nothing to refresh.

        Example:
            ::

                from ferricstore import FlowClient

                client = FlowClient.from_urls(["ferric://db-1:6388", "ferric://db-2:6388"])
                client.refresh_topology()
        """
        refresh = getattr(self.executor, "refresh_topology", None)
        if not callable(refresh):
            raise RuntimeError("topology refresh requires a topology-aware protocol executor")
        return refresh()

    def route(self, key: str | bytes) -> Any:
        """Look up which server and shard a key or partition belongs to.

        For finding out why one server gets more work than the others.

        Args:
            key: A key, or a Flow's partition key.

        Returns:
            A dict with ``slot``, ``shard``, ``leader_node`` and ``endpoint``.

        Raises:
            RuntimeError: The client was not made with ``from_urls`` (or
                ``ha_routing=True``).

        Example:
            ::

                from ferricstore import FlowClient

                client = FlowClient.from_urls(["ferric://db-1:6388", "ferric://db-2:6388"])
                print((client.route("tenant-acme"))["leader_node"])
        """
        route = getattr(self.executor, "route", None)
        if not callable(route):
            raise RuntimeError("route lookup requires a topology-aware protocol executor")
        return route(key)

    def pipeline(self) -> CommandPipeline:
        """Send several different commands in one round trip.

        It saves time only: the commands are not one unit, and others may run between them.
        For all or nothing use ``transaction``. For many of the same kind use the ``_many``
        methods.

        Returns:
            A :class:`CommandPipeline`.

        Example:
            >>> with client.pipeline() as pipe:
            ...     added = pipe.command("PING").command("CLUSTER.ROLE")
            >>> pipe.results
            [b'PONG', b'voter']
        """
        return CommandPipeline(cast(FlowClient, self))

    def transaction(
        self,
        key: str | bytes | None = None,
        *,
        watch: Sequence[str] | None = None,
        multi: bool = True,
    ) -> TransactionSession:
        """Run several key-value commands as one unit: all of them, or none.

        The server does the commands when the block ends. Inside it every method answers
        ``b"QUEUED"``; the real answers are in ``results`` of the session afterwards. All keys
        must share a slot; see ``cluster_keyslot``.

        To decide by what a key holds, watch it, read it, and call ``multi`` when you start to
        write, as in the second example.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: One of the keys you will use, so that the right connection is chosen.
            watch: Keys that must not change before the block ends. If one did, nothing is
                done, and the block raises ``TransactionAbortedError``.
            multi: ``False`` lets you read first: commands are done at once until you call
                ``tx.multi()``.

        Returns:
            A :class:`TransactionSession`.

        Example:
            Move money between two accounts:

            >>> with client.transaction("{acme}:from") as tx:
            ...     queued = tx.command("DECRBY", "{acme}:from", 30)
            ...     queued = tx.command("INCRBY", "{acme}:to", 30)
            >>> client.kv_get("{acme}:to")
            b'30'

            Sell one when there is one, even when others sell at the same time:

            >>> client.incrby("stock", 3)
            3
            >>> with client.transaction(watch=["stock"], multi=False) as tx:
            ...     if int(tx.kv_get("stock")) > 0:
            ...         started = tx.multi()
            ...         queued = tx.decr("stock")
            >>> client.kv_get("stock")
            b'2'
        """
        return TransactionSession(cast(FlowClient, self), key=key, watch=watch, multi=multi)

    def pubsub_session(self) -> PubSubSession:
        """Open a session that receives messages others ``publish``.

        A message reaches whoever listens at that moment, and no one else. For work that
        must not be lost make a Flow instead.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            A :class:`PubSubSession` with a connection of its own. Close it.

        Example:
            >>> session = client.pubsub_session()
            >>> subscribed = session.subscribe("orders")
            >>> client.publish("orders", "order-42 paid")
            1
            >>> session.get_message(timeout=2).message
            b'order-42 paid'
            >>> session.close()
        """
        return PubSubSession(cast(FlowClient, self))

    def _acquire_session_client(
        self,
        keys: Sequence[str | bytes] | None = None,
    ) -> tuple[FlowClient, bool]:
        raw_executor = getattr(self.executor, "_executor", self.executor)
        session_keys = tuple(keys or ())
        acquire_session = getattr(raw_executor, "acquire_session_for_keys", None)
        if callable(acquire_session) and session_keys:
            session_executor = acquire_session(session_keys)
            session_client = FlowClient(session_executor, codec=self.codec)
            session_client.backpressure = self.backpressure
            return session_client, True
        acquire_session_for_key = (
            getattr(raw_executor, "acquire_session_for_key", None) if session_keys else None
        )
        if callable(acquire_session_for_key):
            session_executor = acquire_session_for_key(session_keys[0])
        else:
            acquire_session = getattr(raw_executor, "acquire_session", None)
            if not callable(acquire_session):
                return cast(FlowClient, self), False
            session_executor = acquire_session()
        session_client = FlowClient(session_executor, codec=self.codec)
        session_client.backpressure = self.backpressure
        return session_client, True

    def _acquire_subscription_client(self) -> tuple[FlowClient, bool]:
        """Acquire a connection owned for the lifetime of one event subscription."""
        raw_executor = getattr(self.executor, "_executor", self.executor)
        acquire_session = getattr(raw_executor, "acquire_dedicated_session", None)
        if not callable(acquire_session):
            return self._acquire_session_client()
        session_executor = acquire_session()
        session_client = FlowClient(session_executor, codec=self.codec)
        session_client.backpressure = self.backpressure
        return session_client, True

    def close(self) -> None:
        """Close the connections. The client cannot be used afterwards.

        Stop workers and close sessions that use the client first. Calling it twice does
        no harm. A client is not a context manager, so write ``try`` and ``finally``.

        Example:
            >>> from ferricstore import FlowClient
            >>> client = FlowClient.from_url("ferric://127.0.0.1:6388")
            >>> try:
            ...     made = client.create("mail-1", type="email")
            ... finally:
            ...     client.close()
        """
        if self._transaction_mode:
            self._transaction_mode = False
            self._resume_heartbeat()
        close = getattr(self.executor, "close", None)
        resources: list[Callable[[], Any]] = [self._fanout_executor.close]
        if callable(close):
            resources.append(close)
        close_resources_sync(resources)

    def _invalidate_connection(self) -> None:
        raw_executor = getattr(self.executor, "_executor", self.executor)
        invalidate = getattr(raw_executor, "invalidate", None)
        if callable(invalidate):
            invalidate()

    def subscribe_flow_wake(
        self,
        type: str,
        *,
        state: str | None = None,
        states: builtins.list[str] | None = None,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        priority: int | None = None,
        limit: int | None = None,
    ) -> Any:
        """Ask the server to tell you when Flows become ready, instead of asking again and again.

        It tells you that there is work, not which: claim when ``wait_event`` returns
        something. The workers do all this for you with ``protocol_wake_hints=True``. On
        ferricstore2 use ``open_push_subscription``, which hands you the Flows themselves.

        Kept for compatibility: ferricstore2 does not support it.

        Args:
            type: The type of Flow.
            state: Only this state.
            states: Only these states. Give this or ``state``.
            partition_key: Only this partition.
            partition_keys: Only these partitions. Give this or ``partition_key``.
            priority: Only this priority, 0 to 2. Every one when left out.
            limit: How many ready Flows you can take. The server stops telling you after
                that many, until you subscribe again.

        Returns:
            What the server subscribed you to.

        Raises:
            RuntimeError: The connection cannot receive events, for example over HTTP.
            FerricStoreError: The server does not support it.

        Example:
            ::

                client.subscribe_flow_wake("email", state="queued", limit=100)
                while running:
                    if client.wait_event(timeout=5) is not None:
                        for job in client.claim_due("email", worker="mailer-1", limit=100):
                            send(job)
        """
        subscribe = getattr(self.executor, "subscribe_flow_wake", None)
        if not callable(subscribe):
            raise RuntimeError("FLOW_WAKE subscriptions require protocol executor event support")
        return subscribe(
            type,
            state=state,
            states=states,
            partition_key=partition_key,
            partition_keys=partition_keys,
            priority=priority,
            limit=limit,
        )

    def wait_event(self, timeout: float | None = None) -> Any | None:
        """Wait for the next thing the server tells you by itself, such as a wake-up.

        Args:
            timeout: How long to wait, in seconds. ``None`` waits without end, ``0`` only
                looks.

        Returns:
            A dict with ``b"event"`` and ``b"payload"``, or ``None`` when nothing came in
            time or the connection cannot receive events.

        Example:
            >>> client.wait_event(timeout=0) is None
            True
        """
        wait_event = getattr(self.executor, "wait_event", None)
        if not callable(wait_event):
            return None
        return wait_event(timeout=timeout)


class FlowClient(
    _ClientCoreMixin,
    _ClientManagementMixin,
    _ClientProducerMixin,
    _ClientValuesMixin,
    _ClientClaimsMixin,
    _ClientMutationsMixin,
    _ClientPushMixin,
    _ClientReleasesMixin,
    _ClientQueriesMixin,
    _ClientSchedulesMixin,
    _ClientEffectsMixin,
    _ClientGovernanceMixin,
    _ClientWorkersMixin,
    _ClientArchiveMixin,
    _ClientSupportMixin,
    DataCommandsMixin,
    SyncFlowClientMarker,
):
    """Talks to a server: make Flows, claim and finish them, and read and write data.

    One client serves a whole program. It is safe to use from several threads, and it
    opens its connection when you make it. Call ``close`` at the end. For handlers that
    the SDK runs in a loop use :class:`QueueClient` (one state) or
    :class:`WorkflowClient` (several states); for ``asyncio`` use
    :class:`AsyncFlowClient`.

    It works with ferricstore2, which has Flows only. The key-value commands, such as ``set``
    and ``hset``, are kept for compatibility: ferricstore2 does not support them, and each of
    them says so.

    Example:
        Hand over an e-mail to be sent, and send it somewhere else later:

        >>> from ferricstore import FlowClient
        >>> client = FlowClient.from_url("ferric://127.0.0.1:6388")
        >>> client.create("mail-1", type="email", payload="to ann@example.com")
        b'OK'
        >>> [job] = client.claim_due("email", worker="mailer-1")
        >>> job.payload
        b'to ann@example.com'
        >>> client.complete(
        ...     job.id,
        ...     lease_token=job.lease_token,
        ...     fencing_token=job.fencing_token,
        ...     partition_key=job.partition_key,
        ... )
        b'OK'
        >>> client.close()
    """
