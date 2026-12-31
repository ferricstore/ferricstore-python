"""The ``async`` client itself: making one, closing it, and sending commands."""

from __future__ import annotations

import builtins
import inspect
from collections.abc import Sequence
from typing import Any, cast
from urllib.parse import urlparse

from ferricstore.adapters import AsyncCommandExecutor
from ferricstore.async_client_archive import _AsyncClientArchiveMixin
from ferricstore.async_client_claims import _AsyncClientClaimsMixin
from ferricstore.async_client_effects import _AsyncClientEffectsMixin
from ferricstore.async_client_governance import _AsyncClientGovernanceMixin
from ferricstore.async_client_management import _AsyncClientManagementMixin
from ferricstore.async_client_mutations import _AsyncClientMutationsMixin
from ferricstore.async_client_producer import _AsyncClientProducerMixin
from ferricstore.async_client_queries import _AsyncClientQueriesMixin
from ferricstore.async_client_releases import _AsyncClientReleasesMixin
from ferricstore.async_client_schedules import _AsyncClientSchedulesMixin
from ferricstore.async_client_sessions import (
    AsyncCommandPipeline,
    AsyncPubSubSession,
    AsyncTransactionSession,
    _AsyncErrorMappingExecutor,
)
from ferricstore.async_client_state import _AsyncClientMixinBase
from ferricstore.async_client_support import _AsyncClientSupportMixin
from ferricstore.async_client_workers import _AsyncClientWorkersMixin
from ferricstore.async_commands import AsyncDataCommandsMixin
from ferricstore.backpressure import (
    BackpressureController,
    BackpressurePolicy,
    backpressure_scope_for,
)
from ferricstore.client_helpers import (
    _append,
    _named_compute_timeout,
    _ok_response,
    _parse_hotness,
    _parse_kv_response,
    _validate_ownership_token,
)
from ferricstore.client_markers import SyncFlowClientMarker
from ferricstore.codecs import Codec, RawCodec
from ferricstore.command_core import normalize_command_name
from ferricstore.config_validation import validate_string_sequence
from ferricstore.errors import InvalidCommandError
from ferricstore.metrics_response import metrics_text_response, parse_metrics_response
from ferricstore.types import (
    FetchOrComputeResult,
    KeyInfo,
    RateLimitResult,
)


class _AsyncClientCoreMixin(_AsyncClientMixinBase):
    def __init__(
        self,
        executor: AsyncCommandExecutor,
        *,
        codec: Codec | None = None,
        backpressure: BackpressurePolicy | None = None,
    ) -> None:
        """Make a client over a connection you built yourself.

        Most programs use ``from_url``. Use this in tests, with an executor that records
        the commands, or for a connection with settings of its own.

        Args:
            executor: Anything with an awaitable ``execute_command(*args)`` method. See
                :class:`AsyncCommandExecutor`.
            codec: How values become bytes and back. :class:`RawCodec` when left out: it
                takes text and bytes and returns bytes. Use :class:`JsonCodec` for dicts.
            backpressure: What to do when the server says it is busy. See
                :class:`BackpressurePolicy`.
        """
        if isinstance(executor, SyncFlowClientMarker):
            raise TypeError(
                "AsyncFlowClient requires an async executor or URL; "
                "use AsyncFlowClient.from_url(...) instead of passing FlowClient"
            )
        self.executor = _AsyncErrorMappingExecutor(executor)
        self.codec = codec if codec is not None else RawCodec()
        self.backpressure = BackpressureController(
            backpressure,
            scope=backpressure_scope_for(executor),
        )
        self._transaction_mode = False

    @classmethod
    def from_url(
        cls,
        url: str,
        *,
        codec: Codec | None = None,
        backpressure: BackpressurePolicy | None = None,
        **kwargs: Any,
    ) -> AsyncFlowClient:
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
                :class:`AsyncProtocolAdapter`. For ``http://`` see
                :class:`AsyncHttpAdapter`.

        Returns:
            The client. It connects at the first command.

        Raises:
            ValueError: The address starts with something else, or an option is not
                valid.
            FerricStoreError: The server cannot be reached, or refuses the login. With
                ``asyncio`` the first command raises this.

        Example:
            Keep payloads as dicts, and wait at most five seconds for an answer:

            >>> from ferricstore import AsyncFlowClient, JsonCodec
            >>> client = AsyncFlowClient.from_url(
            ...     "ferric://127.0.0.1:6388", codec=JsonCodec(), timeout=5
            ... )
            >>> await client.create("order-1", type="order", payload={"total": 99})
            b'OK'
            >>> [job] = await client.claim_due("order", worker="billing-1")
            >>> job.payload
            {'total': 99}
            >>> await client.close()
        """
        scheme = urlparse(url).scheme.lower()
        if scheme in {"http", "https"}:
            from ferricstore.http_adapter import AsyncHttpAdapter

            return cast(
                "AsyncFlowClient",
                cls(
                    AsyncHttpAdapter.from_url(url, **kwargs),
                    codec=codec,
                    backpressure=backpressure,
                ),
            )
        if scheme not in {"ferric", "ferrics"}:
            raise ValueError(
                "FerricStore SDK URLs must use ferric://, ferrics://, http://, or https://"
            )

        from ferricstore.protocol import AsyncProtocolAdapterPool

        return cast(
            "AsyncFlowClient",
            cls(
                AsyncProtocolAdapterPool.from_url(url, **kwargs),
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
    ) -> AsyncFlowClient:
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

                from ferricstore import AsyncFlowClient

                client = AsyncFlowClient.from_urls(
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

        from ferricstore.protocol import AsyncProtocolAdapterPool

        return cast(
            "AsyncFlowClient",
            cls(
                AsyncProtocolAdapterPool.from_urls(list(resolved_urls), **kwargs),
                codec=codec,
                backpressure=backpressure,
            ),
        )

    async def close(self) -> None:
        """Close the connections. The client cannot be used afterwards.

        Stop workers and close sessions that use the client first. Calling it twice does
        no harm. A client is not a context manager, so write ``try`` and ``finally``.

        Example:
            >>> from ferricstore import AsyncFlowClient
            >>> client = AsyncFlowClient.from_url("ferric://127.0.0.1:6388")
            >>> try:
            ...     made = await client.create("mail-1", type="email")
            ... finally:
            ...     await client.close()
        """
        if self._transaction_mode:
            self._transaction_mode = False
            await self._set_heartbeat_paused(False)
        close = getattr(self.executor, "close", None)
        if callable(close):
            result = close()
            if inspect.isawaitable(result):
                await result

    async def _invalidate_connection(self) -> None:
        raw_executor = getattr(self.executor, "_executor", self.executor)
        invalidate = getattr(raw_executor, "invalidate", None)
        if not callable(invalidate):
            return
        result = invalidate()
        if inspect.isawaitable(result):
            await result

    async def command(self, *args: Any) -> Any:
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
            >>> await client.command("PING")
            b'PONG'
        """
        if not args:
            return await self.executor.execute_command(*args)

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
            await self._set_heartbeat_paused(True)

        try:
            if self._transaction_mode and not tx_control:
                result = await self.executor.execute_command("COMMAND_EXEC", args[0], *args[1:])
            else:
                result = await self.executor.execute_command(*args)
        except BaseException:
            if starting_transaction:
                await self._set_heartbeat_paused(False)
            raise
        finally:
            if name in {"EXEC", "DISCARD"}:
                self._transaction_mode = False
                if ending_transaction:
                    await self._set_heartbeat_paused(False)

        if name == "MULTI":
            self._transaction_mode = True

        return result

    async def _set_heartbeat_paused(self, paused: bool) -> None:
        method = getattr(
            self.executor,
            "pause_heartbeat" if paused else "resume_heartbeat",
            None,
        )
        if not callable(method):
            return
        result = method()
        if inspect.isawaitable(result):
            await result

    async def refresh_topology(self) -> Any:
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

                from ferricstore import AsyncFlowClient

                client = AsyncFlowClient.from_urls(["ferric://db-1:6388", "ferric://db-2:6388"])
                await client.refresh_topology()
        """
        refresh = getattr(self.executor, "refresh_topology", None)
        if not callable(refresh):
            raise RuntimeError("topology refresh requires a topology-aware protocol executor")
        result = refresh()
        if inspect.isawaitable(result):
            return await result
        return result

    async def route(self, key: str | bytes) -> Any:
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

                from ferricstore import AsyncFlowClient

                client = AsyncFlowClient.from_urls(["ferric://db-1:6388", "ferric://db-2:6388"])
                print((await client.route("tenant-acme"))["leader_node"])
        """
        route = getattr(self.executor, "route", None)
        if not callable(route):
            raise RuntimeError("route lookup requires a topology-aware protocol executor")
        result = route(key)
        if inspect.isawaitable(result):
            return await result
        return result

    def pipeline(self) -> AsyncCommandPipeline:
        """Send several different commands in one round trip.

        It saves time only: the commands are not one unit, and others may run between them.
        For all or nothing use ``transaction``. For many of the same kind use the ``_many``
        methods.

        Returns:
            A :class:`AsyncCommandPipeline`.

        Example:
            >>> async with client.pipeline() as pipe:
            ...     added = pipe.command("PING").command("CLUSTER.ROLE")
            >>> pipe.results
            [b'PONG', b'voter']
        """
        return AsyncCommandPipeline(cast("AsyncFlowClient", self))

    def transaction(
        self,
        key: str | bytes | None = None,
        *,
        watch: Sequence[str] | None = None,
        multi: bool = True,
    ) -> AsyncTransactionSession:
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
            A :class:`AsyncTransactionSession`.

        Example:
            Move money between two accounts:

            >>> async with client.transaction("{acme}:from") as tx:
            ...     queued = await tx.command("DECRBY", "{acme}:from", 30)
            ...     queued = await tx.command("INCRBY", "{acme}:to", 30)
            >>> await client.kv_get("{acme}:to")
            b'30'

            Sell one when there is one, even when others sell at the same time:

            >>> await client.incrby("stock", 3)
            3
            >>> async with client.transaction(watch=["stock"], multi=False) as tx:
            ...     if int(await tx.kv_get("stock")) > 0:
            ...         started = await tx.multi()
            ...         queued = await tx.decr("stock")
            >>> await client.kv_get("stock")
            b'2'
        """
        return AsyncTransactionSession(
            cast("AsyncFlowClient", self), key=key, watch=watch, multi=multi
        )

    def pubsub_session(self) -> AsyncPubSubSession:
        """Open a session that receives messages others ``publish``.

        A message reaches whoever listens at that moment, and no one else. For work that
        must not be lost make a Flow instead.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            A :class:`AsyncPubSubSession` with a connection of its own. Close it.

        Example:
            >>> session = client.pubsub_session()
            >>> subscribed = await session.subscribe("orders")
            >>> await client.publish("orders", "order-42 paid")
            1
            >>> (await session.get_message(timeout=2)).message
            b'order-42 paid'
            >>> await session.close()
        """
        return AsyncPubSubSession(cast("AsyncFlowClient", self))

    async def _acquire_session_client(
        self,
        keys: Sequence[str | bytes] | None = None,
    ) -> tuple[AsyncFlowClient, bool]:
        raw_executor = getattr(self.executor, "_executor", self.executor)
        session_keys = tuple(keys or ())
        acquire_session = getattr(raw_executor, "acquire_session_for_keys", None)
        if callable(acquire_session) and session_keys:
            session_executor = acquire_session(session_keys)
            if inspect.isawaitable(session_executor):
                session_executor = await session_executor
            session_client = cast(
                "AsyncFlowClient",
                type(self)(session_executor, codec=self.codec),
            )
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
                return cast("AsyncFlowClient", self), False
            session_executor = acquire_session()
        if inspect.isawaitable(session_executor):
            session_executor = await session_executor
        session_client = cast(
            "AsyncFlowClient",
            type(self)(session_executor, codec=self.codec),
        )
        session_client.backpressure = self.backpressure
        return session_client, True

    async def _acquire_subscription_client(self) -> tuple[AsyncFlowClient, bool]:
        """Acquire a connection owned for the lifetime of one event subscription."""
        raw_executor = getattr(self.executor, "_executor", self.executor)
        acquire_session = getattr(raw_executor, "acquire_dedicated_session", None)
        if not callable(acquire_session):
            return await self._acquire_session_client()
        session_executor = acquire_session()
        if inspect.isawaitable(session_executor):
            session_executor = await session_executor
        session_client = cast(
            "AsyncFlowClient",
            type(self)(session_executor, codec=self.codec),
        )
        session_client.backpressure = self.backpressure
        return session_client, True

    async def subscribe_flow_wake(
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

                await client.subscribe_flow_wake("email", state="queued", limit=100)
                while running:
                    if await client.wait_event(timeout=5) is not None:
                        for job in await client.claim_due("email", worker="mailer-1", limit=100):
                            send(job)
        """
        subscribe = getattr(self.executor, "subscribe_flow_wake", None)
        if not callable(subscribe):
            raise RuntimeError("FLOW_WAKE subscriptions require protocol executor event support")
        result = subscribe(
            type,
            state=state,
            states=states,
            partition_key=partition_key,
            partition_keys=partition_keys,
            priority=priority,
            limit=limit,
        )
        if inspect.isawaitable(result):
            return await result
        return result

    async def wait_event(self, timeout: float | None = None) -> Any | None:
        """Wait for the next thing the server tells you by itself, such as a wake-up.

        Args:
            timeout: How long to wait, in seconds. ``None`` waits without end, ``0`` only
                looks.

        Returns:
            A dict with ``b"event"`` and ``b"payload"``, or ``None`` when nothing came in
            time or the connection cannot receive events.

        Example:
            >>> await client.wait_event(timeout=0) is None
            True
        """
        wait_event = getattr(self.executor, "wait_event", None)
        if not callable(wait_event):
            return None
        result = wait_event(timeout=timeout)
        if inspect.isawaitable(result):
            return await result
        return result

    async def cas(self, key: str, expected: Any, value: Any, *, ex: int | None = None) -> bool:
        """Replace a value only when it still is what you read.

        For changes that depend on the old value, when several programs may change the
        same key: read it, work out the new value, and write it with ``cas``. When the
        answer is ``False`` someone else was faster; read again and retry.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The key to change.
            expected: The value you read. Compared after the client's codec.
            value: The new value.
            ex: Let the key expire after this many seconds. When left out, a time to
                live the key already has stays.

        Returns:
            ``True`` when the value was replaced. ``False`` when it differs, or there is
            no such key.

        Example:
            Take one item out of stock without selling the same one twice:

            >>> await client.set("stock:42", "5")
            b'OK'
            >>> await client.cas("stock:42", expected="5", value="4")
            True
            >>> await client.cas("stock:42", expected="5", value="3")
            False
        """
        args: builtins.list[Any] = [
            "CAS",
            key,
            self.codec.encode(expected),
            self.codec.encode(value),
        ]
        _append(args, "EX", ex)
        return bool(await self.executor.execute_command(*args))

    async def lock(self, key: str, owner: str, ttl_ms: int) -> bool:
        """Take a lock, so that only one program does something at a time.

        The lock ends by itself after ``ttl_ms``, so a program that crashes does not hold
        it for ever. For work that must not be lost or done twice, a Flow is the better
        choice: it keeps the work as well as the right to do it.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The name of the lock.
            owner: Who takes it. Use a text no one else uses, such as a new UUID: anyone
                who gives the same owner may release or extend the lock.
            ttl_ms: How long to hold it, in milliseconds. Extend it with
                ``extend_lock`` when the work takes longer.

        Returns:
            ``True``. A lock you already hold is taken again with the new time.

        Raises:
            LockHeldError: Someone else has it. Try again later, or skip the work.

        Example:
            Let one server of many send the daily report:

            >>> await client.lock("daily-report", owner="web-1", ttl_ms=60_000)
            True
            >>> await client.lock("daily-report", owner="web-2", ttl_ms=60_000)
            Traceback (most recent call last):
                ...
            LockHeldError: ...
            >>> await client.unlock("daily-report", owner="web-1")
            1
        """
        return _ok_response(await self.executor.execute_command("LOCK", key, owner, ttl_ms))

    async def unlock(self, key: str, owner: str) -> int:
        """Release a lock you hold, so the next program does not wait for it to end.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The name of the lock.
            owner: The owner you gave to ``lock``.

        Returns:
            ``1``. Also when the lock had already ended, so this does not tell you
            whether you held it all the time.

        Raises:
            LockNotOwnedError: Someone else holds it now. Your lock ended before the work
                did: take a longer ``ttl_ms`` or call ``extend_lock``.

        Example:
            >>> await client.lock("invoice-run", owner="billing-1", ttl_ms=30_000)
            True
            >>> await client.unlock("invoice-run", owner="billing-1")
            1
        """
        return int(await self.executor.execute_command("UNLOCK", key, owner))

    async def extend_lock(self, key: str, owner: str, ttl_ms: int) -> int:
        """Hold a lock longer, while the work it protects is still running.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The name of the lock.
            owner: The owner you gave to ``lock``.
            ttl_ms: The new time to hold it, in milliseconds, counted from now.

        Returns:
            ``1``.

        Raises:
            LockNotOwnedError: You do not hold the lock any more. Stop the work: someone
                else may have started it.

        Example:
            >>> await client.lock("invoice-run", owner="billing-1", ttl_ms=30_000)
            True
            >>> await client.extend_lock("invoice-run", owner="billing-1", ttl_ms=60_000)
            1
        """
        return int(await self.executor.execute_command("EXTEND", key, owner, ttl_ms))

    async def ratelimit_add(
        self,
        key: str,
        *,
        window_ms: int,
        max: int,
        count: int = 1,
    ) -> RateLimitResult:
        """Count an action and say whether it is still within the limit.

        Uses a sliding window: at most ``max`` in any ``window_ms``. A refused action is
        not counted. To limit how many Flows do something in a time, use a budget
        (``budget_reserve``) instead.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: What to count, such as ``"login:203.0.113.7"``.
            window_ms: The length of the window, in milliseconds.
            max: How many are allowed in one window.
            count: How many this action is worth.

        Returns:
            A :class:`RateLimitResult`. Read ``allowed``; when it is ``False`` wait
            ``reset_ms`` before trying again.

        Example:
            Slow down someone who guesses passwords:

            >>> for attempt in range(3):
            ...     answer = await client.ratelimit_add("login:ann", window_ms=60_000, max=2)
            ...     print(answer.status, answer.remaining)
            allowed 1
            allowed 0
            denied 0
        """
        return RateLimitResult.from_resp(
            await self.executor.execute_command("RATELIMIT.ADD", key, window_ms, max, count)
        )

    async def key_info(self, key: str) -> KeyInfo:
        """Look at one key: its type, its size, how long it lives, and where its value is.

        For finding out why something is slow or uses much memory.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The key to look at.

        Returns:
            A :class:`KeyInfo`. Its ``type`` is ``"none"`` when there is no such key.

        Example:
            >>> await client.set("report:2026", "x" * 5000)
            b'OK'
            >>> info = await client.key_info("report:2026")
            >>> info.type, info.value_size
            ('string', 5000)
        """
        return KeyInfo.from_resp(await self.executor.execute_command("FERRICSTORE.KEY_INFO", key))

    async def fetch_or_compute(
        self,
        key: str,
        *,
        ttl_ms: int,
        hint: str | None = None,
    ) -> FetchOrComputeResult:
        """Read a cached value, or be told that it is your turn to make it.

        For values that are slow to make and asked for by many at once. When the value is
        missing, one caller gets the job of making it. The others wait for that caller's
        answer, so the database behind the cache gets one query and not a thousand.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The cache key.
            ttl_ms: How long you may take to make the value, in milliseconds. After that
                the next caller gets the job.
            hint: A short text for whoever makes the value. It comes back in the result.

        Returns:
            A :class:`FetchOrComputeResult`. With ``hit`` the value is in ``value``. With
            ``should_compute`` make it, and hand it in with ``fetch_or_compute_result``, or
            with ``fetch_or_compute_error`` when that fails.

        Raises:
            FerricStoreError: The caller that had the job reported an error, or did not
                answer in time.

        Example:
            >>> found = await client.fetch_or_compute("weather:oslo", ttl_ms=5_000)
            >>> found.should_compute
            True
            >>> await client.fetch_or_compute_result(
            ...     "weather:oslo", found.ownership_token, "sunny", ttl_ms=60_000
            ... )
            True
            >>> (await client.fetch_or_compute("weather:oslo", ttl_ms=5_000)).value
            b'sunny'
        """
        args: builtins.list[Any] = ["FETCH_OR_COMPUTE", key, ttl_ms]
        if hint is not None:
            args.append(hint)
        with _named_compute_timeout():
            response = await self.executor.execute_command(*args)
        return FetchOrComputeResult.from_resp(response, decode=self.codec.decode)

    async def fetch_or_compute_result(
        self,
        key: str,
        ownership_token: bytes,
        value: Any,
        *,
        ttl_ms: int,
    ) -> bool:
        """Hand in the value ``fetch_or_compute`` asked you to make.

        Stores it and gives it to every caller that is waiting for it.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The cache key.
            ownership_token: The token from the :class:`FetchOrComputeResult`.
            value: The value, run through the client's codec.
            ttl_ms: How long to keep it, in milliseconds.

        Returns:
            ``True``.

        Raises:
            FerricStoreError: The job is not yours any more, because it took longer than
                the ``ttl_ms`` of ``fetch_or_compute``. Nothing is stored; the value you
                made is still good to use yourself.

        Example:
            >>> found = await client.fetch_or_compute("menu:today", ttl_ms=5_000)
            >>> await client.fetch_or_compute_result(
            ...     "menu:today", found.ownership_token, "soup", ttl_ms=3_600_000
            ... )
            True
        """
        _validate_ownership_token(ownership_token)
        response = await self.executor.execute_command(
            "FETCH_OR_COMPUTE_RESULT",
            key,
            ownership_token,
            self.codec.encode(value),
            ttl_ms,
        )
        return _ok_response(response)

    async def fetch_or_compute_error(
        self,
        key: str,
        ownership_token: bytes,
        message: str,
    ) -> bool:
        """Say that you could not make the value ``fetch_or_compute`` asked you for.

        The callers that are waiting get the error at once, and the next call gets the
        job again. Without this they wait until your time is over.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The cache key.
            ownership_token: The token from the :class:`FetchOrComputeResult`.
            message: What went wrong. The waiting callers see it.

        Returns:
            ``True``.

        Example:
            >>> found = await client.fetch_or_compute("weather:oslo", ttl_ms=5_000)
            >>> await client.fetch_or_compute_error(
            ...     "weather:oslo", found.ownership_token, "weather service is down"
            ... )
            True
        """
        _validate_ownership_token(ownership_token)
        return _ok_response(
            await self.executor.execute_command(
                "FETCH_OR_COMPUTE_ERROR",
                key,
                ownership_token,
                message,
            )
        )

    async def cluster_health(self) -> Any:
        """Read whether every shard of the server works.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            One entry per shard (``"shard_0"``, ...) with ``role``, ``status``, ``keys``
            and ``memory_bytes``.

        Example:
            A health check for monitoring:

            >>> health = await client.cluster_health()
            >>> all(shard["status"] == "ok" for shard in health.values())
            True
        """
        return _parse_kv_response(await self.executor.execute_command("CLUSTER.HEALTH"))

    async def cluster_stats(self) -> Any:
        """Read how many keys each shard holds and how much memory they take.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            ``keys`` and ``memory_bytes`` for each shard, and ``total_keys`` and
            ``total_memory_bytes`` for the server.

        Example:
            >>> await client.set("order:1", "paid")
            b'OK'
            >>> stats = await client.cluster_stats()
            >>> stats["total_keys"] >= 1
            True
        """
        return _parse_kv_response(await self.executor.execute_command("CLUSTER.STATS"))

    async def cluster_keyslot(self, key: str) -> int:
        """Work out which of the 1,024 slots a key belongs to.

        Keys in one slot can be used together in one command or transaction. Give keys
        the same text in braces to put them in one slot.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            key: The key.

        Returns:
            The slot, 0 to 1,023.

        Example:
            >>> cart = await client.cluster_keyslot("{user-7}:cart")
            >>> cart == await client.cluster_keyslot("{user-7}:orders")
            True
        """
        return int(await self.executor.execute_command("CLUSTER.KEYSLOT", key))

    async def cluster_slots(self) -> Any:
        """Read which shard holds which slots.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            A list of ``[first slot, last slot, shard]``.

        Example:
            On a server with two shards::

                await client.cluster_slots()
                # [[0, 511, 0], [512, 1023, 1]]
        """
        return await self.executor.execute_command("CLUSTER.SLOTS")

    async def cluster_status(self) -> Any:
        """Read the state of the cluster: its nodes, and who leads each shard.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            A dict with ``mode``, ``role`` and ``node`` of the server that answered,
            ``sync_status``, ``connected_nodes``, and for each shard its ``leader`` and
            ``members``.

        Example:
            >>> status = await client.cluster_status()
            >>> status["mode"], status["role"]
            ('standalone', 'voter')
        """
        return _parse_kv_response(await self.executor.execute_command("CLUSTER.STATUS"))

    async def cluster_role(self) -> Any:
        """Read what the server that answers does in its cluster.

        Returns:
            ``b"voter"``: it takes part in every decision and can lead. ``b"replica"``: it
            copies everything and answers reads. A server on its own is a voter.

        Example:
            >>> await client.cluster_role()
            b'voter'
        """
        return await self.executor.execute_command("CLUSTER.ROLE")

    async def cluster_features(self) -> Any:
        """Read which feature level the cluster uses, and which it could use.

        After an upgrade the servers stay on the old level, so that you can still go back.
        ``cluster_features_raise`` ends that.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            ``supported`` (the highest level this release knows), ``active`` (the level in
            use) and the level of each shard.

        Example:
            >>> levels = await client.cluster_features()
            >>> levels["supported"] >= levels["active"]
            True
        """
        return _parse_kv_response(await self.executor.execute_command("CLUSTER.FEATURES"))

    async def cluster_features_raise(self, level: int) -> Any:
        """Switch the cluster to a newer feature level after an upgrade.

        Do this once every server runs the new release and you do not want to go back: an
        older release cannot read what the new level writes.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            level: The new level, up to ``cluster_features()["supported"]``.

        Returns:
            The levels after the change, as ``cluster_features`` gives them.

        Raises:
            FerricStoreError: A member does not support the level yet. Upgrade it first.

        Example:
            ::

                levels = await client.cluster_features()
                await client.cluster_features_raise(levels["supported"])
        """
        return _parse_kv_response(
            await self.executor.execute_command("CLUSTER.FEATURES.RAISE", level)
        )

    async def cluster_join(self, node: str, *, replace: bool = False) -> bool:
        """Add a server to the cluster.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            node: The new server's node name. The servers must be connected already.
            replace: ``True`` accepts a server that has data already, and deletes that
                data. Without it such a server is refused.

        Returns:
            ``True`` when it was added.

        Raises:
            FerricStoreError: The node name is not known, or adding it failed.

        Example:
            ::

                await client.cluster_join("ferricstore@db-3")
        """
        args: builtins.list[Any] = ["CLUSTER.JOIN", node]
        if replace:
            args.append("REPLACE")
        return _ok_response(await self.executor.execute_command(*args))

    async def cluster_leave(self) -> bool:
        """Take the server that answers out of its cluster, before you switch it off.

        Connect to that server directly: the command acts on whichever server gets it.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Returns:
            ``True`` when it left.

        Example:
            ::

                from ferricstore import AsyncFlowClient

                leaving = AsyncFlowClient.from_url("ferric://db-3:6388")
                try:
                    await leaving.cluster_leave()
                finally:
                    await leaving.close()
        """
        return _ok_response(await self.executor.execute_command("CLUSTER.LEAVE"))

    async def cluster_failover(self, shard_index: int, target_node: str) -> bool:
        """Move the lead of one shard to another server.

        For moving work away from a server before you restart it.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            shard_index: The shard, from 0.
            target_node: The node name of the member that should lead.

        Returns:
            ``True`` when the lead moved.

        Raises:
            FerricStoreError: The node is not known or cannot lead.

        Example:
            ::

                await client.cluster_failover(0, "ferricstore@db-2")
        """
        return _ok_response(
            await self.executor.execute_command("CLUSTER.FAILOVER", shard_index, target_node)
        )

    async def cluster_promote(self, node: str) -> bool:
        """Make a replica a voter, so that it takes part in decisions and can lead.

        The server must run as a cluster.

        Args:
            node: The member's name.

        Returns:
            ``True`` when it is a voter for every shard.

        Raises:
            FerricStoreError: The server is not in a cluster, or the change failed for
                some shards. Call it again when it did.

        Example:
            ::

                await client.cluster_promote("ferricstore@db-3")
        """
        return _ok_response(await self.executor.execute_command("CLUSTER.PROMOTE", node))

    async def cluster_demote(self, node: str) -> bool:
        """Make a voter a replica: it keeps a copy and answers reads, but does not vote.

        The server must run as a cluster.

        Args:
            node: The member's name.

        Returns:
            ``True`` when it is a replica for every shard.

        Raises:
            FerricStoreError: The server is not in a cluster, or the change was refused.

        Example:
            ::

                await client.cluster_demote("ferricstore@db-3")
        """
        return _ok_response(await self.executor.execute_command("CLUSTER.DEMOTE", node))

    async def ferricstore_config(self, *args: Any) -> Any:
        """Read or change how long the server collects writes before it saves them.

        A write waits up to ``window_ms`` for others, and all of them are saved together. A
        longer window means fewer disk writes and slower answers. It is set for each
        prefix, the part of the key before the first ``:``.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            *args: ``"GET"`` and maybe a prefix; ``"SET"``, a prefix, ``"window_ms"`` and a
                number; or ``"RESET"`` and a prefix.

        Returns:
            For ``GET`` a flat list of names and values, else ``b"OK"``.

        Example:
            Counters may wait 5 ms, so that many are saved at once:

            >>> await client.ferricstore_config("SET", "counter", "window_ms", 5)
            b'OK'
            >>> (await client.ferricstore_config("GET", "counter"))[:4]
            [b'prefix', b'counter', b'window_ms', b'5']
            >>> await client.ferricstore_config("RESET", "counter")
            b'OK'
        """
        return await self.executor.execute_command("FERRICSTORE.CONFIG", *args)

    async def ferricstore_hotness(self, *args: Any) -> Any:
        """Read how many reads came from memory and how many went to disk.

        A low ``hot_read_pct`` means the values in use do not fit in the server's memory,
        or are larger than it keeps there (64 KB by default).

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            *args: ``"TOP"`` and a number, for how many prefixes to count.

        Returns:
            A dict with ``hot_reads``, ``cold_reads``, ``hot_read_pct``,
            ``cold_reads_per_second`` and ``top_n``, as texts in bytes, and ``prefixes``: a
            list with a dict for each prefix, with ``prefix``, ``hot``, ``cold`` and
            ``cold_pct``. A prefix is the part of a key before its first ``:``.

        Example:
            >>> reads = await client.ferricstore_hotness()
            >>> float(reads["hot_read_pct"]) >= 0
            True
        """
        return _parse_hotness(await self.executor.execute_command("FERRICSTORE.HOTNESS", *args))

    async def ferricstore_metrics(self, *args: Any) -> Any:
        """Read the server's counters as numbers, to use in a program.

        ``ferricstore_metrics_text`` gives the same in Prometheus's format.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            *args: Not used: the server takes none.

        Returns:
            A dict of metric names and values.

        Example:
            >>> metrics = await client.ferricstore_metrics()
            >>> metrics["ferricstore_connected_clients"] >= 1
            True
        """
        return parse_metrics_response(
            await self.executor.execute_command("FERRICSTORE.METRICS", *args)
        )

    async def ferricstore_metrics_text(self, *args: Any) -> str:
        """Read the server's counters as Prometheus text, to pass on to your monitoring.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            *args: Not used: the server takes none.

        Returns:
            The text a Prometheus server reads.

        Example:
            >>> text = await client.ferricstore_metrics_text()
            >>> text.splitlines()[1]
            '# TYPE ferricstore_connected_clients gauge'
        """
        return metrics_text_response(
            await self.executor.execute_command("FERRICSTORE.METRICS", *args)
        )

    async def ferricstore_blobgc(self, *args: Any) -> Any:
        """Remove the files of large values that nothing uses any more, now.

        The server does this by itself from time to time. Call it when the disk is nearly
        full and you have just deleted many large values.

        Legacy command, kept for compatibility: ferricstore2 does not support it.

        Args:
            *args: Not used: the server takes none.

        Returns:
            A flat list of names and counts, such as ``b"deleted_files"`` and
            ``b"deleted_bytes"``.

        Example:
            >>> answer = await client.ferricstore_blobgc()
            >>> dict(zip(answer[::2], answer[1::2]))[b"deleted_files"]
            0
        """
        return await self.executor.execute_command("FERRICSTORE.BLOBGC", *args)


class AsyncFlowClient(
    _AsyncClientCoreMixin,
    _AsyncClientManagementMixin,
    _AsyncClientProducerMixin,
    _AsyncClientClaimsMixin,
    _AsyncClientMutationsMixin,
    _AsyncClientReleasesMixin,
    _AsyncClientQueriesMixin,
    _AsyncClientSchedulesMixin,
    _AsyncClientEffectsMixin,
    _AsyncClientGovernanceMixin,
    _AsyncClientWorkersMixin,
    _AsyncClientArchiveMixin,
    _AsyncClientSupportMixin,
    AsyncDataCommandsMixin,
):
    """Talks to a server from ``asyncio`` code: the same commands as :class:`FlowClient`.

    One client serves a whole program. Many tasks can use it at once; use it in the
    event loop that first used it. It connects at the first command. Call ``close`` at
    the end. For handlers that the SDK runs in a loop use :class:`AsyncQueueClient`
    (one state) or :class:`AsyncWorkflowClient` (several states).

    It works with ferricstore2, which has Flows only. The key-value commands, such as ``set``
    and ``hset``, are kept for compatibility: ferricstore2 does not support them, and each of
    them says so.

    Example:
        Hand over an e-mail to be sent, and send it somewhere else later:

        >>> from ferricstore import AsyncFlowClient
        >>> client = AsyncFlowClient.from_url("ferric://127.0.0.1:6388")
        >>> await client.create("mail-1", type="email", payload="to ann@example.com")
        b'OK'
        >>> [job] = await client.claim_due("email", worker="mailer-1")
        >>> job.payload
        b'to ann@example.com'
        >>> await client.complete(
        ...     job.id,
        ...     lease_token=job.lease_token,
        ...     fencing_token=job.fencing_token,
        ...     partition_key=job.partition_key,
        ... )
        b'OK'
        >>> await client.close()
    """
