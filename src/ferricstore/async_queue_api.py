"""Queues: Flows with one state, and workers that run a handler for each."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from types import TracebackType
from typing import Any, cast

from ferricstore.async_client_core import AsyncFlowClient
from ferricstore.async_ownership import (
    close_owned_resources_async,
    owned_runtime_resources,
    resolve_async_client_pair,
    rollback_async_resources,
)
from ferricstore.async_partitioning import (
    _validate_auto_partition_workers,
    _validate_server_shards,
)
from ferricstore.async_producer import AsyncProducerLoop
from ferricstore.async_queue_producer import _AsyncQueueProducerMixin
from ferricstore.async_queue_runtime import (
    ASYNC_QUEUE_WORKER_CONFIG_KEYS,
    FLOW_MANY_BATCH_LIMIT,
    AsyncErrorMode,
    AsyncFlowHandler,
    AsyncQueueFlowWorker,
    _client_from,
    _close_async_resource,
)
from ferricstore.async_wake import AsyncFlowWakeCoordinator
from ferricstore.claim_preference import ClaimPreference, PreferredPartitions, PreferredStates
from ferricstore.client_core import FlowClient
from ferricstore.config_validation import (
    validate_bool,
    validate_nonnegative_int,
    validate_optional_flow_priority,
    validate_optional_nonnegative_int,
    validate_positive_int,
    validate_string_sequence,
)
from ferricstore.lifecycle_core import (
    AsyncCloseCoordinator,
    AsyncCloseTaskRegistry,
    await_cancellation_safe,
    chain_cleanup_errors,
    close_resources_async,
    raise_primary_with_cleanup,
)
from ferricstore.policy_args import _ARCHIVE_UNSET, _ArchiveUnset
from ferricstore.policy_types import PolicySnapshot, build_install_policy_kwargs
from ferricstore.producer_commands import create_items
from ferricstore.retry_policy import RetryPolicy
from ferricstore.temporary_login import (
    LoginExpiringCallback,
    LoginExpiringEvent,
    _validate_optional_login_expiring_callback,
)
from ferricstore.types import (
    CreateItem,
    FlowStatePolicyLike,
    ValueConfig,
    WorkerConfig,
    normalize_exception_policy,
    resolve_worker_connection_counts,
)
from ferricstore.worker_core import (
    AsyncWorkerInvocationTracker,
    CloseDeadline,
    validate_worker_idle_timing,
)
from ferricstore.worker_drain import DEFAULT_DRAIN_TIMEOUT_S
from ferricstore.worker_heartbeat import WorkerPoolConfig
from ferricstore.worker_lease import AsyncLeaseKeeper
from ferricstore.worker_login import AsyncLoginKeeper
from ferricstore.worker_models import QueueFlowWorkerResult
from ferricstore.worker_pool_runtime import AsyncWorkerPoolKeeper, validate_worker_pool_option


class AsyncQueueFlow(_AsyncQueueProducerMixin):
    """Claim loops for one queue in one event loop. What ``AsyncQueue.worker()`` makes.

    It takes Flows that were made without a partition, and divides them among its
    ``workers``. For Flows of your own partitions use :class:`AsyncQueueFlowWorker`. It
    renews the lease of each Flow until its handler is done. A handler that does not
    ``await`` for longer than ``lease_ms`` stops the event loop and so the renewal too: do
    such work in a thread, with ``asyncio.to_thread``.

    Example:
        >>> from ferricstore import AsyncQueueFlow
        >>> emails = AsyncQueueFlow(client, type="email", concurrency=20, claim_payload=True)
        >>> await emails.enqueue("welcome-ann", payload="ann@example.com")
        b'OK'
        >>> async def send(job):
        ...     print("sending to", job.payload.decode())
        >>> result = await emails.run_once(send)
        sending to ann@example.com
        >>> await emails.close()
    """

    def __init__(
        self,
        client: AsyncFlowClient | FlowClient | str | Any,
        *,
        claim_client: AsyncFlowClient | FlowClient | str | Any | None = None,
        type: str,
        state: str = "queued",
        workers: int = 1,
        concurrency: int = 1,
        command_connections: int | None = None,
        claim_connections: int | None = None,
        batch_size: int = 10,
        lease_ms: int = 30_000,
        lease_renewal: bool = True,
        priority: int | None = None,
        claim_partition_batch_size: int = 1,
        complete_independent: bool = True,
        server_shards: int = 16,
        claim_values: Sequence[str] | None = None,
        claim_payload: bool = False,
        value_max_bytes: int | None = None,
        idle_sleep_s: float = 0.1,
        max_idle_sleep_s: float | None = None,
        protocol_wake_hints: bool = False,
        fuse_complete_claim: bool = False,
        block_ms: int | None = None,
        producer_loop_thread: bool = False,
        exception_policy: AsyncErrorMode | None = None,
        on_error: AsyncErrorMode | None = None,
        prefer_partitions: PreferredPartitions | None = None,
        prefer_states: PreferredStates | None = None,
        prefer_window_ms: int | None = None,
        worker_pool: WorkerPoolConfig | None = None,
        on_login_expiring: LoginExpiringCallback | None = None,
        _producer_url: str | None = None,
        _producer_url_kwargs: Mapping[str, Any] | None = None,
    ) -> None:
        """Prepare the claim loops. Nothing runs before ``run``, ``start`` or ``run_once``.

        Args:
            client: The client, or an address.
            claim_client: Another client, or an address, for the claims, so that a claim that
                waits does not hold up the rest.
            type: The type of Flow to work on.
            state: The state to claim from.
            workers: How many claim loops to run.
            concurrency: How many handlers each loop runs at the same time.
            command_connections: How many connections to use for everything but claims. Only
                when ``client`` is an address.
            claim_connections: How many connections to use for claims. Only when ``client`` or
                ``claim_client`` is an address.
            batch_size: How many Flows to claim at once, up to 1,000.
            lease_ms: How long the worker holds a claimed Flow, in milliseconds. The worker
                renews it until the handler is done, so this is how long the work of a
                crashed worker waits for another one.
            lease_renewal: ``False`` does not renew: another worker starts the same work when
                a handler takes longer than ``lease_ms``.
            priority: Only Flows of this priority: 0, 1 or 2. All, highest first, when left
                out.
            claim_partition_batch_size: How many groups of partitions one claim asks.
            complete_independent: ``True`` finishes each Flow of a batch on its own, so one
                refusal does not stop the others.
            server_shards: Into how many groups to divide the partitions, 1 to 1,024.
            claim_values: Names of the named values to load with each Flow.
            claim_payload: ``True`` loads the payloads. ``queue.worker()`` does so by itself.
            value_max_bytes: Leave out a named value larger than this many bytes;
                ``value_omitted`` of the job names it. ferricstore2 up to 0.2.13 sends every
                value whole.
            idle_sleep_s: How long to wait after a claim that found nothing, in seconds.
            max_idle_sleep_s: Let that wait double each time up to this many seconds, so an
                idle worker asks less often. The same as ``idle_sleep_s`` when left out.
            protocol_wake_hints: Kept for compatibility: ferricstore2 does not support it. Use
                ``block_ms`` or a push subscription.
            fuse_complete_claim: ``True`` finishes a batch and claims the next one in one
                request. It needs ``claim_payload=False`` and no ``claim_values``; a batch in
                which a handler failed is finished on its own.
            block_ms: When nothing is due, let the server hold the claim up to this many
                milliseconds and answer as soon as there is work. Less delay and fewer
                requests than ``idle_sleep_s`` alone. ``0`` waits indefinitely at the server,
                so ``run_once()`` on an idle queue blocks until work arrives and ``close()``
                can hit its timeout while waiting.
            producer_loop_thread: ``True`` sends new Flows from a thread of their own. Only
                when it knows the address.
            exception_policy: What to do when the handler raises: ``"retry"`` (the default)
                tries the Flow again later, ``"fail"`` ends it, ``"raise"`` lets the error out
                of the worker. See :class:`ExceptionPolicy`.
            on_error: The older name of ``exception_policy``. Give only one of the two.
            prefer_partitions: Partitions to take from first, best first, up to 16.
                Needs ferricstore2 0.2.12 or newer.
            prefer_states: States to take from first, best first, up to 16. Needs
                ferricstore2 0.2.18 or newer.
            prefer_window_ms: How long a Flow may be passed over for a preferred one, in
                milliseconds; the server uses 60,000.
            worker_pool: Opt-in :class:`WorkerPoolConfig` for server-coordinated preferred
                partition rendezvous (ADR-067). Off by default; cannot be combined with
                ``prefer_partitions``. Needs ferricstore2 0.2.18 or newer.
            on_login_expiring: Optional callback invoked with a :class:`LoginExpiringEvent`
                when a self-renewing temporary login reaches its ``max_seconds`` lifetime cap
                or is revoked/expired and the worker begins draining.
        """
        workers = validate_positive_int(workers, name="workers")
        _validate_auto_partition_workers(workers)
        server_shards = _validate_server_shards(server_shards)
        concurrency = validate_positive_int(concurrency, name="concurrency")
        batch_size = validate_positive_int(batch_size, name="batch_size")
        lease_ms = validate_positive_int(lease_ms, name="lease_ms")
        lease_renewal = validate_bool(lease_renewal, name="lease_renewal")
        priority = validate_optional_flow_priority(priority)
        claim_partition_batch_size = validate_positive_int(
            claim_partition_batch_size,
            name="claim_partition_batch_size",
        )
        if block_ms is not None:
            block_ms = validate_nonnegative_int(block_ms, name="block_ms")
        value_max_bytes = validate_optional_nonnegative_int(
            value_max_bytes,
            name="value_max_bytes",
        )
        complete_independent = validate_bool(
            complete_independent,
            name="complete_independent",
        )
        protocol_wake_hints = validate_bool(
            protocol_wake_hints,
            name="protocol_wake_hints",
        )
        fuse_complete_claim = validate_bool(
            fuse_complete_claim,
            name="fuse_complete_claim",
        )
        producer_loop_thread = validate_bool(
            producer_loop_thread,
            name="producer_loop_thread",
        )
        idle_sleep_s, max_idle_sleep_s = validate_worker_idle_timing(
            idle_sleep_s,
            max_idle_sleep_s,
        )
        if exception_policy is not None and on_error is not None:
            raise ValueError("exception_policy and on_error are mutually exclusive")
        resolved_on_error = normalize_exception_policy(
            exception_policy if exception_policy is not None else on_error,
            argument="exception_policy" if exception_policy is not None else "on_error",
        )
        resolved_claim_values = (
            list(validate_string_sequence(claim_values, name="claim_values"))
            if claim_values is not None
            else None
        )
        resolved_worker_pool = validate_worker_pool_option(
            worker_pool,
            prefer_partitions=prefer_partitions,
        )
        ClaimPreference.build(
            (
                resolved_worker_pool.partition_keys
                if resolved_worker_pool is not None
                else prefer_partitions
            ),
            prefer_window_ms,
            prefer_states,
            state=state,
            cap_partitions=resolved_worker_pool is not None,
        )
        on_login_expiring = _validate_optional_login_expiring_callback(on_login_expiring)
        command_pool_size, claim_pool_size = resolve_worker_connection_counts(
            workers=workers,
            concurrency=concurrency,
            command_connections=command_connections,
            claim_connections=claim_connections,
        )
        self._url = _producer_url
        if self._url is None and isinstance(client, str):
            self._url = client
        self._producer_url_kwargs = dict(_producer_url_kwargs or {})
        command_max_connections = (
            1 if isinstance(client, str) and command_connections is None else command_pool_size
        )
        clients = resolve_async_client_pair(
            client,
            claim_client,
            from_url=AsyncFlowClient.from_url,
            normalize=_client_from,
            command_kwargs={"max_connections": command_max_connections},
            claim_kwargs={"max_connections": claim_pool_size},
        )
        self.client = clients.command
        self.claim_client = clients.claim
        self._owns_client = clients.owns_command
        self._owns_claim_client = clients.owns_claim
        self.type = type
        self.state = state
        self.workers = workers
        self.concurrency = concurrency
        self.batch_size = min(batch_size, FLOW_MANY_BATCH_LIMIT)
        self.lease_ms = lease_ms
        self.lease_renewal = lease_renewal
        self.priority = priority
        self.claim_partition_batch_size = claim_partition_batch_size
        self.complete_independent = complete_independent
        self.server_shards = server_shards
        self.claim_values = resolved_claim_values
        self.claim_payload = validate_bool(claim_payload, name="claim_payload")
        self.value_max_bytes = value_max_bytes
        self.idle_sleep_s = idle_sleep_s
        self.max_idle_sleep_s = max_idle_sleep_s
        self.protocol_wake_hints = protocol_wake_hints
        self.fuse_complete_claim = fuse_complete_claim
        self.block_ms = block_ms
        self.producer_loop_thread = producer_loop_thread
        self._producer_loop = (
            AsyncProducerLoop(
                self._url,
                client_kwargs=self._producer_url_kwargs,
                client_factory=AsyncFlowClient.from_url,
            )
            if producer_loop_thread and self._url is not None
            else None
        )
        self.on_error = resolved_on_error
        self.prefer_partitions = prefer_partitions
        self.prefer_states = prefer_states
        self.prefer_window_ms = prefer_window_ms
        self.worker_pool = resolved_worker_pool
        self._pool_keeper: AsyncWorkerPoolKeeper | None = (
            AsyncWorkerPoolKeeper(
                self.client,
                resolved_worker_pool,
                default_worker=f"{self.type}:async-queue:{uuid.uuid4().hex}",
            )
            if resolved_worker_pool is not None
            else None
        )
        self.on_login_expiring = on_login_expiring
        self._login_keeper = AsyncLoginKeeper(
            self.client,
            on_drain=self._drain_for_expiring_login,
            on_login_expiring=self.on_login_expiring,
        )
        try:
            self._wake_coordinator = (
                AsyncFlowWakeCoordinator(
                    self.claim_client,
                    type=self.type,
                    state=self.state,
                    states=None,
                    partition_key=None,
                    partition_keys=None,
                    priority=self.priority,
                    limit=self.batch_size,
                    enabled=True,
                )
                if self.protocol_wake_hints
                else None
            )
        except BaseException:
            rollback_async_resources(clients.owned_resources())
            raise
        self._workers: list[AsyncQueueFlowWorker] = []
        self._tasks: list[asyncio.Task[None]] = []
        self._close_started = False
        self._closed = False
        self._close_task: asyncio.Task[None] | None = None
        self._invocations = AsyncWorkerInvocationTracker()
        self._close_operations = AsyncCloseTaskRegistry()

    async def run_once(
        self, handler: AsyncFlowHandler, *, worker_index: int = 0
    ) -> QueueFlowWorkerResult:
        """Claim one batch, run the handler for each Flow, and return. For tests and cron jobs.

        The handler gets the Flow. What it returns becomes the Flow's result, and an
        exception makes the Flow retry (see ``exception_policy``). To hand a Flow back
        unworked, return :func:`release`.

        Args:
            handler: The function, async or not.
            worker_index: Which of the ``workers`` to be.

        Returns:
            A :class:`QueueFlowWorkerResult` with the counts.

        Example:
            >>> from ferricstore import AsyncQueueFlow
            >>> emails = AsyncQueueFlow(client, type="email")
            >>> added = await emails.enqueue_many(["mail-1", "mail-2"])
            >>> async def send(job):
            ...     return "sent"
            >>> (await emails.run_once(send)).completed
            2
            >>> await emails.close()
        """

        async def run_worker_once() -> QueueFlowWorkerResult:
            worker = self._build_worker(worker_index)
            return await worker.run_once(handler)

        return await self._invocations.run_while_open(
            run_worker_once,
            closed_message="queue flow is closed",
        )

    async def run(self, handler: AsyncFlowHandler) -> None:
        """Work until ``stop`` or ``drain`` is called.

        The handler gets the Flow. What it returns becomes the Flow's result, and an
        exception makes the Flow retry (see ``exception_policy``). To hand a Flow back
        unworked, return :func:`release`.

        Args:
            handler: The function, async or not.

        Raises:
            FerricStoreError: The server refused the worker, such as its password or its rights,
                or could not be asked even once. A connection that is lost later does not
                end the worker: it asks again until the server is back.
            OSError: The server could not be reached when the worker began.
            RuntimeError: It is closed, or runs already.

        Example:
            ::

                async def send(job):
                    await deliver(job.payload)

                await emails.run(send)
        """
        self.start(handler)
        await self.join()

    def start(self, handler: AsyncFlowHandler) -> list[asyncio.Task[None]]:
        """Work in the background, and go on at once.

        The handler gets the Flow. What it returns becomes the Flow's result, and an
        exception makes the Flow retry (see ``exception_policy``). To hand a Flow back
        unworked, return :func:`release`.

        Args:
            handler: The function, async or not.

        Returns:
            One task per claim loop. Await ``join`` to see their errors.

        Raises:
            RuntimeError: It is closed, or runs already.

        Example:
            ::

                emails.start(send)
                await serve_web_pages()
                await emails.drain()
        """
        if self._close_started:
            raise RuntimeError("queue flow is closed")
        if any(not task.done() for task in self._tasks):
            raise RuntimeError("queue flow already started")
        old_workers = self._workers
        self._workers = [self._build_worker(index) for index in range(self.workers)]
        self._tasks = [worker.start(handler) for worker in self._workers]
        self._login_keeper.start()
        for old_worker in old_workers:
            old_worker._drain.reset()
            keeper = old_worker._drain.keeper
            if isinstance(keeper, AsyncLeaseKeeper):
                keeper.stop()
        return self._tasks

    async def join(self) -> list[QueueFlowWorkerResult]:
        """Wait until the claim loops end, after ``stop`` or because one of them failed.

        Returns:
            One :class:`QueueFlowWorkerResult` per claim loop.

        Example:
            ::

                emails.start(send)
                results = await emails.join()
        """
        tasks = [asyncio.create_task(worker.join()) for worker in self._workers]
        if not tasks:
            return []
        joined = asyncio.gather(*tasks)
        try:
            return await await_cancellation_safe(joined)
        except asyncio.CancelledError:
            self.stop()
            raise
        except BaseException:
            self.stop()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        finally:
            await self._login_keeper.stop_and_wait()
            if self._pool_keeper is not None:
                await self._pool_keeper.stop_and_leave()

    def _drain_for_expiring_login(self, _event: LoginExpiringEvent) -> None:
        for worker in self._workers:
            worker._drain.begin("login_expiring")
        self.stop()

    def stop(self) -> None:
        """Ask the claim loops to end. Handlers that run may finish; await ``join`` for that.

        Example:
            ::

                emails.stop()
                await emails.join()
        """
        for worker in self._workers:
            worker.stop()

    async def drain(
        self, timeout: float | None = DEFAULT_DRAIN_TIMEOUT_S, *, reason: str | None = "drain"
    ) -> list[QueueFlowWorkerResult]:
        """Stop, and hand back every Flow that is not finished in ``timeout``.

        For the end of a program: other workers get the Flows at once instead of waiting
        for the leases to run out. Handlers that are still running when the time is up are
        cancelled.

        Args:
            timeout: How long running handlers may take, in seconds. ``None`` waits for
                all of them.
            reason: Stored with each Flow that is handed back.

        Returns:
            One :class:`QueueFlowWorkerResult` per claim loop; ``released`` counts what
            was handed back.

        Raises:
            FerricStoreError: The server could not take the Flows back. FerricStore
                0.12 cannot: there they come free when their lease runs out.

        Example:
            ::

                emails.start(send)
                await stop_signal.wait()
                await emails.drain(timeout=20)
        """
        workers = list(self._workers)
        results = await asyncio.gather(
            *(worker.drain(timeout, reason=reason) for worker in workers),
            return_exceptions=True,
        )
        self._clear_done_workers()
        if self._pool_keeper is not None:
            await self._pool_keeper.stop_and_leave()
        for result in results:
            if isinstance(result, BaseException):
                raise result
        return cast(list[QueueFlowWorkerResult], results)

    def _clear_done_workers(self) -> None:
        still_workers: list[AsyncQueueFlowWorker] = []
        still_tasks: list[asyncio.Task[None]] = []
        for worker, task in zip(self._workers, self._tasks, strict=False):
            if not task.done():
                still_workers.append(worker)
                still_tasks.append(task)
        self._workers = still_workers
        self._tasks = still_tasks

    async def close(self, timeout: float | None = 5.0) -> None:
        """Stop, wait for the handlers, and close the connections this object opened.

        Args:
            timeout: How long to wait, in seconds. ``None`` waits without end.

        Raises:
            CloseTimeoutError: Handlers still run. Call it again to wait longer.

        Example:
            >>> from ferricstore import AsyncQueueFlow
            >>> emails = AsyncQueueFlow(client, type="email")
            >>> await emails.close()
        """
        deadline = CloseDeadline.start(timeout)
        if self._closed:
            return
        self._close_started = True
        self._invocations.begin_close()
        self.stop()
        close_task = self._close_task
        if close_task is None:
            close_task = asyncio.create_task(self._close_in_phases(CloseDeadline.start(None)))
            self._close_task = close_task
            close_task.add_done_callback(self._close_task_finished)
        await deadline.wait_task(close_task, "async queue flow close timed out")

    async def _close_in_phases(self, deadline: CloseDeadline) -> None:
        timeout_message = "async queue flow close timed out"
        await self._invocations.wait_for_idle(deadline, timeout_message)
        worker_error, worker_traceback = await self._close_workers(deadline, timeout_message)
        wake_error, wake_traceback = await self._close_wake(deadline, timeout_message)
        client_error = await self._close_owned_resources(deadline, timeout_message)

        if self._producer_loop is None and not self._owns_client and not self._owns_claim_client:
            self._closed = True

        if worker_error is not None:
            raise_primary_with_cleanup(
                worker_error,
                worker_traceback,
                chain_cleanup_errors((wake_error, client_error)),
            )
        if wake_error is not None:
            raise_primary_with_cleanup(wake_error, wake_traceback, client_error)
        if client_error is not None:
            raise client_error
        deadline.check(timeout_message)

    async def _close_workers(
        self,
        deadline: CloseDeadline,
        timeout_message: str,
    ) -> tuple[BaseException | None, TracebackType | None]:
        worker_resources: list[Callable[[], Awaitable[None]]] = []
        for worker in tuple(self._workers):

            async def close_worker(
                resource: AsyncQueueFlowWorker = worker,
            ) -> None:
                await _close_async_resource(
                    resource,
                    deadline,
                    timeout_message,
                    self._close_operations,
                )

            worker_resources.append(close_worker)
        worker_error: BaseException | None = None
        worker_traceback = None
        try:
            await close_resources_async(worker_resources)
        except BaseException as exc:
            if self._contains_timeout(exc):
                raise
            worker_error = exc
            worker_traceback = exc.__traceback__

        # A non-timeout worker failure is terminal: every worker close was
        # attempted, so transports can now be retired without racing work.
        self._workers.clear()
        self._tasks.clear()
        await self._login_keeper.close()
        if self._pool_keeper is not None:
            await self._pool_keeper.stop_and_leave()
        return worker_error, worker_traceback

    async def _close_wake(
        self,
        deadline: CloseDeadline,
        timeout_message: str,
    ) -> tuple[BaseException | None, TracebackType | None]:
        coordinator = self._wake_coordinator
        if coordinator is None:
            return None, None
        try:
            await _close_async_resource(
                coordinator,
                deadline,
                timeout_message,
                self._close_operations,
            )
        except BaseException as exc:
            if self._contains_timeout(exc):
                raise
            return exc, exc.__traceback__
        self._wake_coordinator = None
        return None, None

    async def _close_owned_resources(
        self,
        deadline: CloseDeadline,
        timeout_message: str,
    ) -> BaseException | None:
        async def close_resource(resource: Any) -> None:
            await _close_async_resource(
                resource,
                deadline,
                timeout_message,
                self._close_operations,
            )

        try:
            await close_owned_resources_async(
                owned_runtime_resources(self),
                close_resource,
            )
        except BaseException as exc:
            return exc
        return None

    def _release_shared_client(self) -> None:
        self._owns_client = False
        self._owns_claim_client = False

    def _close_task_finished(self, task: asyncio.Task[None]) -> None:
        if self._close_task is task and not self._closed:
            self._close_task = None

    @staticmethod
    def _contains_timeout(exc: BaseException) -> bool:
        pending = [exc]
        seen: set[int] = set()
        while pending:
            current = pending.pop()
            if id(current) in seen:
                continue
            seen.add(id(current))
            if isinstance(current, TimeoutError):
                return True
            if current.__cause__ is not None:
                pending.append(current.__cause__)
            if current.__context__ is not None:
                pending.append(current.__context__)
        return False

    def _build_worker(self, worker_index: int) -> AsyncQueueFlowWorker:
        return AsyncQueueFlowWorker(
            self.client,
            claim_client=self.claim_client,
            type=self.type,
            state=self.state,
            concurrency=self.concurrency,
            batch_size=self.batch_size,
            lease_ms=self.lease_ms,
            lease_renewal=self.lease_renewal,
            priority=self.priority,
            complete_independent=self.complete_independent,
            exception_policy=self.on_error,
            claim_values=self.claim_values,
            claim_payload=self.claim_payload,
            value_max_bytes=self.value_max_bytes,
            auto_partitions=True,
            worker_index=worker_index,
            workers=self.workers,
            server_shards=self.server_shards,
            claim_partition_batch_size=self.claim_partition_batch_size,
            idle_sleep_s=self.idle_sleep_s,
            max_idle_sleep_s=self.max_idle_sleep_s,
            protocol_wake_hints=self.protocol_wake_hints,
            fuse_complete_claim=self.fuse_complete_claim,
            block_ms=self.block_ms,
            close_client=False,
            wake_coordinator=self._wake_coordinator,
            prefer_partitions=self.prefer_partitions,
            prefer_states=self.prefer_states,
            prefer_window_ms=self.prefer_window_ms,
            worker_pool=self.worker_pool,
            on_login_expiring=self.on_login_expiring,
            _login_keeper=self._login_keeper,
            _pool_keeper=self._pool_keeper,
        )


class AsyncQueue:
    """One type of work: put it in here, and make workers for it here.

    Made by ``AsyncQueueClient.queue(...)``.

    Example:
        Send e-mails in the background, so that a web page does not wait for them:

        >>> from ferricstore import AsyncQueueClient
        >>> queues = AsyncQueueClient.from_url("ferric://127.0.0.1:6388")
        >>> emails = queues.queue(type="email")
        >>> await emails.enqueue("welcome-ann", payload="ann@example.com")
        b'OK'
        >>> async def send(job):
        ...     print("sending to", job.payload.decode())
        >>> worker = emails.worker()
        >>> (await worker.run_once(send)).completed
        sending to ann@example.com
        1
        >>> await worker.close()
        >>> await queues.close()
    """

    def __init__(
        self,
        client: AsyncFlowClient | str | Any,
        *,
        claim_client: AsyncFlowClient | str | Any | None = None,
        type: str,
        state: str = "queued",
        retry_policy: RetryPolicy | None = None,
        worker_config: WorkerConfig | None = None,
        value_config: ValueConfig | None = None,
        _producer_url: str | None = None,
        _producer_url_kwargs: Mapping[str, Any] | None = None,
    ) -> None:
        """Make a queue over a client you already have. Usually ``client.queue(...)`` is easier.

        Args:
            client: The client, or an address, to send with.
            claim_client: Another client for the workers' claims.
            type: The type of Flow that belongs to this queue.
            state: The state its Flows wait in.
            retry_policy: How to retry, for ``install_policy``.
            worker_config: Settings for the workers made here.
            value_config: How handlers read named values.
        """
        self.client = _client_from(client)
        self.claim_client = self.client if claim_client is None else _client_from(claim_client)
        self.type = type
        self.state = state
        self.retry_policy = retry_policy
        self.worker_config = worker_config
        self.value_config = value_config or ValueConfig()
        self._producer_url = _producer_url
        self._producer_url_kwargs = dict(_producer_url_kwargs or {})

    async def enqueue(
        self,
        id: str,
        *,
        payload: Any = None,
        max_active_ms: int | float | str | None = None,
        **attrs: Any,
    ) -> Any:
        """Put one piece of work in the queue.

        Args:
            id: The Flow's id. Choose one that names the work, such as
                ``"invoice-42"``: the same id again is refused, so a call you repeat does
                not do the work twice.
            payload: The input for the handler, run through the client's codec.
            max_active_ms: Give up on it this many milliseconds from now, or
                ``"infinity"``.
            **attrs: Anything else ``create`` takes, such as ``partition_key``,
                ``run_at_ms``, ``priority`` or ``idempotent``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowAlreadyExistsError: There is a Flow with this id. With
                ``idempotent=True`` one with the same content is accepted.

        Example:
            Remind a customer tomorrow:

            >>> import time
            >>> from ferricstore import AsyncQueueClient
            >>> queues = AsyncQueueClient.from_url("ferric://127.0.0.1:6388")
            >>> reminders = queues.queue(type="reminder")
            >>> tomorrow = int(time.time() * 1000) + 24 * 60 * 60 * 1000
            >>> await reminders.enqueue("cart-7", payload="ann@example.com", run_at_ms=tomorrow)
            b'OK'
            >>> await queues.close()
        """
        if max_active_ms is not None:
            attrs["max_active_ms"] = max_active_ms
        return await self.client.enqueue(
            id,
            type=self.type,
            state=attrs.pop("state", self.state),
            payload=payload,
            **attrs,
        )

    async def enqueue_many(
        self,
        items: Sequence[CreateItem | tuple[str, Any] | str],
        *,
        max_active_ms: int | float | str | None = None,
        **attrs: Any,
    ) -> Any:
        """Put many pieces of work in the queue with one request.

        Args:
            items: One :class:`CreateItem`, ``(id, payload)`` or id for each.
            max_active_ms: Give up on them this many milliseconds from now, or
                ``"infinity"``.
            **attrs: Anything else ``create_many`` takes, for all of them, such as
                ``partition_key`` or ``priority``.

        Returns:
            One answer per item, in the same order: ``b"OK"``, or ``[b"error", reason]``
            for one that was refused.

        Example:
            >>> from ferricstore import CreateItem, AsyncQueueClient
            >>> queues = AsyncQueueClient.from_url("ferric://127.0.0.1:6388")
            >>> letters = queues.queue(type="newsletter")
            >>> readers = ["ann@example.com", "bob@example.com"]
            >>> await letters.enqueue_many([CreateItem(f"may:{who}", who) for who in readers])
            [b'OK', b'OK']
            >>> await queues.close()
        """
        if max_active_ms is not None:
            attrs["max_active_ms"] = max_active_ms
        return await self.client.enqueue_many(
            create_items(items),
            type=self.type,
            state=attrs.pop("state", self.state),
            **attrs,
        )

    def worker(self, **kwargs: Any) -> AsyncQueueFlow:
        """Make a worker for this queue.

        It loads each Flow's payload; pass ``claim_payload=False`` when the handler does
        not need it. The settings of ``worker_config`` apply, and the arguments here win.

        Args:
            **kwargs: Settings of :class:`AsyncQueueFlow`, such as
                ``concurrency`` and ``batch_size``. It sees only Flows made without a
                partition; for others use :class:`AsyncQueueFlowWorker`.

        Returns:
            A worker. Start it with ``run(handler)`` or ``start(handler)``.

        Example:
            ::

                async def send(job):
                    await deliver(job.payload)

                worker = emails.worker(concurrency=20, batch_size=20)
                await worker.run(send)
        """
        worker_kwargs = (
            self.worker_config.to_kwargs(ASYNC_QUEUE_WORKER_CONFIG_KEYS)
            if self.worker_config is not None
            else {}
        )
        if self.value_config.value_max_bytes is not None and "value_max_bytes" not in worker_kwargs:
            worker_kwargs["value_max_bytes"] = self.value_config.value_max_bytes
        worker_kwargs.update(kwargs)
        worker_kwargs.setdefault("state", self.state)
        # A queue's handlers get each job's payload unless the caller opts out.
        worker_kwargs.setdefault("claim_payload", True)
        return AsyncQueueFlow(
            self.client,
            claim_client=self.claim_client,
            type=self.type,
            _producer_url=self._producer_url,
            _producer_url_kwargs=self._producer_url_kwargs,
            **worker_kwargs,
        )

    async def install_policy(
        self,
        *,
        retry_policy: RetryPolicy | None = None,
        retry: RetryPolicy | None = None,
        retention_ttl_ms: int | None = None,
        history_max_events: int | None = None,
        indexed_attributes: Sequence[str] | None = None,
        indexed_state_meta: str | None = None,
        max_active_ms: int | float | str | None = None,
        max_releases: int | None = None,
        archive: str | _ArchiveUnset | None = _ARCHIVE_UNSET,
        replace: bool = False,
        expected_generation: int | None = None,
    ) -> PolicySnapshot:
        """Tell the server how to treat Flows of this type, such as how often to retry.

        Call it once when a program starts: the server keeps it, and it counts for every
        worker. What you leave out stays as it is, unless you say ``replace=True``.

        Args:
            retry_policy: How to retry failed work of this type.
            retry: The same thing under a shorter name. Give only one of the two.
                The queue's own when both are left out.
            retention_ttl_ms: How long to keep a Flow after it ended, in milliseconds, up to
                a year. The server's default is a week.
            history_max_events: How many events of each Flow's history to keep. The server's
                default is 100,000.
            indexed_attributes: Up to three attributes that ``attributes``,
                ``attribute_values`` and ``stats`` can count. An empty list takes them away.
            indexed_state_meta: One state fact to keep with the policy. ``search`` needs none.
            max_active_ms: Give up on a Flow this many milliseconds after it was created, or
                ``"infinity"``.
            max_releases: How often a Flow may be released before it fails. Needs
                ferricstore2.
            archive: Archive class name for finished Flows when retention ends, or
                ``None`` to clear archiving. Omit to leave unchanged. Needs ferricstore2
                0.2.18 or newer.
            replace: ``True`` puts everything you leave out back to the default.
            expected_generation: Change it only when the policy still has this
                ``generation``.

        Returns:
            A :class:`PolicySnapshot` with the policy as it now is.

        Example:
            Try an e-mail up to five times, and wait longer each time:

            >>> from ferricstore import AsyncQueueClient, RetryPolicy
            >>> queues = AsyncQueueClient.from_url("ferric://127.0.0.1:6388")
            >>> emails = queues.queue(type="email")
            >>> policy = await emails.install_policy(
            ...     retry_policy=RetryPolicy(
            ...         max_retries=5, backoff="exponential", base_ms=1_000, max_ms=60_000
            ...     )
            ... )
            >>> policy.retry["max_retries"]
            5
            >>> await queues.close()
        """
        kwargs = build_install_policy_kwargs(
            retry_policy=retry_policy,
            retry=retry,
            default_retry=self.retry_policy,
            retention_ttl_ms=retention_ttl_ms,
            history_max_events=history_max_events,
            indexed_attributes=indexed_attributes,
            indexed_state_meta=indexed_state_meta,
            max_active_ms=max_active_ms,
            max_releases=max_releases,
            archive=archive,
            replace=replace,
            expected_generation=expected_generation,
        )
        return await self.client.install_policy(self.type, **kwargs)


class AsyncQueueClient:
    """The place to start with queues: connects, and makes queues and their workers.

    It holds two connections, so that a worker that waits for work does not hold up new
    work. Everything a :class:`AsyncFlowClient` can do is here as well, for example
    ``queues.get("invoice-42")``. For work with several steps use
    :class:`AsyncWorkflowClient`.

    Example:
        >>> from ferricstore import AsyncQueueClient
        >>> queues = AsyncQueueClient.from_url("ferric://127.0.0.1:6388")
        >>> videos = queues.queue(type="video")
        >>> await videos.enqueue("cat-1080p", payload="cat.mov")
        b'OK'
        >>> (await queues.get("cat-1080p")).state
        'queued'
        >>> await queues.close()
    """

    def __init__(
        self,
        client: AsyncFlowClient | str | Any,
        *,
        claim_client: AsyncFlowClient | str | Any | None = None,
        retry_policy: RetryPolicy | None = None,
        worker_config: WorkerConfig | None = None,
        value_config: ValueConfig | None = None,
        _owns_clients: bool = False,
    ) -> None:
        """Use a client you already have. ``from_url`` is the usual way.

        Args:
            client: The client, or an address.
            claim_client: Another client or address for the workers' claims.
            retry_policy: How to retry, for every queue made here.
            worker_config: Settings for every worker made here.
            value_config: How handlers read named values.
        """
        resolved_value_config = value_config if value_config is not None else ValueConfig()
        command_pool_size, claim_pool_size = resolve_worker_connection_counts(
            worker_config=worker_config,
            default_workers=1,
        )
        self._url = client if isinstance(client, str) else None
        self._base_url_kwargs: dict[str, Any] = {}
        self._claim_client_explicit = claim_client is not None
        self._owned_extra_claim_flows: list[AsyncFlowClient] = []
        self._claim_flows_by_size: dict[int, AsyncFlowClient] = {}
        self._claim_pool_size = claim_pool_size
        command_max_connections = (
            1
            if isinstance(client, str)
            and (worker_config is None or worker_config.command_connections is None)
            else command_pool_size
        )
        clients = resolve_async_client_pair(
            client,
            claim_client,
            from_url=AsyncFlowClient.from_url,
            normalize=_client_from,
            command_kwargs={"max_connections": command_max_connections},
            claim_kwargs={"max_connections": claim_pool_size},
        )
        self.flow = clients.command
        self.claim_flow = clients.claim
        self.retry_policy = retry_policy
        self.worker_config = worker_config
        self.value_config = resolved_value_config
        self._owns_flow = _owns_clients or clients.owns_command
        self._owns_claim_flow = self.claim_flow is not self.flow and (
            _owns_clients or clients.owns_claim
        )
        self._close_coordinator = AsyncCloseCoordinator()
        if self.claim_flow is not self.flow:
            self._claim_flows_by_size[claim_pool_size] = self.claim_flow

    @classmethod
    def from_url(
        cls,
        url: str,
        *,
        retry_policy: RetryPolicy | None = None,
        worker_config: WorkerConfig | None = None,
        value_config: ValueConfig | None = None,
        **kwargs: Any,
    ) -> AsyncQueueClient:
        """Connect to a server, with settings for all queues made here.

        Args:
            url: The address, such as ``ferric://127.0.0.1:6388``.
            retry_policy: How to retry. It takes effect when a queue's
                ``install_policy`` is called.
            worker_config: Settings for every worker.
            value_config: How handlers read named values.
            **kwargs: What ``AsyncFlowClient.from_url`` takes, such as ``codec`` and
                ``timeout``.

        Returns:
            The client. Close it at the end.

        Example:
            ::

                from ferricstore import AsyncQueueClient, JsonCodec, WorkerConfig

                queues = AsyncQueueClient.from_url(
                    "ferrics://mailer:secret@db.example.com",
                    codec=JsonCodec(),
                    worker_config=WorkerConfig(concurrency=20, batch_size=20),
                )
        """
        resolved_value_config = value_config if value_config is not None else ValueConfig()
        command_pool_size, claim_pool_size = resolve_worker_connection_counts(
            worker_config=worker_config,
            default_workers=1,
        )
        command_kwargs = dict(kwargs)
        if worker_config is None or worker_config.command_connections is None:
            command_kwargs.setdefault("max_connections", 1)
        else:
            command_kwargs.setdefault("max_connections", command_pool_size)
        claim_kwargs = dict(kwargs)
        claim_kwargs["max_connections"] = claim_pool_size
        clients = resolve_async_client_pair(
            url,
            None,
            from_url=AsyncFlowClient.from_url,
            normalize=_client_from,
            command_kwargs=command_kwargs,
            claim_kwargs=claim_kwargs,
        )
        try:
            instance = cls(
                clients.command,
                claim_client=clients.claim,
                retry_policy=retry_policy,
                worker_config=worker_config,
                value_config=resolved_value_config,
                _owns_clients=True,
            )
        except BaseException:
            rollback_async_resources(clients.owned_resources())
            raise
        instance._url = url
        instance._base_url_kwargs = dict(kwargs)
        instance._claim_client_explicit = False
        instance._claim_pool_size = claim_pool_size
        instance._claim_flows_by_size = {claim_pool_size: instance.claim_flow}
        return instance

    def _claim_flow_for_worker_config(
        self,
        worker_config: WorkerConfig | None,
    ) -> AsyncFlowClient:
        if self._close_coordinator.started:
            raise RuntimeError("queue client is closed")
        if self._claim_client_explicit or self._url is None:
            return self.claim_flow
        _, claim_pool_size = resolve_worker_connection_counts(
            worker_config=worker_config,
            default_workers=1,
        )
        existing = self._claim_flows_by_size.get(claim_pool_size)
        if existing is not None:
            return existing
        claim_kwargs = dict(self._base_url_kwargs)
        claim_kwargs["max_connections"] = claim_pool_size
        claim_flow = AsyncFlowClient.from_url(self._url, **claim_kwargs)
        self._claim_flows_by_size[claim_pool_size] = claim_flow
        self._owned_extra_claim_flows.append(claim_flow)
        return claim_flow

    def queue(
        self,
        *,
        type: str,
        state: str = "queued",
        retry_policy: RetryPolicy | None = None,
        worker_config: WorkerConfig | None = None,
        value_config: ValueConfig | None = None,
    ) -> AsyncQueue:
        """Get the queue for one type of work. It sends nothing: a queue needs no setup.

        Args:
            type: The type of Flow.
            state: The state its Flows wait in.
            retry_policy: How to retry. This client's when left out.
            worker_config: Settings for its workers. This client's when left out; the two
                are not mixed.
            value_config: How handlers read named values. This client's when left out.

        Returns:
            A :class:`AsyncQueue`.

        Raises:
            RuntimeError: This client is closed.

        Example:
            ::

                from ferricstore import WorkerConfig

                emails = queues.queue(type="email", worker_config=WorkerConfig(concurrency=50))
                videos = queues.queue(type="video", worker_config=WorkerConfig(concurrency=2))
        """
        resolved_worker_config = worker_config if worker_config is not None else self.worker_config
        return AsyncQueue(
            self.flow,
            claim_client=self._claim_flow_for_worker_config(resolved_worker_config),
            type=type,
            state=state,
            retry_policy=retry_policy if retry_policy is not None else self.retry_policy,
            worker_config=resolved_worker_config,
            value_config=value_config if value_config is not None else self.value_config,
            _producer_url=self._url,
            _producer_url_kwargs=self._base_url_kwargs,
        )

    async def install_policy(
        self,
        type: str,
        *,
        retry_policy: RetryPolicy | None = None,
        retry: RetryPolicy | None = None,
        states: dict[str, FlowStatePolicyLike] | None = None,
        retention_ttl_ms: int | None = None,
        history_max_events: int | None = None,
        indexed_attributes: Sequence[str] | None = None,
        indexed_state_meta: str | None = None,
        max_active_ms: int | float | str | None = None,
        max_releases: int | None = None,
        archive: str | _ArchiveUnset | None = _ARCHIVE_UNSET,
        replace: bool = False,
        expected_generation: int | None = None,
    ) -> PolicySnapshot:
        """Tell the server how to treat Flows of one type, also state by state.

        Args:
            type: The type of Flow.
            retry_policy: How to retry failed work of this type.
            retry: The same thing under a shorter name. Give only one of the two.
                This client's when both are left out.
            states: Policies for single states: a :class:`RetryPolicy` or
                :class:`FlowStatePolicy` for each name.
            retention_ttl_ms: How long to keep a Flow after it ended, in milliseconds, up to
                a year. The server's default is a week.
            history_max_events: How many events of each Flow's history to keep. The server's
                default is 100,000.
            indexed_attributes: Up to three attributes that ``attributes``,
                ``attribute_values`` and ``stats`` can count. An empty list takes them away.
            indexed_state_meta: One state fact to keep with the policy. ``search`` needs none.
            max_active_ms: Give up on a Flow this many milliseconds after it was created, or
                ``"infinity"``.
            max_releases: How often a Flow may be released before it fails. Needs
                ferricstore2.
            archive: Archive class name for finished Flows when retention ends, or
                ``None`` to clear archiving. Omit to leave unchanged. Needs ferricstore2
                0.2.18 or newer.
            replace: ``True`` puts everything you leave out back to the default.
            expected_generation: Change it only when the policy still has this
                ``generation``.

        Returns:
            A :class:`PolicySnapshot` with the policy as it now is.

        Example:
            >>> from ferricstore import AsyncQueueClient, RetryPolicy
            >>> queues = AsyncQueueClient.from_url("ferric://127.0.0.1:6388")
            >>> policy = await queues.install_policy(
            ...     "email", retry_policy=RetryPolicy(max_retries=5)
            ... )
            >>> policy.type
            'email'
            >>> await queues.close()
        """
        kwargs = build_install_policy_kwargs(
            retry_policy=retry_policy,
            retry=retry,
            default_retry=self.retry_policy,
            states=states,
            include_states=True,
            retention_ttl_ms=retention_ttl_ms,
            history_max_events=history_max_events,
            indexed_attributes=indexed_attributes,
            indexed_state_meta=indexed_state_meta,
            max_active_ms=max_active_ms,
            max_releases=max_releases,
            archive=archive,
            replace=replace,
            expected_generation=expected_generation,
        )
        return await self.flow.install_policy(type, **kwargs)

    async def close(self) -> None:
        """Close the connections this client opened. Stop its workers first.

        A client that you passed in stays open. Calling it twice does no harm.

        Example:
            ::

                await worker.drain()
                await queues.close()
        """
        await self._close_coordinator.run(self._close_owned_clients)

    async def _close_owned_clients(self) -> None:
        extra_claim_flows = tuple(self._owned_extra_claim_flows)
        self._claim_flows_by_size.clear()
        resources: list[Callable[[], Awaitable[None]]] = []
        for extra_claim_flow in extra_claim_flows:

            async def close_extra_claim_flow(
                flow: AsyncFlowClient = extra_claim_flow,
            ) -> None:
                await flow.close()
                self._owned_extra_claim_flows[:] = [
                    candidate
                    for candidate in self._owned_extra_claim_flows
                    if candidate is not flow
                ]

            resources.append(close_extra_claim_flow)
        if self._owns_claim_flow and self.claim_flow is not self.flow:

            async def close_claim_flow() -> None:
                await self.claim_flow.close()
                self._owns_claim_flow = False

            resources.append(close_claim_flow)
        if self._owns_flow:

            async def close_flow() -> None:
                await self.flow.close()
                self._owns_flow = False

            resources.append(close_flow)
        await close_resources_async(resources)

    def __getattr__(self, name: str) -> Any:
        """Give everything else, such as ``get`` and ``history``, from the client underneath."""
        return getattr(self.flow, name)


__all__ = ["AsyncQueue", "AsyncQueueClient", "AsyncQueueFlow"]
