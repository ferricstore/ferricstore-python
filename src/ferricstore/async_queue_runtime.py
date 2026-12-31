"""Workers that claim Flows, run a handler for each, and finish them."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import replace
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlparse

from ferricstore.async_client_core import AsyncFlowClient
from ferricstore.async_ownership import (
    resolve_async_client_pair,
    rollback_async_resources,
)
from ferricstore.async_partitioning import (
    _validate_server_shards,
)
from ferricstore.async_wake import AsyncFlowWakeCoordinator
from ferricstore.async_worker_completion import (
    AsyncFlowJob as AsyncFlowJob,
)
from ferricstore.async_worker_completion import (
    AsyncWorkerCompletionMixin,
    _AsyncHandledBatch,
)
from ferricstore.batch_core import run_async_fanout
from ferricstore.claim_limits import async_claim_within_limit, limit_is_full
from ferricstore.claim_preference import PreferredPartitions, PreferredStates, own_partition_scope
from ferricstore.client_markers import SyncFlowClientMarker
from ferricstore.lifecycle_core import (
    AsyncCloseCoordinator,
    AsyncCloseTaskRegistry,
    await_cancellation_safe,
)
from ferricstore.temporary_login import LoginExpiringCallback, LoginExpiringEvent
from ferricstore.types import (
    ClaimedFlow,
    ExceptionPolicy,
    resolve_worker_connection_counts,
)
from ferricstore.worker_core import (
    AsyncWorkerInvocationTracker,
    CloseDeadline,
    CloseTimeoutError,
    WorkerIdleScheduler,
    add_counts,
    can_fuse_complete_claim,
    task_terminal_error,
)
from ferricstore.worker_drain import (
    DEFAULT_DRAIN_TIMEOUT_S,
    HeldJobs,
    WorkerDrain,
    drain_async_worker,
)
from ferricstore.worker_heartbeat import WorkerPoolConfig
from ferricstore.worker_lease import AsyncLeaseKeeper, keeps_leases
from ferricstore.worker_login import AsyncLoginKeeper
from ferricstore.worker_models import QueueFlowWorkerResult
from ferricstore.worker_pool_runtime import (
    AsyncWorkerPoolKeeper,
    resolve_async_pool_preference,
)
from ferricstore.worker_recovery import ServerPauses, is_local_failure
from ferricstore.worker_runtime_config import QueueWorkerRuntimeConfig
from ferricstore.worker_settle import completed_or_lost

if TYPE_CHECKING:
    from ferricstore.client_core import FlowClient

#: A function that handles one claimed Flow. It may be ``async`` or plain.
AsyncFlowHandler = Callable[[AsyncFlowJob], Any | Awaitable[Any]]

#: A function that handles many claimed Flows at once. It may be ``async`` or plain.
AsyncFlowBatchHandler = Callable[[list[AsyncFlowJob]], Any | Awaitable[Any]]

#: What a worker does when a handler raises: an ``ExceptionPolicy`` or its name.
AsyncErrorMode = ExceptionPolicy | str

#: A function that handles one Flow in one state. It may be ``async`` or plain.
AsyncWorkflowHandler = Callable[..., Any]

#: How many Flows one batch of an ``async`` worker finishes or moves at most.
FLOW_MANY_BATCH_LIMIT = 1000

_CURRENT_PARTITION = object()

#: The ``WorkerConfig`` fields that an ``async`` queue worker uses.
ASYNC_QUEUE_WORKER_CONFIG_KEYS = frozenset(
    {
        "workers",
        "concurrency",
        "command_connections",
        "claim_connections",
        "batch_size",
        "lease_ms",
        "lease_renewal",
        "priority",
        "claim_partition_batch_size",
        "complete_independent",
        "server_shards",
        "claim_values",
        "claim_payload",
        "value_max_bytes",
        "block_ms",
        "idle_sleep_s",
        "max_idle_sleep_s",
        "producer_loop_thread",
        "protocol_wake_hints",
        "fuse_complete_claim",
        "exception_policy",
        "on_login_expiring",
    }
)

_PROTOCOL_URL_SCHEMES = {"ferric", "ferrics"}


def _is_protocol_url(value: str) -> bool:
    return urlparse(value).scheme.lower() in _PROTOCOL_URL_SCHEMES


def _close_client_flag(owns_client: bool, requested: bool | None) -> bool:
    return owns_client if requested is None else requested


async def _close_async_resource(
    resource: Any,
    deadline: CloseDeadline,
    timeout_message: str,
    operations: AsyncCloseTaskRegistry,
) -> None:
    close = getattr(resource, "close", None)
    if not callable(close):
        return
    await operations.run(
        resource,
        close,
        lambda task: deadline.wait_task(task, timeout_message),
    )


#: The ``WorkerConfig`` fields that an ``async`` workflow uses.
ASYNC_WORKFLOW_CONFIG_KEYS = frozenset(
    {
        "workers",
        "concurrency",
        "command_connections",
        "claim_connections",
        "batch_size",
        "lease_ms",
        "lease_renewal",
        "claim_partition_batch_size",
        "server_shards",
        "idle_sleep_s",
        "block_ms",
        "producer_loop_thread",
        "exception_policy",
        "priority",
        "claim_values",
        "claim_payload",
        "value_max_bytes",
        "on_login_expiring",
    }
)


def _client_from(client: AsyncFlowClient | FlowClient | str | Any) -> AsyncFlowClient:
    if isinstance(client, str):
        return AsyncFlowClient.from_url(client)
    if isinstance(client, SyncFlowClientMarker):
        raise TypeError(
            "async Flow SDK requires AsyncFlowClient, an async executor, or URL; "
            "FlowClient is sync-only"
        )
    if hasattr(client, "execute_command") and not hasattr(client, "claim_flows"):
        return AsyncFlowClient(client)
    return client


class AsyncQueueFlowWorker(AsyncWorkerCompletionMixin):
    """Claims Flows of one type, runs your handler for each, and finishes them.

    ``Queue.worker()`` makes a set of them for a queue. Make one yourself to work on
    several states, or on partitions you choose.

    Without a partition setting it sees only Flows that were made without a partition.
    ``partition_key="ANY"`` takes all of them. ``prefer_partitions`` needs ferricstore2 0.2.12
    or newer.

    Example:
        A GPU worker that takes any customer's job, and first those for the model it
        has loaded:

        >>> from ferricstore import AsyncQueueFlowWorker
        >>> await client.create("img-1", type="render", partition_key="model-a", payload="a cat")
        b'OK'
        >>> worker = AsyncQueueFlowWorker(
        ...     client,
        ...     type="render",
        ...     partition_key="ANY",
        ...     prefer_partitions=["model-a"],
        ...     claim_payload=True,
        ... )
        >>> async def render(job):
        ...     print("drawing", job.payload.decode())
        >>> result = await worker.run_once(render)
        drawing a cat
        >>> await worker.close()
    """

    def __init__(
        self,
        client: AsyncFlowClient | FlowClient | str | Any,
        *,
        type: str,
        worker: str | None = None,
        state: str | None = None,
        states: Sequence[str] | None = None,
        concurrency: int = 1,
        batch_size: int = 10,
        lease_ms: int = 30_000,
        lease_renewal: bool = True,
        priority: int | None = None,
        reclaim_expired: bool | None = None,
        reclaim_ratio: int | None = None,
        prefer_partitions: PreferredPartitions | None = None,
        prefer_states: PreferredStates | None = None,
        prefer_window_ms: int | None = None,
        worker_pool: WorkerPoolConfig | None = None,
        claim_values: Sequence[str] | None = None,
        claim_payload: bool = False,
        value_max_bytes: int | None = None,
        block_ms: int | None = None,
        idle_sleep_s: float = 0.1,
        max_idle_sleep_s: float | None = None,
        protocol_wake_hints: bool = False,
        fuse_complete_claim: bool = False,
        exception_policy: AsyncErrorMode | None = None,
        on_error: AsyncErrorMode | None = None,
        complete_independent: bool = True,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        auto_partitions: bool = False,
        worker_index: int = 0,
        workers: int = 1,
        server_shards: int = 16,
        claim_partition_batch_size: int = 1,
        close_client: bool | None = None,
        claim_client: AsyncFlowClient | FlowClient | str | Any | None = None,
        command_connections: int | None = None,
        claim_connections: int | None = None,
        wake_coordinator: AsyncFlowWakeCoordinator | None = None,
        on_login_expiring: LoginExpiringCallback | None = None,
        _login_keeper: AsyncLoginKeeper | None = None,
        _pool_keeper: AsyncWorkerPoolKeeper | None = None,
    ) -> None:
        """Prepare a worker. Nothing runs before ``run``, ``start`` or ``run_once``.

        Args:
            client: The client, or an address.
            type: The type of Flow to work on.
            worker: The name to claim with. A new one with the host's name when left out.
            state: The state to claim from. Every state when left out.
            states: Several states to claim from. Give this or ``state``.
            concurrency: How many handlers run at the same time.
            batch_size: How many Flows to claim at once.
            lease_ms: How long the worker holds a claimed Flow, in milliseconds. The worker
                renews it until the handler is done, so this is how long the work of a
                crashed worker waits for another one.
            lease_renewal: ``False`` does not renew: another worker starts the same work when
                a handler takes longer than ``lease_ms``.
            priority: Only Flows of this priority: 0, 1 or 2. All, highest first, when left
                out.
            reclaim_expired: ``False`` leaves out Flows whose lease ran out at another
                worker.
            reclaim_ratio: How much of a claim goes to those first, in percent.
            prefer_partitions: Partitions to take from first, best first, up to 16.
                Needs ferricstore2 0.2.12 or newer.
            prefer_states: States to take from first, best first, up to 16. Needs
                ferricstore2 0.2.18 or newer.
            prefer_window_ms: How long a Flow may be passed over for a preferred one, in
                milliseconds; the server uses 60,000.
            worker_pool: Opt-in :class:`WorkerPoolConfig` for server-coordinated preferred
                partition rendezvous (ADR-067). Off by default; cannot be combined with
                ``prefer_partitions``. Needs ferricstore2 0.2.18 or newer.
            claim_values: Names of the named values to load with each Flow.
            claim_payload: ``True`` loads the payloads. ``queue.worker()`` does so by itself.
            value_max_bytes: Leave out a named value larger than this many bytes;
                ``value_omitted`` of the job names it. ferricstore2 up to 0.2.13 sends every
                value whole.
            block_ms: When nothing is due, let the server hold the claim up to this many
                milliseconds and answer as soon as there is work. Less delay and fewer
                requests than ``idle_sleep_s`` alone. ``0`` waits indefinitely at the server,
                so ``run_once()`` on an idle queue blocks until work arrives and ``close()``
                can hit its timeout while waiting.
            idle_sleep_s: How long to wait after a claim that found nothing, in seconds.
            max_idle_sleep_s: Let that wait double each time up to this many seconds, so an
                idle worker asks less often. The same as ``idle_sleep_s`` when left out.
            protocol_wake_hints: Kept for compatibility: ferricstore2 does not support it. Use
                ``block_ms`` or a push subscription.
            fuse_complete_claim: ``True`` finishes a batch and claims the next one in one
                request. It needs ``claim_payload=False`` and no ``claim_values``; a batch in
                which a handler failed is finished on its own.
            exception_policy: What to do when the handler raises: ``"retry"`` (the default)
                tries the Flow again later, ``"fail"`` ends it, ``"raise"`` lets the error out
                of the worker. See :class:`ExceptionPolicy`.
            on_error: The older name of ``exception_policy``. Give only one of the two.
            complete_independent: ``True`` finishes each Flow of a batch on its own, so one
                refusal does not stop the others.
            partition_key: Only this partition, or ``"ANY"`` for all of them.
            partition_keys: Only these partitions. Give this or ``partition_key``.
            auto_partitions: ``True`` takes Flows made without a partition, and shares them
                with the other ``workers`` by ``worker_index``.
            worker_index: Which of the ``workers`` this one is, from 0.
            workers: How many workers share the work.
            server_shards: Into how many groups to divide the partitions, 1 to 1,024.
            claim_partition_batch_size: How many partitions or groups one claim asks.
            close_client: Whether ``close`` closes ``client`` as well. Only when it opened
                it itself, when left out.
            claim_client: Another client, or an address, for the claims, so that a claim that
                waits does not hold up the rest.
            command_connections: How many connections to use for everything but claims. Only
                when ``client`` is an address.
            claim_connections: How many connections to use for claims. Only when ``client`` or
                ``claim_client`` is an address.
            wake_coordinator: Shares one wake-up subscription among workers.
                ``AsyncQueueFlow`` sets it.
            on_login_expiring: Optional callback invoked with a :class:`LoginExpiringEvent`
                when a self-renewing temporary login reaches its ``max_seconds`` lifetime cap
                or is revoked/expired and the worker begins draining.
        """
        server_shards = _validate_server_shards(server_shards)
        runtime_config = QueueWorkerRuntimeConfig.build(
            state=state,
            states=states,
            partition_key=partition_key,
            partition_keys=partition_keys,
            concurrency=concurrency,
            batch_size=batch_size,
            workers=workers,
            claim_partition_batch_size=claim_partition_batch_size,
            block_ms=block_ms,
            idle_sleep_s=idle_sleep_s,
            max_idle_sleep_s=max_idle_sleep_s,
            exception_policy=exception_policy,
            on_error=on_error,
            lease_ms=lease_ms,
            lease_renewal=lease_renewal,
            priority=priority,
            reclaim_expired=reclaim_expired,
            reclaim_ratio=reclaim_ratio,
            prefer_partitions=prefer_partitions,
            prefer_states=prefer_states,
            prefer_window_ms=prefer_window_ms,
            worker_pool=worker_pool,
            claim_values=claim_values,
            claim_payload=claim_payload,
            value_max_bytes=value_max_bytes,
            complete_independent=complete_independent,
            protocol_wake_hints=protocol_wake_hints,
            fuse_complete_claim=fuse_complete_claim,
            auto_partitions=auto_partitions,
            close_client=close_client,
            on_login_expiring=on_login_expiring,
        )

        command_pool_size, claim_pool_size = resolve_worker_connection_counts(
            workers=runtime_config.workers,
            concurrency=runtime_config.concurrency,
            command_connections=command_connections,
            claim_connections=claim_connections,
        )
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
        self._close_client = _close_client_flag(clients.owns_command, runtime_config.close_client)
        self._close_claim_client = clients.owns_claim

        self.type = type
        self.worker = worker or f"{type}:async-worker:{uuid.uuid4().hex}"
        self.state = state
        self.states = runtime_config.states
        self.concurrency = runtime_config.concurrency
        self.batch_size = runtime_config.batch_size
        self.lease_ms = runtime_config.lease_ms
        self.lease_renewal = runtime_config.lease_renewal
        self.priority = runtime_config.priority
        self.reclaim_expired = runtime_config.reclaim_expired
        self.reclaim_ratio = runtime_config.reclaim_ratio
        self.claim_values = runtime_config.claim_values
        self.claim_payload = runtime_config.claim_payload
        self.value_max_bytes = runtime_config.value_max_bytes
        self.block_ms = runtime_config.block_ms
        self.idle_sleep_s = runtime_config.idle_sleep_s
        self.max_idle_sleep_s = runtime_config.max_idle_sleep_s
        self.protocol_wake_hints = runtime_config.protocol_wake_hints
        self.fuse_complete_claim = runtime_config.fuse_complete_claim
        self.on_error = runtime_config.on_error
        self.complete_independent = runtime_config.complete_independent
        self.partition_key = partition_key
        try:
            self._initialize_runtime_state(
                wake_coordinator, runtime_config, _login_keeper, _pool_keeper
            )
        except BaseException:
            rollback_async_resources(clients.owned_resources())
            raise

    def _initialize_runtime_state(
        self,
        wake_coordinator: AsyncFlowWakeCoordinator | None,
        runtime_config: QueueWorkerRuntimeConfig,
        login_keeper: AsyncLoginKeeper | None,
        pool_keeper: AsyncWorkerPoolKeeper | None,
    ) -> None:
        self.partition_keys = runtime_config.partition_keys
        (
            self._pool_keeper,
            self._owns_pool_keeper,
            self._claim_preference,
        ) = resolve_async_pool_preference(
            self.client,
            runtime_config.worker_pool,
            default_worker=self.worker,
            base_preference=runtime_config.claim_preference,
            existing_keeper=pool_keeper,
        )
        self.claim_partition_batch_size = runtime_config.claim_partition_batch_size or 1
        self.on_login_expiring = runtime_config.on_login_expiring
        self._own_partitions = own_partition_scope(self.partition_key, self.partition_keys)
        self._partition_cursor = 0
        self._running = False
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._active_task: asyncio.Task[None] | None = None
        self._phase = "stopped"
        self._drain = WorkerDrain()
        if keeps_leases(self.client, self.lease_renewal):
            self._drain.keeper = AsyncLeaseKeeper(
                self.client, self._drain, lambda _state: self.lease_ms
            )
        if login_keeper is not None:
            self._login_keeper = login_keeper
            self._owns_login_keeper = False
        else:
            self._login_keeper = AsyncLoginKeeper(
                self.client,
                on_drain=self._drain_for_expiring_login,
                on_login_expiring=self.on_login_expiring,
            )
            self._owns_login_keeper = True
        self._totals = QueueFlowWorkerResult()
        self._prefetched_jobs: list[AsyncFlowJob] = []
        self._refusal: Exception | None = None
        self._protocol_wake_hints_enabled = False
        self._protocol_wake_hints_subscribed = False
        self._protocol_wake_generation = 0
        self._wake_coordinator: AsyncFlowWakeCoordinator | None
        if self.protocol_wake_hints:
            self._wake_coordinator = wake_coordinator or AsyncFlowWakeCoordinator(
                self.claim_client,
                type=self.type,
                state=self.state,
                states=self.states,
                partition_key=self.partition_key,
                partition_keys=self.partition_keys,
                priority=self.priority,
                limit=self.batch_size,
                enabled=True,
            )
            self._owns_wake_coordinator = wake_coordinator is None
        else:
            self._wake_coordinator = None
            self._owns_wake_coordinator = False
        self._invocations = AsyncWorkerInvocationTracker()
        self._close_coordinator = AsyncCloseCoordinator()
        self._close_operations = AsyncCloseTaskRegistry()

    async def run(self, handler: AsyncFlowHandler) -> None:
        """Work until ``stop`` or ``drain`` is called. The same as ``run_forever``.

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
            RuntimeError: The worker is closed, or runs already.

        Example:
            ::

                async def send(job):
                    await deliver(job.payload)

                await worker.run(send)
        """
        await self.run_forever(handler)

    async def run_forever(self, handler: AsyncFlowHandler) -> None:
        """Work until ``stop`` or ``drain`` is called. ``run`` is the shorter name.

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
            RuntimeError: The worker is closed, or runs already.

        Example:
            ::

                await worker.run_forever(send)
        """
        self._begin_run()
        await self._run_loop(handler, batch_handler=False)

    async def run_batch_forever(self, handler: AsyncFlowBatchHandler) -> None:
        """Work until ``stop`` or ``drain`` is called, with one handler call per batch.

        For work that is cheaper together, such as rows for one database insert. The
        batch has one outcome: what the handler returns is the result of every Flow in it,
        and an exception makes all of them retry.

        Args:
            handler: The function, async or not. It gets a list of Flows.

        Raises:
            FerricStoreError: The server refused the worker, such as its password or its rights,
                or could not be asked even once. A connection that is lost later does not
                end the worker: it asks again until the server is back.
            OSError: The server could not be reached when the worker began.
            RuntimeError: The worker is closed, or runs already.

        Example:
            ::

                async def store(jobs):
                    await database.insert_many([job.payload for job in jobs])

                await worker.run_batch_forever(store)
        """
        self._begin_run()
        await self._run_loop(handler, batch_handler=True)

    def start(
        self,
        handler: AsyncFlowHandler | AsyncFlowBatchHandler,
        *,
        batch_handler: bool = False,
    ) -> asyncio.Task[None]:
        """Work in a task in the background, and go on at once.

        The handler gets the Flow. What it returns becomes the Flow's result, and an
        exception makes the Flow retry (see ``exception_policy``). To hand a Flow back
        unworked, return :func:`release`.

        Args:
            handler: The function, async or not.
            batch_handler: ``True`` gives it a list of Flows, as ``run_batch_forever``
                does.

        Returns:
            The task. Await it or ``join`` to see its errors.

        Raises:
            RuntimeError: The worker is closed, or runs already.

        Example:
            >>> import asyncio
            >>> from ferricstore import AsyncQueueFlowWorker
            >>> await client.create("mail-1", type="email")
            b'OK'
            >>> async def send(job):
            ...     return "sent"
            >>> worker = AsyncQueueFlowWorker(client, type="email")
            >>> task = worker.start(send)
            >>> while worker.stats.completed < 1:
            ...     await asyncio.sleep(0.01)
            >>> await worker.close()
        """
        if self._task is not None and not self._task.done():
            raise RuntimeError("worker already started")
        self._begin_run()
        self._task = asyncio.create_task(self._run_loop(handler, batch_handler=batch_handler))
        return self._task

    async def join(self) -> QueueFlowWorkerResult:
        """Wait until the background task ends, after ``stop`` or because of an error.

        Returns:
            A :class:`QueueFlowWorkerResult` with the counts.

        Raises:
            Exception: Whatever ended the task, such as a lost connection.

        Example:
            ::

                worker.start(send)
                await serve_web_pages()
                worker.stop()
                print((await worker.join()).completed, "e-mails sent")
        """
        if self._task is not None:
            await await_cancellation_safe(self._task)
        return self.stats

    @property
    def is_running(self) -> bool:
        """Whether the worker claims Flows at the moment. For a health check."""
        return self._running

    @property
    def stats(self) -> QueueFlowWorkerResult:
        """What the worker did since it was started. ``run_once`` is not counted."""
        return self._totals

    def _begin_run(self) -> None:
        if self._invocations.closing:
            raise RuntimeError("async queue worker is closed")
        if self._active_task is not None and not self._active_task.done():
            raise RuntimeError("worker already running")
        self._stop_event.clear()
        self._drain.reset()
        self._running = True

    async def _run_loop(
        self,
        handler: AsyncFlowHandler | AsyncFlowBatchHandler,
        *,
        batch_handler: bool,
    ) -> None:
        self._active_task = asyncio.current_task()
        idle = WorkerIdleScheduler(self.idle_sleep_s, self.max_idle_sleep_s)
        pauses = ServerPauses(self.worker)
        if self._owns_login_keeper:
            self._login_keeper.start()
        try:
            if self._pool_keeper is not None:
                await self._pool_keeper.ensure_started()
            self._phase = "subscribe"
            await self._subscribe_protocol_wake_hints()
            while self._running or self._prefetched_jobs:
                try:
                    result = (
                        await self._run_batch_once(
                            cast(AsyncFlowBatchHandler, handler), allow_fusion=True
                        )
                        if batch_handler
                        else await self._run_once(
                            cast(AsyncFlowHandler, handler), allow_fusion=True
                        )
                    )
                except Exception as error:
                    if self._stop_event.is_set():
                        raise
                    pause_s = pauses.after(error)
                    self._phase = "idle"
                    await self._wait_for_stop(pause_s)
                    continue
                pauses.reached()
                self._totals = add_counts(self._totals, result)
                if result.claimed == 0:
                    delay = idle.after_batch(0)
                    self._phase = "idle"
                    if not await self._wait_for_protocol_wake_hint(delay):
                        await self._wait_for_stop(delay)
                else:
                    idle.after_batch(result.claimed)
            self._raise_refusal()
        except asyncio.CancelledError:
            if not self._stop_event.is_set():
                raise
        finally:
            if self._owns_login_keeper:
                await self._login_keeper.stop_and_wait()
            if self._prefetched_jobs:
                prefetched = self._prefetched_jobs
                self._prefetched_jobs = []
                if isinstance(prefetched, HeldJobs):
                    prefetched.settle()
            if self._owns_pool_keeper and self._pool_keeper is not None:
                await self._pool_keeper.stop_and_leave()
            self._running = False
            self._phase = "stopped"
            self._active_task = None

    async def _wait_for_stop(self, timeout_s: float) -> None:
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self._stop_event.wait(), timeout=timeout_s)

    def _raise_refusal(self) -> None:
        refusal, self._refusal = self._refusal, None
        if refusal is not None:
            raise refusal

    def _drain_for_expiring_login(self, _event: LoginExpiringEvent) -> None:
        self._drain.begin("login_expiring")
        self.stop()

    def stop(self) -> None:
        """Ask the worker to end. Handlers that run may finish.

        It returns at once and may be called from a signal handler. Flows that were claimed
        but not started are still worked; ``drain`` hands them back instead.

        Example:
            ::

                worker.stop()
                await worker.join()
        """
        self._running = False
        self._stop_event.set()
        task = self._active_task
        try:
            current = asyncio.current_task()
        except RuntimeError:
            current = None
        if (
            task is not None
            and task is not current
            and not task.done()
            and self._phase in {"subscribe", "idle"}
        ):
            task.cancel()

    async def drain(
        self, timeout: float | None = DEFAULT_DRAIN_TIMEOUT_S, *, reason: str | None = "drain"
    ) -> QueueFlowWorkerResult:
        """Stop, and hand back every Flow this worker does not finish in ``timeout``.

        For the end of a program: other workers get the Flows at once instead of waiting
        for the leases to run out.

        No more Flows are claimed. Claimed Flows whose handler has not started are released
        at once, and running handlers may finish. When the time is up, handlers still
        running are cancelled, finished Flows are settled and the others released.

        Args:
            timeout: How long running handlers may take, in seconds. ``None`` waits for
                all of them.
            reason: Stored with each Flow that is handed back.

        Returns:
            A :class:`QueueFlowWorkerResult` with the counts.
            ``released`` is what was handed back.

        Raises:
            FerricStoreError: The server could not take the Flows back. FerricStore
                0.12 cannot: there they come free when their lease runs out.

        Example:
            ::

                worker.start(send)
                await stop_signal.wait()
                await worker.drain(timeout=20)
        """
        deadline = CloseDeadline.start(timeout)
        self._drain.begin(reason)
        self.stop()
        tasks = [task for task in (self._task, self._active_task) if task is not None]
        current = asyncio.current_task()
        if current in tasks or self._drain.in_handler_task(current):
            return self._totals
        progress = await drain_async_worker(self, tasks, deadline)
        released = self._totals.released + progress.released
        self._totals = replace(self._totals, released=released)
        if self._owns_pool_keeper and self._pool_keeper is not None:
            await self._pool_keeper.stop_and_leave()
        progress.raise_if_failed()
        return self._totals

    async def _settle_drained(self, held: HeldJobs) -> None:
        finished = await self._finish_batch(_AsyncHandledBatch.of(held, held.outcomes))
        self._totals = add_counts(self._totals, finished)

    async def close(self, timeout: float | None = 5.0) -> None:
        """Stop, wait for the handlers, and close the connections this worker opened.

        A client you passed in stays open. The worker cannot be started again. Unlike
        ``drain`` it works on Flows that are claimed already.

        Args:
            timeout: How long to wait, in seconds. ``None`` waits without end.

        Raises:
            CloseTimeoutError: Handlers still run. Call it again to wait longer.

        Example:
            ::

                try:
                    await worker.run(send)
                finally:
                    await worker.close()
        """
        deadline = CloseDeadline.start(timeout)
        self._invocations.begin_close()
        timeout_message = "async queue worker close timed out"
        existing_task = self._close_coordinator.current_task

        def close_operation() -> Awaitable[None]:
            return self._close_once(CloseDeadline.start(None))

        close_task = self._close_coordinator.task(close_operation)
        try:
            await deadline.wait_task(close_task, timeout_message)
        except CloseTimeoutError:
            raise
        except BaseException:
            if existing_task is not close_task:
                raise
            retry_task = self._close_coordinator.task(close_operation)
            if retry_task is close_task:
                raise
            await deadline.wait_task(retry_task, timeout_message)

    async def _close_once(self, deadline: CloseDeadline) -> None:
        timeout_message = "async queue worker close timed out"
        tasks = list(
            dict.fromkeys(task for task in (self._task, self._active_task) if task is not None)
        )
        self.stop()
        await deadline.wait_tasks(tasks, timeout_message)
        await self._invocations.wait_for_idle(deadline, timeout_message)
        if isinstance(self._drain.keeper, AsyncLeaseKeeper):
            await self._drain.keeper.close()
        if self._owns_login_keeper:
            await self._login_keeper.close()
        if self._owns_pool_keeper and self._pool_keeper is not None:
            await self._pool_keeper.stop_and_leave()
        error: BaseException | None = None
        for task in tasks:
            task_error = task_terminal_error(task)
            if error is None and task_error is not None:
                error = task_error
        for should_close, resource in (
            (self._owns_wake_coordinator, self._wake_coordinator),
            (self._close_client, self.client),
            (
                self._close_claim_client and self.claim_client is not self.client,
                self.claim_client,
            ),
        ):
            if not should_close:
                continue
            try:
                await _close_async_resource(
                    resource,
                    deadline,
                    timeout_message,
                    self._close_operations,
                )
            except BaseException as exc:
                if error is None:
                    error = exc
            else:
                if resource is self._wake_coordinator:
                    self._owns_wake_coordinator = False
                if resource is self.client:
                    self._close_client = False
                    if self.claim_client is self.client:
                        self._close_claim_client = False
                if resource is self.claim_client:
                    self._close_claim_client = False
        deadline.check(timeout_message)
        if error is not None:
            raise error

    async def _subscribe_protocol_wake_hints(self) -> None:
        if self._protocol_wake_hints_subscribed or not self.protocol_wake_hints:
            return
        coordinator = self._wake_coordinator
        if coordinator is None:
            return
        enabled = await coordinator.subscribe()
        self._protocol_wake_hints_subscribed = coordinator.subscribed
        self._protocol_wake_hints_enabled = enabled

    async def _wait_for_protocol_wake_hint(self, timeout_s: float) -> bool:
        if not self._protocol_wake_hints_enabled or timeout_s <= 0:
            return False
        coordinator = self._wake_coordinator
        if coordinator is None:
            return False
        woke, generation = await coordinator.wait(
            self._protocol_wake_generation,
            timeout_s,
        )
        self._protocol_wake_generation = generation
        return woke

    async def run_once(self, handler: AsyncFlowHandler) -> QueueFlowWorkerResult:
        """Claim one batch, run the handler for each Flow, and return. For tests and cron jobs.

        The handler gets the Flow. What it returns becomes the Flow's result, and an
        exception makes the Flow retry (see ``exception_policy``). To hand a Flow back
        unworked, return :func:`release`.

        Args:
            handler: The function, async or not.

        Returns:
            A :class:`QueueFlowWorkerResult` with the counts.
            ``claimed`` is 0 when nothing was due.

        Raises:
            RuntimeError: The worker is closed.

        Example:
            >>> from ferricstore import AsyncQueueFlowWorker
            >>> await client.create("mail-1", type="email")
            b'OK'
            >>> worker = AsyncQueueFlowWorker(client, type="email")
            >>> async def send(job):
            ...     raise ConnectionError("mail server is down")
            >>> (await worker.run_once(send)).retried
            1
            >>> await worker.close()
        """
        return await self._invocations.run_while_open(
            lambda: self._run_once(handler, allow_fusion=False),
            closed_message="async queue worker is closed",
        )

    async def _run_once(
        self,
        handler: AsyncFlowHandler,
        *,
        allow_fusion: bool,
    ) -> QueueFlowWorkerResult:
        self._phase = "claim"
        jobs, claim_calls = await self._next_jobs()
        result = QueueFlowWorkerResult(claim_calls=claim_calls)
        if not jobs:
            return result

        self._phase = "handle"
        handled = await self._run_handlers(jobs, handler)
        self._phase = "finish"
        finished = await self._finish_or_fuse(handled, allow_fusion=allow_fusion)
        return add_counts(replace(result, claimed=len(jobs)), finished)

    async def run_batch_once(self, handler: AsyncFlowBatchHandler) -> QueueFlowWorkerResult:
        """Claim one batch, call the handler once with all of it, and return.

        The batch has one outcome: what the handler returns is the result of every Flow in
        it, and an exception makes all of them retry.

        Args:
            handler: The function, async or not. It gets a list of Flows.

        Returns:
            A :class:`QueueFlowWorkerResult` with the counts.

        Raises:
            RuntimeError: The worker is closed.

        Example:
            >>> from ferricstore import CreateItem, AsyncQueueFlowWorker
            >>> rows = [CreateItem("row-1", "a"), CreateItem("row-2", "b")]
            >>> made = await client.create_many(None, rows, type="import")
            >>> worker = AsyncQueueFlowWorker(client, type="import", claim_payload=True)
            >>> async def store(jobs):
            ...     print("storing", sorted(job.payload for job in jobs))
            >>> result = await worker.run_batch_once(store)
            storing [b'a', b'b']
            >>> await worker.close()
        """
        return await self._invocations.run_while_open(
            lambda: self._run_batch_once(handler, allow_fusion=False),
            closed_message="async queue worker is closed",
        )

    async def _run_batch_once(
        self,
        handler: AsyncFlowBatchHandler,
        *,
        allow_fusion: bool,
    ) -> QueueFlowWorkerResult:
        self._phase = "claim"
        jobs, claim_calls = await self._next_jobs()
        result = QueueFlowWorkerResult(claim_calls=claim_calls)
        if not jobs:
            return result

        self._phase = "handle"
        handled = await self._run_batch_handler(jobs, handler)
        self._phase = "finish"
        finished = await self._finish_or_fuse(handled, allow_fusion=allow_fusion)
        return add_counts(replace(result, claimed=len(jobs)), finished)

    async def _next_jobs(self) -> tuple[list[AsyncFlowJob], int]:
        if self._prefetched_jobs:
            jobs = self._prefetched_jobs
            self._prefetched_jobs = []
            return jobs, 0
        self._raise_refusal()
        if self._pool_keeper is not None and not self._pool_keeper.initialized:
            await self._pool_keeper.heartbeat_once()

        partition_key, partition_keys = self._next_claim_partition()
        jobs = await self._claim_flows(
            partition_key=partition_key,
            partition_keys=partition_keys,
            limit=self.batch_size,
        )
        return jobs, 1

    async def _finish_or_fuse(
        self,
        handled: _AsyncHandledBatch,
        *,
        allow_fusion: bool,
    ) -> QueueFlowWorkerResult:
        fuse = getattr(self.claim_client, "complete_flows_and_claim_flows", None)
        if can_fuse_complete_claim(
            enabled=(
                allow_fusion
                and self._running
                and not self._stop_event.is_set()
                and not self._drain.draining
                and self._refusal is None
                and self.fuse_complete_claim
            ),
            has_jobs=bool(handled.jobs),
            has_mixed_results=handled.mixed_results is not None,
            has_failures=bool(handled.failures or handled.released),
            claims_values=bool(self.claim_values) or self.claim_payload,
            supported=callable(fuse),
        ):
            if not callable(fuse):
                return await self._finish_batch(handled)
            partition_key, partition_keys = self._next_claim_partition()
            self._phase = "claim"
            refusal: Exception | None = None
            try:
                claimed = await fuse(
                    cast(list[ClaimedFlow], handled.jobs),
                    result=handled.first_result,
                    independent=self.complete_independent,
                    type=self.type,
                    limit=self.batch_size,
                    **self._claim_kwargs(partition_key, partition_keys),
                )
            except Exception as error:
                if is_local_failure(error):
                    claimed = getattr(error, "claimed", None)
                    if claimed:
                        self._login_keeper.observe_claimed_jobs(claimed, lease_ms=self.lease_ms)
                        self._prefetched_jobs = self._drain.hold(claimed)
                    return await self._finish_batch(handled)
                full = limit_is_full(error)
                claimed = [] if full else getattr(error, "claimed", None)
                if claimed is None:
                    raise
                refusal = None if full else error
            if claimed:
                self._login_keeper.observe_claimed_jobs(claimed, lease_ms=self.lease_ms)
            self._prefetched_jobs = self._drain.hold(claimed)
            return self._completed_before_claims(len(handled.jobs), refusal)

        return await self._finish_batch(handled)

    def _completed_before_claims(
        self, count: int, refusal: Exception | None
    ) -> QueueFlowWorkerResult:
        """Count a completed batch. The new claims have their turn before a refusal is raised."""

        def completed() -> int:
            if refusal is not None:
                raise refusal
            return count

        try:
            finished = completed_or_lost(self.worker, completed, count)
        except Exception as error:
            self._refusal = error
            finished = QueueFlowWorkerResult()
        return replace(finished, claim_calls=1)

    def _claim_kwargs(
        self,
        partition_key: str | bytes | None,
        partition_keys: list[str | bytes] | None,
    ) -> dict[str, Any]:
        return {
            "state": self.state,
            "states": self.states,
            "worker": self.worker,
            "partition_key": partition_key,
            "partition_keys": partition_keys,
            "lease_ms": self.lease_ms,
            "priority": self.priority,
            "reclaim_expired": self.reclaim_expired,
            "reclaim_ratio": self.reclaim_ratio,
            "block_ms": self.block_ms,
            **self._claim_preference.options_for_scope(
                self._own_partitions, partition_key, partition_keys
            ),
        }

    async def _claim_flows(
        self,
        *,
        partition_key: str | bytes | None,
        partition_keys: list[str | bytes] | None,
        limit: int,
    ) -> list[AsyncFlowJob]:
        base_kwargs = self._claim_kwargs(partition_key, partition_keys)

        async def claim(limit: int) -> list[AsyncFlowJob]:
            if self.claim_values or self.claim_payload:
                return cast(
                    list[AsyncFlowJob],
                    await self.claim_client.claim_due(
                        self.type,
                        limit=limit,
                        payload=self.claim_payload,
                        values=self.claim_values,
                        value_max_bytes=self.value_max_bytes,
                        **base_kwargs,
                    ),
                )
            return cast(
                list[AsyncFlowJob],
                await self.claim_client.claim_flows(self.type, limit=limit, **base_kwargs),
            )

        jobs = await async_claim_within_limit(claim, limit)
        if jobs:
            self._login_keeper.observe_claimed_jobs(jobs, lease_ms=self.lease_ms)
        return jobs

    @staticmethod
    async def _invoke_handler(call: Callable[[Any], Any], arg: Any) -> tuple[bool, Any]:
        try:
            value = call(arg)
            if inspect.isawaitable(value):
                value = await value
            return True, value
        except Exception as exc:
            return False, exc

    async def _run_handlers(
        self,
        jobs: list[AsyncFlowJob],
        handler: AsyncFlowHandler,
    ) -> _AsyncHandledBatch:
        held = self._drain.hold(jobs)
        try:
            await run_async_fanout(
                range(len(jobs)),
                lambda index: held.run(index, lambda job: self._invoke_handler(handler, job)),
                concurrent=True,
                max_concurrency=self.concurrency,
            )
        except BaseException:
            held.settle()
            raise
        return _AsyncHandledBatch.of(held, held.settle())

    async def _run_batch_handler(
        self,
        jobs: list[AsyncFlowJob],
        handler: AsyncFlowBatchHandler,
    ) -> _AsyncHandledBatch:
        held = self._drain.hold(jobs)
        try:
            await held.run_whole(lambda _job: self._invoke_handler(handler, jobs))
        except BaseException:
            held.settle()
            raise
        return _AsyncHandledBatch.of(held, held.settle())

    def _next_claim_partition(self) -> tuple[str | bytes | None, list[str | bytes] | None]:
        if self.partition_key is not None:
            return self.partition_key, None
        if self.partition_keys is None:
            return None, None
        if not self.partition_keys:
            raise RuntimeError("worker has no configured partitions")

        count = min(self.claim_partition_batch_size, len(self.partition_keys))
        keys = [
            self.partition_keys[(self._partition_cursor + offset) % len(self.partition_keys)]
            for offset in range(count)
        ]
        self._partition_cursor = (self._partition_cursor + count) % len(self.partition_keys)
        if len(keys) == 1:
            return keys[0], None
        return None, keys


_ASYNC_QUEUE_API_EXPORTS = frozenset({"AsyncQueue", "AsyncQueueClient", "AsyncQueueFlow"})


def __getattr__(name: str) -> Any:
    if name in _ASYNC_QUEUE_API_EXPORTS:
        from ferricstore import async_queue_api

        return getattr(async_queue_api, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted(set(globals()) | _ASYNC_QUEUE_API_EXPORTS)
