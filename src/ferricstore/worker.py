"""Workers that claim Flows, run a handler for each, and finish them."""

from __future__ import annotations

import contextlib
import threading
import uuid
from collections import deque
from collections.abc import Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any, cast
from urllib.parse import urlparse

from ferricstore.claim_limits import limit_is_full
from ferricstore.claim_preference import PreferredPartitions, PreferredStates, own_partition_scope
from ferricstore.client_core import FlowClient
from ferricstore.client_ownership import resolve_sync_client_pair
from ferricstore.config_validation import (
    validate_nonnegative_int,
    validate_optional_nonnegative_int,
    validate_partition_key_sequence,
    validate_positive_int,
)
from ferricstore.errors import FerricStoreError
from ferricstore.legacy_worker import Worker as Worker
from ferricstore.lifecycle_core import (
    SyncCloseTaskRegistry,
    try_set_future_exception,
    try_set_future_result,
)
from ferricstore.temporary_login import LoginExpiringCallback
from ferricstore.types import (
    ClaimedFlow,
    ExceptionPolicy,
    resolve_worker_connection_counts,
)
from ferricstore.worker_claims import (
    FlowBatchHandler as FlowBatchHandler,
)
from ferricstore.worker_claims import (
    FlowHandler as FlowHandler,
)
from ferricstore.worker_claims import (
    SyncWorkerClaimMixin,
    _PendingClaim,
)
from ferricstore.worker_completion import (
    FlowJob as FlowJob,
)
from ferricstore.worker_completion import (
    SyncWorkerCompletionMixin,
    _HandledBatch,
)
from ferricstore.worker_core import (
    SyncWorkerRunGate,
    WorkerIdleScheduler,
    WorkerInvocationTracker,
    WorkerTerminalState,
    can_fuse_complete_claim,
)
from ferricstore.worker_drain import DEFAULT_DRAIN_TIMEOUT_S, WorkerDrain
from ferricstore.worker_execution import close_queue_worker, drain_claim_plan, drain_queue_worker
from ferricstore.worker_heartbeat import WorkerPoolConfig
from ferricstore.worker_lease import LeaseKeeper, keeps_leases
from ferricstore.worker_login import LoginKeeper
from ferricstore.worker_models import QueueFlowWorkerResult as QueueFlowWorkerResult
from ferricstore.worker_pool_runtime import SyncWorkerPoolKeeper, build_sync_pool_preference
from ferricstore.worker_recovery import ServerPauses, is_local_failure
from ferricstore.worker_runtime_config import QueueWorkerRuntimeConfig
from ferricstore.worker_settle import completed_or_lost

#: What a worker does when a handler raises: an ``ExceptionPolicy`` or its name.
ErrorMode = ExceptionPolicy | str
#: The ``WorkerConfig`` fields that a queue worker uses.
QUEUE_WORKER_CONFIG_KEYS = frozenset(
    {
        "concurrency",
        "command_connections",
        "claim_connections",
        "batch_size",
        "lease_ms",
        "lease_renewal",
        "priority",
        "reclaim_expired",
        "reclaim_ratio",
        "claim_values",
        "claim_payload",
        "value_max_bytes",
        "block_ms",
        "claim_scan_block_ms",
        "idle_sleep_s",
        "max_idle_sleep_s",
        "exception_policy",
        "complete_independent",
        "claim_partition_batch_size",
        "claim_drain_batches",
        "claim_prefetch",
        "protocol_wake_hints",
        "scan_before_blocking",
        "complete_async_depth",
        "fuse_complete_claim",
        "empty_claim_cooldown_s",
        "partial_claim_cooldown_s",
        "on_login_expiring",
    }
)

_PROTOCOL_URL_SCHEMES = {"ferric", "ferrics"}


def _close_resource_safely(resource: Any) -> None:
    with contextlib.suppress(BaseException):
        resource.close()


def _shutdown_executor_safely(executor: ThreadPoolExecutor) -> None:
    with contextlib.suppress(BaseException):
        executor.shutdown(wait=False, cancel_futures=True)


def _is_protocol_url(value: str) -> bool:
    return urlparse(value).scheme.lower() in _PROTOCOL_URL_SCHEMES


def _has_worker_progress(result: QueueFlowWorkerResult) -> bool:
    return (
        result.claimed > 0
        or result.completed > 0
        or result.retried > 0
        or result.failed > 0
        or result.released > 0
        or result.lost > 0
    )


def _ensure_sync_pool_ready(keeper: SyncWorkerPoolKeeper | None) -> None:
    if keeper is not None and not keeper.initialized:
        keeper.heartbeat_once()


class QueueFlowWorker(SyncWorkerClaimMixin, SyncWorkerCompletionMixin):
    """Claims Flows of one type, runs your handler for each, and finishes them.

    ``Queue.worker()`` makes one for a queue. Make one yourself to work on
    several states, or on partitions you choose.

    Without a partition setting it sees only Flows that were made without a partition.
    ``partition_key="ANY"`` takes all of them. ``prefer_partitions`` needs ferricstore2 0.2.12
    or newer.

    Example:
        A GPU worker that takes any customer's job, and first those for the model it
        has loaded:

        >>> from ferricstore import QueueFlowWorker
        >>> client.create("img-1", type="render", partition_key="model-a", payload="a cat")
        b'OK'
        >>> worker = QueueFlowWorker(
        ...     client,
        ...     type="render",
        ...     partition_key="ANY",
        ...     prefer_partitions=["model-a"],
        ...     claim_payload=True,
        ... )
        >>> def render(job):
        ...     print("drawing", job.payload.decode())
        >>> result = worker.run_once(render)
        drawing a cat
        >>> worker.close()
    """

    def __init__(
        self,
        client: FlowClient | str,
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
        claim_scan_block_ms: int | None = None,
        idle_sleep_s: float = 0.1,
        max_idle_sleep_s: float | None = None,
        exception_policy: ErrorMode | None = None,
        on_error: ErrorMode | None = None,
        complete_independent: bool = True,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        claim_partition_batch_size: int | None = None,
        claim_drain_batches: int = 1,
        claim_prefetch: int = 0,
        protocol_wake_hints: bool = False,
        scan_before_blocking: bool = False,
        complete_async_depth: int = 0,
        fuse_complete_claim: bool = False,
        completion_clients: Sequence[FlowClient] | None = None,
        claim_client: FlowClient | str | None = None,
        command_connections: int | None = None,
        claim_connections: int | None = None,
        empty_claim_cooldown_s: float | None = None,
        partial_claim_cooldown_s: float | None = None,
        on_login_expiring: LoginExpiringCallback | None = None,
    ) -> None:
        """Prepare a worker. Nothing runs before ``run``, ``start`` or ``run_once``.

        Args:
            client: The client, or an address.
            type: The type of Flow to work on.
            worker: The name to claim with. A new one with the host's name when left out.
            state: The state to claim from. Every state when left out.
            states: Several states to claim from. Give this or ``state``.
            concurrency: How many threads run the handler.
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
            claim_scan_block_ms: Used instead of ``block_ms`` after the scan of
                ``scan_before_blocking``.
            idle_sleep_s: How long to wait after a claim that found nothing, in seconds.
            max_idle_sleep_s: Let that wait double each time up to this many seconds, so an
                idle worker asks less often. The same as ``idle_sleep_s`` when left out.
            exception_policy: What to do when the handler raises: ``"retry"`` (the default)
                tries the Flow again later, ``"fail"`` ends it, ``"raise"`` lets the error out
                of the worker. See :class:`ExceptionPolicy`.
            on_error: The older name of ``exception_policy``. Give only one of the two.
            complete_independent: ``True`` finishes each Flow of a batch on its own, so one
                refusal does not stop the others.
            partition_key: Only this partition, or ``"ANY"`` for all of them.
            partition_keys: Only these partitions. Give this or ``partition_key``.
            claim_partition_batch_size: How many of ``partition_keys`` one claim asks.
            claim_drain_batches: How many batches to take from the same partitions before
                the worker moves on to the next ones.
            claim_prefetch: How many claims to have waiting at the server while handlers
                run. Needs ``block_ms``.
            protocol_wake_hints: Kept for compatibility: ferricstore2 does not support it. Use
                ``block_ms`` or a push subscription.
            scan_before_blocking: ``True`` asks each of ``partition_keys`` once before it
                waits for all of them.
            complete_async_depth: Finish up to this many batches in the background, while
                the next handlers run. ``0`` waits for each.
            fuse_complete_claim: ``True`` finishes a batch and claims the next one in one
                request. It needs ``claim_payload=False``, no ``claim_values`` and
                ``claim_drain_batches`` of 2 or more; a batch in which a handler failed is
                finished on its own.
            completion_clients: Clients to spread the finishing calls over.
            claim_client: Another client, or an address, for the claims, so that a claim that
                waits does not hold up the rest.
            command_connections: How many connections to use for everything but claims. Only
                when ``client`` is an address.
            claim_connections: How many connections to use for claims. Only when ``client`` or
                ``claim_client`` is an address.
            empty_claim_cooldown_s: How long not to ask a partition again after it had
                nothing, in seconds. At most a millisecond when left out.
            partial_claim_cooldown_s: The same after it had less than a full batch.
            on_login_expiring: Optional callback invoked with a :class:`LoginExpiringEvent`
                when a self-renewing temporary login reaches its ``max_seconds`` lifetime cap
                or is revoked/expired and the worker begins draining.
        """
        runtime_config = QueueWorkerRuntimeConfig.build(
            state=state,
            states=states,
            partition_key=partition_key,
            partition_keys=partition_keys,
            concurrency=concurrency,
            batch_size=batch_size,
            workers=1,
            claim_partition_batch_size=claim_partition_batch_size,
            block_ms=block_ms,
            idle_sleep_s=idle_sleep_s,
            max_idle_sleep_s=max_idle_sleep_s,
            exception_policy=exception_policy,
            on_error=on_error,
            empty_claim_cooldown_s=empty_claim_cooldown_s,
            partial_claim_cooldown_s=partial_claim_cooldown_s,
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
            scan_before_blocking=scan_before_blocking,
            fuse_complete_claim=fuse_complete_claim,
            on_login_expiring=on_login_expiring,
        )
        claim_drain_batches = validate_positive_int(claim_drain_batches, name="claim_drain_batches")
        claim_prefetch = validate_nonnegative_int(claim_prefetch, name="claim_prefetch")
        complete_async_depth = validate_nonnegative_int(
            complete_async_depth, name="complete_async_depth"
        )
        claim_scan_block_ms = validate_optional_nonnegative_int(
            claim_scan_block_ms, name="claim_scan_block_ms"
        )
        resolved_completion_clients = (
            list(completion_clients) if completion_clients is not None else None
        )
        if resolved_completion_clients is not None and not resolved_completion_clients:
            raise ValueError("completion_clients must be non-empty")
        command_pool_size, claim_pool_size = resolve_worker_connection_counts(
            workers=1,
            concurrency=runtime_config.concurrency,
            command_connections=command_connections,
            claim_connections=claim_connections,
        )
        command_max_connections = (
            1 if isinstance(client, str) and command_connections is None else command_pool_size
        )
        with contextlib.ExitStack() as rollback:
            clients = resolve_sync_client_pair(
                client,
                claim_client,
                from_url=FlowClient.from_url,
                command_kwargs={"max_connections": command_max_connections},
                claim_kwargs={"max_connections": claim_pool_size},
                rollback=rollback,
                close=_close_resource_safely,
            )
            self.client = clients.command
            self.claim_client = clients.claim
            self._owns_client = clients.owns_command
            self._owns_claim_client = clients.owns_claim
            self.type = type
            self.worker = worker or f"{type}:worker:{uuid.uuid4().hex}"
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
            self.value_max_bytes = runtime_config.value_max_bytes
            self.block_ms = runtime_config.block_ms
            self.claim_scan_block_ms = claim_scan_block_ms
            self.partition_key = partition_key
            self.partition_keys = runtime_config.partition_keys
            self.claim_drain_batches = claim_drain_batches
            self.claim_prefetch = claim_prefetch
            self._initialize_runtime_state(
                rollback=rollback,
                complete_async_depth=complete_async_depth,
                completion_clients=resolved_completion_clients,
                runtime_config=runtime_config,
            )
            self._wake_client = self.claim_client
            self._owns_wake_client = False
            self._protocol_wake_hints_enabled = False
            self._subscribe_protocol_wake_hints()
            rollback.pop_all()

    def _initialize_runtime_state(
        self,
        *,
        rollback: contextlib.ExitStack,
        complete_async_depth: int,
        completion_clients: list[FlowClient] | None,
        runtime_config: QueueWorkerRuntimeConfig,
    ) -> None:
        self.claim_partition_batch_size = (
            runtime_config.claim_partition_batch_size
            if runtime_config.claim_partition_batch_size is not None
            else len(self.partition_keys or []) or 1
        )
        self.protocol_wake_hints = runtime_config.protocol_wake_hints
        self.scan_before_blocking = runtime_config.scan_before_blocking
        self.idle_sleep_s = runtime_config.idle_sleep_s
        self.max_idle_sleep_s = runtime_config.max_idle_sleep_s
        self.on_error = runtime_config.on_error
        self.complete_independent = runtime_config.complete_independent
        self.claim_payload = runtime_config.claim_payload
        self.on_login_expiring = runtime_config.on_login_expiring
        self._pool_keeper, self._claim_preference = build_sync_pool_preference(
            self.client,
            runtime_config.worker_pool,
            default_worker=self.worker,
            base_preference=runtime_config.claim_preference,
        )
        self._own_partitions = own_partition_scope(self.partition_key, self.partition_keys)
        self._running = False
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._active_thread: threading.Thread | None = None
        self._run_gate = SyncWorkerRunGate(closing_message="queue worker is closing")
        self._terminal_state = WorkerTerminalState()
        self._invocations = WorkerInvocationTracker()
        self._close_operations = SyncCloseTaskRegistry()
        self._pending_claim_drain_resource = object()
        self._pending_claim_drain_required = False
        self._drain = WorkerDrain()
        if keeps_leases(self.client, self.lease_renewal):
            self._drain.keeper = LeaseKeeper(self.client, self._drain, lambda _state: self.lease_ms)
        self._login_keeper: LoginKeeper | None = LoginKeeper(
            self.client,
            on_drain=self._drain_for_expiring_login,
            on_login_expiring=self.on_login_expiring,
        )
        self._totals = QueueFlowWorkerResult()
        self._executor = (
            ThreadPoolExecutor(max_workers=runtime_config.concurrency)
            if runtime_config.concurrency > 1
            else None
        )
        if self._executor is not None:
            rollback.callback(_shutdown_executor_safely, self._executor)
        self._completion_executor = (
            ThreadPoolExecutor(max_workers=complete_async_depth)
            if complete_async_depth > 0
            else None
        )
        if self._completion_executor is not None:
            rollback.callback(_shutdown_executor_safely, self._completion_executor)
        self._completion_clients = completion_clients or [self.client]
        self._completion_client_index = 0
        self._complete_async_depth = complete_async_depth
        self.fuse_complete_claim = bool(runtime_config.fuse_complete_claim)
        self._pending_completions: deque[Future[QueueFlowWorkerResult]] = deque()
        self._pending_claims: list[_PendingClaim] = []
        self._partition_cursor = 0
        self._claim_cooldown_until: dict[str | bytes, float] = {}
        default_cooldown = min(self.idle_sleep_s, 0.001)
        self.empty_claim_cooldown_s = (
            default_cooldown
            if runtime_config.empty_claim_cooldown_s is None
            else runtime_config.empty_claim_cooldown_s
        )
        self.partial_claim_cooldown_s = (
            default_cooldown
            if runtime_config.partial_claim_cooldown_s is None
            else runtime_config.partial_claim_cooldown_s
        )

    def run(self, handler: FlowHandler) -> None:
        """Work until ``stop`` or ``drain`` is called. It blocks the thread that calls it.

        The handler gets the Flow. What it returns becomes the Flow's result, and an
        exception makes the Flow retry (see ``exception_policy``). To hand a Flow back
        unworked, return :func:`release`.

        Args:
            handler: The function.

        Raises:
            FerricStoreError: The server refused the worker, such as its password or its rights,
                or could not be asked even once. A connection that is lost later does not
                end the worker: it asks again until the server is back.
            OSError: The server could not be reached when the worker began.
            RuntimeError: The worker is closed, or runs already.

        Example:
            ::

                def send(job):
                    deliver(job.payload)

                worker.run(send)
        """
        self.run_forever(handler)

    def run_forever(self, handler: FlowHandler) -> None:
        """Work until ``stop`` or ``drain`` is called. ``run`` is the shorter name.

        The handler gets the Flow. What it returns becomes the Flow's result, and an
        exception makes the Flow retry (see ``exception_policy``). To hand a Flow back
        unworked, return :func:`release`.

        Args:
            handler: The function.

        Raises:
            FerricStoreError: The server refused the worker, such as its password or its rights,
                or could not be asked even once. A connection that is lost later does not
                end the worker: it asks again until the server is back.
            OSError: The server could not be reached when the worker began.
            RuntimeError: The worker is closed, or runs already.

        Example:
            ::

                worker.run_forever(send)
        """
        self._begin_run(active_thread=threading.current_thread())
        self._run_loop(handler, batch_handler=False)

    def run_batch_forever(self, handler: FlowBatchHandler) -> None:
        """Work until ``stop`` or ``drain`` is called, with one handler call per batch.

        For work that is cheaper together, such as rows for one database insert. The
        batch has one outcome: what the handler returns is the result of every Flow in it,
        and an exception makes all of them retry.

        Args:
            handler: The function. It gets a list of Flows.

        Raises:
            FerricStoreError: The server refused the worker, such as its password or its rights,
                or could not be asked even once. A connection that is lost later does not
                end the worker: it asks again until the server is back.
            OSError: The server could not be reached when the worker began.
            RuntimeError: The worker is closed, or runs already.

        Example:
            ::

                def store(jobs):
                    database.insert_many([job.payload for job in jobs])

                worker.run_batch_forever(store)
        """
        self._begin_run(active_thread=threading.current_thread())
        self._run_loop(handler, batch_handler=True)

    def start(
        self,
        handler: FlowHandler | FlowBatchHandler,
        *,
        batch_handler: bool = False,
        daemon: bool = True,
    ) -> QueueFlowWorker:
        """Work in a thread in the background, and go on at once.

        The handler gets the Flow. What it returns becomes the Flow's result, and an
        exception makes the Flow retry (see ``exception_policy``). To hand a Flow back
        unworked, return :func:`release`.

        Args:
            handler: The function.
            batch_handler: ``True`` gives it a list of Flows, as ``run_batch_forever``
                does.
            daemon: ``True`` lets the program end while the thread still runs. Call
                ``drain`` before that, or Flows wait for their lease to run out.

        Returns:
            The worker. Its errors come out of ``join`` and ``close``.

        Raises:
            RuntimeError: The worker is closed, or runs already.

        Example:
            >>> import time
            >>> from ferricstore import QueueFlowWorker
            >>> client.create("mail-1", type="email")
            b'OK'
            >>> worker = QueueFlowWorker(client, type="email").start(lambda job: "sent")
            >>> while worker.stats.completed < 1:
            ...     time.sleep(0.01)
            >>> worker.close()
            >>> client.get("mail-1").state
            'completed'
        """

        def start_thread() -> None:
            if self._thread is not None and self._thread.is_alive():
                raise RuntimeError("worker already started")
            self._prepare_run()
            thread = threading.Thread(
                target=self._thread_entry,
                args=(handler,),
                kwargs={"batch_handler": batch_handler},
                daemon=daemon,
            )
            self._thread = thread
            try:
                thread.start()
            except BaseException:
                self._thread = None
                self._running = False
                raise

        self._run_gate.run_while_open(start_thread)
        return self

    def join(self, timeout: float | None = None) -> QueueFlowWorkerResult:
        """Wait until the background thread ends, after ``stop`` or because of an error.

        Args:
            timeout: How long to wait, in seconds. ``None`` waits without end.

        Returns:
            A :class:`QueueFlowWorkerResult` with the counts.

        Raises:
            Exception: Whatever ended the thread, such as a lost connection.

        Example:
            ::

                worker.start(send)
                serve_web_pages()
                worker.stop()
                print(worker.join().completed, "e-mails sent")
        """
        thread = self._run_gate.synchronized(lambda: self._thread)
        if thread is not None:
            thread.join(timeout)
            if not thread.is_alive():
                self._terminal_state.raise_if_failed()
        return self.stats

    def _prepare_run(self, *, active_thread: threading.Thread | None = None) -> None:
        running_thread = self._active_thread
        if self._running or (
            running_thread is not None
            and running_thread is not active_thread
            and running_thread.is_alive()
        ):
            raise RuntimeError("worker already running")
        self._terminal_state.reset()
        self._stop_event.clear()
        self._drain.reset()
        self._running = True
        if active_thread is not None:
            self._active_thread = active_thread

    def _begin_run(self, *, active_thread: threading.Thread | None = None) -> None:
        self._run_gate.run_while_open(lambda: self._prepare_run(active_thread=active_thread))

    def _thread_entry(
        self,
        handler: FlowHandler | FlowBatchHandler,
        *,
        batch_handler: bool,
    ) -> None:
        try:
            self._run_loop(handler, batch_handler=batch_handler)
        except BaseException as exc:
            self._terminal_state.capture(exc)

    @property
    def is_running(self) -> bool:
        """Whether the worker claims Flows at the moment. For a health check."""
        return self._run_gate.synchronized(lambda: self._running)

    @property
    def stats(self) -> QueueFlowWorkerResult:
        """What the worker did since it was started. ``run_once`` is not counted."""
        return self._totals

    def _run_loop(
        self,
        handler: FlowHandler | FlowBatchHandler,
        *,
        batch_handler: bool,
    ) -> None:
        active_thread = threading.current_thread()

        def enter_loop() -> None:
            running_thread = self._active_thread
            if (
                running_thread is not None
                and running_thread is not active_thread
                and running_thread.is_alive()
            ):
                raise RuntimeError("worker already running")
            self._active_thread = active_thread
            if not self._running and not self._stop_event.is_set():
                self._running = True

        self._run_gate.synchronized(enter_loop)
        idle = WorkerIdleScheduler(self.idle_sleep_s, self.max_idle_sleep_s)
        pauses = ServerPauses(self.worker)
        if self._login_keeper is not None:
            self._login_keeper.start()
        try:
            if self._pool_keeper is not None:
                self._pool_keeper.start()
            while self._running and not self._stop_event.is_set():
                try:
                    result = (
                        self.run_batch_once(cast(FlowBatchHandler, handler))
                        if batch_handler
                        else self.run_once(cast(FlowHandler, handler))
                    )
                except Exception as error:
                    if self._stop_event.is_set():
                        raise
                    self._stop_event.wait(pauses.after(error))
                    continue
                pauses.reached()
                self._totals = self._merge_results(self._totals, result)
                if result.claimed == 0:
                    delay = idle.after_batch(0)
                    if not self._wait_for_protocol_wake_hint(delay):
                        self._stop_event.wait(delay)
                else:
                    idle.after_batch(result.claimed)
        finally:
            if self._login_keeper is not None:
                self._login_keeper.stop()
            try:
                drained = self._drain_pending_claims_for_shutdown()
                self._totals = self._merge_results(self._totals, drained)
            finally:
                if self._pool_keeper is not None:
                    self._pool_keeper.stop_and_leave()

                def finish_loop() -> None:
                    self._running = False
                    if self._active_thread is active_thread:
                        self._active_thread = None

                self._run_gate.synchronized(finish_loop)

    def stop(self) -> None:
        """Ask the worker to end. Handlers that run may finish.

        It returns at once and may be called from a signal handler. Flows that were claimed
        but not started are still worked; ``drain`` hands them back instead.

        Example:
            ::

                worker.stop()
                worker.join()
        """

        def stop_running() -> None:
            self._running = False
            self._stop_event.set()

        self._run_gate.synchronized(stop_running)

    def drain(
        self, timeout: float | None = DEFAULT_DRAIN_TIMEOUT_S, *, reason: str | None = "drain"
    ) -> QueueFlowWorkerResult:
        """Stop, and hand back every Flow this worker does not finish in ``timeout``.

        For the end of a program: other workers get the Flows at once instead of waiting
        for the leases to run out.

        No more Flows are claimed. Claimed Flows whose handler has not started are released
        at once, and running handlers may finish. When the time is up, finished Flows are
        settled and the others released: Python cannot stop their threads, but nothing such
        a handler still sends for its Flow is taken. Called from the worker's own thread, as
        a signal handler may be, it only asks, and ``run`` returns once the running handler
        is done.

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
            Stop well when the system asks for it::

                import signal

                worker = emails.worker(concurrency=20)
                signal.signal(signal.SIGTERM, lambda *_: worker.drain(timeout=20))
                worker.run(send)
        """
        return drain_queue_worker(self, timeout, reason)

    def close(self, timeout: float | None = 5.0) -> None:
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
                    worker.run(send)
                finally:
                    worker.close()
        """
        close_queue_worker(self, timeout)

    def flush(self) -> QueueFlowWorkerResult:
        """Wait until everything ``complete_async_depth`` put in the background is stored.

        Returns:
            A :class:`QueueFlowWorkerResult` with the counts.

        Example:
            ::

                worker = emails.worker(complete_async_depth=4)
                worker.run_once(send)
                worker.flush()
        """
        return self._drain_pending_completions(block=True)

    def _finish_pending_claims_for_close(self) -> None:
        try:
            drained = self._drain_pending_claims_for_shutdown(drain_completions=False)
        except BaseException as exc:
            self._terminal_state.capture(exc)
            raise
        self._totals = self._merge_results(self._totals, drained)
        self._pending_claim_drain_required = False

    def _drain_pending_claims_for_shutdown(
        self,
        *,
        drain_completions: bool = True,
    ) -> QueueFlowWorkerResult:
        result = QueueFlowWorkerResult()
        while self._pending_claims:
            pending = self._take_pending_claim(block=True)
            if pending is None:
                break
            jobs = pending.hold(self._drain)
            result = self._merge_results(result, QueueFlowWorkerResult(claim_calls=1))
            if jobs:
                result = self._process_claimed_jobs(
                    jobs,
                    pending.handler,
                    result,
                    batch_handler=pending.batch_handler,
                )
        if not drain_completions:
            return result
        return self._merge_results(result, self._drain_pending_completions(block=True))

    def _subscribe_protocol_wake_hints(self) -> None:
        if not self.protocol_wake_hints:
            return
        wake_client = self._wake_client
        owns_wake_client = self._owns_wake_client
        if wake_client is self.claim_client and not owns_wake_client:
            acquire = getattr(self.claim_client, "_acquire_subscription_client", None)
            if callable(acquire):
                wake_client, owns_wake_client = acquire()
        subscribe = getattr(wake_client, "subscribe_flow_wake", None)
        wait_event = getattr(wake_client, "wait_event", None)
        if not callable(subscribe) or not callable(wait_event):
            if owns_wake_client:
                _close_resource_safely(wake_client)
            return
        try:
            subscribe(
                self.type,
                state=self.state,
                states=self.states,
                partition_key=self.partition_key,
                partition_keys=self.partition_keys,
                priority=self.priority,
                limit=self.batch_size,
            )
        except BaseException:
            if owns_wake_client:
                _close_resource_safely(wake_client)
            raise
        self._wake_client = wake_client
        self._owns_wake_client = owns_wake_client
        self._protocol_wake_hints_enabled = True

    def _wait_for_protocol_wake_hint(self, timeout_s: float) -> bool:
        if not self._protocol_wake_hints_enabled or timeout_s <= 0:
            return False
        wait_event = getattr(self._wake_client, "wait_event", None)
        if not callable(wait_event):
            return False
        return wait_event(timeout=timeout_s) is not None

    def run_once(self, handler: FlowHandler) -> QueueFlowWorkerResult:
        """Claim one batch, run the handler for each Flow, and return. For tests and cron jobs.

        The handler gets the Flow. What it returns becomes the Flow's result, and an
        exception makes the Flow retry (see ``exception_policy``). To hand a Flow back
        unworked, return :func:`release`.

        Args:
            handler: The function.

        Returns:
            A :class:`QueueFlowWorkerResult` with the counts.
            ``claimed`` is 0 when nothing was due.

        Raises:
            RuntimeError: The worker is closed.

        Example:
            >>> from ferricstore import QueueFlowWorker
            >>> client.create("mail-1", type="email")
            b'OK'
            >>> worker = QueueFlowWorker(client, type="email")
            >>> def send(job):
            ...     raise ConnectionError("mail server is down")
            >>> worker.run_once(send).retried
            1
            >>> worker.close()
        """
        if not self._begin_invocation():
            return QueueFlowWorkerResult()
        try:
            return self._run_once(handler, batch_handler=False)
        finally:
            self._invocations.end()

    def run_batch_once(self, handler: FlowBatchHandler) -> QueueFlowWorkerResult:
        """Claim one batch, call the handler once with all of it, and return.

        The batch has one outcome: what the handler returns is the result of every Flow in
        it, and an exception makes all of them retry.

        Args:
            handler: The function. It gets a list of Flows.

        Returns:
            A :class:`QueueFlowWorkerResult` with the counts.

        Raises:
            RuntimeError: The worker is closed.

        Example:
            >>> from ferricstore import CreateItem, QueueFlowWorker
            >>> rows = [CreateItem("row-1", "a"), CreateItem("row-2", "b")]
            >>> made = client.create_many(None, rows, type="import")
            >>> worker = QueueFlowWorker(client, type="import", claim_payload=True)
            >>> def store(jobs):
            ...     print("storing", sorted(job.payload for job in jobs))
            >>> result = worker.run_batch_once(store)
            storing [b'a', b'b']
            >>> worker.close()
        """
        if not self._begin_invocation():
            return QueueFlowWorkerResult()
        try:
            return self._run_once(handler, batch_handler=True)
        finally:
            self._invocations.end()

    def _begin_invocation(self) -> bool:
        try:
            self._invocations.begin("queue worker is closing")
        except RuntimeError:
            if self._stop_event.is_set() and threading.current_thread() is self._active_thread:
                return False
            raise
        return True

    def run_batch_once_for_partition_keys(
        self,
        handler: FlowBatchHandler,
        partition_keys: Sequence[str | bytes],
        *,
        claim_credit: int | None = None,
        block_ms: int | None = None,
    ) -> QueueFlowWorkerResult:
        """Claim one batch from partitions you name now, and call the handler once with it.

        For a program that decides itself which customer is next.

        Args:
            handler: The function. It gets a list of Flows.
            partition_keys: Where to claim from. Nothing is claimed when it is empty.
            claim_credit: How many Flows to take at most.
            block_ms: Let the server hold the claim up to this many milliseconds. ``0`` waits
                indefinitely at the server until work arrives.

        Returns:
            A :class:`QueueFlowWorkerResult` with the counts.

        Raises:
            RuntimeError: The worker is closed.

        Example:
            >>> from ferricstore import QueueFlowWorker
            >>> client.create("row-1", type="import", partition_key="acme")
            b'OK'
            >>> worker = QueueFlowWorker(client, type="import")
            >>> result = worker.run_batch_once_for_partition_keys(lambda jobs: None, ["acme"])
            >>> result.completed
            1
            >>> worker.close()
        """
        self._invocations.begin("queue worker is closing")
        try:
            _ensure_sync_pool_ready(self._pool_keeper)
            keys = list(validate_partition_key_sequence(partition_keys))
            if not keys:
                return self._drain_pending_completions(block=False)

            result = self._drain_pending_completions(block=False)
            partition_key = keys[0] if len(keys) == 1 else None
            partition_key_list = None if partition_key is not None else keys
            return self._drain_claim_plan(
                handler,
                result,
                partition_key,
                partition_key_list,
                (
                    claim_credit
                    if claim_credit is not None
                    else self.batch_size * self.claim_drain_batches
                ),
                block_ms=block_ms,
                batch_handler=True,
            )
        finally:
            self._invocations.end()

    def _run_once(
        self,
        handler: FlowHandler | FlowBatchHandler,
        *,
        batch_handler: bool,
    ) -> QueueFlowWorkerResult:
        _ensure_sync_pool_ready(self._pool_keeper)
        if self._can_prefetch_claims():
            return self._run_prefetched_once(handler, batch_handler=batch_handler)

        result = self._drain_pending_completions(block=False)

        if self._should_scan_owned_partitions_before_blocking():
            pages = self._owned_partition_scan_pages()

            for _ in range(pages):
                if not self._can_claim_more():
                    return result
                before_claimed = result.claimed
                claim_partition_key, claim_partition_keys = self._next_claim_partition()
                result = self._drain_claim_plan(
                    handler,
                    result,
                    claim_partition_key,
                    claim_partition_keys,
                    self.batch_size * self.claim_drain_batches,
                    block_ms=None,
                    batch_handler=batch_handler,
                )
                if result.claimed > before_claimed or not self._can_claim_more():
                    return result

            if not self._can_claim_more():
                return result
            claim_partition_key, claim_partition_keys = self._owned_partition_block_claim()
            return self._drain_claim_plan(
                handler,
                result,
                claim_partition_key,
                claim_partition_keys,
                self.batch_size * self.claim_drain_batches,
                block_ms=self._post_scan_block_ms(),
                batch_handler=batch_handler,
            )

        if self._should_block_on_owned_partitions():
            claim_partition_key, claim_partition_keys = self._owned_partition_block_claim()
            return self._drain_claim_plan(
                handler,
                result,
                claim_partition_key,
                claim_partition_keys,
                self.batch_size * self.claim_drain_batches,
                block_ms=self.block_ms,
                batch_handler=batch_handler,
            )

        claim_partition_key, claim_partition_keys = self._next_claim_partition()
        max_credit = self.batch_size * self.claim_drain_batches
        return self._drain_claim_plan(
            handler,
            result,
            claim_partition_key,
            claim_partition_keys,
            max_credit,
            block_ms=self.block_ms,
            batch_handler=batch_handler,
        )

    def _run_prefetched_once(
        self,
        handler: FlowHandler | FlowBatchHandler,
        *,
        batch_handler: bool,
    ) -> QueueFlowWorkerResult:
        result = self._drain_pending_completions(block=False)
        self._fill_pending_claims(handler, batch_handler=batch_handler)
        pending = self._take_pending_claim(block=False)
        if pending is None and _has_worker_progress(result):
            return result
        if pending is None and self._pending_completions:
            result = self._merge_results(
                result,
                self._drain_pending_completions(block=True, limit=1),
            )
            if _has_worker_progress(result):
                return result
        if pending is None:
            pending = self._take_pending_claim(block=True)
        if pending is None:
            return result

        jobs = pending.hold(self._drain)
        result = self._merge_results(result, QueueFlowWorkerResult(claim_calls=1))
        if not jobs:
            self._cool_claim_keys(
                pending.partition_key,
                pending.partition_keys,
                self.empty_claim_cooldown_s,
            )
            self._fill_pending_claims(handler, batch_handler=batch_handler)
            return result

        result = self._process_claimed_jobs(
            jobs,
            pending.handler,
            result,
            batch_handler=pending.batch_handler,
        )
        if len(jobs) < self.batch_size:
            self._cool_claim_keys(
                pending.partition_key,
                pending.partition_keys,
                self.partial_claim_cooldown_s,
            )
        self._fill_pending_claims(handler, batch_handler=batch_handler)
        return result

    def _drain_claim_plan(
        self,
        handler: FlowHandler | FlowBatchHandler,
        result: QueueFlowWorkerResult,
        claim_partition_key: str | bytes | None,
        claim_partition_keys: list[str | bytes] | None,
        claim_credit: int,
        *,
        block_ms: int | None,
        batch_handler: bool,
    ) -> QueueFlowWorkerResult:
        return drain_claim_plan(
            self,
            handler,
            result,
            claim_partition_key,
            claim_partition_keys,
            claim_credit,
            block_ms=block_ms,
            batch_handler=batch_handler,
        )

    def _has_pending_refusal(self) -> bool:
        return any(
            future.done() and not future.cancelled() and future.exception() is not None
            for future in self._pending_completions
        )

    def _can_claim_more(self) -> bool:
        return (
            not self._stop_event.is_set()
            and not self._drain.draining
            and not self._has_pending_refusal()
        )

    def _can_fuse_claim(
        self,
        handled: _HandledBatch,
        remaining_credit: int,
        drain_count: int,
        *,
        async_mode: bool,
    ) -> bool:
        has_executor = self._completion_executor is not None
        if has_executor is not async_mode:
            return False
        target = self.claim_client if async_mode else self.client
        method = (
            "submit_complete_flows_and_claim_flows"
            if async_mode
            else "complete_flows_and_claim_flows"
        )
        return (
            self._can_claim_more()
            and remaining_credit > 0
            and drain_count < self.claim_drain_batches
            and can_fuse_complete_claim(
                enabled=self.fuse_complete_claim,
                has_jobs=bool(handled.jobs),
                has_mixed_results=handled.mixed_results is not None,
                has_failures=bool(handled.failures or handled.released),
                claims_values=bool(self.claim_values) or self.claim_payload,
                supported=callable(getattr(target, method, None)),
            )
        )

    def _should_fuse_complete_claim(
        self, handled: _HandledBatch, remaining_credit: int, drain_count: int
    ) -> bool:
        return self._can_fuse_claim(handled, remaining_credit, drain_count, async_mode=False)

    def _should_async_fuse_complete_claim(
        self, handled: _HandledBatch, remaining_credit: int, drain_count: int
    ) -> bool:
        return self._can_fuse_claim(handled, remaining_credit, drain_count, async_mode=True)

    def _submit_async_complete_and_claim(
        self,
        handled: _HandledBatch,
        *,
        claim_partition_key: str | bytes | None,
        claim_partition_keys: list[str | bytes] | None,
        limit: int,
        block_ms: int | None,
    ) -> Future[list[FlowJob]] | None:
        try:
            submitted = self.claim_client.submit_complete_flows_and_claim_flows(
                cast(list[ClaimedFlow], handled.jobs),
                result=handled.first_result,
                independent=self.complete_independent,
                type=self.type,
                state=self.state,
                states=self.states,
                worker=self.worker,
                partition_key=claim_partition_key,
                partition_keys=claim_partition_keys,
                lease_ms=self.lease_ms,
                limit=limit,
                priority=self.priority,
                block_ms=block_ms,
                reclaim_expired=self.reclaim_expired,
                reclaim_ratio=self.reclaim_ratio,
                **self._claim_preference_options(claim_partition_key, claim_partition_keys),
            )
        except Exception as error:
            if not is_local_failure(error):
                raise
            submitted = None
        if submitted is None:
            return None

        complete_future, claim_future = submitted
        completion_result: Future[QueueFlowWorkerResult] = Future()

        def complete_done(source: Future[int]) -> None:
            if completion_result.cancelled():
                return
            try:
                value = completed_or_lost(self.worker, source.result, len(handled.jobs))
            except BaseException as exc:
                try_set_future_exception(completion_result, exc)
            else:
                try_set_future_result(completion_result, value)

        complete_future.add_done_callback(complete_done)
        self._pending_completions.append(completion_result)
        return cast(Future[list[FlowJob]], claim_future)

    def _complete_and_claim_flows(
        self,
        handled: _HandledBatch,
        *,
        claim_partition_key: str | bytes | None,
        claim_partition_keys: list[str | bytes] | None,
        limit: int,
        block_ms: int | None,
    ) -> tuple[list[FlowJob], QueueFlowWorkerResult]:
        jobs: list[FlowJob] = []

        def completed() -> int:
            try:
                claimed = self.client.complete_flows_and_claim_flows(
                    cast(list[ClaimedFlow], handled.jobs),
                    result=handled.first_result,
                    independent=self.complete_independent,
                    type=self.type,
                    state=self.state,
                    states=self.states,
                    worker=self.worker,
                    partition_key=claim_partition_key,
                    partition_keys=claim_partition_keys,
                    lease_ms=self.lease_ms,
                    limit=limit,
                    priority=self.priority,
                    block_ms=block_ms,
                    reclaim_expired=self.reclaim_expired,
                    reclaim_ratio=self.reclaim_ratio,
                    **self._claim_preference_options(claim_partition_key, claim_partition_keys),
                )
            except FerricStoreError as error:
                if limit_is_full(error):
                    return len(handled.jobs)
                jobs.extend(error.claimed or [])
                raise
            jobs.extend(claimed)
            return len(handled.jobs)

        try:
            return jobs, completed_or_lost(self.worker, completed, len(handled.jobs))
        except Exception as error:
            if is_local_failure(error):
                return jobs, self._finish_batch(handled, self.client)
            if not jobs:
                raise
            # The new claims have their turn before the refusal ends the worker.
            refusal: Future[QueueFlowWorkerResult] = Future()
            refusal.set_exception(error)
            self._pending_completions.append(refusal)
            return jobs, QueueFlowWorkerResult()

    def _finish_handled_batch(
        self,
        handled: _HandledBatch,
        result: QueueFlowWorkerResult,
    ) -> QueueFlowWorkerResult:
        if self._completion_executor is not None:
            while len(self._pending_completions) >= self._complete_async_depth:
                result = self._merge_results(
                    result,
                    self._drain_pending_completions(block=True, limit=1),
                )
            complete_client = self._next_completion_client()
            self._pending_completions.append(
                self._completion_executor.submit(
                    self._finish_batch,
                    handled,
                    complete_client,
                )
            )
            return result

        return self._merge_results(result, self._finish_batch(handled, self.client))


_QUEUE_API_EXPORTS = frozenset({"Queue", "QueueClient"})


def __getattr__(name: str) -> Any:
    if name not in _QUEUE_API_EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    from ferricstore import queue_api

    return getattr(queue_api, name)


def __dir__() -> list[str]:
    return sorted(set(globals()) | _QUEUE_API_EXPORTS)
