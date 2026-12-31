"""The worker that runs a workflow's handlers."""

from __future__ import annotations

import builtins
import threading
import time
import uuid
from collections import deque
from collections.abc import Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import replace

from ferricstore.claim_limits import claim_within_limit
from ferricstore.claim_preference import (
    ClaimPreference,
    PreferredPartitions,
    PreferredStates,
    own_partition_scope,
)
from ferricstore.config_validation import (
    validate_bool,
    validate_bounded_nonnegative_int,
    validate_nonnegative_int,
    validate_optional_bool,
    validate_optional_flow_priority,
    validate_optional_nonnegative_int,
    validate_optional_positive_int,
    validate_partition_key_sequence,
    validate_positive_int,
    validate_string_sequence,
)
from ferricstore.lifecycle_core import (
    SyncCloseTaskRegistry,
)
from ferricstore.temporary_login import (
    LoginExpiringCallback,
    LoginExpiringEvent,
    _validate_optional_login_expiring_callback,
)
from ferricstore.types import ClaimedFlow, FlowRecord
from ferricstore.worker_core import (
    CloseDeadline,
    CloseTimeoutError,
    SyncWorkerRunGate,
    WorkerInvocationTracker,
    WorkerTerminalState,
    add_counts,
    validate_worker_idle_timing,
)
from ferricstore.worker_drain import (
    DEFAULT_DRAIN_TIMEOUT_S,
    DrainProgress,
    HeldJobs,
    WorkerDrain,
    release_held,
    release_settled_on_error,
)
from ferricstore.worker_execution import wait_for_worker
from ferricstore.worker_heartbeat import WorkerPoolConfig
from ferricstore.worker_lease import LeaseKeeper, keeps_leases
from ferricstore.worker_login import LoginKeeper
from ferricstore.worker_pool_runtime import SyncWorkerPoolKeeper, validate_worker_pool_option
from ferricstore.worker_recovery import ServerPauses, Settlement, concerns_one_batch
from ferricstore.workflow_execution import apply_taken_batch, handle_held_batch, settled_result
from ferricstore.workflow_routing import (
    claims_same,
    put_back,
    release_unhandled,
    route_jobs,
    stamp_jobs,
)
from ferricstore.workflow_runtime import Workflow
from ferricstore.workflow_types import WorkflowWorkerResult


class WorkflowWorker:
    """Claims the Flows of a workflow and calls the handler of each one's state.

    Made by ``workflow.worker(...)``. Call ``run()`` when the program does nothing else,
    or ``start()`` to work in a thread beside other code. Start several workers, in one
    program or many: the server gives each Flow to only one of them.

    When a worker dies, its Flow comes to the next worker that claims, also to one that
    asked for another state. That worker runs the handler of the state the Flow is in. When
    it does not work on that state, or the state has other settings and the claim did not
    bring what they ask for, it puts the Flow back, which counts as ``released``.

    Example:
        >>> from ferricstore import WorkflowClient
        >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
        >>> @notify.state("send")
        ... def send(ctx):
        ...     return "sent"
        >>> notify.start("notify-1", payload="ann@example.com")
        b'OK'
        >>> worker = notify.worker(batch_size=20)
        >>> worker.run_once().applied
        1
    """

    def __init__(
        self,
        workflow: Workflow,
        *,
        worker: str | None = None,
        state: str | None = None,
        states: Sequence[str] | None = None,
        batch_size: int = 10,
        lease_renewal: bool = True,
        priority: int | None = None,
        reclaim_expired: bool | None = None,
        reclaim_ratio: int | None = None,
        prefer_partitions: PreferredPartitions | None = None,
        prefer_states: PreferredStates | None = None,
        prefer_window_ms: int | None = None,
        worker_pool: WorkerPoolConfig | None = None,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        claim_partition_batch_size: int | None = None,
        block_ms: int | None = None,
        idle_sleep_s: float = 0.1,
        max_idle_sleep_s: float | None = None,
        apply_async_depth: int = 0,
        on_login_expiring: LoginExpiringCallback | None = None,
    ) -> None:
        """Make a worker. ``workflow.worker(...)`` takes the same settings except ``workflow``.

        Args:
            workflow: The workflow with the handlers.
            worker: Its name at the server, up to 256 bytes. It shows as the Flow's
                ``lease_owner``. One with a random part is made when left out.
            state: Work on this state only.
            states: Work on these states only. Give this or ``state``. All states of the
                workflow when both are left out.
            batch_size: How many Flows to claim at once.
            lease_renewal: ``False`` does not renew the leases of Flows while their handlers
                run. Another worker then starts the same work when a handler takes longer
                than the lease.
            priority: Only Flows of this priority: 0, 1 or 2. All, highest first, when left
                out.
            reclaim_expired: Whether to take Flows whose lease ran out as well. The server
                does unless you say ``False``.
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
            partition_key: Only this partition, or ``"ANY"`` for all of them. When left out,
                only Flows created without a partition.
            partition_keys: Only these partitions. Give this or ``partition_key``.
            claim_partition_batch_size: How many of ``partition_keys`` one claim asks. All of
                them when left out.
            block_ms: When nothing is due, let the server hold the claim up to this many
                milliseconds and answer as soon as there is work. Less delay and fewer
                requests than ``idle_sleep_s`` alone. ``0`` waits indefinitely at the server,
                so ``run_once()`` on an idle queue blocks until work arrives and ``close()``
                can hit its timeout while waiting.
            idle_sleep_s: How long to wait after a claim that found nothing, in seconds.
            max_idle_sleep_s: Let that wait double each time up to this many seconds, so an
                idle worker asks less often. The same as ``idle_sleep_s`` when left out.
            apply_async_depth: Handle up to this many batches in the background while the
                next ones are claimed. ``0`` handles one batch after the other.
            on_login_expiring: Optional callback invoked with a :class:`LoginExpiringEvent`
                when a self-renewing temporary login reaches its ``max_seconds`` lifetime cap
                or is revoked/expired and the worker begins draining.

        Raises:
            ValueError: The workflow has no states or not this one, both names of a pair were
                given, or a setting is out of range.
        """
        if state is not None and states is not None:
            raise ValueError("state and states are mutually exclusive")
        if partition_key is not None and partition_keys is not None:
            raise ValueError("partition_key and partition_keys are mutually exclusive")
        resolved_states = (
            list(validate_string_sequence(states, name="states", allow_empty=False))
            if states is not None
            else None
        )
        resolved_partition_keys = (
            list(validate_partition_key_sequence(partition_keys, allow_empty=False))
            if partition_keys is not None
            else None
        )
        batch_size = validate_positive_int(batch_size, name="batch_size")
        claim_partition_batch_size = validate_optional_positive_int(
            claim_partition_batch_size,
            name="claim_partition_batch_size",
        )
        block_ms = validate_optional_nonnegative_int(block_ms, name="block_ms")
        lease_renewal = validate_bool(lease_renewal, name="lease_renewal")
        priority = validate_optional_flow_priority(priority)
        reclaim_expired = validate_optional_bool(
            reclaim_expired,
            name="reclaim_expired",
        )
        if reclaim_ratio is not None:
            reclaim_ratio = validate_bounded_nonnegative_int(
                reclaim_ratio,
                name="reclaim_ratio",
                maximum=100,
            )
        apply_async_depth = validate_nonnegative_int(
            apply_async_depth,
            name="apply_async_depth",
        )
        idle_sleep_s, max_idle_sleep_s = validate_worker_idle_timing(
            idle_sleep_s,
            max_idle_sleep_s,
        )
        on_login_expiring = _validate_optional_login_expiring_callback(on_login_expiring)

        self.workflow = workflow
        self.worker = worker or f"{workflow.type}:workflow-worker:{uuid.uuid4().hex}"
        if state is not None:
            self.states = [state]
        elif resolved_states is not None:
            self.states = resolved_states
        else:
            self.states = list(workflow._states)
        if not self.states:
            raise ValueError("workflow has no states")
        unknown_states = [name for name in self.states if name not in workflow._states]
        if unknown_states:
            raise ValueError(f"unknown workflow states: {unknown_states!r}")

        self.batch_size = batch_size
        self.lease_renewal = lease_renewal
        self.priority = priority
        self.reclaim_expired = reclaim_expired
        self.reclaim_ratio = reclaim_ratio
        self.partition_key = partition_key
        self.partition_keys = resolved_partition_keys
        self._own_partitions = own_partition_scope(self.partition_key, self.partition_keys)
        resolved_worker_pool = validate_worker_pool_option(
            worker_pool,
            prefer_partitions=prefer_partitions,
        )
        base_preference = ClaimPreference.build(
            (
                resolved_worker_pool.partition_keys
                if resolved_worker_pool is not None
                else prefer_partitions
            ),
            prefer_window_ms,
            prefer_states,
            states=self.states,
            cap_partitions=resolved_worker_pool is not None,
        )
        if base_preference.has_states and len(self.states) > 1:
            first, *others = (workflow._states[name] for name in self.states)
            if not all(claims_same(config, first) for config in others):
                raise ValueError(
                    "prefer_states requires all claimed workflow states to share "
                    "compatible claim settings"
                )
        self._pool_keeper: SyncWorkerPoolKeeper | None = (
            SyncWorkerPoolKeeper(
                workflow.client,
                resolved_worker_pool,
                default_worker=self.worker,
            )
            if resolved_worker_pool is not None
            else None
        )
        self._claim_preference = (
            replace(
                base_preference,
                partitions=self._pool_keeper.assigned_partitions,
                cap_partitions=True,
            )
            if self._pool_keeper is not None
            else base_preference
        )
        self.block_ms = block_ms
        self.claim_partition_batch_size = self._claim_preference.page_size(
            claim_partition_batch_size
            if claim_partition_batch_size is not None
            else len(self.partition_keys or []) or 1,
            self.partition_keys,
            state_count=(
                len(self.states)
                if self._claim_preference.has_states and len(self.states) > 1
                else 1
            ),
        )
        self.idle_sleep_s = idle_sleep_s
        self.max_idle_sleep_s = max_idle_sleep_s
        self.apply_async_depth = apply_async_depth
        self._state_cursor = 0
        self._partition_cursor = 0
        self._running = False
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._active_thread: threading.Thread | None = None
        self._run_gate = SyncWorkerRunGate(closing_message="workflow worker is closing")
        self._terminal_state = WorkerTerminalState()
        self._invocations = WorkerInvocationTracker()
        self._close_operations = SyncCloseTaskRegistry()
        self._drain = WorkerDrain()
        if keeps_leases(workflow.client, lease_renewal):
            self._drain.keeper = LeaseKeeper(workflow.client, self._drain, workflow.lease_ms)
        self.on_login_expiring = on_login_expiring
        self._login_keeper: LoginKeeper | None = LoginKeeper(
            workflow.client,
            on_drain=self._drain_for_expiring_login,
            on_login_expiring=self.on_login_expiring,
        )
        self._totals = WorkflowWorkerResult()
        self._apply_executor = (
            ThreadPoolExecutor(max_workers=apply_async_depth) if apply_async_depth > 0 else None
        )
        self._pending_applies: deque[Future[WorkflowWorkerResult]] = deque()

    def run(self) -> None:
        """Work until ``stop()`` or ``drain()`` is called, in this thread.

        Raises:
            FerricStoreError: The server refused the worker, such as its password or its rights,
                or could not be asked even once. A connection that is lost later does not
                end the worker: it asks again until the server is back.
            OSError: The server could not be reached when the worker began.
            RuntimeError: It runs already, or is closed.

        Example:
            A program that does nothing else::

                orders.worker(partition_key="ANY", block_ms=5_000).run()
        """
        self.run_forever()

    def run_forever(self) -> None:
        """The same as ``run``.

        Raises:
            FerricStoreError: The server refused the worker, such as its password or its rights,
                or could not be asked even once. A connection that is lost later does not
                end the worker: it asks again until the server is back.
            OSError: The server could not be reached when the worker began.
            RuntimeError: It runs already, or is closed.

        Example:
            As the last line of a worker program::

                orders.worker(block_ms=5_000).run_forever()
        """
        self._begin_run(active_thread=threading.current_thread())
        self._run_loop()

    def start(self, *, daemon: bool = True) -> WorkflowWorker:
        """Work in a thread of its own, and return at once.

        Args:
            daemon: ``True`` lets the program end while the worker runs. A Flow it held is
                then free again when the lease runs out.

        Returns:
            This worker.

        Raises:
            RuntimeError: It runs already, or is closed.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> import time
            >>> worker = notify.worker().start()
            >>> time.sleep(0.3)
            >>> worker.drain().applied
            1
        """

        def start_thread() -> None:
            if self._thread is not None and self._thread.is_alive():
                raise RuntimeError("workflow worker already started")
            self._prepare_run()
            thread = threading.Thread(target=self._thread_entry, daemon=daemon)
            self._thread = thread
            try:
                thread.start()
            except BaseException:
                self._thread = None
                self._running = False
                raise

        self._run_gate.run_while_open(start_thread)
        return self

    def join(self, timeout: float | None = None) -> WorkflowWorkerResult:
        """Wait until the worker has ended, and raise what made it end.

        Args:
            timeout: How long to wait, in seconds. ``None`` waits without end. Ask
                ``is_running`` afterwards whether it was long enough.

        Returns:
            The counts so far, as ``stats``.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> import time
            >>> worker = notify.worker().start()
            >>> time.sleep(0.3)
            >>> worker.stop()
            >>> worker.join().applied
            1
        """
        threads = self._run_gate.synchronized(
            lambda: list(
                dict.fromkeys(
                    thread for thread in (self._thread, self._active_thread) if thread is not None
                )
            )
        )
        for thread in threads:
            thread.join(timeout)
        if all(not thread.is_alive() for thread in threads):
            self._terminal_state.raise_if_failed()
        return self.stats

    @property
    def is_running(self) -> bool:
        """``True`` while ``run`` works or the thread of ``start`` does."""
        return self._run_gate.synchronized(lambda: self._running)

    @property
    def stats(self) -> WorkflowWorkerResult:
        """What ``run`` or ``start`` did so far, a :class:`WorkflowWorkerResult`.

        Calls of ``run_once`` are not counted here: each returns its own.
        """
        return self._totals

    def _prepare_run(self, *, active_thread: threading.Thread | None = None) -> None:
        running_thread = self._active_thread
        if self._running or (
            running_thread is not None
            and running_thread is not active_thread
            and running_thread.is_alive()
        ):
            raise RuntimeError("workflow worker already running")
        self._terminal_state.reset()
        self._stop_event.clear()
        self._drain.reset()
        self._running = True
        if active_thread is not None:
            self._active_thread = active_thread

    def _begin_run(self, *, active_thread: threading.Thread | None = None) -> None:
        self._run_gate.run_while_open(lambda: self._prepare_run(active_thread=active_thread))

    def _thread_entry(self) -> None:
        try:
            self._run_loop()
        except BaseException as exc:
            self._terminal_state.capture(exc)

    def _run_loop(self) -> None:
        active_thread = threading.current_thread()

        def enter_loop() -> None:
            running_thread = self._active_thread
            if (
                running_thread is not None
                and running_thread is not active_thread
                and running_thread.is_alive()
            ):
                raise RuntimeError("workflow worker already running")
            self._active_thread = active_thread
            if not self._running and not self._stop_event.is_set():
                self._running = True

        self._run_gate.synchronized(enter_loop)
        idle_sleep_s = self.idle_sleep_s
        pauses = ServerPauses(self.worker)
        if self._login_keeper is not None:
            self._login_keeper.start()
        try:
            if self._pool_keeper is not None:
                self._pool_keeper.start()
            while self._running and not self._stop_event.is_set():
                try:
                    result = self.run_once()
                except Exception as error:
                    if self._stop_event.is_set():
                        raise
                    self._stop_event.wait(pauses.after(error))
                    continue
                pauses.reached()
                self._totals = self._merge_results(self._totals, result)
                if result.claimed == 0:
                    self._stop_event.wait(idle_sleep_s)
                    idle_sleep_s = min(
                        self.max_idle_sleep_s,
                        max(idle_sleep_s * 2, self.idle_sleep_s),
                    )
                else:
                    idle_sleep_s = self.idle_sleep_s
        finally:
            if self._login_keeper is not None:
                self._login_keeper.stop()
            if self._pool_keeper is not None:
                self._pool_keeper.stop_and_leave()

            def finish_loop() -> None:
                self._running = False
                if self._active_thread is active_thread:
                    self._active_thread = None

            self._run_gate.synchronized(finish_loop)

    def _drain_for_expiring_login(self, _event: LoginExpiringEvent) -> None:
        self._drain.begin("login_expiring")
        self.stop()

    def stop(self) -> None:
        """Ask the worker to end after the batch it is handling. It does not wait.

        To stop within a time limit use ``drain``.

        Example:
            Stop when the container ends::

                import signal

                signal.signal(signal.SIGTERM, lambda *_: worker.stop())
                worker.run()
        """

        def stop_running() -> None:
            self._running = False
            self._stop_event.set()

        self._run_gate.synchronized(stop_running)

    def drain(
        self, timeout: float | None = DEFAULT_DRAIN_TIMEOUT_S, *, reason: str | None = "drain"
    ) -> WorkflowWorkerResult:
        """Stop within a time limit, and give back every Flow that is not finished.

        Use it when your program must end, for example on a new release. No more Flows are
        claimed. Claimed Flows whose handler has not started are released at once, and running
        handlers may finish. When the time is up, finished answers are stored and the other
        Flows released, so that another worker takes them right away instead of after the
        lease. Python cannot stop the threads of handlers that still run, but nothing such a
        handler sends for its Flow is accepted any more.

        Called from the worker's own thread, as a signal handler may be, it only asks, and
        ``run`` returns once the running handler is done. Releasing needs ferricstore2 0.2.11
        or newer.

        Args:
            timeout: How long running handlers may take, in seconds. ``None`` waits for them
                without end.
            reason: A short word for the history of the released Flows, up to 64 bytes.

        Returns:
            The counts since ``run`` or ``start``. ``released`` says how many went back.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> import time
            >>> worker = notify.worker().start()
            >>> time.sleep(0.3)
            >>> result = worker.drain(timeout=20)
            >>> result.applied, result.released
            (1, 0)
        """
        deadline = CloseDeadline.start(timeout)
        self._drain.begin(reason)
        self.stop()
        if threading.current_thread() is self._active_thread or self._drain.in_handler_thread():
            return self._totals
        progress = DrainProgress()
        progress.release_waiting(self._drain, self.workflow.client)
        try:
            wait_for_worker(self, deadline)
            while self._pending_applies:
                try:
                    result = self._drain_pending_applies(block=True, limit=1, deadline=deadline)
                    self._totals = self._merge_results(self._totals, result)
                except CloseTimeoutError:
                    raise
                except Exception as exc:
                    progress.failed(exc)
            terminal_error = self._terminal_state.error()
            if terminal_error is not None:
                progress.failed(terminal_error)
        except CloseTimeoutError:

            def settle(held: HeldJobs) -> None:
                def record(settled: WorkflowWorkerResult) -> None:
                    self._totals = self._merge_results(self._totals, settled)

                apply_taken_batch(self.workflow, held, Settlement(self.worker), record)

            progress.settle(self._drain, settle)
            terminal_error = self._terminal_state.error()
            if terminal_error is not None:
                progress.failed(terminal_error)
        finally:
            self._totals = self._merge_results(
                self._totals, WorkflowWorkerResult(released=progress.released)
            )
            if self._pool_keeper is not None:
                self._pool_keeper.stop_and_leave()
        progress.raise_if_failed()
        return self._totals

    def close(self, timeout: float | None = 5.0) -> WorkflowWorkerResult:
        """Stop, wait for the running handlers, and end the worker's threads.

        A closed worker cannot be used again. The workflow and its client stay open.

        Args:
            timeout: How long to wait, in seconds. ``None`` waits without end.

        Returns:
            The counts of the batches that were still in the background.

        Raises:
            CloseTimeoutError: A handler still runs. Call it again to wait on.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> worker = notify.worker()
            >>> worker.run_once().applied
            1
            >>> worker.close().applied
            0
        """
        deadline = CloseDeadline.start(timeout)
        timeout_message = "workflow worker close timed out"

        def begin_close() -> list[threading.Thread]:
            self._running = False
            self._stop_event.set()
            return list(
                dict.fromkeys(
                    thread for thread in (self._thread, self._active_thread) if thread is not None
                )
            )

        threads = self._run_gate.begin_close(begin_close)
        self._invocations.begin_close()
        for thread in threads:
            deadline.join_thread(thread, f"{timeout_message} waiting for the worker thread")
        self._invocations.wait_for_idle(deadline, timeout_message)
        error = self._terminal_state.error()
        result = WorkflowWorkerResult()
        try:
            result = self._drain_pending_applies(block=True, deadline=deadline)
            self._totals = self._merge_results(self._totals, result)
        except CloseTimeoutError:
            raise
        except BaseException as exc:
            if error is None:
                error = exc
        if isinstance(self._drain.keeper, LeaseKeeper):
            keeper_timeout = (
                0.25
                if deadline.expires_at is None
                else max(0.0, deadline.expires_at - time.monotonic())
            )
            self._drain.keeper.close(timeout=keeper_timeout)
        if self._login_keeper is not None:
            keeper_timeout = (
                0.25
                if deadline.expires_at is None
                else max(0.0, deadline.expires_at - time.monotonic())
            )
            self._login_keeper.close(timeout=keeper_timeout)
        if self._pool_keeper is not None:
            self._pool_keeper.stop_and_leave()
        if self._apply_executor is not None:
            try:
                deadline.check(timeout_message)
                executor = self._apply_executor
                self._close_operations.run(
                    executor,
                    lambda: executor.shutdown(wait=True),
                    lambda future: deadline.future_result(future, timeout_message),
                )
            except BaseException as exc:
                if error is None:
                    error = exc
            else:
                self._apply_executor = None
        deadline.check(timeout_message)
        if error is not None:
            raise error
        return result

    def flush(self) -> WorkflowWorkerResult:
        """Wait for the batches that are handled in the background (``apply_async_depth``).

        Returns:
            The counts of these batches.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> worker = notify.worker(apply_async_depth=2)
            >>> worker.run_once().claimed
            1
            >>> worker.flush().applied
            1
        """
        return self._drain_pending_applies(block=True)

    def run_once(self) -> WorkflowWorkerResult:
        """Ask for work once, and handle what comes.

        For a test, or a program that a timer starts. The states take turns: each call asks
        for the next one.

        Returns:
            A :class:`WorkflowWorkerResult` with the counts. With ``apply_async_depth`` the
            batch may still run: ``flush`` waits for it.

        Raises:
            RuntimeError: The worker is closed.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> result = notify.worker().run_once()
            >>> result.claimed, result.applied
            (1, 1)
        """
        if not self._begin_invocation():
            return WorkflowWorkerResult()
        try:
            return self._run_once()
        finally:
            self._invocations.end()

    def _begin_invocation(self) -> bool:
        try:
            self._invocations.begin("workflow worker is closing")
        except RuntimeError:
            if self._stop_event.is_set() and threading.current_thread() is self._active_thread:
                return False
            raise
        return True

    def _run_once(self) -> WorkflowWorkerResult:
        if self._pool_keeper is not None and not self._pool_keeper.initialized:
            self._pool_keeper.heartbeat_once()
        result = self._drain_pending_applies(block=False)
        if self._should_claim_any_state():
            return self._merge_results(result, self._run_once_any_state())

        state_name, partition_key, partition_keys = self._next_claim_target()
        jobs = claim_within_limit(
            lambda limit: self.workflow.claim_due(
                state_name,
                worker=self.worker,
                partition_key=partition_key,
                partition_keys=partition_keys,
                limit=limit,
                priority=self.priority,
                reclaim_expired=self.reclaim_expired,
                reclaim_ratio=self.reclaim_ratio,
                **self._claim_preference.options_for_scope(
                    self._own_partitions,
                    partition_key,
                    partition_keys,
                    within_states=(state_name,),
                ),
                block_ms=self.block_ms,
            ),
            self.batch_size,
        )
        if jobs and self._login_keeper is not None:
            self._login_keeper.observe_claimed_jobs(
                jobs, lease_ms=self.workflow.lease_ms(state_name)
            )
        return self._merge_results(result, self._handle_claimed(jobs, state_name))

    def _run_once_any_state(self) -> WorkflowWorkerResult:
        partition_key, partition_keys = self._next_claim_partition()
        first = self.workflow._states[self.states[0]]
        lease_ms = self.workflow.lease_ms(self.states[0])
        preference = self._claim_preference.options_for_scope(
            self._own_partitions, partition_key, partition_keys
        )

        def claim(limit: int) -> builtins.list[FlowRecord | ClaimedFlow]:
            if first.claim_record or first.claim_payload or first.claim_values:
                return list(
                    self.workflow.claim_client.claim_due(
                        self.workflow.type,
                        states=list(self.states),
                        worker=self.worker,
                        partition_key=partition_key,
                        partition_keys=partition_keys,
                        lease_ms=lease_ms,
                        limit=limit,
                        priority=self.priority,
                        reclaim_expired=self.reclaim_expired,
                        reclaim_ratio=self.reclaim_ratio,
                        **preference,
                        block_ms=self.block_ms,
                        payload=first.claim_payload,
                        values=first.claim_values,
                        value_max_bytes=first.value_max_bytes,
                    )
                )
            return list(
                self.workflow.claim_client.claim_flows(
                    self.workflow.type,
                    states=list(self.states),
                    worker=self.worker,
                    partition_key=partition_key,
                    partition_keys=partition_keys,
                    lease_ms=lease_ms,
                    limit=limit,
                    priority=self.priority,
                    reclaim_expired=self.reclaim_expired,
                    reclaim_ratio=self.reclaim_ratio,
                    **preference,
                    block_ms=self.block_ms,
                    include_state=True,
                )
            )

        jobs = claim_within_limit(claim, self.batch_size)
        if jobs and self._login_keeper is not None:
            self._login_keeper.observe_claimed_jobs(jobs, lease_ms=lease_ms)
        stamp_jobs(jobs, self.workflow.type, None)
        return self._handle_claimed(jobs, None)

    def _handle_claimed(
        self, jobs: Sequence[FlowRecord | ClaimedFlow], asked: str | None
    ) -> WorkflowWorkerResult:
        """Run each Flow in the state it is in, and put back what does not go on here."""
        result = WorkflowWorkerResult(claim_calls=1)
        if not jobs:
            return self._merge_results(result, WorkflowWorkerResult(empty_claims=1))

        routed = route_jobs(
            jobs,
            asked,
            lambda state: state in self.states and self.workflow._serves(state, asked),
        )
        batches = self._drain.hold_states(routed.here)
        try:
            released = put_back(self.workflow.client, routed.elsewhere)
        except BaseException:
            release_unhandled(self.workflow.client, batches)
            raise
        result = self._merge_results(
            result, WorkflowWorkerResult(claimed=len(jobs), released=released)
        )
        refusal: Exception | None = None
        for index, held in enumerate(batches):
            try:
                executor = self._executor_for(held.state_name)
                if executor is not None:
                    while len(self._pending_applies) >= self.apply_async_depth:
                        result = self._merge_results(
                            result, self._drain_pending_applies(block=True, limit=1)
                        )
                    executor = self._executor_for(held.state_name)
                if executor is not None:
                    self._pending_applies.append(executor.submit(self._handle_held, held))
                else:
                    result = self._merge_results(result, self._handle_held(held))
            except BaseException as error:
                if isinstance(error, Exception) and concerns_one_batch(error):
                    refusal = refusal or error
                    continue
                for remaining in batches[index:]:
                    release_settled_on_error(
                        self.workflow.client,
                        self._drain,
                        remaining,
                        only_if_unsettled=True,
                    )
                raise

        if refusal is not None:
            raise refusal
        return result

    def _executor_for(self, state_name: str) -> ThreadPoolExecutor | None:
        """What runs the batch apart, unless a drain hands it back right here."""
        if self._drain.draining or self.workflow._states[state_name].return_record:
            return None
        return self._apply_executor

    def _handle_held(self, held: HeldJobs) -> WorkflowWorkerResult:
        """Handle claimed jobs, and hand back those a drain kept from starting."""
        settlement = Settlement(self.worker)
        try:
            handle_held_batch(self.workflow, held, settlement)
        except BaseException:
            release_settled_on_error(self.workflow.client, self._drain, held)
            raise
        released = 0 if held.taken else release_held(self.workflow.client, held.unfinished())
        settlement.raise_refusal()
        return settled_result(settlement, released)

    def _should_claim_any_state(self) -> bool:
        if len(self.states) <= 1:
            return False
        first, *others = (self.workflow._states[name] for name in self.states)
        if self._claim_preference.has_states:
            return all(claims_same(config, first) for config in others)
        if not self.block_ms or set(self.states) != set(self.workflow._states):
            return False
        return (
            not first.claim_record
            and not first.claim_payload
            and not first.claim_values
            and all(claims_same(config, first) for config in others)
        )

    def _next_state(self) -> str:
        state_name = self.states[self._state_cursor]
        self._state_cursor = (self._state_cursor + 1) % len(self.states)
        return state_name

    def _next_claim_target(
        self,
    ) -> tuple[str, str | bytes | None, builtins.list[str | bytes] | None]:
        if self.partition_key is not None:
            return self._next_state(), self.partition_key, None
        if not self.partition_keys:
            return self._next_state(), None, None

        state_name = self.states[self._state_cursor]
        count = min(
            self.claim_partition_batch_size,
            len(self.partition_keys) - self._partition_cursor,
        )
        keys = self.partition_keys[self._partition_cursor : self._partition_cursor + count]
        self._partition_cursor += count
        if self._partition_cursor >= len(self.partition_keys):
            self._partition_cursor = 0
            self._state_cursor = (self._state_cursor + 1) % len(self.states)
        if len(keys) == 1:
            return state_name, keys[0], None
        return state_name, None, keys

    def _next_claim_partition(
        self,
    ) -> tuple[str | bytes | None, builtins.list[str | bytes] | None]:
        if self.partition_key is not None:
            return self.partition_key, None
        if not self.partition_keys:
            return None, None

        count = min(self.claim_partition_batch_size, len(self.partition_keys))
        keys = [
            self.partition_keys[(self._partition_cursor + offset) % len(self.partition_keys)]
            for offset in range(count)
        ]
        self._partition_cursor = (self._partition_cursor + count) % len(self.partition_keys)
        if len(keys) == 1:
            return keys[0], None
        return None, keys

    def _drain_pending_applies(
        self,
        *,
        block: bool,
        limit: int | None = None,
        deadline: CloseDeadline | None = None,
    ) -> WorkflowWorkerResult:
        if not self._pending_applies:
            return WorkflowWorkerResult()

        total = WorkflowWorkerResult()
        count = 0
        if block:
            while self._pending_applies and (limit is None or count < limit):
                future = self._pending_applies[0]
                try:
                    applied = (
                        deadline.future_result(future, "workflow worker close timed out")
                        if deadline is not None
                        else future.result()
                    )
                except CloseTimeoutError:
                    raise
                except BaseException:
                    self._pending_applies.popleft()
                    raise
                self._pending_applies.popleft()
                total = self._merge_results(total, applied)
                count += 1
        else:
            retained: deque[Future[WorkflowWorkerResult]] = deque()
            while self._pending_applies:
                future = self._pending_applies.popleft()
                if future.done() and (limit is None or count < limit):
                    try:
                        total = self._merge_results(total, future.result())
                    except BaseException:
                        retained.extend(self._pending_applies)
                        self._pending_applies = retained
                        raise
                    count += 1
                else:
                    retained.append(future)
            self._pending_applies = retained
        return total

    @staticmethod
    def _merge_results(
        left: WorkflowWorkerResult, right: WorkflowWorkerResult
    ) -> WorkflowWorkerResult:
        return add_counts(left, right)
