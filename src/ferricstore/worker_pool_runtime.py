"""Background heartbeat loops for opt-in worker pool rendezvous (ADR-067)."""

from __future__ import annotations

import importlib
import inspect
import logging
import secrets
import threading
from collections.abc import Callable
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Final

from ferricstore.claim_preference import ClaimPreference
from ferricstore.command_waits import command_timeout_override
from ferricstore.types import PartitionKey
from ferricstore.worker_heartbeat import (
    MAX_WORKER_NAME_BYTES,
    WorkerHeartbeatResult,
    WorkerPoolConfig,
)

if TYPE_CHECKING:
    import asyncio


def _asyncio() -> Any:
    """Load ``asyncio`` lazily so sync imports never pull it into ``sys.modules``."""
    return importlib.import_module("asyncio")


logger = logging.getLogger(__name__)

DEFAULT_WORKER_LEAVE_TIMEOUT_S: Final = 2.0
_STOP_JOIN_TIMEOUT_S: Final = 0.25
_RANDOM_WORKER_SUFFIX_BYTES: Final = 8


def _truncate_utf8(text: str, max_bytes: int) -> str:
    """Truncate ``text`` to at most ``max_bytes`` valid UTF-8 bytes."""
    if max_bytes <= 0:
        return ""
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    return encoded[:max_bytes].decode("utf-8", errors="ignore")


def _resolve_pool_worker_name(config: WorkerPoolConfig, default_worker: str) -> str:
    """Return explicit ``config.worker`` verbatim, or a unique UTF-8-bounded pool member name."""
    if config.worker is not None:
        return config.worker
    token = secrets.token_hex(_RANDOM_WORKER_SUFFIX_BYTES)
    suffix = f"-{token}"
    max_prefix_bytes = MAX_WORKER_NAME_BYTES - len(suffix)
    raw_base = default_worker.strip() if isinstance(default_worker, str) else ""
    base = "".join(ch if ch.isprintable() and not ch.isspace() else "-" for ch in raw_base)
    prefix = _truncate_utf8(base, max_prefix_bytes).strip("-")
    if not prefix:
        prefix = "worker"
    return f"{prefix}{suffix}"


def validate_worker_pool_option(
    worker_pool: WorkerPoolConfig | None,
    *,
    prefer_partitions: object,
) -> WorkerPoolConfig | None:
    """Validate optional ``worker_pool`` config and reject combining with ``prefer_partitions``."""
    if worker_pool is None:
        return None
    if not isinstance(worker_pool, WorkerPoolConfig):
        raise TypeError("worker_pool must be a WorkerPoolConfig")
    if prefer_partitions is not None:
        raise ValueError("worker_pool and prefer_partitions are mutually exclusive")
    return worker_pool


def build_sync_pool_preference(
    client: Any,
    worker_pool: WorkerPoolConfig | None,
    *,
    default_worker: str,
    base_preference: ClaimPreference,
) -> tuple[SyncWorkerPoolKeeper | None, ClaimPreference]:
    """Build an optional sync pool keeper and bind its dynamic partitions to a preference."""
    if worker_pool is None:
        return None, base_preference
    keeper = SyncWorkerPoolKeeper(client, worker_pool, default_worker=default_worker)
    bound = replace(base_preference, partitions=keeper.assigned_partitions, cap_partitions=True)
    return keeper, bound


def build_async_pool_preference(
    client: Any,
    worker_pool: WorkerPoolConfig | None,
    *,
    default_worker: str,
    base_preference: ClaimPreference,
) -> tuple[AsyncWorkerPoolKeeper | None, ClaimPreference]:
    """Build an optional async pool keeper and bind its dynamic partitions to a preference."""
    keeper, _owns, bound = resolve_async_pool_preference(
        client,
        worker_pool,
        default_worker=default_worker,
        base_preference=base_preference,
    )
    return keeper, bound


def resolve_async_pool_preference(
    client: Any,
    worker_pool: WorkerPoolConfig | None,
    *,
    default_worker: str,
    base_preference: ClaimPreference,
    existing_keeper: AsyncWorkerPoolKeeper | None = None,
) -> tuple[AsyncWorkerPoolKeeper | None, bool, ClaimPreference]:
    """Resolve an existing or new async pool keeper and bind its partitions to a preference."""
    if existing_keeper is not None:
        bound = replace(
            base_preference,
            partitions=existing_keeper.assigned_partitions,
            cap_partitions=True,
        )
        return existing_keeper, False, bound
    if worker_pool is None:
        return None, False, base_preference
    keeper = AsyncWorkerPoolKeeper(client, worker_pool, default_worker=default_worker)
    bound = replace(base_preference, partitions=keeper.assigned_partitions, cap_partitions=True)
    return keeper, True, bound


class _PoolAssignmentState:
    """Shared settling-aware assignment tracker for sync and async pool keepers."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._assigned_partitions: tuple[PartitionKey, ...] = ()
        self._has_assignment = False
        self._last_epoch: int | None = None

    @property
    def initialized(self) -> bool:
        with self._lock:
            return self._has_assignment

    @property
    def assigned_partitions(self) -> tuple[PartitionKey, ...]:
        with self._lock:
            return self._assigned_partitions

    def apply_detailed(self, result: WorkerHeartbeatResult) -> tuple[bool, bool]:
        """Apply a heartbeat response under ADR-067 settling rules.

        Returns:
            A ``(adopted, changed)`` tuple. ``adopted`` is ``True`` unless ``settling``
            is ``True`` while the worker already holds non-empty partitions; ``changed``
            is ``True`` when the held partition tuple actually changed.
        """
        new_partitions = tuple(result.assigned_partitions)
        with self._lock:
            if result.settling and self._assigned_partitions:
                return False, False
            changed = (not self._has_assignment) or (new_partitions != self._assigned_partitions)
            self._assigned_partitions = new_partitions
            self._has_assignment = True
            self._last_epoch = result.epoch
            return True, changed

    def apply(self, result: WorkerHeartbeatResult) -> bool:
        """Apply a heartbeat response under ADR-067 settling rules.

        When ``settling`` is ``True``, keep previously held non-empty partitions and
        adopt the answer if the worker currently holds no partitions. When ``settling``
        is ``False``, adopt the answer even when ``epoch`` is unchanged.

        Returns:
            ``True`` if the held assignment changed.
        """
        return self.apply_detailed(result)[1]


class SyncWorkerPoolKeeper:
    """Background daemon thread maintaining a sync worker's pool heartbeat."""

    def __init__(
        self,
        client: Any,
        config: WorkerPoolConfig,
        *,
        default_worker: str,
        on_partitions_changed: Callable[[tuple[PartitionKey, ...]], None] | None = None,
        on_assignment_adopted: Callable[[tuple[PartitionKey, ...]], None] | None = None,
        leave_timeout_s: float = DEFAULT_WORKER_LEAVE_TIMEOUT_S,
    ) -> None:
        """Create a sync background heartbeat keeper for a worker pool."""
        self._client = client
        self._config = config
        self._worker = _resolve_pool_worker_name(config, default_worker)
        self._on_partitions_changed = on_partitions_changed
        self._on_assignment_adopted = on_assignment_adopted
        self._leave_timeout_s = leave_timeout_s
        self._state = _PoolAssignmentState()
        self._lifecycle_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._ever_heartbeated = False
        self._left = False

    @property
    def worker(self) -> str:
        """Return the worker name sent in heartbeats."""
        return self._worker

    @property
    def initialized(self) -> bool:
        """Return whether at least one heartbeat response has been applied."""
        return self._state.initialized

    def assigned_partitions(self) -> tuple[PartitionKey, ...]:
        """Return the worker's currently held preferred partitions."""
        return self._state.assigned_partitions

    def heartbeat_once(self) -> WorkerHeartbeatResult:
        """Send one heartbeat synchronously and apply its assignment."""
        result: WorkerHeartbeatResult = self._client.worker_heartbeat(
            self._config.pool,
            self._worker,
            self._config.partition_keys,
            ttl_ms=self._config.ttl_ms,
        )
        with self._lifecycle_lock:
            self._ever_heartbeated = True
            self._left = False
        adopted, changed = self._state.apply_detailed(result)
        partitions = self._state.assigned_partitions
        if changed and self._on_partitions_changed is not None:
            self._notify_callback(self._on_partitions_changed, partitions, "partition-change")
        if adopted and self._on_assignment_adopted is not None:
            self._notify_callback(self._on_assignment_adopted, partitions, "assignment-adopted")
        return result

    def start(self) -> WorkerHeartbeatResult:
        """Send the initial heartbeat (failing fast on older servers) and start the loop."""
        with self._lifecycle_lock:
            already_running = self._thread is not None and self._thread.is_alive()
        if already_running:
            return self.heartbeat_once()
        result = self.heartbeat_once()
        with self._lifecycle_lock:
            if self._thread is not None and self._thread.is_alive():
                return result
            self._stop_event.clear()
            thread = threading.Thread(
                target=self._run,
                name="ferricstore-worker-pool-heartbeat",
                daemon=True,
            )
            self._thread = thread
            try:
                thread.start()
            except RuntimeError:
                self._thread = None
        return result

    def stop_and_leave(self) -> None:
        """Stop the heartbeat thread and send ``FLOW.WORKER_LEAVE`` with a short timeout."""
        with self._lifecycle_lock:
            self._stop_event.set()
            thread = self._thread
            should_leave = self._ever_heartbeated and not self._left
            if should_leave:
                self._left = True
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=_STOP_JOIN_TIMEOUT_S)
        if not should_leave:
            return
        try:
            with command_timeout_override(self._leave_timeout_s):
                self._client.worker_leave(self._config.pool, self._worker)
        except Exception:
            logger.warning(
                "worker pool leave failed for pool=%s worker=%s",
                self._config.pool,
                self._worker,
                exc_info=True,
            )

    def _run(self) -> None:
        current = threading.current_thread()
        interval_s = self._config.ttl_ms / 3_000.0
        try:
            while not self._stop_event.wait(interval_s):
                try:
                    self.heartbeat_once()
                except Exception:
                    logger.warning(
                        "periodic worker heartbeat failed for pool=%s worker=%s; "
                        "continuing with last known partitions",
                        self._config.pool,
                        self._worker,
                        exc_info=True,
                    )
        except Exception:
            logger.exception(
                "worker pool heartbeat loop crashed unexpectedly for pool=%s worker=%s",
                self._config.pool,
                self._worker,
            )
        finally:
            with self._lifecycle_lock:
                if self._thread is current:
                    self._thread = None

    def _notify_callback(
        self,
        callback: Callable[[tuple[PartitionKey, ...]], None],
        partitions: tuple[PartitionKey, ...],
        label: str,
    ) -> None:
        try:
            callback(partitions)
        except Exception:
            logger.warning(
                "worker pool %s callback failed for pool=%s worker=%s",
                label,
                self._config.pool,
                self._worker,
                exc_info=True,
            )


class AsyncWorkerPoolKeeper:
    """Background asyncio task maintaining an async worker's pool heartbeat."""

    def __init__(
        self,
        client: Any,
        config: WorkerPoolConfig,
        *,
        default_worker: str,
        on_partitions_changed: Callable[[tuple[PartitionKey, ...]], Any] | None = None,
        on_assignment_adopted: Callable[[tuple[PartitionKey, ...]], Any] | None = None,
        leave_timeout_s: float = DEFAULT_WORKER_LEAVE_TIMEOUT_S,
    ) -> None:
        """Create an async background heartbeat keeper for a worker pool."""
        self._client = client
        self._config = config
        self._worker = _resolve_pool_worker_name(config, default_worker)
        self._on_partitions_changed = on_partitions_changed
        self._on_assignment_adopted = on_assignment_adopted
        self._leave_timeout_s = leave_timeout_s
        self._state = _PoolAssignmentState()
        self._task: asyncio.Task[None] | None = None
        self._start_task: asyncio.Task[WorkerHeartbeatResult] | None = None
        self._stop_event: asyncio.Event | None = None
        self._ever_heartbeated = False
        self._left = False

    @property
    def worker(self) -> str:
        """Return the worker name sent in heartbeats."""
        return self._worker

    @property
    def initialized(self) -> bool:
        """Return whether at least one heartbeat response has been applied."""
        return self._state.initialized

    def assigned_partitions(self) -> tuple[PartitionKey, ...]:
        """Return the worker's currently held preferred partitions."""
        return self._state.assigned_partitions

    async def heartbeat_once(self) -> WorkerHeartbeatResult:
        """Send one heartbeat and apply its assignment."""
        result: WorkerHeartbeatResult = await self._client.worker_heartbeat(
            self._config.pool,
            self._worker,
            self._config.partition_keys,
            ttl_ms=self._config.ttl_ms,
        )
        self._ever_heartbeated = True
        self._left = False
        adopted, changed = self._state.apply_detailed(result)
        partitions = self._state.assigned_partitions
        if changed and self._on_partitions_changed is not None:
            await self._notify_callback(
                self._on_partitions_changed,
                partitions,
                "partition-change",
            )
        if adopted and self._on_assignment_adopted is not None:
            await self._notify_callback(
                self._on_assignment_adopted,
                partitions,
                "assignment-adopted",
            )
        return result

    async def start(self) -> WorkerHeartbeatResult:
        """Send the initial heartbeat (failing fast on older servers) and start the loop."""
        if self._task is not None and not self._task.done():
            return await self.heartbeat_once()
        result = await self.heartbeat_once()
        aio = _asyncio()
        if self._task is None or self._task.done():
            self._stop_event = aio.Event()
            self._task = aio.create_task(
                self._run(),
                name="ferricstore-worker-pool-heartbeat",
            )
        return result

    async def ensure_started(self) -> None:
        """Start the heartbeat loop once across concurrent async worker tasks."""
        if self._task is not None and not self._task.done():
            return
        aio = _asyncio()
        if self._start_task is None or self._start_task.done():
            self._start_task = aio.create_task(self.start())
        await self._start_task

    async def stop_and_leave(self) -> None:
        """Stop the heartbeat task and send ``FLOW.WORKER_LEAVE`` with a short timeout."""
        aio = _asyncio()
        if self._stop_event is not None:
            self._stop_event.set()
        start_task = self._start_task
        self._start_task = None
        if (
            start_task is not None
            and start_task is not aio.current_task()
            and not start_task.done()
        ):
            start_task.cancel()
            await aio.gather(start_task, return_exceptions=True)
        task = self._task
        self._task = None
        if task is not None and task is not aio.current_task():
            if not task.done():
                task.cancel()
            await aio.gather(task, return_exceptions=True)
        if not self._ever_heartbeated or self._left:
            return
        self._left = True
        try:
            with command_timeout_override(self._leave_timeout_s):
                await self._client.worker_leave(self._config.pool, self._worker)
        except Exception:
            logger.warning(
                "worker pool leave failed for pool=%s worker=%s",
                self._config.pool,
                self._worker,
                exc_info=True,
            )

    async def _run(self) -> None:
        aio = _asyncio()
        current = aio.current_task()
        interval_s = self._config.ttl_ms / 3_000.0
        stop_event = self._stop_event
        try:
            while stop_event is not None and not stop_event.is_set():
                try:
                    await aio.wait_for(stop_event.wait(), timeout=interval_s)
                    return
                except aio.TimeoutError:
                    # Heartbeat interval elapsed without a stop signal; send next beat.
                    pass
                if stop_event.is_set():
                    return
                try:
                    await self.heartbeat_once()
                except aio.CancelledError:
                    return
                except Exception:
                    logger.warning(
                        "periodic worker heartbeat failed for pool=%s worker=%s; "
                        "continuing with last known partitions",
                        self._config.pool,
                        self._worker,
                        exc_info=True,
                    )
        except aio.CancelledError:
            return
        except Exception:
            logger.exception(
                "async worker pool heartbeat loop crashed unexpectedly for pool=%s worker=%s",
                self._config.pool,
                self._worker,
            )
        finally:
            if self._task is current:
                self._task = None

    async def _notify_callback(
        self,
        callback: Callable[[tuple[PartitionKey, ...]], Any],
        partitions: tuple[PartitionKey, ...],
        label: str,
    ) -> None:
        try:
            outcome = callback(partitions)
            if inspect.isawaitable(outcome):
                await outcome
        except Exception:
            logger.warning(
                "worker pool %s callback failed for pool=%s worker=%s",
                label,
                self._config.pool,
                self._worker,
                exc_info=True,
            )


__all__ = [
    "DEFAULT_WORKER_LEAVE_TIMEOUT_S",
    "AsyncWorkerPoolKeeper",
    "SyncWorkerPoolKeeper",
    "build_async_pool_preference",
    "build_sync_pool_preference",
    "resolve_async_pool_preference",
    "validate_worker_pool_option",
]
