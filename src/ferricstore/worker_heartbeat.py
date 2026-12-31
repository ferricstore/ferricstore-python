"""Worker pool heartbeats and partition rendezvous (ferricstore2 ADR-067)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from ferricstore.config_validation import (
    validate_bounded_positive_int,
    validate_partition_key_sequence,
)
from ferricstore.errors import FerricStoreError
from ferricstore.model_core import (
    _bool,
    _int,
    _optional_str_or_bytes,
    _raw_map,
    _str,
)
from ferricstore.types import PartitionKey

#: Shortest time a worker heartbeat may hold, in milliseconds.
MIN_WORKER_HEARTBEAT_TTL_MS = 1_000
#: Longest time a worker heartbeat may hold, in milliseconds.
MAX_WORKER_HEARTBEAT_TTL_MS = 600_000
#: Default time a worker heartbeat holds when ``ttl_ms`` is omitted, in milliseconds.
DEFAULT_WORKER_HEARTBEAT_TTL_MS = 30_000
#: Most partitions one worker heartbeat may name.
MAX_WORKER_HEARTBEAT_PARTITIONS = 1_024
#: Most workers ``list_workers`` may return in one call.
MAX_WORKER_LIST_LIMIT = 1_000
#: Longest name of a pool, worker or partition in a heartbeat, in UTF-8 bytes.
MAX_WORKER_NAME_BYTES = 256


def validate_worker_pool_name(value: object, *, name: str) -> str:
    """Validate a bounded non-empty pool or worker name (1..256 UTF-8 bytes).

    Args:
        value: The candidate string.
        name: Parameter name used in error messages.

    Returns:
        The validated string.

    Raises:
        ValueError: ``value`` is not a non-empty string or exceeds 256 UTF-8 bytes.

    Example:
        >>> from ferricstore.worker_heartbeat import validate_worker_pool_name
        >>> validate_worker_pool_name("render", name="pool")
        'render'
    """
    if not isinstance(value, str) or not value:
        raise ValueError(f"{name} must be a non-empty string")
    if len(value.encode("utf-8")) > MAX_WORKER_NAME_BYTES:
        raise ValueError(f"{name} cannot exceed {MAX_WORKER_NAME_BYTES} bytes")
    return value


def validate_worker_heartbeat_partitions(
    partition_keys: object,
) -> tuple[PartitionKey, ...]:
    """Validate and deduplicate ``partition_keys`` for a worker heartbeat.

    Args:
        partition_keys: Sequence of 1..1,024 non-empty partition keys, each 1..256 bytes.

    Returns:
        A deduplicated tuple preserving the first-seen order.

    Raises:
        ValueError: The sequence is empty, has more than 1,024 entries, or contains an
            empty or oversized entry.

    Example:
        >>> from ferricstore.worker_heartbeat import validate_worker_heartbeat_partitions
        >>> validate_worker_heartbeat_partitions(["anime", "photo", "anime"])
        ('anime', 'photo')
    """
    validated = validate_partition_key_sequence(
        partition_keys,
        name="partition_keys",
        allow_empty=False,
    )
    if len(validated) > MAX_WORKER_HEARTBEAT_PARTITIONS:
        raise ValueError(
            f"partition_keys cannot exceed {MAX_WORKER_HEARTBEAT_PARTITIONS} partitions"
        )
    seen: set[bytes] = set()
    unique: list[PartitionKey] = []
    for item in validated:
        encoded = item.encode("utf-8") if isinstance(item, str) else item
        if len(encoded) > MAX_WORKER_NAME_BYTES:
            raise ValueError(f"partition_keys entries cannot exceed {MAX_WORKER_NAME_BYTES} bytes")
        if encoded not in seen:
            seen.add(encoded)
            unique.append(item)
    return tuple(unique)


def validate_worker_heartbeat_ttl_ms(ttl_ms: object | None) -> int | None:
    """Validate an optional worker heartbeat TTL (1,000..600,000 ms).

    Args:
        ttl_ms: Duration in milliseconds, or ``None``.

    Returns:
        The validated integer, or ``None``.

    Raises:
        ValueError: ``ttl_ms`` is outside 1,000..600,000 ms.

    Example:
        >>> from ferricstore.worker_heartbeat import validate_worker_heartbeat_ttl_ms
        >>> validate_worker_heartbeat_ttl_ms(30_000)
        30000
    """
    if ttl_ms is None:
        return None
    validated = validate_bounded_positive_int(
        ttl_ms,
        name="ttl_ms",
        maximum=MAX_WORKER_HEARTBEAT_TTL_MS,
    )
    if validated < MIN_WORKER_HEARTBEAT_TTL_MS:
        raise ValueError(
            f"ttl_ms must be between {MIN_WORKER_HEARTBEAT_TTL_MS} and "
            f"{MAX_WORKER_HEARTBEAT_TTL_MS}"
        )
    return validated


def validate_worker_list_limit(limit: object | None) -> int | None:
    """Validate an optional ``list_workers`` limit (1..1,000).

    Args:
        limit: Maximum number of workers to return, or ``None``.

    Returns:
        The validated integer, or ``None``.

    Raises:
        ValueError: ``limit`` is not in 1..1,000.

    Example:
        >>> from ferricstore.worker_heartbeat import validate_worker_list_limit
        >>> validate_worker_list_limit(50)
        50
    """
    if limit is None:
        return None
    return validate_bounded_positive_int(
        limit,
        name="limit",
        maximum=MAX_WORKER_LIST_LIMIT,
    )


def worker_heartbeat_args(
    pool: str,
    worker: str,
    partition_keys: Sequence[PartitionKey],
    *,
    ttl_ms: int | None = None,
) -> list[Any]:
    """Validate and build command arguments for ``FLOW.WORKER_HEARTBEAT``.

    Args:
        pool: The pool name.
        worker: The worker name.
        partition_keys: Partitions the worker can serve.
        ttl_ms: Optional heartbeat TTL in milliseconds.

    Returns:
        Command argument list starting with ``"FLOW.WORKER_HEARTBEAT"``.

    Example:
        >>> from ferricstore.worker_heartbeat import worker_heartbeat_args
        >>> worker_heartbeat_args("render", "gpu-1", ["anime"], ttl_ms=15_000)
        ['FLOW.WORKER_HEARTBEAT', 'render', 'gpu-1', 'TTL', 15000, 'PARTITIONS', 1, 'anime']
    """
    validated_pool = validate_worker_pool_name(pool, name="pool")
    validated_worker = validate_worker_pool_name(worker, name="worker")
    validated_partitions = validate_worker_heartbeat_partitions(partition_keys)
    validated_ttl = validate_worker_heartbeat_ttl_ms(ttl_ms)
    args: list[Any] = ["FLOW.WORKER_HEARTBEAT", validated_pool, validated_worker]
    if validated_ttl is not None:
        args.extend(["TTL", validated_ttl])
    args.extend(["PARTITIONS", len(validated_partitions), *validated_partitions])
    return args


def worker_leave_args(pool: str, worker: str) -> list[Any]:
    """Validate and build command arguments for ``FLOW.WORKER_LEAVE``.

    Args:
        pool: The pool name.
        worker: The worker name.

    Returns:
        Command argument list starting with ``"FLOW.WORKER_LEAVE"``.

    Example:
        >>> from ferricstore.worker_heartbeat import worker_leave_args
        >>> worker_leave_args("render", "gpu-1")
        ['FLOW.WORKER_LEAVE', 'render', 'gpu-1']
    """
    return [
        "FLOW.WORKER_LEAVE",
        validate_worker_pool_name(pool, name="pool"),
        validate_worker_pool_name(worker, name="worker"),
    ]


def list_workers_args(pool: str, *, limit: int | None = None) -> list[Any]:
    """Validate and build command arguments for ``FLOW.WORKERS``.

    Args:
        pool: The pool name.
        limit: Optional maximum number of workers to return (1..1,000).

    Returns:
        Command argument list starting with ``"FLOW.WORKERS"``.

    Example:
        >>> from ferricstore.worker_heartbeat import list_workers_args
        >>> list_workers_args("render", limit=10)
        ['FLOW.WORKERS', 'render', 'LIMIT', 10]
    """
    validated_pool = validate_worker_pool_name(pool, name="pool")
    validated_limit = validate_worker_list_limit(limit)
    args: list[Any] = ["FLOW.WORKERS", validated_pool]
    if validated_limit is not None:
        args.extend(["LIMIT", validated_limit])
    return args


def translate_worker_heartbeat_error(exc: FerricStoreError) -> FerricStoreError:
    """Translate an older server's unknown-command error into a v0.2.18 version hint.

    Args:
        exc: Error raised by the transport or server.

    Returns:
        A non-retryable :class:`FerricStoreError` mentioning ferricstore2 0.2.18 when
        the server rejected the command as unknown, otherwise ``exc`` unchanged.

    Example:
        >>> from ferricstore.errors import FerricStoreError
        >>> from ferricstore.worker_heartbeat import translate_worker_heartbeat_error
        >>> str(translate_worker_heartbeat_error(FerricStoreError("ERR unknown command")))
        'this server does not support worker heartbeats; it needs ferricstore2 0.2.18 or newer'
    """
    if "0.2.18" in exc.message:
        return exc
    lower = f"{exc.message} {exc.raw or ''}".lower()
    if any(
        token in lower for token in ("unknown command", "unsupported command", "unsupported opcode")
    ):
        return FerricStoreError(
            "this server does not support worker heartbeats; it needs ferricstore2 0.2.18 or newer",
            raw=exc.raw,
            retryable=False,
            safe_to_retry=False,
        )
    return exc


@dataclass(frozen=True, slots=True)
class WorkerHeartbeatResult:
    """Answer to ``worker_heartbeat``: the worker's assigned partitions and pool state.

    Attributes:
        assigned_partitions: Partitions this worker should prefer on subsequent claims,
            in the order it named them.
        epoch: Monotonic pool version that changes whenever membership or offered
            partitions change. ``0`` when the pool has no members.
        settling: ``True`` while the node may not have heard from every worker yet
            (for example right after restart or leader election). Keep previously held
            partitions while settling; adopt the answer only if you had none yet.
        workers: Total number of live workers currently registered in the pool.

    Example:
        >>> from ferricstore import WorkerHeartbeatResult
        >>> result = WorkerHeartbeatResult.from_resp(
        ...     {
        ...         "assigned_partitions": [b"anime", b"photo"],
        ...         "epoch": 7,
        ...         "settling": False,
        ...         "workers": 2,
        ...     }
        ... )
        >>> result.assigned_partitions, result.workers
        (('anime', 'photo'), 2)
    """

    assigned_partitions: tuple[PartitionKey, ...]
    epoch: int
    settling: bool
    workers: int

    @classmethod
    def from_resp(cls, value: Any) -> WorkerHeartbeatResult:
        """Build a heartbeat result from the server's answer.

        Args:
            value: The map returned by ``FLOW.WORKER_HEARTBEAT``.

        Returns:
            A typed :class:`WorkerHeartbeatResult`.

        Raises:
            FerricStoreError: The response is malformed.

        Example:
            >>> from ferricstore import WorkerHeartbeatResult
            >>> WorkerHeartbeatResult.from_resp(
            ...     {"assigned_partitions": [b"a"], "epoch": 1, "settling": False, "workers": 1}
            ... ).epoch
            1
        """
        if not isinstance(value, dict):
            raise FerricStoreError("FLOW.WORKER_HEARTBEAT returned an invalid response", raw=value)
        raw = _raw_map(value)
        raw_assigned = raw.get("assigned_partitions")
        if not isinstance(raw_assigned, (list, tuple)):
            raise FerricStoreError(
                "FLOW.WORKER_HEARTBEAT returned invalid assigned_partitions", raw=value
            )
        assigned: list[PartitionKey] = []
        for item in raw_assigned:
            parsed = _optional_str_or_bytes(item)
            if parsed is None:
                raise FerricStoreError(
                    "FLOW.WORKER_HEARTBEAT returned invalid assigned_partitions entry", raw=value
                )
            assigned.append(parsed)
        return cls(
            assigned_partitions=tuple(assigned),
            epoch=_int(raw.get("epoch")),
            settling=_bool(raw.get("settling")),
            workers=_int(raw.get("workers")),
        )


@dataclass(frozen=True, slots=True)
class PoolWorkerInfo:
    """One live worker returned by ``list_workers``.

    Attributes:
        worker: The worker's unique name in the pool.
        expires_in_ms: Milliseconds remaining until the worker expires without another
            heartbeat.
        assigned: How many partitions are currently assigned to this worker.

    Example:
        >>> from ferricstore import PoolWorkerInfo
        >>> info = PoolWorkerInfo.from_resp(
        ...     {"worker": b"gpu-1", "expires_in_ms": 25_000, "assigned": 3}
        ... )
        >>> info.worker, info.assigned
        ('gpu-1', 3)
    """

    worker: str
    expires_in_ms: int
    assigned: int

    @classmethod
    def from_resp(cls, value: Any) -> PoolWorkerInfo:
        """Build one worker entry from the server's answer.

        Args:
            value: One item from the ``workers`` list of ``FLOW.WORKERS``.

        Returns:
            A typed :class:`PoolWorkerInfo`.

        Raises:
            FerricStoreError: The entry is not a map.

        Example:
            >>> from ferricstore import PoolWorkerInfo
            >>> entry = PoolWorkerInfo.from_resp(
            ...     {"worker": "w1", "expires_in_ms": 1000, "assigned": 2}
            ... )
            >>> entry.worker
            'w1'
        """
        if not isinstance(value, dict):
            raise FerricStoreError("FLOW.WORKERS returned an invalid worker entry", raw=value)
        raw = _raw_map(value)
        return cls(
            worker=_str(raw.get("worker")),
            expires_in_ms=_int(raw.get("expires_in_ms")),
            assigned=_int(raw.get("assigned")),
        )


@dataclass(frozen=True, slots=True)
class WorkerPoolList:
    """Live membership of a worker pool returned by ``list_workers``.

    Attributes:
        count: Total number of live workers in the pool (may exceed ``len(workers)``
            when capped by ``limit``).
        epoch: Current pool membership epoch.
        settling: ``True`` while the node is still settling after startup or failover.
        workers: Live workers in the pool, up to the requested ``limit``.

    Example:
        >>> from ferricstore import WorkerPoolList
        >>> pool = WorkerPoolList.from_resp(
        ...     {
        ...         "count": 1,
        ...         "epoch": 5,
        ...         "settling": False,
        ...         "workers": [{"worker": b"gpu-1", "expires_in_ms": 29_000, "assigned": 4}],
        ...     }
        ... )
        >>> pool.count, pool.workers[0].worker
        (1, 'gpu-1')
    """

    count: int
    epoch: int
    settling: bool
    workers: tuple[PoolWorkerInfo, ...]

    @classmethod
    def from_resp(cls, value: Any) -> WorkerPoolList:
        """Build a worker pool listing from the server's answer.

        Args:
            value: The map returned by ``FLOW.WORKERS``.

        Returns:
            A typed :class:`WorkerPoolList`.

        Raises:
            FerricStoreError: The response is malformed.

        Example:
            >>> from ferricstore import WorkerPoolList
            >>> WorkerPoolList.from_resp(
            ...     {"count": 0, "epoch": 0, "settling": False, "workers": []}
            ... ).count
            0
        """
        if not isinstance(value, dict):
            raise FerricStoreError("FLOW.WORKERS returned an invalid response", raw=value)
        raw = _raw_map(value)
        raw_workers = raw.get("workers")
        if not isinstance(raw_workers, (list, tuple)):
            raise FerricStoreError("FLOW.WORKERS returned invalid workers list", raw=value)
        return cls(
            count=_int(raw.get("count")),
            epoch=_int(raw.get("epoch")),
            settling=_bool(raw.get("settling")),
            workers=tuple(PoolWorkerInfo.from_resp(item) for item in raw_workers),
        )


@dataclass(frozen=True, slots=True)
class WorkerPoolConfig:
    """Opt-in worker pool configuration for automatic partition preference rendezvous.

    Pass ``worker_pool=WorkerPoolConfig(...)`` to a queue worker, workflow worker, or
    push subscription so the worker sends periodic ``FLOW.WORKER_HEARTBEAT`` calls and
    dynamically prefers its assigned partitions. Cannot be combined with an explicit
    ``prefer_partitions``.

    Attributes:
        pool: Name of the worker pool (1..256 UTF-8 bytes), typically the Flow type.
        partition_keys: Partitions this worker can serve (1..1,024 entries, each
            1..256 bytes). Duplicates are removed while preserving order.
        ttl_ms: Heartbeat TTL in milliseconds (1,000..600,000). The worker repeats
            heartbeats every ``ttl_ms / 3``.
        worker: Optional worker name in the pool (1..256 UTF-8 bytes). When omitted,
            each worker instance uses its own unique worker name.

    Example:
        >>> from ferricstore import WorkerPoolConfig
        >>> config = WorkerPoolConfig(
        ...     pool="render",
        ...     partition_keys=["anime", "photo", "comic", "sketch"],
        ...     ttl_ms=30_000,
        ... )
        >>> config.pool, len(config.partition_keys)
        ('render', 4)
    """

    pool: str
    partition_keys: tuple[PartitionKey, ...]
    ttl_ms: int = DEFAULT_WORKER_HEARTBEAT_TTL_MS
    worker: str | None = None

    def __init__(
        self,
        pool: str,
        partition_keys: Sequence[PartitionKey],
        ttl_ms: int = DEFAULT_WORKER_HEARTBEAT_TTL_MS,
        worker: str | None = None,
    ) -> None:
        """Validate and store worker pool configuration.

        Args:
            pool: Name of the worker pool (1..256 UTF-8 bytes).
            partition_keys: Non-empty sequence of 1..1,024 partition keys (1..256 bytes each).
            ttl_ms: Heartbeat TTL in milliseconds (1,000..600,000). Defaults to 30,000.
            worker: Optional unique worker name (1..256 UTF-8 bytes).
        """
        validated_pool = validate_worker_pool_name(pool, name="pool")
        validated_partitions = validate_worker_heartbeat_partitions(partition_keys)
        validated_ttl = validate_worker_heartbeat_ttl_ms(ttl_ms)
        if validated_ttl is None:
            validated_ttl = DEFAULT_WORKER_HEARTBEAT_TTL_MS
        validated_worker = (
            validate_worker_pool_name(worker, name="worker") if worker is not None else None
        )
        object.__setattr__(self, "pool", validated_pool)
        object.__setattr__(self, "partition_keys", validated_partitions)
        object.__setattr__(self, "ttl_ms", validated_ttl)
        object.__setattr__(self, "worker", validated_worker)


__all__ = [
    "DEFAULT_WORKER_HEARTBEAT_TTL_MS",
    "MAX_WORKER_HEARTBEAT_PARTITIONS",
    "MAX_WORKER_HEARTBEAT_TTL_MS",
    "MAX_WORKER_LIST_LIMIT",
    "MAX_WORKER_NAME_BYTES",
    "MIN_WORKER_HEARTBEAT_TTL_MS",
    "PoolWorkerInfo",
    "WorkerHeartbeatResult",
    "WorkerPoolConfig",
    "WorkerPoolList",
    "list_workers_args",
    "translate_worker_heartbeat_error",
    "validate_worker_heartbeat_partitions",
    "validate_worker_heartbeat_ttl_ms",
    "validate_worker_list_limit",
    "validate_worker_pool_name",
    "worker_heartbeat_args",
    "worker_leave_args",
]
