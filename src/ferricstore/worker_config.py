"""Settings that queue and workflow workers share."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, fields
from enum import Enum
from typing import Any

from ferricstore.config_validation import (
    validate_bool,
    validate_bounded_nonnegative_int,
    validate_bounded_positive_int,
    validate_finite_nonnegative,
    validate_optional_bool,
    validate_optional_flow_priority,
    validate_optional_nonnegative_int,
    validate_optional_positive_int,
    validate_positive_int,
    validate_string_sequence,
)
from ferricstore.temporary_login import (
    LoginExpiringCallback,
    _validate_optional_login_expiring_callback,
)

_SERVER_SHARD_LIMIT = 1024


class ExceptionPolicy(str, Enum):
    """What a worker does with a Flow when its handler raises.

    Attributes:
        RETRY: Try the Flow again later, as the type's retry policy says. The default,
            and right for errors that pass, such as a server that is down.
        FAIL: End the Flow as ``failed`` at once. For work that must not run twice.
        RAISE: Let the exception out of the worker, which stops. For tests. The Flow
            stays claimed until its lease runs out, and is then tried again.

    Example:
        Never charge a card twice, whatever went wrong::

            from ferricstore import ExceptionPolicy

            worker = charges.worker(exception_policy=ExceptionPolicy.FAIL)
    """

    RETRY = "retry"
    FAIL = "fail"
    RAISE = "raise"


_EXCEPTION_POLICY_VALUES = {policy.value for policy in ExceptionPolicy}


def normalize_exception_policy(
    value: ExceptionPolicy | str | None,
    *,
    argument: str = "exception_policy",
) -> str:
    """Turn an :class:`ExceptionPolicy` or its name into the name. ``None`` gives ``"retry"``."""
    if value is None:
        return ExceptionPolicy.RETRY.value
    if isinstance(value, ExceptionPolicy):
        return value.value
    if isinstance(value, str) and value in _EXCEPTION_POLICY_VALUES:
        return value
    raise ValueError(
        f"{argument} must be ExceptionPolicy.RETRY, ExceptionPolicy.FAIL, "
        "ExceptionPolicy.RAISE, or 'retry', 'fail', 'raise'"
    )


@dataclass(frozen=True, slots=True)
class ValueConfig:
    """How handlers read named values.

    Attributes:
        value_max_bytes: The most bytes of one value to load. For a larger one
            ``ctx.value`` gives a dict with its ``value_size`` and ``value_omitted`` in
            place of the value. ferricstore2 up to 0.2.13 sends a value asked for with
            ``claim_values`` whole.
        local_cache: ``True`` keeps a value that ``ctx.value(...)`` read, so that
            reading it again in the same handler sends nothing. It costs memory for
            as long as the handler runs.

    Example:
        A handler that looks at the same template several times::

            from ferricstore import ValueConfig, WorkflowClient

            client = WorkflowClient.from_url(url, value_config=ValueConfig(local_cache=True))
    """

    value_max_bytes: int | None = None
    local_cache: bool = False

    def __post_init__(self) -> None:
        """Refuse values that could not work, before anything is sent."""
        validate_optional_nonnegative_int(
            self.value_max_bytes,
            name="value_max_bytes",
        )
        validate_bool(self.local_cache, name="local_cache")


_OPTIONAL_POSITIVE_FIELDS = (
    "workers",
    "concurrency",
    "command_connections",
    "claim_connections",
    "batch_size",
    "lease_ms",
    "claim_partition_batch_size",
    "claim_drain_batches",
)
_OPTIONAL_NONNEGATIVE_FIELDS = (
    "value_max_bytes",
    "block_ms",
    "claim_scan_block_ms",
    "claim_prefetch",
    "complete_async_depth",
    "apply_async_depth",
)
_OPTIONAL_BOOLEAN_FIELDS = (
    "lease_renewal",
    "reclaim_expired",
    "complete_independent",
    "protocol_wake_hints",
    "scan_before_blocking",
    "fuse_complete_claim",
    "producer_loop_thread",
)
_OPTIONAL_DURATION_FIELDS = (
    "idle_sleep_s",
    "max_idle_sleep_s",
    "empty_claim_cooldown_s",
    "partial_claim_cooldown_s",
)


@dataclass(frozen=True, slots=True)
class WorkerConfig:
    """Worker settings to give once, to a client or a queue, instead of to each worker.

    An argument of ``worker(...)`` wins over them. ``None`` leaves the worker's own
    default. Not every worker uses every setting, and one it does not use is ignored
    without a word; the table in the configuration guide says which. For example the
    lease of a sync workflow's state is set at the state.

    Attributes:
        workers: How many claim loops to run. Async workers only.
        concurrency: How many handlers run at the same time.
        command_connections: How many connections to use for everything but claims.
        claim_connections: How many connections to use for claims.
        batch_size: How many Flows to claim at once. 10 when left out.
        lease_ms: How long the worker holds a claimed Flow, in milliseconds. 30 seconds
            when left out. A sync workflow's state can set its own.
        lease_renewal: ``False`` does not renew the leases while handlers run.
        priority: Take only Flows of this priority, 0 to 2. All, highest first, when left
            out.
        reclaim_expired: ``False`` leaves out Flows whose lease ran out at another
            worker. Sync workers only.
        reclaim_ratio: How much of a claim goes to those first, in percent.
        claim_values: Names of the named values to load with each Flow.
        claim_payload: Whether to load the payloads. Queues do unless this is
            ``False``.
        value_max_bytes: Leave out a named value larger than this many bytes;
            ``value_omitted`` names it. ferricstore2 up to 0.2.13 sends every value whole.
        block_ms: How long the server may hold a claim until there is work, in
            milliseconds. ``0`` waits indefinitely at the server, so ``run_once()`` on an idle
            queue blocks until work arrives and ``close()`` can hit its timeout while waiting.
        claim_scan_block_ms: Used instead of ``block_ms`` after a scan of the
            worker's own partitions (``scan_before_blocking``).
        idle_sleep_s: How long to wait after a claim that found nothing, in seconds.
        max_idle_sleep_s: Let that wait double each time up to this many seconds.
        exception_policy: What to do when a handler raises.
        complete_independent: ``True`` finishes each Flow of a batch on its own.
        claim_partition_batch_size: How many of the worker's own partitions one claim
            asks.
        claim_drain_batches: How many batches to take from the same partitions before
            the worker moves on to the next ones.
        claim_prefetch: How many claims to have waiting at the server while handlers
            run. Needs ``block_ms``.
        protocol_wake_hints: Kept for compatibility: ferricstore2 does not support it. Use
            ``block_ms`` or a push subscription.
        scan_before_blocking: ``True`` asks each of the worker's own partitions once
            before it waits for all of them.
        complete_async_depth: Finish up to this many batches in the background, while
            the next handlers run. ``0`` waits for each.
        fuse_complete_claim: ``True`` finishes a batch and claims the next one in one
            request. It needs ``claim_payload=False`` and no ``claim_values``, and in sync
            workers ``claim_drain_batches`` of 2 or more.
        apply_async_depth: The same as ``complete_async_depth``, for workflows.
        server_shards: Into how many groups to divide the partitions the server
            chose, 1 to 1,024. Async workers only.
        producer_loop_thread: ``True`` sends new Flows from a thread of their own, so
            that busy handlers do not hold them up. Async workers only.
        empty_claim_cooldown_s: How long not to ask a partition again after it had
            nothing, in seconds.
        partial_claim_cooldown_s: How long not to ask a partition again after it had
            less than a full batch, in seconds.
        on_login_expiring: Optional callback invoked with a :class:`LoginExpiringEvent`
            when a self-renewing temporary login reaches its ``max_seconds`` lifetime cap
            or is revoked/expired and the worker begins draining.

    Example:
        Twenty e-mails at a time, each held for a minute::

            from ferricstore import QueueClient, WorkerConfig

            client = QueueClient.from_url(
                url, worker_config=WorkerConfig(concurrency=20, batch_size=20, lease_ms=60_000)
            )
    """

    workers: int | None = None
    concurrency: int | None = None
    command_connections: int | None = None
    claim_connections: int | None = None
    batch_size: int | None = 10
    lease_ms: int | None = None
    priority: int | None = None
    reclaim_expired: bool | None = None
    reclaim_ratio: int | None = None
    claim_values: Sequence[str] | None = None
    claim_payload: bool | None = None
    value_max_bytes: int | None = None
    block_ms: int | None = None
    claim_scan_block_ms: int | None = None
    idle_sleep_s: float | None = None
    max_idle_sleep_s: float | None = None
    exception_policy: ExceptionPolicy | str | None = None
    complete_independent: bool | None = None
    claim_partition_batch_size: int | None = 1
    claim_drain_batches: int | None = None
    claim_prefetch: int | None = None
    protocol_wake_hints: bool | None = None
    scan_before_blocking: bool | None = None
    complete_async_depth: int | None = None
    fuse_complete_claim: bool | None = None
    apply_async_depth: int | None = 0
    server_shards: int | None = None
    producer_loop_thread: bool | None = None
    empty_claim_cooldown_s: float | None = None
    partial_claim_cooldown_s: float | None = None
    lease_renewal: bool | None = None
    on_login_expiring: LoginExpiringCallback | None = None

    def __post_init__(self) -> None:
        """Refuse values that could not work, before anything is sent."""
        for name in _OPTIONAL_POSITIVE_FIELDS:
            validate_optional_positive_int(getattr(self, name), name=name)
        for name in _OPTIONAL_NONNEGATIVE_FIELDS:
            validate_optional_nonnegative_int(getattr(self, name), name=name)
        for name in _OPTIONAL_BOOLEAN_FIELDS:
            validate_optional_bool(getattr(self, name), name=name)
        for name in _OPTIONAL_DURATION_FIELDS:
            value = getattr(self, name)
            if value is not None:
                validate_finite_nonnegative(value, name=name)
        validate_optional_flow_priority(self.priority)
        if self.reclaim_ratio is not None:
            validate_bounded_nonnegative_int(
                self.reclaim_ratio,
                name="reclaim_ratio",
                maximum=100,
            )
        if self.claim_values is not None:
            values = validate_string_sequence(self.claim_values, name="claim_values")
            object.__setattr__(self, "claim_values", values)
        if self.exception_policy is not None:
            normalize_exception_policy(self.exception_policy)
        if self.server_shards is not None:
            validate_bounded_positive_int(
                self.server_shards,
                name="server_shards",
                maximum=_SERVER_SHARD_LIMIT,
            )
        _validate_optional_login_expiring_callback(self.on_login_expiring)

    def to_kwargs(self, allowed: set[str] | frozenset[str] | None = None) -> dict[str, Any]:
        """Turn the settings that are set into arguments for a worker.

        Args:
            allowed: Only these names. All of them when left out.

        Returns:
            A dict of the settings that are not ``None``.

        Example:
            >>> from ferricstore import WorkerConfig
            >>> WorkerConfig(concurrency=20).to_kwargs({"concurrency", "batch_size"})
            {'concurrency': 20, 'batch_size': 10}
        """
        kwargs: dict[str, Any] = {}
        for name in _WORKER_CONFIG_FIELD_NAMES:
            if allowed is not None and name not in allowed:
                continue
            value = getattr(self, name)
            if value is not None:
                kwargs[name] = value
        return kwargs


_WORKER_CONFIG_FIELD_NAMES = tuple(field.name for field in fields(WorkerConfig))


def resolve_worker_connection_counts(
    *,
    workers: int | None = None,
    concurrency: int | None = None,
    command_connections: int | None = None,
    claim_connections: int | None = None,
    worker_config: WorkerConfig | None = None,
    default_workers: int = 1,
) -> tuple[int, int]:
    """Return bounded command/claim pool sizes for blocking worker clients."""

    if worker_config is not None:
        workers = workers if workers is not None else worker_config.workers
        concurrency = concurrency if concurrency is not None else worker_config.concurrency
        command_connections = (
            command_connections
            if command_connections is not None
            else worker_config.command_connections
        )
        claim_connections = (
            claim_connections if claim_connections is not None else worker_config.claim_connections
        )

    if workers is not None:
        worker_count = validate_positive_int(workers, name="workers")
    elif concurrency is not None:
        worker_count = validate_positive_int(concurrency, name="concurrency")
    else:
        worker_count = validate_positive_int(default_workers, name="default_workers")

    command_count = command_connections if command_connections is not None else max(2, worker_count)
    claim_count = claim_connections if claim_connections is not None else worker_count
    validated_command = validate_positive_int(
        command_count,
        name="command_connections",
    )
    validated_claim = validate_positive_int(claim_count, name="claim_connections")
    return validated_command, validated_claim


__all__ = [
    "ExceptionPolicy",
    "ValueConfig",
    "WorkerConfig",
    "normalize_exception_policy",
    "resolve_worker_connection_counts",
]
