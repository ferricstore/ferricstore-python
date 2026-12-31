"""Workflows for ``asyncio`` programs: states, their handlers, and running them."""

from __future__ import annotations

import asyncio
import builtins
import contextlib
import uuid
import warnings
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import replace
from types import TracebackType
from typing import Any, TypeVar, cast

from ferricstore.async_client_core import AsyncFlowClient
from ferricstore.async_ownership import (
    close_owned_resources_async,
    owned_runtime_resources,
    resolve_async_client_pair,
)
from ferricstore.async_partitioning import (
    _validate_server_shards,
)
from ferricstore.async_producer import AsyncProducerLoop
from ferricstore.async_queue_runtime import (
    FLOW_MANY_BATCH_LIMIT,
    AsyncErrorMode,
    AsyncFlowJob,
    AsyncWorkflowHandler,
    _client_from,
    _close_async_resource,
)
from ferricstore.async_workflow_execution import (
    apply_taken_batch,
    apply_uniform,
    handle_claimed_batch,
    handle_held_batches,
)
from ferricstore.async_workflow_producer import _AsyncWorkflowProducerMixin
from ferricstore.async_workflow_types import AsyncWorkflowWorkerResult
from ferricstore.claim_limits import async_claim_within_limit
from ferricstore.claim_preference import (
    ClaimPreference,
    PreferredPartitions,
    PreferredStates,
    own_partition_scope,
)
from ferricstore.client_core import FlowClient
from ferricstore.config_validation import (
    validate_bool,
    validate_optional_flow_priority,
    validate_optional_nonnegative_int,
    validate_partition_key_sequence,
    validate_positive_int,
    validate_string_sequence,
)
from ferricstore.lifecycle_core import (
    AsyncCloseTaskRegistry,
    await_cancellation_safe,
    raise_primary_with_cleanup,
)
from ferricstore.mutation_core import JobMutation
from ferricstore.policy_args import _ARCHIVE_UNSET, _ArchiveUnset, merge_state_policies
from ferricstore.policy_types import PolicySnapshot, build_install_policy_kwargs
from ferricstore.retry_policy import RetryPolicy
from ferricstore.temporary_login import (
    LoginExpiringCallback,
    LoginExpiringEvent,
    _validate_optional_login_expiring_callback,
)
from ferricstore.types import (
    BudgetPolicy,
    ClaimedFlow,
    CreateItem,
    FlowStateMode,
    FlowStatePolicy,
    FlowStatePolicyLike,
    ValueConfig,
    normalize_exception_policy,
    normalize_flow_state_mode,
    resolve_worker_connection_counts,
)
from ferricstore.worker_core import (
    AsyncWorkerInvocationTracker,
    CloseDeadline,
    add_counts,
    task_terminal_error,
    validate_worker_idle_timing,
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
from ferricstore.worker_pool_runtime import (
    build_async_pool_preference,
    validate_worker_pool_option,
)
from ferricstore.worker_recovery import ServerPauses, Settlement
from ferricstore.workflow_core import pop_workflow_partition_key
from ferricstore.workflow_mutations import build_job_mutation
from ferricstore.workflow_routing import (
    put_back_async,
    release_unhandled_async,
    route_jobs,
    stamp_jobs,
)
from ferricstore.workflow_types import (
    Complete,
    Fail,
    Release,
    Retry,
    Transition,
    complete,
)

_AsyncHandlerT = TypeVar("_AsyncHandlerT", bound=AsyncWorkflowHandler)


class AsyncWorkflow(_AsyncWorkflowProducerMixin):
    """One type of Flow, the handlers for its states, and the worker that runs them.

    Made by ``AsyncWorkflowClient.workflow(...)``. Unlike the sync workflow it is its own
    worker: ``run()`` works until ``stop()``.

    A handler gets an :class:`AsyncWorkflowContext`. It returns what happens next:
    :func:`transition`, :func:`complete`, :func:`retry`, :func:`fail` or :func:`release`.
    Any other value, ``None`` too, completes the Flow with that value as its result. An
    exception means another attempt, unless ``exception_policy`` says otherwise. Payloads
    are not loaded unless you ask for them with ``claim_payload=True``.

    When a worker dies, its Flow comes to the next worker that claims, also to one that
    asked for another state. That worker runs the handler of the state the Flow is in. When
    it has none, it puts the Flow back, which counts as ``released``.

    Example:
        >>> from ferricstore import AsyncWorkflowClient, complete, transition
        >>> flows = AsyncWorkflowClient.from_url("ferric://127.0.0.1:6388")
        >>> orders = flows.workflow(
        ...     type="order", initial_state="charge", states=["charge", "ship"], claim_payload=True
        ... )
        >>> @orders.state("charge")
        ... async def charge(ctx):
        ...     print("charging for", ctx.payload.decode())
        ...     return transition("ship")
        >>> @orders.state("ship")
        ... async def ship(ctx):
        ...     return complete(result="on its way")
        >>> await orders.start_flow("order-1", payload="3 books")
        b'OK'
        >>> [(await orders.run_once()).applied, (await orders.run_once()).applied]
        charging for 3 books
        [1, 1]
        >>> await flows.close()
    """

    def __init__(
        self,
        client: AsyncFlowClient | FlowClient | str | Any,
        *,
        claim_client: AsyncFlowClient | FlowClient | str | Any | None = None,
        type: str,
        states: Sequence[str] | None = None,
        initial_state: str | None = None,
        partition_by: Sequence[str] = (),
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        workers: int = 1,
        concurrency: int = 1,
        command_connections: int | None = None,
        claim_connections: int | None = None,
        batch_size: int = 10,
        lease_ms: int = 30_000,
        lease_renewal: bool = True,
        claim_partition_batch_size: int = 1,
        server_shards: int = 16,
        idle_sleep_s: float = 0.1,
        block_ms: int | None = None,
        producer_loop_thread: bool = False,
        exception_policy: AsyncErrorMode | None = None,
        on_error: AsyncErrorMode | None = None,
        retry_policy: RetryPolicy | None = None,
        value_config: ValueConfig | None = None,
        priority: int | None = None,
        prefer_partitions: PreferredPartitions | None = None,
        prefer_states: PreferredStates | None = None,
        prefer_window_ms: int | None = None,
        worker_pool: WorkerPoolConfig | None = None,
        claim_values: Sequence[str] | None = None,
        claim_payload: bool = False,
        value_max_bytes: int | None = None,
        on_login_expiring: LoginExpiringCallback | None = None,
        _producer_url: str | None = None,
        _producer_url_kwargs: Mapping[str, Any] | None = None,
    ) -> None:
        """Make a workflow. ``AsyncWorkflowClient.workflow(...)`` is usually easier.

        Args:
            client: The client to send with, or an address.
            claim_client: Another client, or an address, for the claims, so that a claim that
                waits does not hold up the rest.
            type: The type of Flow that belongs to this workflow.
            states: The states that get a handler. ``[initial_state]`` when left out.
            initial_state: The state a new Flow starts in. The first of ``states`` when left
                out.
            partition_by: Names of facts that decide the partition, such as
                ``("customer",)``. Pass ``customer="ann"`` when you start a Flow: all Flows of
                that customer then share a partition, so they can be found together and can
                share values.
            partition_key: Work only on this partition, or ``"ANY"`` for all of them. When left
                out, only on Flows created without a partition.
            partition_keys: Work only on these partitions. Give this or ``partition_key``.
            workers: How many claim loops ``run`` starts.
            concurrency: How many handlers of one batch run at the same time.
            command_connections: How many connections to use for everything but claims. Only
                when ``client`` is an address.
            claim_connections: How many connections to use for claims. Only when ``client`` or
                ``claim_client`` is an address.
            batch_size: How many Flows to claim at once.
            lease_ms: How long a worker holds a claimed Flow, in milliseconds. The worker
                renews it until the handler is done, so this is how long the work of a
                crashed worker waits for another one.
            lease_renewal: ``False`` does not renew: another worker starts the same work when
                a handler takes longer than ``lease_ms``.
            claim_partition_batch_size: How many of ``partition_keys`` one claim asks.
            server_shards: Kept for older programs; not used by workflows.
            idle_sleep_s: How long to wait after a claim that found nothing, in seconds.
            block_ms: When nothing is due, let the server hold the claim up to this many
                milliseconds and answer as soon as there is work. Less delay and fewer
                requests than ``idle_sleep_s`` alone. ``0`` waits indefinitely at the server,
                so ``run_once()`` on an idle queue blocks until work arrives and ``close()``
                can hit its timeout while waiting.
            producer_loop_thread: ``True`` sends new Flows from a thread of their own, so that
                busy handlers do not hold them up. Only when ``client`` is an address.
            exception_policy: What to do when the handler raises: ``"retry"`` (the default)
                tries the Flow again later, ``"fail"`` ends it, ``"raise"`` lets the error out
                of the worker. See :class:`ExceptionPolicy`.
            on_error: The older name of ``exception_policy``. Give only one of the two.
            retry_policy: How to retry, for ``install_policy``.
            value_config: How handlers read named values. See :class:`ValueConfig`.
            priority: Only Flows of this priority: 0, 1 or 2. All, highest first, when
                left out.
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
            claim_payload: ``True`` loads the payloads.
            value_max_bytes: Leave out a named value larger than this many bytes;
                ``ctx.value`` then gives a dict with its ``value_size``. ferricstore2 up to
                0.2.13 sends every value whole.
            on_login_expiring: Optional callback invoked with a :class:`LoginExpiringEvent`
                when a self-renewing temporary login reaches its ``max_seconds`` lifetime cap
                or is revoked/expired and the worker begins draining.

        Raises:
            ValueError: ``initial_state`` is not one of ``states``, both names of a pair were
                given, or a setting is out of range.
        """
        workers = validate_positive_int(workers, name="workers")
        server_shards = _validate_server_shards(server_shards)
        concurrency = validate_positive_int(concurrency, name="concurrency")
        batch_size = validate_positive_int(batch_size, name="batch_size")
        lease_ms = validate_positive_int(lease_ms, name="lease_ms")
        lease_renewal = validate_bool(lease_renewal, name="lease_renewal")
        claim_partition_batch_size = validate_positive_int(
            claim_partition_batch_size,
            name="claim_partition_batch_size",
        )
        block_ms = validate_optional_nonnegative_int(block_ms, name="block_ms")
        producer_loop_thread = validate_bool(
            producer_loop_thread,
            name="producer_loop_thread",
        )
        priority = validate_optional_flow_priority(priority)
        value_max_bytes = validate_optional_nonnegative_int(
            value_max_bytes,
            name="value_max_bytes",
        )
        idle_sleep_s, _max_idle_sleep_s = validate_worker_idle_timing(idle_sleep_s, None)
        on_login_expiring = _validate_optional_login_expiring_callback(on_login_expiring)
        if exception_policy is not None and on_error is not None:
            raise ValueError("exception_policy and on_error are mutually exclusive")
        resolved_on_error = normalize_exception_policy(
            exception_policy if exception_policy is not None else on_error,
            argument="exception_policy" if exception_policy is not None else "on_error",
        )
        state_names = (
            list(validate_string_sequence(states, name="states", allow_empty=False))
            if states is not None
            else [initial_state or "queued"]
        )
        initial_state = initial_state if initial_state is not None else state_names[0]
        if initial_state not in state_names:
            raise ValueError("initial_state must be included in states")
        resolved_worker_pool = validate_worker_pool_option(
            worker_pool,
            prefer_partitions=prefer_partitions,
        )
        claim_preference = ClaimPreference.build(
            (
                resolved_worker_pool.partition_keys
                if resolved_worker_pool is not None
                else prefer_partitions
            ),
            prefer_window_ms,
            prefer_states,
            states=state_names,
            cap_partitions=resolved_worker_pool is not None,
        )
        resolved_partition_by = validate_string_sequence(partition_by, name="partition_by")
        if partition_key is not None and partition_keys is not None:
            raise ValueError("partition_key and partition_keys are mutually exclusive")
        resolved_partition_keys = (
            list(validate_partition_key_sequence(partition_keys, allow_empty=False))
            if partition_keys is not None
            else None
        )
        resolved_value_config = value_config if value_config is not None else ValueConfig()
        resolved_claim_values = (
            list(validate_string_sequence(claim_values, name="claim_values"))
            if claim_values is not None
            else None
        )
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
        self.states = state_names
        self.initial_state = initial_state
        self.partition_by = resolved_partition_by
        self.partition_key = partition_key
        self.partition_keys = resolved_partition_keys
        self._own_partitions = own_partition_scope(self.partition_key, self.partition_keys)
        self.workers = workers
        self.concurrency = concurrency
        self.batch_size = min(batch_size, FLOW_MANY_BATCH_LIMIT)
        self.lease_ms = lease_ms
        self.lease_renewal = lease_renewal
        self._pool_keeper, self._claim_preference = build_async_pool_preference(
            self.client,
            resolved_worker_pool,
            default_worker=f"{type}:async-workflow:{uuid.uuid4().hex}",
            base_preference=claim_preference,
        )
        state_count = (
            len(state_names) if self._claim_preference.has_states and len(state_names) > 1 else 1
        )
        self.claim_partition_batch_size = self._claim_preference.page_size(
            claim_partition_batch_size, self.partition_keys, state_count=state_count
        )
        self.server_shards = server_shards
        self.idle_sleep_s = idle_sleep_s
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
        self.retry_policy = retry_policy
        self.value_config = resolved_value_config
        self.priority = priority
        self.claim_values = resolved_claim_values
        self.claim_payload = validate_bool(claim_payload, name="claim_payload")
        self.value_max_bytes = (
            value_max_bytes if value_max_bytes is not None else self.value_config.value_max_bytes
        )
        self.handlers: dict[str, AsyncWorkflowHandler] = {}
        self.state_modes: dict[str, str] = {}
        self.error_modes: dict[str, AsyncErrorMode] = {}
        self.retry_policies: dict[str, RetryPolicy] = {}
        self.budget_policies: dict[str, BudgetPolicy] = {}
        self._partition_cursors = [0 for _ in range(workers)]
        self._state_cursors = [0 for _ in range(workers)]
        self._running = False
        self._stop_event = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []
        self._task_phases: dict[asyncio.Task[Any], str] = {}
        self._drain = WorkerDrain()
        if keeps_leases(self.client, self.lease_renewal):
            self._drain.keeper = AsyncLeaseKeeper(
                self.client, self._drain, lambda _state: self.lease_ms
            )
        self.on_login_expiring = on_login_expiring
        self._login_keeper = AsyncLoginKeeper(
            self.client,
            on_drain=self._drain_for_expiring_login,
            on_login_expiring=self.on_login_expiring,
        )
        self._totals = AsyncWorkflowWorkerResult()
        self._close_started = False
        self._closed = False
        self._close_task: asyncio.Task[None] | None = None
        self._invocations = AsyncWorkerInvocationTracker()
        self._close_operations = AsyncCloseTaskRegistry()

    def state(
        self,
        state_name: str,
        *,
        mode: FlowStateMode | str | None = None,
        exception_policy: AsyncErrorMode | None = None,
        on_error: AsyncErrorMode | None = None,
        retry_policy: RetryPolicy | None = None,
        budget: BudgetPolicy | None = None,
    ) -> Callable[[_AsyncHandlerT], _AsyncHandlerT]:
        """Make a function the handler of a state. Use it as a decorator.

        Args:
            state_name: The state. It must be one of ``states``.
            mode: ``"fifo"`` works the Flows of a partition one after the other, for example
                the events of one customer. ``"parallel"`` is the default. The server gets
                it with ``install_policy``.
            exception_policy: What to do when the handler raises: ``"retry"`` (the default)
                tries the Flow again later, ``"fail"`` ends it, ``"raise"`` lets the error out
                of the worker. See :class:`ExceptionPolicy`.
            on_error: The older name of ``exception_policy``. Give only one of the two.
            retry_policy: How to retry work of this state. The server gets it with
                ``install_policy``.
            budget: A spending limit the worker keeps for this state. See
                :class:`BudgetPolicy`.

        Returns:
            The decorator. It returns the function unchanged.

        Raises:
            ValueError: The state is not one of ``states`` or has a handler already, or both
                names of a pair were given.

        Example:
            >>> from ferricstore import AsyncWorkflowClient
            >>> cards = AsyncWorkflowClient(client).workflow(type="card", initial_state="charge")
            >>> @cards.state("charge", exception_policy="fail")
            ... async def charge(ctx):
            ...     return "paid"
            >>> await cards.start_flow("card-1")
            b'OK'
            >>> (await cards.run_once()).applied
            1
        """
        return self.on(
            state_name,
            mode=mode,
            exception_policy=exception_policy,
            on_error=on_error,
            retry_policy=retry_policy,
            budget=budget,
        )

    def on(
        self,
        state_name: str,
        *,
        mode: FlowStateMode | str | None = None,
        exception_policy: AsyncErrorMode | None = None,
        on_error: AsyncErrorMode | None = None,
        retry_policy: RetryPolicy | None = None,
        budget: BudgetPolicy | None = None,
    ) -> Callable[[_AsyncHandlerT], _AsyncHandlerT]:
        """The same as ``state``.

        Args:
            state_name: The state. It must be one of ``states``.
            mode: ``"fifo"`` or ``"parallel"``.
            exception_policy: What to do when the handler raises: ``"retry"`` (the default)
                tries the Flow again later, ``"fail"`` ends it, ``"raise"`` lets the error out
                of the worker. See :class:`ExceptionPolicy`.
            on_error: The older name of ``exception_policy``. Give only one of the two.
            retry_policy: How to retry work of this state.
            budget: A spending limit the worker keeps for this state.

        Returns:
            The decorator. It returns the function unchanged.

        Raises:
            ValueError: The state is not one of ``states`` or has a handler already, or both
                names of a pair were given.

        Example:
            >>> from ferricstore import AsyncWorkflowClient
            >>> cards = AsyncWorkflowClient(client).workflow(type="card", initial_state="charge")
            >>> @cards.on("charge")
            ... async def charge(ctx):
            ...     return "paid"
        """
        if state_name not in self.states:
            raise ValueError(f"unknown workflow state: {state_name!r}")
        if exception_policy is not None and on_error is not None:
            raise ValueError("exception_policy and on_error are mutually exclusive")
        resolved_on_error = (
            normalize_exception_policy(
                exception_policy if exception_policy is not None else on_error,
                argument="exception_policy" if exception_policy is not None else "on_error",
            )
            if exception_policy is not None or on_error is not None
            else self.on_error
        )
        resolved_mode = normalize_flow_state_mode(mode)

        def decorate(handler: _AsyncHandlerT) -> _AsyncHandlerT:
            if state_name in self.handlers:
                raise ValueError(f"duplicate workflow state: {state_name!r}")
            self.handlers[state_name] = handler
            if resolved_mode is not None:
                self.state_modes[state_name] = resolved_mode
            else:
                self.state_modes.pop(state_name, None)
            self.error_modes[state_name] = resolved_on_error
            if retry_policy is not None:
                self.retry_policies[state_name] = retry_policy
            else:
                self.retry_policies.pop(state_name, None)
            if budget is not None:
                self.budget_policies[state_name] = budget
            else:
                self.budget_policies.pop(state_name, None)
            return handler

        return decorate

    async def install_policy(
        self,
        *,
        retry_policy: RetryPolicy | None = None,
        retry: RetryPolicy | None = None,
        states: Mapping[str, FlowStatePolicyLike] | None = None,
        retention_ttl_ms: int | None = None,
        history_max_events: int | None = None,
        indexed_attributes: Sequence[str] | None = None,
        indexed_state_meta: str | None = None,
        max_active_ms: int | float | str | None = None,
        max_releases: int | None = None,
        archive: str | _ArchiveUnset | None = _ARCHIVE_UNSET,
        replace: bool = True,
        expected_generation: int | None = None,
    ) -> PolicySnapshot:
        """Tell the server how to treat this workflow's Flows: attempts, waits, limits.

        It sends the ``mode`` and ``retry_policy`` you gave to the states as well. Call it once
        when your program starts, before the first Flow.

        Args:
            retry_policy: How to retry failed work of this workflow. The workflow's own
                ``retry_policy`` when left out.
            retry: The same thing under a shorter name. Give only one of the two.
            states: Settings for single states that ``@workflow.state`` does not take, such as
                ``FlowStatePolicy(max_running=5)``. They are added to those of the decorator.
            retention_ttl_ms: How long to keep a Flow after it ended, in milliseconds, up to
                a year. The server's default is a week.
            history_max_events: How many events of each Flow's history to keep. The server's
                default is 100,000.
            indexed_attributes: Up to three attributes that ``attributes``,
                ``attribute_values`` and ``stats`` can count. An empty list takes them away.
            indexed_state_meta: One state fact to keep with the policy. ``search`` needs none.
            max_active_ms: Give up on a Flow this many milliseconds after it was created.
                ``"infinity"`` never gives up.
            max_releases: How often in a row a Flow may be released before a release counts
                as a failed attempt. Needs ferricstore2 0.2.11 or newer.
            archive: Archive class name for finished Flows when retention ends, or
                ``None`` to clear archiving. Omit to leave unchanged. Needs ferricstore2
                0.2.18 or newer.
            expected_generation: Write only when the policy still has this ``generation``,
                from ``policy_get``. Use it when several programs change the policy.
            replace: ``True`` (the default here) takes away settings of an earlier policy
                that you do not name now. ``False`` keeps them.

        Returns:
            The policy as stored, a :class:`PolicySnapshot`.

        Raises:
            StalePolicyGenerationError: Another program changed the policy, and you gave
                ``expected_generation``.

        Example:
            Two attempts for a charge, five for everything else:

            >>> from ferricstore import RetryPolicy, AsyncWorkflowClient
            >>> orders = AsyncWorkflowClient(client).workflow(type="order", initial_state="charge")
            >>> @orders.state("charge", retry_policy=RetryPolicy(max_retries=2))
            ... async def charge(ctx):
            ...     return "paid"
            >>> policy = await orders.install_policy(retry_policy=RetryPolicy(max_retries=5))
            >>> policy.retry["max_retries"]
            5
        """
        state_policies: dict[str, FlowStatePolicyLike] = {
            state_name: FlowStatePolicy(
                mode=self.state_modes.get(state_name),
                retry=self.retry_policies.get(state_name),
            )
            for state_name in set(self.state_modes) | set(self.retry_policies)
        }
        kwargs = build_install_policy_kwargs(
            retry_policy=retry_policy,
            retry=retry,
            default_retry=self.retry_policy,
            states=merge_state_policies(state_policies, states),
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
        return await self._invocations.run_while_open(
            lambda: self.client.install_policy(self.type, **kwargs),
            closed_message="workflow is closed",
        )

    async def run_steps_many(
        self,
        items: builtins.list[str | dict[str, Any] | CreateItem],
        *,
        states: Sequence[str] | None = None,
        steps: int | None = None,
        worker: str,
        payload: Any = None,
        result: Any = None,
        **attrs: Any,
    ) -> bytes:
        """Create Flows and take them through a row of steps to the end, in one request.

        For work this process does at once and wants a record of. No handler runs.

        Args:
            items: An id, a dict with an ``"id"``, or a :class:`CreateItem` for each Flow.
            states: The states they pass through. Give this or ``steps``.
            steps: How many steps, up to 1,000, named ``step_1``, ``step_2`` and so on.
            worker: Your name. It shows in the history.
            payload: The payload for all of them.
            result: The result for all of them.
            **attrs: The facts named in ``partition_by``, and anything else
                ``AsyncFlowClient.run_steps_many`` takes.

        Returns:
            ``b"OK"``.

        Raises:
            FlowAlreadyExistsError: One of the ids is taken.

        Example:
            Note an import that is already done:

            >>> from ferricstore import AsyncWorkflowClient
            >>> imports = AsyncWorkflowClient(client).workflow(type="import")
            >>> await imports.run_steps_many(
            ...     ["import-may", "import-june"], states=["read", "store"], worker="nightly"
            ... )
            b'OK'
            >>> (await client.get("import-may")).state
            'completed'
        """
        self._ensure_open()
        partition_key = pop_workflow_partition_key(attrs, self.partition_by)

        async def send(client: AsyncFlowClient) -> bytes:
            return await client.run_steps_many(
                items,
                type=self.type,
                states=states,
                steps=steps,
                worker=worker,
                payload=payload,
                result=result,
                partition_key=partition_key,
                **attrs,
            )

        return cast(
            bytes,
            await self._invocations.run_while_open(
                lambda: self._run_producer(send),
                closed_message="workflow is closed",
            ),
        )

    async def run_once(
        self,
        *,
        worker_index: int = 0,
        state: str | None = None,
    ) -> AsyncWorkflowWorkerResult:
        """Ask for work once, and handle what comes.

        For a test, or a program that a timer starts. The states take turns: each call asks
        for the next one.

        Args:
            worker_index: Which claim loop to act as, when several share the partitions.
            state: Ask for this state instead of the next one.

        Returns:
            An :class:`AsyncWorkflowWorkerResult` with the counts.

        Raises:
            ValueError: The state has no handler.
            RuntimeError: The workflow is closed.

        Example:
            >>> from ferricstore import AsyncWorkflowClient
            >>> notify = AsyncWorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... async def send(ctx):
            ...     return "sent"
            >>> await notify.start_flow("notify-1", payload="ann@example.com")
            b'OK'
            >>> (await notify.run_once()).applied
            1
        """
        return await self._invocations.run_while_open(
            lambda: self._run_once_untracked(worker_index=worker_index, state=state),
            closed_message="workflow is closed",
        )

    async def _claim_workflow_batch(
        self,
        worker_index: int,
        *,
        state_name: str | None,
    ) -> list[AsyncFlowJob]:
        partition_key, partition_keys = self._next_claim_partition(worker_index)
        claim_kwargs: dict[str, Any] = {
            "worker": f"{self.type}:async-workflow:{worker_index}",
            "partition_key": partition_key,
            "partition_keys": partition_keys,
            "lease_ms": self.lease_ms,
            "priority": self.priority,
            "reclaim_expired": None,
            "block_ms": self.block_ms,
            **self._claim_preference.options_for_scope(
                self._own_partitions,
                partition_key,
                partition_keys,
                within_states=(state_name,) if state_name is not None else None,
            ),
        }
        if state_name is None:
            claim_kwargs["states"] = list(self.states)
        else:
            claim_kwargs["state"] = state_name

        async def claim(limit: int) -> list[AsyncFlowJob]:
            options = cast(Any, {**claim_kwargs, "limit": limit})
            if self.claim_values is not None or self.claim_payload:
                return cast(
                    list[AsyncFlowJob],
                    await self.claim_client.claim_due(
                        self.type,
                        **options,
                        payload=self.claim_payload,
                        values=self.claim_values,
                        value_max_bytes=self.value_max_bytes,
                    ),
                )
            return cast(
                list[AsyncFlowJob],
                await self.claim_client.claim_flows(self.type, **options, include_state=True),
            )

        jobs = await async_claim_within_limit(claim, self.batch_size)
        if jobs:
            self._login_keeper.observe_claimed_jobs(jobs, lease_ms=self.lease_ms)
        return jobs

    async def _run_once_untracked(
        self,
        *,
        worker_index: int,
        state: str | None,
    ) -> AsyncWorkflowWorkerResult:
        if self._pool_keeper is not None and not self._pool_keeper.initialized:
            await self._pool_keeper.heartbeat_once()
        self._set_current_phase("claim")
        worker_index = worker_index % self.workers
        if state is None and self._should_claim_any_state():
            jobs = await self._claim_workflow_batch(worker_index, state_name=None)
            return await self._handle_claimed(jobs, None)
        state_name = self._next_state(worker_index) if state is None else state
        if state_name not in self.handlers:
            raise ValueError(f"no handler for workflow state: {state_name!r}")
        jobs = await self._claim_workflow_batch(worker_index, state_name=state_name)
        return await self._handle_claimed(jobs, state_name)

    async def _handle_claimed(
        self, jobs: list[AsyncFlowJob], asked: str | None
    ) -> AsyncWorkflowWorkerResult:
        """Run each Flow in the state it is in, and put back what has no handler here."""
        if not jobs:
            return AsyncWorkflowWorkerResult(claim_calls=1, empty_claims=1)
        stamp_jobs(jobs, self.type, asked)
        self._set_current_phase("handle")
        routed = route_jobs(jobs, asked, self.handlers.__contains__)
        batches = self._drain.hold_states(routed.here)
        try:
            released = await put_back_async(self.client, routed.elsewhere)
        except BaseException:
            await release_unhandled_async(self.client, batches)
            raise
        handled = await handle_held_batches(self, self._drain, batches, self.type)
        return self._merge(
            handled,
            AsyncWorkflowWorkerResult(claim_calls=1, claimed=len(jobs), released=released),
        )

    def _should_claim_any_state(self) -> bool:
        if len(self.states) <= 1 or not all(
            state_name in self.handlers for state_name in self.states
        ):
            return False
        if self._claim_preference.has_states:
            return True
        return bool(self.block_ms) and self.claim_values is None and not self.claim_payload

    async def run(self) -> None:
        """Work until ``stop()`` or ``drain()`` is called.

        Raises:
            FerricStoreError: The server refused the worker, such as its password or its rights,
                or could not be asked even once. A connection that is lost later does not
                end the worker: it asks again until the server is back.
            OSError: The server could not be reached when the worker began.
            RuntimeError: It runs already, or is closed.

        Example:
            A program that does nothing else::

                from ferricstore import AsyncWorkflowClient

                async def main():
                    flows = AsyncWorkflowClient.from_url(url)
                    orders = flows.workflow(type="order", initial_state="charge", block_ms=5_000)
                    orders.on("charge")(charge)
                    await orders.run()
        """
        self.start_workers()
        await self.join()

    def start_workers(self) -> list[asyncio.Task[None]]:
        """Start the claim loops in the background and return at once.

        Returns:
            The tasks, one for each of ``workers``. The workflow owns them: end them with
            ``stop``, ``drain`` or ``close``.

        Raises:
            RuntimeError: They run already, or the workflow is closed.

        Example:
            Work beside a web server in the same program:

            >>> from ferricstore import AsyncWorkflowClient
            >>> notify = AsyncWorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... async def send(ctx):
            ...     return "sent"
            >>> await notify.start_flow("notify-1", payload="ann@example.com")
            b'OK'
            >>> import asyncio
            >>> tasks = notify.start_workers()
            >>> await asyncio.sleep(0.3)
            >>> (await notify.drain()).applied
            1
        """
        self._ensure_open()
        if any(not task.done() for task in self._tasks):
            raise RuntimeError("workflow already started")
        self._stop_event.clear()
        self._drain.reset()
        self._running = True
        self._tasks = [asyncio.create_task(self._run_loop(index)) for index in range(self.workers)]
        self._login_keeper.start()
        return self._tasks

    def start(
        self, id: str | None = None, *, payload: Any = None, **attrs: Any
    ) -> list[asyncio.Task[None]] | Awaitable[Any]:
        """Do not use it in new code: it starts a Flow or the claim loops, depending on ``id``.

        Use ``start_flow(id, ...)`` or ``start_workers()``. This one still works and gives a
        ``DeprecationWarning``.

        Args:
            id: Starts a Flow with this id. Starts the claim loops when left out.
            payload: The new Flow's input.
            **attrs: What ``start_flow`` takes.

        Returns:
            What ``start_flow`` or ``start_workers`` returns.

        Raises:
            TypeError: A payload or facts were given without ``id``.

        Example:
            What to write instead::

                await orders.start_flow("order-1", payload="3 books")
                orders.start_workers()
        """
        warnings.warn(
            "AsyncWorkflow.start() is deprecated; use start_flow(id, ...) to create a flow "
            "or start_workers() to start consumers",
            DeprecationWarning,
            stacklevel=2,
        )
        self._ensure_open()
        if id is not None:
            return self.start_flow(id, payload=payload, **attrs)
        if payload is not None or attrs:
            raise TypeError("workflow worker start takes no payload/attrs unless id is provided")
        return self.start_workers()

    async def join(self) -> AsyncWorkflowWorkerResult:
        """Wait until the claim loops have ended, and raise what made one end.

        Returns:
            The counts since ``start_workers``, an :class:`AsyncWorkflowWorkerResult`.

        Example:
            >>> from ferricstore import AsyncWorkflowClient
            >>> notify = AsyncWorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... async def send(ctx):
            ...     return "sent"
            >>> await notify.start_flow("notify-1", payload="ann@example.com")
            b'OK'
            >>> import asyncio
            >>> tasks = notify.start_workers()
            >>> await asyncio.sleep(0.3)
            >>> notify.stop()
            >>> (await notify.join()).applied
            1
        """
        if self._tasks:
            joined = asyncio.gather(*self._tasks)
            try:
                await await_cancellation_safe(joined)
            except asyncio.CancelledError:
                self.stop()
                raise
            except BaseException:
                self.stop()
                await asyncio.gather(*self._tasks, return_exceptions=True)
                raise
            finally:
                await self._login_keeper.stop_and_wait()
                if self._pool_keeper is not None:
                    await self._pool_keeper.stop_and_leave()
        return self._totals

    def _drain_for_expiring_login(self, _event: LoginExpiringEvent) -> None:
        self._drain.begin("login_expiring")
        self.stop()

    def stop(self) -> None:
        """Ask the claim loops to end. It does not wait: ``join`` does.

        No more Flows are claimed. Batches that are being handled are finished first. To stop
        within a time limit use ``drain``.

        Example:
            Stop when the container ends::

                import asyncio
                import signal

                loop = asyncio.get_running_loop()
                loop.add_signal_handler(signal.SIGTERM, orders.stop)
                await orders.run()
        """
        self._running = False
        self._stop_event.set()
        try:
            current = asyncio.current_task()
        except RuntimeError:
            current = None
        for task in self._tasks:
            if (
                task is not current
                and not task.done()
                and self._task_phases.get(task, "scheduled") in {"scheduled", "idle"}
            ):
                task.cancel()

    async def drain(
        self, timeout: float | None = DEFAULT_DRAIN_TIMEOUT_S, *, reason: str | None = "drain"
    ) -> AsyncWorkflowWorkerResult:
        """Stop within a time limit, and give back every Flow that is not finished.

        Use it when your program must end, for example on a new release. No more Flows are
        claimed. Claimed Flows whose handler has not started are released at once, and running
        handlers may finish. When the time is up, handlers that still run are cancelled,
        finished answers are stored and the other Flows released, so that another worker
        takes them right away instead of after the lease.

        Releasing needs ferricstore2 0.2.11 or newer.

        Args:
            timeout: How long running handlers may take, in seconds. ``None`` waits for them
                without end.
            reason: A short word for the history of the released Flows, up to 64 bytes.

        Returns:
            The counts since ``start_workers``. ``released`` says how many went back.

        Example:
            >>> from ferricstore import AsyncWorkflowClient
            >>> notify = AsyncWorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... async def send(ctx):
            ...     return "sent"
            >>> await notify.start_flow("notify-1", payload="ann@example.com")
            b'OK'
            >>> import asyncio
            >>> tasks = notify.start_workers()
            >>> await asyncio.sleep(0.3)
            >>> result = await notify.drain(timeout=20)
            >>> result.applied, result.released
            (1, 0)
        """
        deadline = CloseDeadline.start(timeout)
        self._drain.begin(reason)
        self.stop()
        current = asyncio.current_task()
        if current in self._tasks or self._drain.in_handler_task(current):
            return self._totals
        progress = await drain_async_worker(self, list(self._tasks), deadline)
        handed_back = AsyncWorkflowWorkerResult(released=progress.released)
        self._totals = self._merge(self._totals, handed_back)
        self._clear_done_tasks()
        if self._pool_keeper is not None:
            await self._pool_keeper.stop_and_leave()
        progress.raise_if_failed()
        return self._totals

    def _clear_done_tasks(self) -> None:
        still_running: list[asyncio.Task[None]] = []
        for task in self._tasks:
            if task.done():
                self._task_phases.pop(task, None)
            else:
                still_running.append(task)
        self._tasks = still_running

    async def _settle_drained(self, held: HeldJobs) -> None:
        def record(settled: AsyncWorkflowWorkerResult) -> None:
            self._totals = self._merge(self._totals, settled)

        await apply_taken_batch(self, held, Settlement(self.type), record)

    async def close(self, timeout: float | None = 5.0) -> None:
        """Stop, wait for the running handlers, and close the connections the workflow opened.

        A client you passed in stays open. A closed workflow cannot be used again.

        Args:
            timeout: How long to wait, in seconds. ``None`` waits without end.

        Raises:
            CloseTimeoutError: Handlers still run. Call it again to wait on.

        Example:
            >>> from ferricstore import AsyncWorkflowClient
            >>> notify = AsyncWorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... async def send(ctx):
            ...     return "sent"
            >>> await notify.start_flow("notify-1", payload="ann@example.com")
            b'OK'
            >>> await notify.close()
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
        await deadline.wait_task(close_task, "async workflow close timed out")

    async def _close_keepers(self) -> None:
        if isinstance(self._drain.keeper, AsyncLeaseKeeper):
            await self._drain.keeper.close()
        await self._login_keeper.close()
        if self._pool_keeper is not None:
            await self._pool_keeper.stop_and_leave()

    async def _close_in_phases(self, deadline: CloseDeadline) -> None:
        timeout_message = "async workflow close timed out"
        self.stop()
        await deadline.wait_tasks(self._tasks, timeout_message)
        await self._invocations.wait_for_idle(deadline, timeout_message)
        await self._close_keepers()
        worker_error, worker_traceback = self._consume_worker_tasks()
        cleanup_error = await self._close_owned_resources(deadline, timeout_message)

        if self._producer_loop is None and not self._owns_client and not self._owns_claim_client:
            self._closed = True

        if worker_error is not None:
            raise_primary_with_cleanup(worker_error, worker_traceback, cleanup_error)
        if cleanup_error is not None:
            raise cleanup_error
        deadline.check(timeout_message)

    def _consume_worker_tasks(self) -> tuple[BaseException | None, TracebackType | None]:
        worker_error: BaseException | None = None
        worker_traceback = None
        for task in self._tasks:
            task_error = task_terminal_error(task)
            if worker_error is None and task_error is not None:
                worker_error = task_error
                worker_traceback = task_error.__traceback__
        self._tasks.clear()
        self._task_phases.clear()
        return worker_error, worker_traceback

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
                max_concurrency=1,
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

    def _ensure_open(self) -> None:
        if self._close_started:
            raise RuntimeError("workflow is closed")

    async def _run_loop(self, worker_index: int) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._task_phases[task] = "claim"
        pauses = ServerPauses(f"{self.type}:async-workflow:{worker_index}")
        try:
            if self._pool_keeper is not None:
                await self._pool_keeper.ensure_started()
            while self._running:
                try:
                    result = await self.run_once(worker_index=worker_index)
                except Exception as error:
                    if self._stop_event.is_set():
                        raise
                    await self._wait_idle(pauses.after(error))
                    continue
                pauses.reached()
                self._totals = self._merge(self._totals, result)
                if result.claimed == 0:
                    await self._wait_idle(self.idle_sleep_s)
        except asyncio.CancelledError:
            if not self._stop_event.is_set():
                raise
        except BaseException:
            self.stop()
            raise
        finally:
            if task is not None:
                self._task_phases.pop(task, None)
            self._running = False
            if not self._task_phases:
                self._login_keeper.stop()
                if self._pool_keeper is not None:
                    await self._pool_keeper.stop_and_leave()

    async def _wait_idle(self, timeout_s: float) -> None:
        self._set_current_phase("idle")
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self._stop_event.wait(), timeout=timeout_s)

    def _set_current_phase(self, phase: str) -> None:
        task = asyncio.current_task()
        if task is not None and task in self._tasks:
            self._task_phases[task] = phase

    async def _handle_claimed_batch(
        self,
        state_name: str,
        jobs: Sequence[AsyncFlowJob],
    ) -> int:
        return await handle_claimed_batch(self, state_name, jobs)

    def _job_mutation(
        self,
        job: AsyncFlowJob,
        outcome: Transition | Complete | Retry | Fail | Release,
    ) -> JobMutation:
        return build_job_mutation(
            job,
            outcome,
            validate_transition=self._validate_transition_policy,
        )

    def _validate_transition_policy(self, outcome: Transition) -> None:
        if (
            self.state_modes.get(outcome.to_state) == FlowStateMode.FIFO.value
            and outcome.priority is not None
        ):
            raise ValueError("priority is not supported for fifo state")

    def _normalize_outcome(self, value: Any) -> Transition | Complete | Retry | Fail | Release:
        if isinstance(value, (Transition, Complete, Retry, Fail, Release)):
            return value
        return complete(result=value)

    def _merge_governance_attributes(
        self, value: Any, attributes: dict[str, Any]
    ) -> Transition | Complete | Retry | Fail | Release:
        outcome = self._normalize_outcome(value)
        if not attributes or isinstance(outcome, Release):
            return outcome
        merged = dict(outcome.attributes_merge or {})
        merged.update(attributes)
        return replace(outcome, attributes_merge=merged)

    async def _apply_uniform(
        self,
        state_name: str,
        jobs: list[ClaimedFlow],
        outcome: Transition | Complete | Retry | Fail | Release,
    ) -> None:
        await apply_uniform(self, state_name, jobs, outcome)

    def _next_state(self, worker_index: int) -> str:
        state_name = self.states[self._state_cursors[worker_index] % len(self.states)]
        self._state_cursors[worker_index] += 1
        return state_name

    def _next_claim_partition(
        self, worker_index: int
    ) -> tuple[str | bytes | None, list[str | bytes] | None]:
        worker_index %= self.workers
        if self.partition_key is not None:
            return self.partition_key, None
        if self.partition_keys is None:
            return None, None

        count = min(self.claim_partition_batch_size, len(self.partition_keys))
        cursor = self._partition_cursors[worker_index]
        keys = [
            self.partition_keys[(cursor + offset) % len(self.partition_keys)]
            for offset in range(count)
        ]
        self._partition_cursors[worker_index] = (cursor + count) % len(self.partition_keys)
        if len(keys) == 1:
            return keys[0], None
        return None, keys

    @staticmethod
    def _uniform_partition_key(jobs: list[ClaimedFlow]) -> str | bytes | None:
        first = jobs[0].partition_key
        if first is not None and all(job.partition_key == first for job in jobs):
            return first
        return None

    @staticmethod
    def _merge(
        left: AsyncWorkflowWorkerResult,
        right: AsyncWorkflowWorkerResult,
    ) -> AsyncWorkflowWorkerResult:
        return add_counts(left, right)


_ASYNC_WORKFLOW_CLIENT_EXPORTS = frozenset({"AsyncWorkflowClient"})


def __getattr__(name: str) -> Any:
    """Load a name when it is first used, so that importing the module stays fast."""
    if name not in _ASYNC_WORKFLOW_CLIENT_EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    from ferricstore import async_workflow_client

    return getattr(async_workflow_client, name)


def __dir__() -> list[str]:
    """List every name the module offers, also those that are not loaded yet."""
    return sorted(set(globals()) | _ASYNC_WORKFLOW_CLIENT_EXPORTS)
