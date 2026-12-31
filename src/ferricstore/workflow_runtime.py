"""Workflows for programs that use threads: states, their handlers, and running them."""

from __future__ import annotations

import builtins
import contextlib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from typing import TYPE_CHECKING, Any, cast

from ferricstore.claim_preference import given_preference
from ferricstore.client_core import FlowClient
from ferricstore.config_validation import validate_string_sequence
from ferricstore.errors import FerricStoreError
from ferricstore.flow_query_builder import _lineage_query_options
from ferricstore.lifecycle_core import (
    SyncCloseCoordinator,
    close_resources_sync,
    raise_primary_with_cleanup,
)
from ferricstore.mutation_core import JobMutation
from ferricstore.policy_args import _ARCHIVE_UNSET, _ArchiveUnset, merge_state_policies
from ferricstore.policy_types import PolicySnapshot, build_install_policy_kwargs
from ferricstore.retry_policy import RetryPolicy
from ferricstore.types import (
    BudgetPolicy,
    ChildSpec,
    ClaimedFlow,
    CreateItem,
    ExceptionPolicy,
    FlowRecord,
    FlowStateMode,
    FlowStatePolicy,
    FlowStatePolicyLike,
    ValueConfig,
    WorkerConfig,
    normalize_exception_policy,
    resolve_worker_connection_counts,
)
from ferricstore.worker_core import (
    validate_many_result,
)
from ferricstore.worker_recovery import from_handler
from ferricstore.workflow_applied import AppliedWorkflowStep, parked_step
from ferricstore.workflow_execution import (
    apply_uniform_batch,
    handle_claimed_jobs,
    handle_mixed_state_batch,
)
from ferricstore.workflow_models import (
    WORKFLOW_WORKER_CONFIG_KEYS,
    WorkflowContext,
    _close_resource_safely,
)
from ferricstore.workflow_mutations import (
    apply_sync_outcome,
    build_job_mutation,
)
from ferricstore.workflow_producer import _WorkflowProducerMixin
from ferricstore.workflow_routing import claims_same, put_back, route_jobs, stamp_jobs
from ferricstore.workflow_types import (
    Complete,
    Fail,
    Handler,
    Outcome,
    Release,
    Retry,
    StateConfig,
    Transition,
    _HandlerT,
    complete,
    state,
)

if TYPE_CHECKING:
    from ferricstore.workflow_worker import WorkflowWorker


_DEFAULT_LEASE_MS = 30_000


class Workflow(_WorkflowProducerMixin):
    """A workflow written as a class: one type of Flow, with a method for each state.

    Set ``type`` and mark the methods with ``@state``. ``client.workflow(...)`` does the
    same without a class. The class suits a workflow whose handlers share helpers, and one
    that you test by itself.

    ``python -m ferricstore.check .`` reads your code and finds states without a handler,
    forgotten returns and Flows that never end, before you run it.

    Attributes:
        type: The type of Flow that belongs to this workflow. Required.
        initial_state: The state a new Flow starts in; ``"queued"`` when you do not set it.
        partition_by: Names of facts that decide the partition, such as
            ``("customer",)``.
        retry_policy: How to retry, for ``install_policy``.
        worker_config: Settings for the workers made here.
        value_config: How handlers read named values.
        client: The client it sends with.
        claim_client: The client its workers claim with.

    Example:
        >>> from ferricstore import Workflow, complete, state, transition
        >>> class Order(Workflow):
        ...     type = "order"
        ...     initial_state = "charge"
        ...
        ...     @state("charge")
        ...     def charge(self, ctx):
        ...         return transition("ship")
        ...
        ...     @state("ship")
        ...     def ship(self, ctx):
        ...         return complete(result="on its way")
        >>> orders = Order(client)
        >>> orders.enqueue("order-1", payload="3 books")
        b'OK'
        >>> worker = orders.worker()
        >>> [worker.run_once().applied, worker.run_once().applied]
        [1, 1]
        >>> orders.get("order-1").state
        'completed'
    """

    type: str
    initial_state = "queued"
    partition_by: tuple[str, ...] = ()
    retry_policy: RetryPolicy | None = None
    worker_config: WorkerConfig | None = None
    value_config: ValueConfig = ValueConfig()

    def __init__(
        self,
        client: FlowClient,
        *,
        claim_client: FlowClient | None = None,
        retry_policy: RetryPolicy | None = None,
        worker_config: WorkerConfig | None = None,
        value_config: ValueConfig | None = None,
    ) -> None:
        """Make the workflow over a client.

        Args:
            client: The client to send with.
            claim_client: Another client for the workers' claims, so that a claim that waits
                for work does not hold up the rest.
            retry_policy: Used instead of the class's own.
            worker_config: Used instead of the class's own.
            value_config: Used instead of the class's own.

        Raises:
            ValueError: Two methods are marked with the same state.
        """
        self.client = client
        self.claim_client = claim_client if claim_client is not None else client
        self.retry_policy = retry_policy if retry_policy is not None else self.retry_policy
        self.worker_config = worker_config if worker_config is not None else self.worker_config
        self.value_config = value_config if value_config is not None else self.value_config
        self._states, self._handlers = self._discover_state_handlers()
        default_exception_policy = (
            self.worker_config.exception_policy if self.worker_config is not None else None
        )
        if self.value_config.value_max_bytes is not None or default_exception_policy is not None:
            self._states = {
                name: replace(
                    config,
                    value_max_bytes=(
                        config.value_max_bytes
                        if config.value_max_bytes is not None
                        else self.value_config.value_max_bytes
                    ),
                    on_error=(
                        normalize_exception_policy(default_exception_policy)
                        if default_exception_policy is not None
                        and config.on_error == ExceptionPolicy.RETRY.value
                        else config.on_error
                    ),
                )
                for name, config in self._states.items()
            }

    def run_steps_many(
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
                ``FlowClient.run_steps_many`` takes.

        Returns:
            ``b"OK"``.

        Raises:
            FlowAlreadyExistsError: One of the ids is taken.

        Example:
            Note an import that is already done:

            >>> from ferricstore import WorkflowClient
            >>> imports = WorkflowClient(client).workflow(type="import")
            >>> imports.run_steps_many(
            ...     ["import-may", "import-june"], states=["read", "store"], worker="nightly"
            ... )
            b'OK'
            >>> client.get("import-may").state
            'completed'
        """
        partition_key = self._resolve_partition_key(attrs)
        return self.client.run_steps_many(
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

    def install_policy(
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

            >>> from ferricstore import RetryPolicy, WorkflowClient
            >>> orders = WorkflowClient(client).workflow(type="order", initial_state="charge")
            >>> @orders.state("charge", retry_policy=RetryPolicy(max_retries=2))
            ... def charge(ctx):
            ...     return "paid"
            >>> policy = orders.install_policy(retry_policy=RetryPolicy(max_retries=5))
            >>> policy.retry["max_retries"]
            5
        """
        state_policies: dict[str, FlowStatePolicyLike] = {
            config.name: FlowStatePolicy(mode=config.mode, retry=config.retry)
            for config in self._states.values()
            if config.mode is not None or config.retry is not None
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
        return self.client.install_policy(self.type, **kwargs)

    def policy_get(self, *, state: str | None = None) -> PolicySnapshot:
        """Read the policy the server has for this workflow.

        Args:
            state: The policy as it applies in this state. The whole type's when left out.

        Returns:
            A :class:`PolicySnapshot`. The server's own settings when none was installed.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> orders = WorkflowClient(client).workflow(type="order")
            >>> orders.policy_get().retry["max_retries"]
            3
        """
        return self.client.policy_get(self.type, state=state)

    def signal(self, id: str, **kwargs: Any) -> Any:
        """Tell a waiting Flow that something happened, such as "paid" or "approved".

        Args:
            id: The Flow's id.
            **kwargs: What ``FlowClient.signal`` takes: ``signal``, ``if_state``,
                ``transition_to``, ``partition_key``, ``idempotency_key`` and others.

        Returns:
            What ``FlowClient.signal`` returns.

        Raises:
            FlowNotFoundError: There is no such Flow in this partition.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> orders = WorkflowClient(client).workflow(type="order", initial_state="unpaid")
            >>> orders.start("order-1")
            b'OK'
            >>> answer = orders.signal(
            ...     "order-1", signal="paid", if_state="unpaid", transition_to="ship"
            ... )
            >>> client.get("order-1").state
            'ship'
        """
        return self.client.signal(id, **kwargs)

    def flow_signal(self, id: str, **kwargs: Any) -> Any:
        """The same as ``signal``.

        Args:
            id: The Flow's id.
            **kwargs: What ``FlowClient.signal`` takes.

        Returns:
            What ``signal`` returns.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> orders = WorkflowClient(client).workflow(type="order", initial_state="unpaid")
            >>> orders.start("order-1")
            b'OK'
            >>> answer = orders.flow_signal(
            ...     "order-1", signal="paid", if_state="unpaid", transition_to="ship"
            ... )
        """
        return self.signal(id, **kwargs)

    def worker(self, **kwargs: Any) -> WorkflowWorker:
        """Make a worker: it claims this workflow's Flows and calls the handlers.

        Args:
            **kwargs: Settings of :class:`WorkflowWorker`, such as ``states``,
                ``batch_size``, ``block_ms`` or ``partition_key``. They win over the
                workflow's ``worker_config``.

        Returns:
            A :class:`WorkflowWorker`. Call ``run()``, or ``start()`` to run it in the
            background.

        Example:
            Let one program do the shipping only::

                orders.worker(states=["ship"], block_ms=5_000).run()
        """
        from ferricstore.workflow_worker import WorkflowWorker

        worker_kwargs = (
            self.worker_config.to_kwargs(WORKFLOW_WORKER_CONFIG_KEYS)
            if self.worker_config is not None
            else {}
        )
        worker_kwargs.update(kwargs)
        return WorkflowWorker(self, **worker_kwargs)

    def claim_due(
        self,
        state_name: str,
        *,
        worker: str,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        limit: int = 1,
        priority: int | None = None,
        reclaim_expired: bool | None = None,
        reclaim_ratio: int | None = None,
        prefer_partitions: Sequence[str | bytes] | None = None,
        prefer_states: Sequence[str] | None = None,
        prefer_window_ms: int | None = None,
        block_ms: int | None = None,
    ) -> builtins.list[FlowRecord | ClaimedFlow]:
        """Take Flows of one state, with what the state's handler needs, and handle them yourself.

        ``worker()`` does this for you. Finish what you claim with ``handle``, ``apply`` or
        the client.

        Args:
            state_name: The state. Its settings decide the lease and what is loaded. Flows
                whose lease ran out come from any state: ``run_state`` says which.
            worker: Your name, up to 256 bytes. It shows as the Flow's ``lease_owner``.
            partition_key: Only this partition, or ``"ANY"`` for all of them. When left out,
                only Flows created without a partition.
            partition_keys: Only these partitions. Give this or ``partition_key``.
            limit: At most this many Flows.
            priority: Only Flows of this priority: 0, 1 or 2. All, highest first, when
                left out.
            reclaim_expired: Whether to take Flows whose lease ran out as well. The server
                does unless you say ``False``.
            reclaim_ratio: How much of ``limit`` goes to those first, in percent.
            prefer_partitions: Partitions to take from first, best first, up to 16.
                Needs ferricstore2 0.2.12 or newer.
            prefer_states: States to take from first, best first, up to 16. Needs
                ferricstore2 0.2.18 or newer.
            prefer_window_ms: How long a Flow may be passed over for a preferred one, in
                milliseconds; the server uses 60,000.
            block_ms: When nothing is due, wait up to this many milliseconds for something.
                ``0`` waits indefinitely at the server until work arrives.

        Returns:
            The Flows, highest priority first: a :class:`FlowRecord` for each, or a
            :class:`ClaimedFlow` when the state has ``claim_record=False``. ``[]`` when
            nothing is due.

        Raises:
            ValueError: The workflow has no such state.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> [job] = notify.claim_due("send", worker="mail-1")
            >>> notify.handle(job)
            b'OK'
        """
        config = self._states[state_name]
        claim_client = getattr(self, "claim_client", self.client)
        preference = given_preference(prefer_partitions, prefer_window_ms, prefer_states)
        if not config.claim_record and not config.claim_payload and not config.claim_values:
            jobs = claim_client.claim_flows(
                self.type,
                state=state_name,
                worker=worker,
                partition_key=partition_key,
                partition_keys=partition_keys,
                lease_ms=self.lease_ms(state_name),
                limit=limit,
                priority=priority,
                reclaim_expired=reclaim_expired,
                reclaim_ratio=reclaim_ratio,
                **preference,
                block_ms=block_ms,
                include_state=True,
            )
            stamp_jobs(jobs, self.type, state_name)
            return cast(builtins.list[FlowRecord | ClaimedFlow], jobs)

        return cast(
            builtins.list[FlowRecord | ClaimedFlow],
            claim_client.claim_due(
                self.type,
                state=state_name,
                worker=worker,
                partition_key=partition_key,
                partition_keys=partition_keys,
                lease_ms=self.lease_ms(state_name),
                limit=limit,
                priority=priority,
                reclaim_expired=reclaim_expired,
                reclaim_ratio=reclaim_ratio,
                **preference,
                block_ms=block_ms,
                payload=config.claim_payload,
                values=config.claim_values,
                value_max_bytes=config.value_max_bytes,
            ),
        )

    def reclaim(
        self,
        *,
        worker: str,
        partition_key: str | bytes | None = None,
        lease_ms: int = 30_000,
        limit: int = 1,
    ) -> builtins.list[FlowRecord]:
        """Take over Flows whose worker died: their lease ran out and nobody finished them.

        A worker does this by itself with each claim, so you need it only to look after them
        apart.

        Args:
            worker: Your name, up to 256 bytes.
            partition_key: Only this partition, or ``"ANY"`` for all of them.
            lease_ms: How long you hold them, in milliseconds.
            limit: At most this many Flows.

        Returns:
            The Flows, now yours. ``[]`` when there are none.

        Example:
            >>> import time
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> crashed = notify.start_and_claim("notify-1", worker="mail-1", lease_ms=20)
            >>> time.sleep(0.1)
            >>> [job.id for job in notify.reclaim(worker="mail-2")]
            ['notify-1']
        """
        return cast(
            builtins.list[FlowRecord],
            self.client.reclaim(
                self.type,
                worker=worker,
                partition_key=partition_key,
                lease_ms=lease_ms,
                limit=limit,
            ),
        )

    def run_once(
        self,
        state_name: str,
        *,
        worker: str,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        limit: int = 1,
        priority: int | None = None,
        reclaim_expired: bool | None = None,
        reclaim_ratio: int | None = None,
        prefer_partitions: Sequence[str | bytes] | None = None,
        prefer_states: Sequence[str] | None = None,
        prefer_window_ms: int | None = None,
    ) -> builtins.list[FlowRecord | bytes]:
        """Claim Flows of one state and handle them, one after the other.

        For a test, or a program that a timer starts. The answer of each handler is stored
        before the next one runs; ``run_batch_once`` stores them together.

        A Flow of another state, whose worker died, may come too. It is handled in its own
        state, or put back when that has no handler here.

        Args:
            state_name: The state to work on.
            worker: Your name, up to 256 bytes. It shows as the Flow's ``lease_owner``.
            partition_key: Only this partition, or ``"ANY"`` for all of them. When left out,
                only Flows created without a partition.
            partition_keys: Only these partitions. Give this or ``partition_key``.
            limit: At most this many Flows.
            priority: Only Flows of this priority: 0, 1 or 2. All, highest first, when
                left out.
            reclaim_expired: Whether to take Flows whose lease ran out as well. The server
                does unless you say ``False``.
            reclaim_ratio: How much of ``limit`` goes to those first, in percent.
            prefer_partitions: Partitions to take from first, best first, up to 16.
                Needs ferricstore2 0.2.12 or newer.
            prefer_states: States to take from first, best first, up to 16. Needs
                ferricstore2 0.2.18 or newer.
            prefer_window_ms: How long a Flow may be passed over for a preferred one, in
                milliseconds; the server uses 60,000.

        Returns:
            One answer for each Flow that was handled: ``b"OK"``, or the :class:`FlowRecord`
            when the state has ``return_record=True``. ``[]`` when there was none.

        Raises:
            ValueError: The workflow has no such state.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> notify.run_once("send", worker="mail-1")
            [b'OK']
        """
        jobs = self.claim_due(
            state_name,
            worker=worker,
            partition_key=partition_key,
            partition_keys=partition_keys,
            limit=limit,
            priority=priority,
            reclaim_expired=reclaim_expired,
            reclaim_ratio=reclaim_ratio,
            prefer_partitions=prefer_partitions,
            prefer_states=prefer_states,
            prefer_window_ms=prefer_window_ms,
        )
        here = self._put_back_others(jobs, state_name)
        return [self.handle(job) for claimed in here.values() for job in claimed]

    def run_batch_once(
        self,
        state_name: str,
        *,
        worker: str,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        limit: int = 1,
        priority: int | None = None,
        reclaim_expired: bool | None = None,
        reclaim_ratio: int | None = None,
        prefer_partitions: Sequence[str | bytes] | None = None,
        prefer_states: Sequence[str] | None = None,
        prefer_window_ms: int | None = None,
    ) -> builtins.list[FlowRecord | bytes]:
        """Claim Flows of one state, handle them, and store all answers together.

        Fewer requests than ``run_once``. In exchange a crash in the middle repeats the whole
        batch.

        A Flow of another state, whose worker died, may come too. It is handled in its own
        state, or put back when that has no handler here.

        Args:
            state_name: The state to work on.
            worker: Your name, up to 256 bytes. It shows as the Flow's ``lease_owner``.
            partition_key: Only this partition, or ``"ANY"`` for all of them. When left out,
                only Flows created without a partition.
            partition_keys: Only these partitions. Give this or ``partition_key``.
            limit: At most this many Flows.
            priority: Only Flows of this priority: 0, 1 or 2. All, highest first, when
                left out.
            reclaim_expired: Whether to take Flows whose lease ran out as well. The server
                does unless you say ``False``.
            reclaim_ratio: How much of ``limit`` goes to those first, in percent.
            prefer_partitions: Partitions to take from first, best first, up to 16.
                Needs ferricstore2 0.2.12 or newer.
            prefer_states: States to take from first, best first, up to 16. Needs
                ferricstore2 0.2.18 or newer.
            prefer_window_ms: How long a Flow may be passed over for a preferred one, in
                milliseconds; the server uses 60,000.

        Returns:
            One answer for each Flow that was handled: ``b"OK"``, or the :class:`FlowRecord`
            when the state has ``return_record=True``. ``[]`` when there was none.

        Raises:
            ValueError: The workflow has no such state.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> notify.run_batch_once("send", worker="mail-1", limit=100)
            [b'OK']
        """
        jobs = self.claim_due(
            state_name,
            worker=worker,
            partition_key=partition_key,
            partition_keys=partition_keys,
            limit=limit,
            priority=priority,
            reclaim_expired=reclaim_expired,
            reclaim_ratio=reclaim_ratio,
            prefer_partitions=prefer_partitions,
            prefer_states=prefer_states,
            prefer_window_ms=prefer_window_ms,
        )
        here = self._put_back_others(jobs, state_name)
        return [
            answer
            for own, claimed in here.items()
            for answer in self.handle_claimed_batch(own, claimed)
        ]

    def handle_claimed_batch(
        self,
        state_name: str,
        jobs: Sequence[FlowRecord | ClaimedFlow],
    ) -> builtins.list[FlowRecord | bytes]:
        """Handle Flows you claimed yourself for one state, and store the answers together.

        A Flow of another state, whose worker died, is handled in its own state.

        Args:
            state_name: The state you asked for in ``claim_due``.
            jobs: The Flows, from ``claim_due``.

        Returns:
            One answer for each, in the same order: ``b"OK"``, or the :class:`FlowRecord` when
            the state has ``return_record=True``.

        Raises:
            FerricStoreError: A Flow is in a state without a handler. None of them was handled.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> jobs = notify.claim_due("send", worker="mail-1", limit=100)
            >>> notify.handle_claimed_batch("send", jobs)
            [b'OK']
        """
        return cast(
            builtins.list[FlowRecord | bytes],
            handle_claimed_jobs(self, state_name, jobs),
        )

    def handle_claimed_batch_count(
        self,
        state_name: str,
        jobs: Sequence[FlowRecord | ClaimedFlow],
    ) -> int:
        """The same as ``handle_claimed_batch``, for when only the number matters.

        Args:
            state_name: The state you asked for in ``claim_due``.
            jobs: The Flows, from ``claim_due``.

        Returns:
            How many Flows were handled.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> jobs = notify.claim_due("send", worker="mail-1", limit=100)
            >>> notify.handle_claimed_batch_count("send", jobs)
            1
        """
        return cast(int, handle_claimed_jobs(self, state_name, jobs, materialize=False))

    def get(
        self, id: str, *, partition_key: str | bytes | None = None, payload: bool = False
    ) -> FlowRecord | None:
        """Read one Flow of this workflow.

        Args:
            id: The Flow's id.
            partition_key: The partition it was created with. Leave it out for a Flow
                created without one.
            payload: ``True`` adds the payload, the result and the error.

        Returns:
            The :class:`FlowRecord`, or ``None`` when there is no such Flow.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> notify.get("notify-1").state
            'send'
        """
        return self.client.get(id, partition_key=partition_key, payload=payload)

    def history(self, id: str, **kwargs: Any) -> builtins.list[Any]:
        """Read what happened to one Flow, oldest first.

        Args:
            id: The Flow's id.
            **kwargs: What ``FlowClient.history`` takes, such as ``partition_key``, ``count``
                or ``rev``.

        Returns:
            One entry for each event: its id and its fields.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> events = notify.history("notify-1")
            >>> [fields[b"event"] for event_id, fields in events]
            [b'created']
        """
        return self.client.history(id, **kwargs)

    def list(self, **kwargs: Any) -> builtins.list[FlowRecord]:
        """List this workflow's Flows in one state.

        Args:
            **kwargs: What ``FlowClient.list`` takes. ``partition_key`` is required;
                ``state`` is ``"queued"`` when left out.

        Returns:
            The Flows. ``[]`` when there are none.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> orders = WorkflowClient(client).workflow(type="order", initial_state="unpaid")
            >>> orders.start("order-1", partition_key="shop")
            b'OK'
            >>> [order.id for order in orders.list(state="unpaid", partition_key="shop")]
            ['order-1']
        """
        return self.client.list(self.type, **kwargs)

    def terminals(self, **kwargs: Any) -> builtins.list[FlowRecord]:
        """List this workflow's Flows that have ended.

        Args:
            **kwargs: What ``FlowClient.terminals`` takes. ``partition_key`` is required;
                ``state`` picks ``"completed"``, ``"failed"`` or ``"cancelled"``.

        Returns:
            The Flows. ``[]`` when there are none.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", partition_key="shop")
            b'OK'
            >>> notify.worker(partition_key="shop").run_once().applied
            1
            >>> [flow.id for flow in notify.terminals(partition_key="shop")]
            ['notify-1']
        """
        return self.client.terminals(self.type, **kwargs)

    def failures(self, **kwargs: Any) -> builtins.list[FlowRecord]:
        """List this workflow's Flows that ended as ``failed``.

        Args:
            **kwargs: What ``FlowClient.failures`` takes. ``partition_key`` is required.

        Returns:
            The Flows. ``[]`` when there are none.

        Example:
            Try them all again after the bug is fixed:

            >>> from ferricstore import WorkflowClient, fail
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return fail(error="a bug")
            >>> notify.start("notify-1", partition_key="shop")
            b'OK'
            >>> notify.worker(partition_key="shop").run_once().applied
            1
            >>> for flow in notify.failures(partition_key="shop"):
            ...     [(created, _), *_] = client.history(flow.id, partition_key="shop")
            ...     print(flow.id, notify.rewind(flow.id, partition_key="shop", to_event=created))
            notify-1 b'OK'
        """
        return self.client.failures(self.type, **kwargs)

    def by_parent(
        self,
        parent_flow_id: str,
        *,
        partition_key: str | bytes | None,
        state: str | None = None,
        count: int | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        rev: bool | None = None,
        attributes: Mapping[str, Any] | None = None,
        terminal_only: bool | None = None,
        include_cold: bool | None = None,
        consistent_projection: bool | None = None,
    ) -> builtins.list[FlowRecord]:
        """List the children of a Flow.

        Args:
            parent_flow_id: The parent.
            partition_key: The partition to look in. Required: ``ValueError`` without it.
            state: Only Flows in this state. Every state when left out, or with ``"any"``.
            count: At most this many, 1 to 100. 100 when left out.
            from_ms: Only Flows changed at or after this time, in milliseconds since 1970.
            to_ms: Only Flows changed at or before this time.
            rev: ``True`` puts the newest change first. Oldest first when left out.
            attributes: Only Flows with these attributes, as a dict. The type's policy must
                index each name.
            terminal_only: ``True`` finds only Flows that have ended.
            include_cold: Not supported here: ``True`` raises ``ValueError``.
            consistent_projection: Not supported here: ``True`` raises ``ValueError``.

        Returns:
            The Flows. ``[]`` when there are none.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> parcels = WorkflowClient(client).workflow(type="parcel")
            >>> parcels.create("parcel-1", parent_flow_id="order-1", partition_key="shop")
            b'OK'
            >>> [flow.id for flow in parcels.by_parent("order-1", partition_key="shop")]
            ['parcel-1']
        """
        return self.client.by_parent(parent_flow_id, **_lineage_query_options(locals()))

    def by_root(
        self,
        root_flow_id: str,
        *,
        partition_key: str | bytes | None,
        state: str | None = None,
        count: int | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        rev: bool | None = None,
        attributes: Mapping[str, Any] | None = None,
        terminal_only: bool | None = None,
        include_cold: bool | None = None,
        consistent_projection: bool | None = None,
    ) -> builtins.list[FlowRecord]:
        """List a Flow and everything that came from it: children, their children and so on.

        Args:
            root_flow_id: The Flow it all began with.
            partition_key: The partition to look in. Required: ``ValueError`` without it.
            state: Only Flows in this state. Every state when left out, or with ``"any"``.
            count: At most this many, 1 to 100. 100 when left out.
            from_ms: Only Flows changed at or after this time, in milliseconds since 1970.
            to_ms: Only Flows changed at or before this time.
            rev: ``True`` puts the newest change first. Oldest first when left out.
            attributes: Only Flows with these attributes, as a dict. The type's policy must
                index each name.
            terminal_only: ``True`` finds only Flows that have ended.
            include_cold: Not supported here: ``True`` raises ``ValueError``.
            consistent_projection: Not supported here: ``True`` raises ``ValueError``.

        Returns:
            The Flows. ``[]`` when there are none.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> parcels = WorkflowClient(client).workflow(type="parcel")
            >>> parcels.create("parcel-1", root_flow_id="order-1", partition_key="shop")
            b'OK'
            >>> [flow.id for flow in parcels.by_root("order-1", partition_key="shop")]
            ['parcel-1']
        """
        return self.client.by_root(root_flow_id, **_lineage_query_options(locals()))

    def by_correlation(
        self,
        correlation_id: str,
        *,
        partition_key: str | bytes | None,
        state: str | None = None,
        count: int | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        rev: bool | None = None,
        attributes: Mapping[str, Any] | None = None,
        terminal_only: bool | None = None,
        include_cold: bool | None = None,
        consistent_projection: bool | None = None,
    ) -> builtins.list[FlowRecord]:
        """List the Flows that you gave the same ``correlation_id``.

        Args:
            correlation_id: Your own id for what belongs together, such as a request id.
            partition_key: The partition to look in. Required: ``ValueError`` without it.
            state: Only Flows in this state. Every state when left out, or with ``"any"``.
            count: At most this many, 1 to 100. 100 when left out.
            from_ms: Only Flows changed at or after this time, in milliseconds since 1970.
            to_ms: Only Flows changed at or before this time.
            rev: ``True`` puts the newest change first. Oldest first when left out.
            attributes: Only Flows with these attributes, as a dict. The type's policy must
                index each name.
            terminal_only: ``True`` finds only Flows that have ended.
            include_cold: Not supported here: ``True`` raises ``ValueError``.
            consistent_projection: Not supported here: ``True`` raises ``ValueError``.

        Returns:
            The Flows. ``[]`` when there are none.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> mails = WorkflowClient(client).workflow(type="mail")
            >>> mails.create("mail-1", correlation_id="basket-7", partition_key="shop")
            b'OK'
            >>> [flow.id for flow in mails.by_correlation("basket-7", partition_key="shop")]
            ['mail-1']
        """
        return self.client.by_correlation(correlation_id, **_lineage_query_options(locals()))

    def info(self, **kwargs: Any) -> dict[Any, Any]:
        """Count this workflow's Flows, by state.

        Args:
            **kwargs: What ``FlowClient.info`` takes, such as ``partition_key``.

        Returns:
            A dict with bytes as keys: ``b"queued"``, ``b"running"``, ``b"completed"``,
            ``b"failed"``, ``b"cancelled"`` and ``b"inflight"``. ``b"queued"`` counts that one
            state only, not every state that waits.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> mails = WorkflowClient(client).workflow(type="mail")
            >>> mails.start("mail-1", partition_key="shop")
            b'OK'
            >>> mails.info(partition_key="shop")[b"queued"]
            1
        """
        return self.client.info(self.type, **kwargs)

    def stuck(self, **kwargs: Any) -> builtins.list[FlowRecord]:
        """List claimed Flows whose lease ran out: their worker probably died.

        Args:
            **kwargs: What ``FlowClient.stuck`` takes. ``partition_key`` is required;
                ``older_than_ms`` leaves out those that ran out more recently.

        Returns:
            The Flows. ``[]`` when there are none, which is what you want to see.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> mails = WorkflowClient(client).workflow(type="mail")
            >>> mails.stuck(partition_key="shop")
            []
        """
        return self.client.stuck(self.type, **kwargs)

    def cancel(self, id: str, **kwargs: Any) -> FlowRecord:
        """End a Flow that is not needed any more.

        Args:
            id: The Flow's id.
            **kwargs: What ``FlowClient.cancel`` takes. ``fencing_token`` is required: 0 for a
                Flow that was never claimed, else the one ``get`` shows.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowNotFoundError: There is no such Flow.
            StaleLeaseError: The fencing token is not the Flow's.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> notify.cancel("notify-1", fencing_token=notify.get("notify-1").fencing_token)
            b'OK'
        """
        return cast(FlowRecord, self.client.cancel(id, **kwargs))

    def rewind(self, id: str, **kwargs: Any) -> FlowRecord:
        """Set an ended Flow back to an earlier moment, so that it runs again from there.

        Args:
            id: The Flow's id.
            **kwargs: What ``FlowClient.rewind`` takes: ``to_event`` (the id of the event to
                go back to, from ``client.history``), ``partition_key`` and others.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowNotFoundError: There is no such Flow.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> notify.worker().run_once().applied
            1
            >>> [(created, _), *_] = client.history("notify-1")
            >>> notify.rewind("notify-1", to_event=created)
            b'OK'
            >>> notify.get("notify-1").state
            'send'
        """
        return cast(FlowRecord, self.client.rewind(id, **kwargs))

    def spawn_children(
        self,
        parent: FlowRecord,
        children: builtins.list[ChildSpec],
        *,
        max_active_ms: int | float | str | None = None,
        **kwargs: Any,
    ) -> Any:
        """Start child Flows and let their parent wait for them.

        In a handler ``ctx.wait_for_children`` is easier.

        Args:
            parent: The parent as you claimed it. Its partition and lease are filled in.
            children: One :class:`ChildSpec` for each. ``child(...)`` makes one of this
                workflow.
            max_active_ms: Give up on a child this many milliseconds after it was created.
            **kwargs: Anything else ``FlowClient.spawn_children`` takes: ``group_id``,
                ``from_state``, ``wait_state``, ``success``, ``failure`` and others.

        Returns:
            ``b"OK"``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FlowAlreadyExistsError: A child's id is taken.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> flows = WorkflowClient(client)
            >>> orders, parcels = flows.workflow(type="order"), flows.workflow(type="parcel")
            >>> order = orders.start_and_claim("order-1", worker="w1", partition_key="shop")
            >>> orders.spawn_children(
            ...     order,
            ...     [parcels.child("parcel-1", payload="3 books")],
            ...     group_id="parcels",
            ...     from_state="running",
            ...     wait_state="packing",
            ...     success="packed",
            ...     failure="needs_help",
            ... )
            b'OK'
        """
        if max_active_ms is not None:
            kwargs["max_active_ms"] = max_active_ms
        kwargs.setdefault("partition_key", parent.partition_key)
        kwargs.setdefault("lease_token", parent.lease_token)
        kwargs.setdefault("fencing_token", parent.fencing_token)
        return self.client.spawn_children(parent.id, children, **kwargs)

    def child(
        self,
        id: str,
        *,
        payload: Any = None,
        partition_key: str | bytes | None = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
    ) -> ChildSpec:
        """Describe a child Flow of this workflow, for ``spawn_children``.

        Args:
            id: The child's id.
            payload: Its input, run through the client's codec.
            partition_key: Leave it out. A child lives in its parent's partition, and the
                server refuses nearly every other name with ``CROSSSLOT``.
            values: Named values to store with it.
            value_refs: Named values given by reference (name to ``ref``).

        Returns:
            A :class:`ChildSpec`. Nothing is sent yet.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> parcels = WorkflowClient(client).workflow(type="parcel")
            >>> parcels.child("parcel-1", payload="3 books").type
            'parcel'
        """
        return ChildSpec(
            id=id,
            type=self.type,
            payload=payload,
            partition_key=partition_key,
            values=values,
            value_refs=value_refs,
        )

    def context(
        self, job: FlowRecord | ClaimedFlow, state_name: str | None = None
    ) -> WorkflowContext:
        """Make the context a handler gets, for example to call one handler in a test.

        Args:
            job: The Flow, claimed.
            state_name: The state whose handler it is for. The state the Flow was claimed from
                when left out.

        Returns:
            A :class:`WorkflowContext`.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> [job] = notify.claim_due("send", worker="mail-1")
            >>> send(notify.context(job))
            'sent'
        """
        return WorkflowContext(
            self,
            job,
            self._logical_state(job) if state_name is None else state_name,
        )

    def handle(self, job: FlowRecord | ClaimedFlow) -> FlowRecord | bytes:
        """Run the handler for one claimed Flow and store its answer.

        Args:
            job: The Flow. It must say what state it was claimed from: ``claim_due`` and
                ``start_and_claim`` of a workflow do, ``FlowClient.claim_flows`` does with
                ``include_state=True``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` when the state has ``return_record=True``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            ValueError: The workflow has no handler for the state.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> [job] = notify.claim_due("send", worker="mail-1")
            >>> notify.handle(job)
            b'OK'
        """
        state_name = self._logical_state(job)
        handler = self._handler_for(state_name)
        ctx = self.context(job, state_name)
        try:
            outcome = self._run_handler_with_context(handler, ctx, state_name, job)
        except Exception as exc:
            return self._handle_exception(job, exc, state_name=state_name)
        if isinstance(outcome, AppliedWorkflowStep):
            if outcome.error is not None:
                raise outcome.error
            if outcome.parked:
                return b"OK"
            if not outcome.has_continuation:
                raise FerricStoreError("applied workflow step lost its handler continuation")
            return self.apply(
                outcome.job,
                cast(Outcome, outcome.continuation),
                state_name=state_name,
            )
        return self.apply(job, outcome, state_name=state_name)

    def handle_batch(
        self, jobs: Sequence[FlowRecord | ClaimedFlow]
    ) -> builtins.list[FlowRecord | bytes]:
        """Run the handlers for claimed Flows of any states, and store the answers together.

        Args:
            jobs: The Flows. Each must say what state it was claimed from.

        Returns:
            One answer for each, in the same order.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> notify.start("notify-1", payload="ann@example.com")
            b'OK'
            >>> jobs = notify.claim_due("send", worker="mail-1", limit=100)
            >>> notify.handle_batch(jobs)
            [b'OK']
        """
        return handle_mixed_state_batch(self, jobs)

    def _job_mutation(
        self,
        job: FlowRecord | ClaimedFlow,
        outcome: Outcome,
    ) -> JobMutation:
        return build_job_mutation(
            job,
            outcome,
            validate_transition=self._validate_transition_policy,
        )

    def apply(
        self,
        job: FlowRecord | ClaimedFlow,
        outcome: Outcome,
        *,
        state_name: str | None = None,
    ) -> FlowRecord | bytes:
        """Store an outcome for a claimed Flow, without calling a handler.

        Args:
            job: The Flow, claimed.
            outcome: What :func:`transition`, :func:`complete`, :func:`retry`, :func:`fail` or
                :func:`release` returned.
            state_name: The state it was claimed from. Read from the Flow when left out.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` when the state has ``return_record=True``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> from ferricstore import WorkflowClient, complete
            >>> mails = WorkflowClient(client).workflow(type="mail", initial_state="send")
            >>> @mails.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> mail = mails.start_and_claim("mail-1", worker="web-1")
            >>> mails.apply(mail, complete(result="sent by the web server itself"))
            b'OK'
        """
        logical_state = self._logical_state(job) if state_name is None else state_name
        return apply_sync_outcome(
            self.client,
            job,
            outcome,
            return_record=self._states[logical_state].return_record,
            validate_transition=self._validate_transition_policy,
        )

    def _validate_transition_policy(self, outcome: Transition) -> None:
        target = self._states.get(outcome.to_state)
        if (
            target is not None
            and target.mode == FlowStateMode.FIFO.value
            and outcome.priority is not None
        ):
            raise ValueError("priority is not supported for fifo state")

    def _apply_uniform_batch(
        self,
        jobs: Sequence[FlowRecord | ClaimedFlow],
        state_name: str,
        outcome: Outcome,
        *,
        materialize: bool = True,
    ) -> builtins.list[FlowRecord | bytes] | int:
        return apply_uniform_batch(
            self,
            jobs,
            state_name,
            outcome,
            materialize=materialize,
        )

    def _run_handler_with_context(
        self,
        handler: Handler,
        ctx: WorkflowContext,
        state_name: str,
        job: FlowRecord | ClaimedFlow,
    ) -> Outcome | AppliedWorkflowStep:
        budget = ctx._state_budget(self._states[state_name].budget)
        try:
            if budget is not None:
                budget.__enter__()
            outcome = handler(ctx)
            if budget is not None:
                budget.commit()
        except BaseException as exc:
            cleanup_error: BaseException | None = None
            if budget is not None and budget.is_open:
                try:
                    budget.release()
                except BaseException as cleanup:
                    cleanup_error = cleanup
            if cleanup_error is not None:
                try:
                    raise_primary_with_cleanup(exc, exc.__traceback__, cleanup_error)
                except BaseException as preserved:
                    exc = preserved
            if not isinstance(exc, Exception):
                raise exc
            if ctx._applied_step is not None:
                return AppliedWorkflowStep(
                    ctx._applied_step.job,
                    ctx._applied_step.result,
                    exc,
                    ctx._applied_step.uncertain,
                )
            outcome = self._exception_outcome(job, exc, state_name=state_name)
            return self._merge_governance_attributes(outcome, ctx._governance_attributes)
        if ctx._applied_step is not None:
            if ctx._applied_step.parked:
                return parked_step(ctx._applied_step, outcome)
            return replace(
                ctx._applied_step,
                continuation=self._merge_governance_attributes(
                    outcome,
                    ctx._governance_attributes,
                ),
                has_continuation=True,
            )
        return self._merge_governance_attributes(outcome, ctx._governance_attributes)

    @staticmethod
    def _merge_governance_attributes(outcome: Any, attributes: dict[str, Any]) -> Outcome:
        if not isinstance(outcome, (Transition, Complete, Retry, Fail, Release)):
            outcome = complete(result=outcome)
        if not attributes or isinstance(outcome, Release):
            return cast(Outcome, outcome)
        merged = dict(outcome.attributes_merge or {})
        merged.update(attributes)
        return cast(Outcome, replace(outcome, attributes_merge=merged))

    def _exception_outcome(
        self,
        job: FlowRecord | ClaimedFlow,
        exc: Exception,
        *,
        state_name: str,
    ) -> Outcome:
        config = self._states[state_name]
        if config.on_error == "raise":
            raise from_handler(exc)
        if config.on_error == "fail":
            return Fail(error=str(exc))
        return Retry(error=str(exc))

    def _handle_exception(
        self,
        job: FlowRecord | ClaimedFlow,
        exc: Exception,
        *,
        state_name: str | None = None,
    ) -> FlowRecord | bytes:
        logical_state = self._logical_state(job) if state_name is None else state_name
        return self.apply(
            job,
            self._exception_outcome(job, exc, state_name=logical_state),
            state_name=logical_state,
        )

    @staticmethod
    def _logical_state(job: FlowRecord | ClaimedFlow) -> str:
        return job.run_state or job.state

    @staticmethod
    def _uniform_partition_key(
        jobs: Sequence[FlowRecord | ClaimedFlow],
    ) -> str | bytes | None:
        first = jobs[0].partition_key
        if first is not None and all(job.partition_key == first for job in jobs):
            return first
        return None

    @staticmethod
    def _uniform_current_state(jobs: Sequence[FlowRecord | ClaimedFlow]) -> str | None:
        first = jobs[0].state
        if all(job.state == first for job in jobs):
            return first
        return None

    @staticmethod
    def _batch_response_list(
        response: Any,
        count: int,
        *,
        operation: str = "Flow many command",
    ) -> builtins.list[FlowRecord | bytes]:
        return cast(
            builtins.list[FlowRecord | bytes],
            validate_many_result(response, count, operation=operation),
        )

    def _serves(self, state_name: str, asked: str | None) -> bool:
        """Whether a claim for ``asked`` brought what the handler of the state needs."""
        config = self._states.get(state_name)
        return config is not None and (asked is None or claims_same(config, self._states[asked]))

    def _put_back_others(
        self, jobs: Sequence[FlowRecord | ClaimedFlow], asked: str
    ) -> dict[str, builtins.list[FlowRecord | ClaimedFlow]]:
        """Put back the Flows that do not go on here, and return the others by state."""
        routed = route_jobs(jobs, asked, lambda state: self._serves(state, asked))
        put_back(self.client, routed.elsewhere)
        return routed.here

    def _discover_state_handlers(
        self,
    ) -> tuple[dict[str, StateConfig], dict[str, Handler]]:
        states: dict[str, StateConfig] = {}
        handlers: dict[str, Handler] = {}
        visible_members = dict(vars(self))
        for owner in type(self).__mro__:
            for name, descriptor in vars(owner).items():
                visible_members.setdefault(name, descriptor)

        for name, descriptor in visible_members.items():
            target = getattr(descriptor, "__func__", descriptor)
            config = getattr(target, "__ferric_state__", None)
            if isinstance(config, StateConfig):
                if config.name in states:
                    raise ValueError(f"duplicate workflow state: {config.name!r}")
                member = getattr(self, name)
                states[config.name] = config
                handlers[config.name] = member
        return states, handlers

    def lease_ms(self, state_name: str) -> int:
        """Tell how long a worker holds a Flow of a state, in milliseconds.

        The state's own ``lease_ms`` counts first, then the ``worker_config``'s, then
        30 seconds.

        Args:
            state_name: The state. It must have a handler.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> videos = WorkflowClient(client).workflow(type="video", initial_state="encode")
            >>> @videos.state("encode", lease_ms=60_000)
            ... def encode(ctx):
            ...     return "done"
            >>> videos.lease_ms("encode")
            60000
        """
        config = self.worker_config
        return (
            self._states[state_name].lease_ms
            or (config.lease_ms if config is not None else None)
            or _DEFAULT_LEASE_MS
        )

    def _handler_for(self, state_name: str) -> Handler:
        handler = self._handlers.get(state_name)
        if handler is not None:
            return handler
        raise FerricStoreError(f"no handler for state {state_name!r}")


class FlowWorkflow(Workflow):
    """One type of Flow and the handlers for its states, made by ``WorkflowClient.workflow``.

    Add a handler for each state, start Flows with ``start``, and run ``worker()``.

    A handler gets a :class:`WorkflowContext`. It returns what happens next:
    :func:`transition`, :func:`complete`, :func:`retry`, :func:`fail` or :func:`release`.
    Any other value, ``None`` too, completes the Flow with that value as its result. An
    exception means another attempt, unless ``exception_policy`` says otherwise.

    Example:
        >>> from ferricstore import WorkflowClient, complete, transition
        >>> flows = WorkflowClient.from_url("ferric://127.0.0.1:6388")
        >>> orders = flows.workflow(type="order", initial_state="charge")
        >>> @orders.state("charge", exception_policy="fail")
        ... def charge(ctx):
        ...     return transition("ship")
        >>> @orders.state("ship")
        ... def ship(ctx):
        ...     return complete(result="on its way")
        >>> orders.start("order-1", payload="3 books")
        b'OK'
        >>> worker = orders.worker()
        >>> [worker.run_once().applied, worker.run_once().applied]
        [1, 1]
        >>> flows.close()
    """

    def __init__(
        self,
        client: FlowClient | str,
        *,
        claim_client: FlowClient | str | None = None,
        type: str,
        initial_state: str = "queued",
        partition_by: Sequence[str] = (),
        retry_policy: RetryPolicy | None = None,
        worker_config: WorkerConfig | None = None,
        value_config: ValueConfig | None = None,
    ) -> None:
        """Make a workflow. ``WorkflowClient.workflow(...)`` is usually easier.

        Args:
            client: The client to send with, or an address.
            claim_client: Another client, or an address, for the workers' claims.
            type: The type of Flow that belongs to this workflow.
            initial_state: The state a new Flow starts in.
            partition_by: Names of facts that decide the partition, such as
                ``("customer",)``. Pass ``customer="ann"`` when you start a Flow: all Flows of
                that customer then share a partition, so they can be found together and can
                share values.
            retry_policy: How to retry, for ``install_policy``.
            worker_config: Settings for all its workers. See :class:`WorkerConfig`.
            value_config: How handlers read named values. See :class:`ValueConfig`.
        """
        resolved_partition_by = validate_string_sequence(partition_by, name="partition_by")
        command_pool_size, claim_pool_size = resolve_worker_connection_counts(
            worker_config=worker_config,
            default_workers=1,
        )
        command_max_connections = (
            1
            if worker_config is None or worker_config.command_connections is None
            else command_pool_size
        )
        with contextlib.ExitStack() as rollback:
            self._owns_client = isinstance(client, str)
            self.client = (
                FlowClient.from_url(client, max_connections=command_max_connections)
                if isinstance(client, str)
                else client
            )
            if self._owns_client:
                rollback.callback(_close_resource_safely, self.client)
            if claim_client is None:
                self.claim_client = (
                    FlowClient.from_url(client, max_connections=claim_pool_size)
                    if isinstance(client, str)
                    else self.client
                )
                self._owns_claim_client = isinstance(client, str)
            else:
                self.claim_client = (
                    FlowClient.from_url(claim_client, max_connections=claim_pool_size)
                    if isinstance(claim_client, str)
                    else claim_client
                )
                self._owns_claim_client = isinstance(claim_client, str)
            if self._owns_claim_client and self.claim_client is not self.client:
                rollback.callback(_close_resource_safely, self.claim_client)
            rollback.pop_all()
        self.type = type
        self.initial_state = initial_state
        self.partition_by = resolved_partition_by
        self.retry_policy = retry_policy
        self.worker_config = worker_config
        self.value_config = value_config or ValueConfig()
        self._states: dict[str, StateConfig] = {}
        self._handlers: dict[str, Handler] = {}
        self._close_coordinator = SyncCloseCoordinator()

    def close(self) -> None:
        """Close the connections this workflow opened from an address.

        A client you passed in stays open. Stop the workers first.

        Example:
            >>> from ferricstore import FlowWorkflow
            >>> orders = FlowWorkflow("ferric://127.0.0.1:6388", type="order")
            >>> orders.close()
        """
        self._close_coordinator.run(self._close_owned_clients)

    def _close_owned_clients(self) -> None:
        resources: list[Callable[[], Any]] = []
        if self._owns_claim_client and self.claim_client is not self.client:

            def close_claim_client() -> None:
                self.claim_client.close()
                self._owns_claim_client = False

            resources.append(close_claim_client)
        if self._owns_client:

            def close_client() -> None:
                self.client.close()
                self._owns_client = False

            resources.append(close_client)
        close_resources_sync(resources)

    def state(
        self,
        name: str,
        *,
        mode: FlowStateMode | str | None = None,
        lease_ms: int | None = None,
        claim_payload: bool = True,
        claim_record: bool = True,
        claim_values: builtins.list[str] | None = None,
        value_max_bytes: int | None = None,
        exception_policy: ExceptionPolicy | str | None = None,
        on_error: ExceptionPolicy | str | None = None,
        retry_policy: RetryPolicy | None = None,
        retry: RetryPolicy | None = None,
        return_record: bool = False,
        budget: BudgetPolicy | None = None,
    ) -> Callable[[_HandlerT], _HandlerT]:
        """Make a function the handler of a state. Use it as a decorator.

        Args:
            name: The state.
            mode: ``"fifo"`` works the Flows of a partition one after the other, for example
                the events of one customer. ``"parallel"`` is the default. The server gets
                it with ``install_policy``.
            lease_ms: How long a worker holds a Flow, in milliseconds. It renews the lease
                while the handler runs, so this is how soon another worker takes over after
                a crash. The ``worker_config`` decides when left out, else 30 seconds.
            claim_payload: ``False`` leaves the payload out, when the handler does not need
                it.
            claim_record: ``False`` gives the handler a :class:`ClaimedFlow` instead of the
                whole :class:`FlowRecord`, which costs less.
            claim_values: Names of the named values to load with each Flow. Others are
                fetched when the handler calls ``ctx.value``.
            value_max_bytes: Leave out a named value larger than this many bytes;
                ``ctx.value`` then gives a dict with its ``value_size``. ferricstore2 up to
                0.2.13 sends every value whole.
            exception_policy: What to do when the handler raises: ``"retry"`` (the default)
                tries the Flow again later, ``"fail"`` ends it, ``"raise"`` lets the error out
                of the worker. See :class:`ExceptionPolicy`.
            on_error: The older name of ``exception_policy``. Give only one of the two.
            retry_policy: How to retry work of this state. The server gets it with
                ``install_policy``.
            retry: The same thing under a shorter name. Give only one of the two.
            return_record: ``True`` makes ``run_once`` return the Flows after the change,
                at the cost of one more read for each.
            budget: A spending limit the worker keeps for this state. See
                :class:`BudgetPolicy`.

        Returns:
            The decorator. It returns the function unchanged.

        Raises:
            ValueError: The state has a handler already, both names of a pair were given, or a
                setting is out of range.

        Example:
            An encoder that needs up to ten minutes and must not run twice:

            >>> from ferricstore import WorkflowClient
            >>> videos = WorkflowClient(client).workflow(type="video", initial_state="encode")
            >>> @videos.state("encode", lease_ms=600_000, exception_policy="fail")
            ... def encode(ctx):
            ...     return ctx.payload.decode() + ".mp4"
            >>> videos.start("video-1", payload="holiday")
            b'OK'
            >>> videos.worker().run_once().applied
            1
        """

        def decorate(fn: _HandlerT) -> _HandlerT:
            if name in self._states:
                raise ValueError(f"duplicate workflow state: {name!r}")
            handler = state(
                name,
                mode=mode,
                lease_ms=lease_ms,
                claim_payload=claim_payload,
                claim_record=claim_record,
                claim_values=claim_values,
                value_max_bytes=(
                    value_max_bytes
                    if value_max_bytes is not None
                    else self.value_config.value_max_bytes
                ),
                exception_policy=(
                    exception_policy
                    if exception_policy is not None
                    or on_error is not None
                    or self.worker_config is None
                    else self.worker_config.exception_policy
                ),
                on_error=on_error,
                retry_policy=retry_policy,
                retry=retry,
                return_record=return_record,
                budget=budget,
            )(fn)
            config = cast(Any, handler).__ferric_state__
            self._states[config.name] = config
            self._handlers[config.name] = handler
            return handler

        return decorate

    def on(
        self,
        name: str,
        **kwargs: Any,
    ) -> Callable[[_HandlerT], _HandlerT]:
        """The same as ``state``.

        Args:
            name: The state.
            **kwargs: What ``state`` takes.

        Returns:
            The decorator.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> orders = WorkflowClient(client).workflow(type="order", initial_state="charge")
            >>> @orders.on("charge")
            ... def charge(ctx):
            ...     return "paid"
        """
        return self.state(name, **kwargs)

    def start(
        self,
        id: str,
        *,
        payload: Any = None,
        max_active_ms: int | float | str | None = None,
        **attrs: Any,
    ) -> FlowRecord | bytes:
        """Start a new Flow of this workflow.

        Args:
            id: The Flow's id. Choose one that names the work, such as ``"order-42"``: the
                same id again is refused, so a call you repeat does not start it twice.
            payload: The input for the handlers, run through the client's codec.
            max_active_ms: Give up on it this many milliseconds from now, or
                ``"infinity"``.
            **attrs: The facts named in ``partition_by``, and anything else
                ``FlowClient.enqueue`` takes, such as ``partition_key``, ``run_at_ms``,
                ``priority``, ``attributes`` or ``correlation_id``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowAlreadyExistsError: There is a Flow with this id.
            KeyError: A fact named in ``partition_by`` is missing.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> orders = WorkflowClient(client).workflow(type="order", initial_state="charge")
            >>> orders.start("order-1", payload="3 books", attributes={"country": "nl"})
            b'OK'
        """
        return self.enqueue(
            id,
            payload=payload,
            max_active_ms=max_active_ms,
            **attrs,
        )


_WORKFLOW_CLIENT_EXPORTS = frozenset({"WorkflowClient"})


def __getattr__(name: str) -> Any:
    """Load a name when it is first used, so that importing the module stays fast."""
    if name not in _WORKFLOW_CLIENT_EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    from ferricstore import workflow_client

    return getattr(workflow_client, name)


def __dir__() -> list[str]:
    """List every name the module offers, also those that are not loaded yet."""
    return sorted(set(globals()) | _WORKFLOW_CLIENT_EXPORTS)
