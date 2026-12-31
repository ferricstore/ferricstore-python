"""Make workflows: Flows that go through several states, with a handler for each."""

from __future__ import annotations

import builtins
import contextlib
import threading
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any

from ferricstore.client_core import FlowClient
from ferricstore.lifecycle_core import SyncCloseCoordinator, close_resources_sync
from ferricstore.policy_args import _ARCHIVE_UNSET, _ArchiveUnset
from ferricstore.policy_types import PolicySnapshot, build_install_policy_kwargs
from ferricstore.retry_policy import RetryPolicy
from ferricstore.types import (
    FlowStatePolicyLike,
    ValueConfig,
    WorkerConfig,
    resolve_worker_connection_counts,
)
from ferricstore.workflow_models import _close_resource_safely

if TYPE_CHECKING:
    from ferricstore.workflow_runtime import FlowWorkflow


class WorkflowClient:
    """A client that makes workflows.

    Use a workflow when work has steps, such as charge, pack and ship: each step gets
    its own handler, attempts and lease, and a crash goes on from the last step that was
    stored. For work with one step a :class:`QueueClient` is enough.

    Everything the :class:`FlowClient` can do is here too: ``flows.get(...)`` is
    passed on.

    Example:
        >>> from ferricstore import WorkflowClient, complete, transition
        >>> flows = WorkflowClient.from_url("ferric://127.0.0.1:6388")
        >>> orders = flows.workflow(type="order", initial_state="charge")
        >>> @orders.state("charge")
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
        >>> flows.get("order-1").state
        'completed'
        >>> flows.close()
    """

    def __init__(
        self,
        client: FlowClient | str,
        *,
        claim_client: FlowClient | str | None = None,
        retry_policy: RetryPolicy | None = None,
        worker_config: WorkerConfig | None = None,
        value_config: ValueConfig | None = None,
        _owns_clients: bool = False,
    ) -> None:
        """Make a workflow client from a client you have. Use ``from_url`` for an address.

        Args:
            client: A :class:`FlowClient`, or an address.
            claim_client: Another one for the workers' claims, so that a claim that waits
                for work does not hold up the rest.
            retry_policy: How to retry, for every workflow made here.
            worker_config: Settings for all workers made here. See :class:`WorkerConfig`.
            value_config: How handlers read named values. See :class:`ValueConfig`.
        """
        command_pool_size, claim_pool_size = resolve_worker_connection_counts(
            worker_config=worker_config,
            default_workers=1,
        )
        command_max_connections = (
            1
            if isinstance(client, str)
            and (worker_config is None or worker_config.command_connections is None)
            else command_pool_size
        )
        self._url = client if isinstance(client, str) else None
        self._base_url_kwargs: dict[str, Any] = {}
        self._claim_client_explicit = claim_client is not None
        self._owned_extra_claim_flows: builtins.list[FlowClient] = []
        self._claim_flows_by_size: dict[int, FlowClient] = {}
        self._claim_pool_lock = threading.Lock()
        self._claim_pool_size = claim_pool_size
        with contextlib.ExitStack() as rollback:
            self.flow = (
                FlowClient.from_url(client, max_connections=command_max_connections)
                if isinstance(client, str)
                else client
            )
            owns_flow = _owns_clients or isinstance(client, str)
            if owns_flow:
                rollback.callback(_close_resource_safely, self.flow)
            if claim_client is None:
                self.claim_flow = (
                    FlowClient.from_url(client, max_connections=claim_pool_size)
                    if isinstance(client, str)
                    else self.flow
                )
            else:
                self.claim_flow = (
                    FlowClient.from_url(claim_client, max_connections=claim_pool_size)
                    if isinstance(claim_client, str)
                    else claim_client
                )
            owns_claim_flow = self.claim_flow is not self.flow and (
                _owns_clients or isinstance(client, str) or isinstance(claim_client, str)
            )
            if owns_claim_flow:
                rollback.callback(_close_resource_safely, self.claim_flow)
            rollback.pop_all()
        self.retry_policy = retry_policy
        self.worker_config = worker_config
        self.value_config = value_config or ValueConfig()
        self._owns_flow = owns_flow
        self._owns_claim_flow = owns_claim_flow
        self._close_coordinator = SyncCloseCoordinator()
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
    ) -> WorkflowClient:
        """Connect to a server and make a workflow client.

        Close it when you are done: it owns its connections.

        Args:
            url: Where the server is, such as ``"ferric://127.0.0.1:6388"``.
            retry_policy: How to retry, for every workflow made here.
            worker_config: Settings for all workers made here. See :class:`WorkerConfig`.
            value_config: How handlers read named values. See :class:`ValueConfig`.
            **kwargs: How to connect. For ``ferric://`` the usual ones are ``timeout``
                (seconds to wait for an answer, 30), ``max_connections`` (1), ``username``
                and ``password``, and ``ssl_context``; all are listed at
                :class:`ProtocolAdapter`. For ``http://`` see
                :class:`HttpAdapter`.

        Returns:
            The client.

        Example:
            Dicts as payloads, and a minute of patience for the server:

            >>> from ferricstore import WorkflowClient, JsonCodec
            >>> flows = WorkflowClient.from_url(
            ...     "ferric://127.0.0.1:6388", codec=JsonCodec(), timeout=60
            ... )
            >>> orders = flows.workflow(type="order")
            >>> orders.start("order-1", payload={"books": 3})
            b'OK'
            >>> flows.close()
        """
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
        with contextlib.ExitStack() as rollback:
            flow = FlowClient.from_url(url, **command_kwargs)
            rollback.callback(_close_resource_safely, flow)
            claim_flow = FlowClient.from_url(url, **claim_kwargs)
            rollback.callback(_close_resource_safely, claim_flow)
            instance = cls(
                flow,
                claim_client=claim_flow,
                retry_policy=retry_policy,
                worker_config=worker_config,
                value_config=value_config,
                _owns_clients=True,
            )
            rollback.pop_all()
        instance._url = url
        instance._base_url_kwargs = dict(kwargs)
        instance._claim_client_explicit = False
        instance._claim_pool_size = claim_pool_size
        instance._claim_flows_by_size = {claim_pool_size: instance.claim_flow}
        return instance

    def _claim_flow_for_worker_config(
        self,
        worker_config: WorkerConfig | None,
    ) -> FlowClient:
        def resolve_claim_flow() -> FlowClient:
            with self._claim_pool_lock:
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
                claim_flow = FlowClient.from_url(self._url, **claim_kwargs)
                self._claim_flows_by_size[claim_pool_size] = claim_flow
                self._owned_extra_claim_flows.append(claim_flow)
                return claim_flow

        return self._close_coordinator.run_while_open(
            resolve_claim_flow,
            closed_message="workflow client is closed",
        )

    def workflow(
        self,
        *,
        type: str,
        initial_state: str = "queued",
        partition_by: Sequence[str] = (),
        retry_policy: RetryPolicy | None = None,
        worker_config: WorkerConfig | None = None,
        value_config: ValueConfig | None = None,
    ) -> FlowWorkflow:
        """Make a workflow: one type of Flow, and the handlers for its states.

        Nothing is sent to the server. Add a handler for each state with ``@workflow.state``.

        ``python -m ferricstore.check .`` reads your code and finds states without a handler,
        forgotten returns and Flows that never end, before you run it.

        Args:
            type: The type of Flow that belongs to this workflow.
            initial_state: The state a new Flow starts in.
            partition_by: Names of facts that decide the partition, such as
                ``("customer",)``. Pass ``customer="ann"`` when you start a Flow: all Flows of
                that customer then share a partition, so they can be found together and can
                share values.
            retry_policy: How to retry. The client's when left out.
            worker_config: Settings for all its workers. See :class:`WorkerConfig`.
            value_config: How handlers read named values. See :class:`ValueConfig`.

        Returns:
            A :class:`FlowWorkflow`.

        Example:
            Find all orders of one customer at once:

            >>> from ferricstore import WorkflowClient
            >>> flows = WorkflowClient(client)
            >>> orders = flows.workflow(
            ...     type="order", initial_state="charge", partition_by=["customer"]
            ... )
            >>> orders.start("order-1", customer="ann")
            b'OK'
            >>> of_ann = orders.partition_key({"customer": "ann"})
            >>> [order.id for order in orders.list(state="charge", partition_key=of_ann)]
            ['order-1']
        """
        from ferricstore.workflow_runtime import FlowWorkflow

        resolved_worker_config = worker_config if worker_config is not None else self.worker_config
        return FlowWorkflow(
            self.flow,
            claim_client=self._claim_flow_for_worker_config(resolved_worker_config),
            type=type,
            initial_state=initial_state,
            partition_by=partition_by,
            retry_policy=retry_policy if retry_policy is not None else self.retry_policy,
            worker_config=resolved_worker_config,
            value_config=value_config if value_config is not None else self.value_config,
        )

    def install_policy(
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
        replace: bool = True,
        expected_generation: int | None = None,
    ) -> PolicySnapshot:
        """Tell the server how to treat Flows of a type: attempts, waits, limits.

        A workflow has its own ``install_policy``, which also sends what you gave to
        ``@workflow.state``. Call one of them once when your program starts.

        Args:
            type: The type of Flow.
            retry_policy: How to retry failed work of this type. The client's when left out.
            retry: The same thing under a shorter name. Give only one of the two.
            states: Settings for single states: a :class:`FlowStatePolicy` for each name.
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

        Example:
            >>> from ferricstore import RetryPolicy, WorkflowClient
            >>> flows = WorkflowClient(client)
            >>> policy = flows.install_policy("order", retry_policy=RetryPolicy(max_retries=5))
            >>> policy.retry["max_retries"]
            5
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
        return self.flow.install_policy(type, **kwargs)

    def __getattr__(self, name: str) -> Any:
        """Pass every other name on to the :class:`FlowClient` it sends with."""
        return getattr(self.flow, name)

    def close(self) -> None:
        """Close the connections this client opened.

        A client you passed in stays open: close it yourself. Stop the workers first.

        Example:
            >>> from ferricstore import WorkflowClient
            >>> flows = WorkflowClient.from_url("ferric://127.0.0.1:6388")
            >>> flows.close()
        """
        self._close_coordinator.run(self._close_owned_clients)

    def _close_owned_clients(self) -> None:
        extra_claim_flows = tuple(self._owned_extra_claim_flows)
        self._claim_flows_by_size.clear()
        resources: list[Callable[[], Any]] = []
        for extra_claim_flow in extra_claim_flows:

            def close_extra_claim_flow(flow: FlowClient = extra_claim_flow) -> None:
                flow.close()
                self._owned_extra_claim_flows[:] = [
                    candidate
                    for candidate in self._owned_extra_claim_flows
                    if candidate is not flow
                ]

            resources.append(close_extra_claim_flow)
        if self._owns_claim_flow and self.claim_flow is not self.flow:

            def close_claim_flow() -> None:
                self.claim_flow.close()
                self._owns_claim_flow = False

            resources.append(close_claim_flow)
        if self._owns_flow:

            def close_flow() -> None:
                self.flow.close()
                self._owns_flow = False

            resources.append(close_flow)
        close_resources_sync(resources)


__all__ = ["WorkflowClient"]
