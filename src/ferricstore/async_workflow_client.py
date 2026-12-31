"""Make workflows: Flows that go through several states, with a handler for each."""

from __future__ import annotations

import sys
from collections.abc import Awaitable, Callable, Sequence
from typing import TYPE_CHECKING, Any

from ferricstore.async_client_core import AsyncFlowClient
from ferricstore.async_ownership import (
    resolve_async_client_pair,
    rollback_async_resources,
)
from ferricstore.async_queue_runtime import _client_from
from ferricstore.lifecycle_core import AsyncCloseCoordinator, close_resources_async
from ferricstore.policy_args import _ARCHIVE_UNSET, _ArchiveUnset
from ferricstore.policy_types import PolicySnapshot, build_install_policy_kwargs
from ferricstore.retry_policy import RetryPolicy
from ferricstore.types import (
    FlowStatePolicyLike,
    ValueConfig,
    WorkerConfig,
    resolve_worker_connection_counts,
)

if TYPE_CHECKING:
    from ferricstore.async_workflow_runtime import AsyncWorkflow


def _default_value_config() -> ValueConfig:
    """Honor the canonical runtime module's injectable compatibility seam."""
    runtime = sys.modules.get("ferricstore.async_workflow_runtime")
    factory = getattr(runtime, "ValueConfig", ValueConfig) if runtime is not None else ValueConfig
    return factory()


class AsyncWorkflowClient:
    """A client that makes workflows.

    Use a workflow when work has steps, such as charge, pack and ship: each step gets
    its own handler, attempts and lease, and a crash goes on from the last step that was
    stored. For work with one step a :class:`AsyncQueueClient` is enough.

    Everything the :class:`AsyncFlowClient` can do is here too: ``flows.get(...)`` is
    passed on.

    Example:
        >>> from ferricstore import AsyncWorkflowClient, complete, transition
        >>> flows = AsyncWorkflowClient.from_url("ferric://127.0.0.1:6388")
        >>> orders = flows.workflow(type="order", initial_state="charge", states=["charge", "ship"])
        >>> @orders.state("charge")
        ... async def charge(ctx):
        ...     return transition("ship")
        >>> @orders.state("ship")
        ... async def ship(ctx):
        ...     return complete(result="on its way")
        >>> await orders.start_flow("order-1", payload="3 books")
        b'OK'
        >>> result = await orders.run_once()  # charge
        >>> result = await orders.run_once()  # ship
        >>> (await flows.get("order-1")).state
        'completed'
        >>> await flows.close()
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
        """Make a workflow client from a client you have. Use ``from_url`` for an address.

        Args:
            client: A :class:`AsyncFlowClient`, or an address.
            claim_client: Another one for the workers' claims, so that a claim that waits
                for work does not hold up the rest.
            retry_policy: How to retry, for every workflow made here.
            worker_config: Settings for all workers made here. See :class:`WorkerConfig`.
            value_config: How handlers read named values. See :class:`ValueConfig`.
        """
        resolved_value_config = (
            value_config if value_config is not None else _default_value_config()
        )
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
    ) -> AsyncWorkflowClient:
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
                :class:`AsyncProtocolAdapter`. For ``http://`` see
                :class:`AsyncHttpAdapter`.

        Returns:
            The client.

        Example:
            Dicts as payloads, and a minute of patience for the server:

            >>> from ferricstore import AsyncWorkflowClient, JsonCodec
            >>> flows = AsyncWorkflowClient.from_url(
            ...     "ferric://127.0.0.1:6388", codec=JsonCodec(), timeout=60
            ... )
            >>> orders = flows.workflow(type="order", states=["queued"])
            >>> await orders.start_flow("order-1", payload={"books": 3})
            b'OK'
            >>> await flows.close()
        """
        resolved_value_config = (
            value_config if value_config is not None else _default_value_config()
        )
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
            raise RuntimeError("workflow client is closed")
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

    def workflow(
        self,
        *,
        type: str,
        states: Sequence[str] | None = None,
        initial_state: str | None = None,
        partition_by: Sequence[str] = (),
        retry_policy: RetryPolicy | None = None,
        worker_config: WorkerConfig | None = None,
        value_config: ValueConfig | None = None,
        **kwargs: Any,
    ) -> AsyncWorkflow:
        """Make a workflow: one type of Flow, and the handlers for its states.

        Nothing is sent to the server. Add a handler for each state with ``@workflow.state``.

        ``python -m ferricstore.check .`` reads your code and finds states without a handler,
        forgotten returns and Flows that never end, before you run it.

        Args:
            type: The type of Flow that belongs to this workflow.
            states: The states that get a handler. ``[initial_state]`` when left out.
            initial_state: The state a new Flow starts in, one of ``states``. When left out
                ``"queued"``, or the first of ``states`` when that is not among them.
            partition_by: Names of facts that decide the partition, such as
                ``("customer",)``. Pass ``customer="ann"`` when you start a Flow: all Flows of
                that customer then share a partition, so they can be found together and can
                share values.
            retry_policy: How to retry. The client's when left out.
            worker_config: Settings for all its workers. See :class:`WorkerConfig`.
            value_config: How handlers read named values. See :class:`ValueConfig`.
            **kwargs: Settings for the workers, such as ``workers=4`` or ``block_ms=5_000``.
                See :class:`AsyncWorkflow`.

        Returns:
            An :class:`AsyncWorkflow`, which is the worker as well.

        Raises:
            ValueError: ``initial_state`` is not one of ``states``, or a setting is out of
                range.

        Example:
            Four claim loops that wait at the server for work:

            >>> from ferricstore import AsyncWorkflowClient
            >>> flows = AsyncWorkflowClient(client)
            >>> orders = flows.workflow(
            ...     type="order",
            ...     states=["charge", "ship"],
            ...     initial_state="charge",
            ...     workers=4,
            ...     block_ms=5_000,
            ... )
            >>> await orders.start_flow("order-1", payload="3 books")
            b'OK'
        """
        from ferricstore.async_queue_runtime import ASYNC_WORKFLOW_CONFIG_KEYS
        from ferricstore.async_workflow_runtime import AsyncWorkflow

        resolved_worker_config = worker_config if worker_config is not None else self.worker_config
        workflow_kwargs = (
            resolved_worker_config.to_kwargs(ASYNC_WORKFLOW_CONFIG_KEYS)
            if resolved_worker_config is not None
            else {}
        )
        workflow_kwargs.update(kwargs)
        if initial_state is None and (states is None or "queued" in states):
            initial_state = "queued"
        return AsyncWorkflow(
            self.flow,
            claim_client=self._claim_flow_for_worker_config(resolved_worker_config),
            type=type,
            states=states,
            initial_state=initial_state,
            partition_by=partition_by,
            retry_policy=retry_policy if retry_policy is not None else self.retry_policy,
            value_config=value_config if value_config is not None else self.value_config,
            _producer_url=self._url,
            _producer_url_kwargs=self._base_url_kwargs,
            **workflow_kwargs,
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
            >>> from ferricstore import RetryPolicy, AsyncWorkflowClient
            >>> flows = AsyncWorkflowClient(client)
            >>> policy = await flows.install_policy(
            ...     "order", retry_policy=RetryPolicy(max_retries=5)
            ... )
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
        return await self.flow.install_policy(type, **kwargs)

    async def close(self) -> None:
        """Close the connections this client opened.

        A client you passed in stays open: close it yourself. Stop the workers first.

        Example:
            >>> from ferricstore import AsyncWorkflowClient
            >>> flows = AsyncWorkflowClient.from_url("ferric://127.0.0.1:6388")
            >>> await flows.close()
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
        """Pass every other name on to the :class:`AsyncFlowClient` it sends with."""
        return getattr(self.flow, name)


__all__ = ["AsyncWorkflowClient"]
