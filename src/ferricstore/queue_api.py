"""Queues: Flows with one state, and workers that run a handler for each."""

from __future__ import annotations

import contextlib
import threading
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any

from ferricstore.client_core import FlowClient
from ferricstore.lifecycle_core import SyncCloseCoordinator, close_resources_sync
from ferricstore.policy_args import _ARCHIVE_UNSET, _ArchiveUnset
from ferricstore.policy_types import PolicySnapshot, build_install_policy_kwargs
from ferricstore.producer_commands import create_items
from ferricstore.retry_policy import RetryPolicy
from ferricstore.types import (
    CreateItem,
    FlowRecord,
    FlowStatePolicyLike,
    ValueConfig,
    WorkerConfig,
    resolve_worker_connection_counts,
)

if TYPE_CHECKING:
    from ferricstore.worker import QueueFlowWorker


def _close_resource_safely(resource: Any) -> None:
    with contextlib.suppress(BaseException):
        resource.close()


class Queue:
    """One type of work: put it in here, and make workers for it here.

    Made by ``QueueClient.queue(...)``.

    Example:
        Send e-mails in the background, so that a web page does not wait for them:

        >>> from ferricstore import QueueClient
        >>> queues = QueueClient.from_url("ferric://127.0.0.1:6388")
        >>> emails = queues.queue(type="email")
        >>> emails.enqueue("welcome-ann", payload="ann@example.com")
        b'OK'
        >>> def send(job):
        ...     print("sending to", job.payload.decode())
        >>> worker = emails.worker()
        >>> worker.run_once(send).completed
        sending to ann@example.com
        1
        >>> worker.close()
        >>> queues.close()
    """

    def __init__(
        self,
        client: FlowClient,
        *,
        claim_client: FlowClient | None = None,
        type: str,
        state: str = "queued",
        retry_policy: RetryPolicy | None = None,
        worker_config: WorkerConfig | None = None,
        value_config: ValueConfig | None = None,
    ) -> None:
        """Make a queue over a client you already have. Usually ``client.queue(...)`` is easier.

        Args:
            client: The client to send with.
            claim_client: Another client for the workers' claims.
            type: The type of Flow that belongs to this queue.
            state: The state its Flows wait in.
            retry_policy: How to retry, for ``install_policy``.
            worker_config: Settings for the workers made here.
            value_config: How handlers read named values.
        """
        self.client = client
        self.claim_client = claim_client if claim_client is not None else client
        self.type = type
        self.state = state
        self.retry_policy = retry_policy
        self.worker_config = worker_config
        self.value_config = value_config or ValueConfig()

    def enqueue(
        self,
        id: str,
        *,
        payload: Any = None,
        max_active_ms: int | float | str | None = None,
        **attrs: Any,
    ) -> FlowRecord | bytes:
        """Put one piece of work in the queue.

        Args:
            id: The Flow's id. Choose one that names the work, such as
                ``"invoice-42"``: the same id again is refused, so a call you repeat does
                not do the work twice.
            payload: The input for the handler, run through the client's codec.
            max_active_ms: Give up on it this many milliseconds from now, or
                ``"infinity"``.
            **attrs: Anything else ``create`` takes, such as ``partition_key``,
                ``run_at_ms``, ``priority`` or ``idempotent``.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowAlreadyExistsError: There is a Flow with this id. With
                ``idempotent=True`` one with the same content is accepted.

        Example:
            Remind a customer tomorrow:

            >>> import time
            >>> from ferricstore import QueueClient
            >>> queues = QueueClient.from_url("ferric://127.0.0.1:6388")
            >>> reminders = queues.queue(type="reminder")
            >>> tomorrow = int(time.time() * 1000) + 24 * 60 * 60 * 1000
            >>> reminders.enqueue("cart-7", payload="ann@example.com", run_at_ms=tomorrow)
            b'OK'
            >>> queues.close()
        """
        if max_active_ms is not None:
            attrs["max_active_ms"] = max_active_ms
        return self.client.enqueue(
            id,
            type=self.type,
            state=attrs.pop("state", self.state),
            payload=payload,
            **attrs,
        )

    def enqueue_many(
        self,
        items: Sequence[CreateItem | tuple[str, Any] | str],
        *,
        max_active_ms: int | float | str | None = None,
        **attrs: Any,
    ) -> list[Any] | Any:
        """Put many pieces of work in the queue with one request.

        Args:
            items: One :class:`CreateItem`, ``(id, payload)`` or id for each.
            max_active_ms: Give up on them this many milliseconds from now, or
                ``"infinity"``.
            **attrs: Anything else ``create_many`` takes, for all of them, such as
                ``partition_key`` or ``priority``.

        Returns:
            One answer per item, in the same order: ``b"OK"``, or ``[b"error", reason]``
            for one that was refused.

        Example:
            >>> from ferricstore import CreateItem, QueueClient
            >>> queues = QueueClient.from_url("ferric://127.0.0.1:6388")
            >>> letters = queues.queue(type="newsletter")
            >>> readers = ["ann@example.com", "bob@example.com"]
            >>> letters.enqueue_many([CreateItem(f"may:{who}", who) for who in readers])
            [b'OK', b'OK']
            >>> queues.close()
        """
        if max_active_ms is not None:
            attrs["max_active_ms"] = max_active_ms
        return self.client.enqueue_many(
            create_items(items),
            type=self.type,
            state=attrs.pop("state", self.state),
            **attrs,
        )

    def worker(self, **kwargs: Any) -> QueueFlowWorker:
        """Make a worker for this queue.

        It loads each Flow's payload; pass ``claim_payload=False`` when the handler does
        not need it. The settings of ``worker_config`` apply, and the arguments here win.

        Args:
            **kwargs: Settings of :class:`QueueFlowWorker`, such as
                ``concurrency`` and ``batch_size``. A worker without ``partition_key`` sees
                only Flows made without a partition; ``partition_key="ANY"`` takes all.

        Returns:
            A worker. Start it with ``run(handler)`` or ``start(handler)``.

        Example:
            ::

                def send(job):
                    deliver(job.payload)

                worker = emails.worker(concurrency=20, batch_size=20)
                worker.run(send)
        """
        from ferricstore.worker import QUEUE_WORKER_CONFIG_KEYS, QueueFlowWorker

        worker_kwargs = (
            self.worker_config.to_kwargs(QUEUE_WORKER_CONFIG_KEYS)
            if self.worker_config is not None
            else {}
        )
        if self.value_config.value_max_bytes is not None and "value_max_bytes" not in worker_kwargs:
            worker_kwargs["value_max_bytes"] = self.value_config.value_max_bytes
        worker_kwargs.update(kwargs)
        # A queue's handlers get each job's payload unless the caller opts out.
        worker_kwargs.setdefault("claim_payload", True)
        if "state" not in worker_kwargs and "states" not in worker_kwargs:
            worker_kwargs["state"] = self.state
        return QueueFlowWorker(
            self.client,
            claim_client=self.claim_client,
            type=self.type,
            **worker_kwargs,
        )

    def install_policy(
        self,
        *,
        retry_policy: RetryPolicy | None = None,
        retry: RetryPolicy | None = None,
        retention_ttl_ms: int | None = None,
        history_max_events: int | None = None,
        indexed_attributes: Sequence[str] | None = None,
        indexed_state_meta: str | None = None,
        max_active_ms: int | float | str | None = None,
        max_releases: int | None = None,
        archive: str | _ArchiveUnset | None = _ARCHIVE_UNSET,
        replace: bool = False,
        expected_generation: int | None = None,
    ) -> PolicySnapshot:
        """Tell the server how to treat Flows of this type, such as how often to retry.

        Call it once when a program starts: the server keeps it, and it counts for every
        worker. What you leave out stays as it is, unless you say ``replace=True``.

        Args:
            retry_policy: How to retry failed work of this type.
            retry: The same thing under a shorter name. Give only one of the two.
                The queue's own when both are left out.
            retention_ttl_ms: How long to keep a Flow after it ended, in milliseconds, up to
                a year. The server's default is a week.
            history_max_events: How many events of each Flow's history to keep. The server's
                default is 100,000.
            indexed_attributes: Up to three attributes that ``attributes``,
                ``attribute_values`` and ``stats`` can count. An empty list takes them away.
            indexed_state_meta: One state fact to keep with the policy. ``search`` needs none.
            max_active_ms: Give up on a Flow this many milliseconds after it was created, or
                ``"infinity"``.
            max_releases: How often a Flow may be released before it fails. Needs
                ferricstore2.
            archive: Archive class name for finished Flows when retention ends, or
                ``None`` to clear archiving. Omit to leave unchanged. Needs ferricstore2
                0.2.18 or newer.
            replace: ``True`` puts everything you leave out back to the default.
            expected_generation: Change it only when the policy still has this
                ``generation``.

        Returns:
            A :class:`PolicySnapshot` with the policy as it now is.

        Example:
            Try an e-mail up to five times, and wait longer each time:

            >>> from ferricstore import QueueClient, RetryPolicy
            >>> queues = QueueClient.from_url("ferric://127.0.0.1:6388")
            >>> emails = queues.queue(type="email")
            >>> policy = emails.install_policy(
            ...     retry_policy=RetryPolicy(
            ...         max_retries=5, backoff="exponential", base_ms=1_000, max_ms=60_000
            ...     )
            ... )
            >>> policy.retry["max_retries"]
            5
            >>> queues.close()
        """
        kwargs = build_install_policy_kwargs(
            retry_policy=retry_policy,
            retry=retry,
            default_retry=self.retry_policy,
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


class QueueClient:
    """The place to start with queues: connects, and makes queues and their workers.

    It holds two connections, so that a worker that waits for work does not hold up new
    work. Everything a :class:`FlowClient` can do is here as well, for example
    ``queues.get("invoice-42")``. For work with several steps use
    :class:`WorkflowClient`.

    Example:
        >>> from ferricstore import QueueClient
        >>> queues = QueueClient.from_url("ferric://127.0.0.1:6388")
        >>> videos = queues.queue(type="video")
        >>> videos.enqueue("cat-1080p", payload="cat.mov")
        b'OK'
        >>> queues.get("cat-1080p").state
        'queued'
        >>> queues.close()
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
        """Use a client you already have. ``from_url`` is the usual way.

        Args:
            client: The client, or an address.
            claim_client: Another client or address for the workers' claims.
            retry_policy: How to retry, for every queue made here.
            worker_config: Settings for every worker made here.
            value_config: How handlers read named values.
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
        self._owned_extra_claim_flows: list[FlowClient] = []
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
    ) -> QueueClient:
        """Connect to a server, with settings for all queues made here.

        Args:
            url: The address, such as ``ferric://127.0.0.1:6388``.
            retry_policy: How to retry. It takes effect when a queue's
                ``install_policy`` is called.
            worker_config: Settings for every worker.
            value_config: How handlers read named values.
            **kwargs: What ``FlowClient.from_url`` takes, such as ``codec`` and
                ``timeout``.

        Returns:
            The client. Close it at the end.

        Example:
            ::

                from ferricstore import JsonCodec, QueueClient, WorkerConfig

                queues = QueueClient.from_url(
                    "ferrics://mailer:secret@db.example.com",
                    codec=JsonCodec(),
                    worker_config=WorkerConfig(concurrency=20, batch_size=20),
                )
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
            closed_message="queue client is closed",
        )

    def queue(
        self,
        *,
        type: str,
        state: str = "queued",
        retry_policy: RetryPolicy | None = None,
        worker_config: WorkerConfig | None = None,
        value_config: ValueConfig | None = None,
    ) -> Queue:
        """Get the queue for one type of work. It sends nothing: a queue needs no setup.

        Args:
            type: The type of Flow.
            state: The state its Flows wait in.
            retry_policy: How to retry. This client's when left out.
            worker_config: Settings for its workers. This client's when left out; the two
                are not mixed.
            value_config: How handlers read named values. This client's when left out.

        Returns:
            A :class:`Queue`.

        Raises:
            RuntimeError: This client is closed.

        Example:
            ::

                from ferricstore import WorkerConfig

                emails = queues.queue(type="email", worker_config=WorkerConfig(concurrency=50))
                videos = queues.queue(type="video", worker_config=WorkerConfig(concurrency=2))
        """
        resolved_worker_config = worker_config if worker_config is not None else self.worker_config
        return Queue(
            self.flow,
            claim_client=self._claim_flow_for_worker_config(resolved_worker_config),
            type=type,
            state=state,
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
        replace: bool = False,
        expected_generation: int | None = None,
    ) -> PolicySnapshot:
        """Tell the server how to treat Flows of one type, also state by state.

        Args:
            type: The type of Flow.
            retry_policy: How to retry failed work of this type.
            retry: The same thing under a shorter name. Give only one of the two.
                This client's when both are left out.
            states: Policies for single states: a :class:`RetryPolicy` or
                :class:`FlowStatePolicy` for each name.
            retention_ttl_ms: How long to keep a Flow after it ended, in milliseconds, up to
                a year. The server's default is a week.
            history_max_events: How many events of each Flow's history to keep. The server's
                default is 100,000.
            indexed_attributes: Up to three attributes that ``attributes``,
                ``attribute_values`` and ``stats`` can count. An empty list takes them away.
            indexed_state_meta: One state fact to keep with the policy. ``search`` needs none.
            max_active_ms: Give up on a Flow this many milliseconds after it was created, or
                ``"infinity"``.
            max_releases: How often a Flow may be released before it fails. Needs
                ferricstore2.
            archive: Archive class name for finished Flows when retention ends, or
                ``None`` to clear archiving. Omit to leave unchanged. Needs ferricstore2
                0.2.18 or newer.
            replace: ``True`` puts everything you leave out back to the default.
            expected_generation: Change it only when the policy still has this
                ``generation``.

        Returns:
            A :class:`PolicySnapshot` with the policy as it now is.

        Example:
            >>> from ferricstore import QueueClient, RetryPolicy
            >>> queues = QueueClient.from_url("ferric://127.0.0.1:6388")
            >>> policy = queues.install_policy("email", retry_policy=RetryPolicy(max_retries=5))
            >>> policy.type
            'email'
            >>> queues.close()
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

    def close(self) -> None:
        """Close the connections this client opened. Stop its workers first.

        A client that you passed in stays open. Calling it twice does no harm.

        Example:
            ::

                worker.drain()
                queues.close()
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

    def __getattr__(self, name: str) -> Any:
        """Give everything else, such as ``get`` and ``history``, from the client underneath."""
        return getattr(self.flow, name)


__all__ = ["Queue", "QueueClient"]
