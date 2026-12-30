"""The first workflow worker, kept so that older programs run."""

from __future__ import annotations

import threading

from ferricstore.config_validation import (
    validate_bounded_nonnegative_int,
    validate_nonnegative_int,
    validate_optional_bool,
    validate_optional_flow_priority,
    validate_positive_int,
    validate_string_sequence,
    validate_thread_wait_seconds,
)
from ferricstore.temporary_login import (
    LoginExpiringCallback,
    _validate_optional_login_expiring_callback,
)
from ferricstore.worker_core import validate_worker_idle_timing
from ferricstore.worker_login import LoginKeeper
from ferricstore.workflow_runtime import Workflow


class Worker:
    """The first workflow worker, kept so that older programs run.

    For new code use ``workflow.worker()``, a :class:`WorkflowWorker`: it can also run in
    the background, wait at the server for work, and hand work back when it stops.

    Attributes:
        workflow: The workflow it works for.
        worker: Its name at the server.
        states: The states it works on.
        partition_key: The partition it works on.
        limit: How many Flows it claims at once.
        idle_sleep_s: How long it waits after a round that found nothing, in seconds.
        max_idle_sleep_s: The longest it waits, in seconds.
        partial_retry_delay_s: How long it waits before it asks again after a claim that
            was not full, in seconds.
        partial_retries: How often it asks again after such a claim.
        priority: The one priority it takes. All, highest first, when left out.
        reclaim_expired: Whether it takes Flows whose lease ran out.
        reclaim_ratio: How much of a claim goes to those first, in percent.
        on_login_expiring: Optional callback invoked when a self-renewing temporary login
            can no longer be renewed.

    Example:
        >>> from ferricstore import Worker, WorkflowClient
        >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
        >>> @notify.state("send")
        ... def send(ctx):
        ...     return "sent"
        >>> notify.start("notify-1", payload="ann@example.com")
        b'OK'
        >>> Worker(notify, worker="mail-1").run_once()
        1
    """

    def __init__(
        self,
        workflow: Workflow,
        *,
        worker: str,
        states: list[str] | None = None,
        partition_key: str | bytes | None = None,
        limit: int = 10,
        idle_sleep_s: float = 0.1,
        max_idle_sleep_s: float | None = None,
        partial_retry_delay_s: float = 0.001,
        partial_retries: int = 1,
        priority: int | None = None,
        reclaim_expired: bool | None = None,
        reclaim_ratio: int | None = None,
        on_login_expiring: LoginExpiringCallback | None = None,
    ) -> None:
        """Make a worker for a workflow. Nothing is claimed yet.

        Args:
            workflow: The workflow with the handlers.
            worker: Your name, up to 256 bytes. It shows as the Flow's ``lease_owner``.
            states: Only these states. All states of the workflow when left out.
            partition_key: Only this partition, or ``"ANY"`` for all of them. When left out,
                only Flows created without a partition.
            limit: How many Flows to claim at once.
            idle_sleep_s: How long to wait after a claim that found nothing, in seconds.
            max_idle_sleep_s: Let that wait double each time up to this many seconds, so an
                idle worker asks less often. The same as ``idle_sleep_s`` when left out.
            partial_retry_delay_s: How long to wait before asking again after a claim that
                was not full, in seconds.
            partial_retries: How often to ask again after such a claim.
            priority: Only Flows of this priority: 0, 1 or 2. All, highest first, when
                left out.
            reclaim_expired: Whether to take Flows whose lease ran out as well. The server
                does unless you say ``False``.
            reclaim_ratio: How much of a claim goes to those first, in percent.
            on_login_expiring: Optional callback invoked with a :class:`LoginExpiringEvent`
                when a self-renewing temporary login reaches its ``max_seconds`` lifetime cap
                or is revoked/expired and the worker stops.
        """
        limit = validate_positive_int(limit, name="limit")
        resolved_states = (
            list(validate_string_sequence(states, name="states", allow_empty=False))
            if states is not None
            else None
        )
        partial_retry_delay_s = validate_thread_wait_seconds(
            partial_retry_delay_s,
            name="partial_retry_delay_s",
        )
        partial_retries = validate_nonnegative_int(
            partial_retries,
            name="partial_retries",
        )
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
        idle_sleep_s, max_idle_sleep_s = validate_worker_idle_timing(
            idle_sleep_s,
            max_idle_sleep_s,
        )
        on_login_expiring = _validate_optional_login_expiring_callback(on_login_expiring)

        self.workflow = workflow
        self.worker = worker
        self.states = list(workflow._states.keys()) if resolved_states is None else resolved_states
        self.partition_key = partition_key
        self.limit = limit
        self.idle_sleep_s = idle_sleep_s
        self.max_idle_sleep_s = max_idle_sleep_s
        self.partial_retry_delay_s = partial_retry_delay_s
        self.partial_retries = partial_retries
        self.priority = priority
        self.reclaim_expired = reclaim_expired
        self.reclaim_ratio = reclaim_ratio
        self.on_login_expiring = on_login_expiring
        self._running = False
        self._stop_event = threading.Event()

    def run_forever(self) -> None:
        """Work until ``stop`` is called from another thread.

        Example:
            A program that does nothing else::

                from ferricstore import Worker

                Worker(notify, worker="mail-1").run_forever()
        """
        self._stop_event.clear()
        self._running = True
        idle_sleep_s = self.idle_sleep_s
        keeper = LoginKeeper(
            getattr(self.workflow, "client", None),
            on_drain=lambda _event: self.stop(),
            on_login_expiring=self.on_login_expiring,
        )
        keeper.start()
        try:
            while self._running:
                processed = self.run_once()
                if processed == 0:
                    if self._stop_event.wait(idle_sleep_s):
                        break
                    idle_sleep_s = min(
                        max(self.max_idle_sleep_s, self.idle_sleep_s),
                        max(idle_sleep_s * 2, self.idle_sleep_s),
                    )
                else:
                    idle_sleep_s = self.idle_sleep_s
        finally:
            keeper.close()

    def stop(self) -> None:
        """Let ``run_forever`` return after the batch it is working on.

        Example:
            Stop on Ctrl-C or when the container ends::

                import signal

                signal.signal(signal.SIGTERM, lambda *_: worker.stop())
        """
        self._running = False
        self._stop_event.set()

    def run_once(self) -> int:
        """Ask each state for work once, and handle what comes.

        Returns:
            How many Flows were handled.

        Example:
            >>> from ferricstore import Worker, WorkflowClient
            >>> notify = WorkflowClient(client).workflow(type="notify", initial_state="send")
            >>> @notify.state("send")
            ... def send(ctx):
            ...     return "sent"
            >>> Worker(notify, worker="mail-1").run_once()
            0
        """
        processed = 0
        for state in self.states:
            retries_left = self.partial_retries
            while True:
                results = self.workflow.run_once(
                    state,
                    worker=self.worker,
                    partition_key=self.partition_key,
                    limit=self.limit,
                    priority=self.priority,
                    reclaim_expired=self.reclaim_expired,
                    reclaim_ratio=self.reclaim_ratio,
                )
                processed += len(results)
                if len(results) >= self.limit:
                    break
                if len(results) == 0 or retries_left <= 0:
                    break
                retries_left -= 1
                if self.partial_retry_delay_s > 0 and self._stop_event.wait(
                    self.partial_retry_delay_s
                ):
                    return processed
        return processed


__all__ = ["Worker"]
