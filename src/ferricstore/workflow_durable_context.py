"""The steps a handler can store while it goes on working."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any, cast

from ferricstore.durable_step import DurableStepOutcomeUnknownError
from ferricstore.types import ChildSpec, ClaimedFlow, FlowRecord
from ferricstore.workflow_applied import AppliedWorkflowStep


def wait_for_children_options(
    children: Sequence[ChildSpec],
    *,
    wait_state: str,
    success: str,
    failure: str,
    group_id: str,
    wait: str,
    on_child_failed: str | None,
    on_parent_closed: str | None,
    max_active_ms: int | float | str | None,
    values: dict[str, Any] | None,
    value_refs: dict[str, str] | None,
) -> dict[str, Any]:
    """Validate a wait for children and return the spawn options."""

    if len(children) == 0:
        raise ValueError("wait_for_children children must be non-empty")
    for name, state in (("wait_state", wait_state), ("success", success), ("failure", failure)):
        if not isinstance(state, str) or not state:
            raise ValueError(f"wait_for_children {name} must be a non-empty string")
    if wait not in ("all", "any"):
        raise ValueError("wait_for_children wait must be 'all' or 'any'")
    return {
        "group_id": group_id,
        "wait": wait,
        "wait_state": wait_state,
        "success": success,
        "failure": failure,
        "on_child_failed": on_child_failed,
        "on_parent_closed": on_parent_closed,
        "max_active_ms": max_active_ms,
        "values": values,
        "value_refs": value_refs,
    }


class SyncDurableWorkflowContextMixin:
    """Durable steps for a workflow context."""

    client: Any
    job: FlowRecord | ClaimedFlow
    state_name: str
    _applied_step: AppliedWorkflowStep | None

    def _lease_ms(self, target_state: str | None = None) -> int:
        """Tell how long the worker holds this Flow, which is what it renews with."""
        raise NotImplementedError

    def _update_active_lease_ms(self, lease_ms: int) -> None:
        """Keep the new active lease length and tell the lease keeper."""
        return None

    def advance(
        self,
        *,
        to_state: str,
        lease_ms: int | None = None,
        now_ms: int | None = None,
    ) -> ClaimedFlow:
        """Store that the handler reached another state, and go on in the same handler.

        When the worker dies afterwards, the Flow goes on from ``to_state``, with the handler
        of that state. Use :func:`transition` instead to leave the rest to another handler,
        and ``step`` to store the result of the work as well.

        Args:
            to_state: The state that says how far you are. Give it a handler: after a crash
                the Flow goes on there.
            lease_ms: How long you hold the Flow from now, in milliseconds. As long as the
                worker holds it when left out, which then renews it in time.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The Flow with its new lease, a :class:`ClaimedFlow`. ``ctx`` uses it from now on.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FlowWrongStateError: The Flow is not where you think it is.

        Example:
            After a crash a long import goes on with the second half:

            >>> from ferricstore import WorkflowClient
            >>> imports = WorkflowClient(client).workflow(
            ...     type="import", initial_state="customers"
            ... )
            >>> @imports.state("customers")
            ... def customers(ctx):
            ...     print("importing customers")
            ...     ctx.advance(to_state="orders")
            ...     return orders(ctx)
            >>> @imports.state("orders")
            ... def orders(ctx):
            ...     print("importing orders")
            ...     return "imported"
            >>> imports.start("import-1")
            b'OK'
            >>> imports.worker().run_once().applied
            importing customers
            importing orders
            1
        """

        self._raise_if_uncertain()
        resolved_lease_ms = self._lease_ms(to_state) if lease_ms is None else lease_ms
        try:
            refreshed = cast(
                ClaimedFlow,
                self.client.advance(
                    self.job,
                    to_state=to_state,
                    lease_ms=resolved_lease_ms,
                    now_ms=now_ms,
                ),
            )
        except DurableStepOutcomeUnknownError as exc:
            self._record_uncertain_step(exc.original)
            raise exc.original from exc
        self._record_applied_step(refreshed)
        self._update_active_lease_ms(resolved_lease_ms)
        return refreshed

    def step(
        self,
        *,
        name: str,
        run: Callable[[], Any],
        to_state: str,
        lease_ms: int | None = None,
        now_ms: int | None = None,
    ) -> Any:
        """Do one piece of work, store its result, and go on in the same handler.

        The result is stored as a named value in the same write that moves the Flow to
        ``to_state``. When the worker dies later, the handler of ``to_state`` reads it with
        ``ctx.value(name)`` instead of doing the work again. When the worker dies while
        ``run`` works, ``run`` is called again: give the outside service an idempotency key.

        Args:
            name: The name to keep the result under.
            run: The work. It is called with nothing.
            to_state: The state that says that this step is done. Give it a handler: after
                a crash the Flow goes on there.
            lease_ms: How long you hold the Flow from now, in milliseconds. As long as the
                worker holds it when left out, which then renews it in time.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            What ``run`` returned.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FlowWrongStateError: The Flow is not where you think it is.

        Example:
            A crash after the charge does not charge again:

            >>> from ferricstore import WorkflowClient
            >>> orders = WorkflowClient(client).workflow(
            ...     type="order", initial_state="charge"
            ... )
            >>> def charge_card():
            ...     return b"rec-77"
            >>> @orders.state("charge")
            ... def charge(ctx):
            ...     receipt = ctx.step(name="receipt", run=charge_card, to_state="ship")
            ...     print("paid with", receipt.decode())
            ...     return ship(ctx)
            >>> @orders.state("ship")
            ... def ship(ctx):
            ...     return "on its way"
            >>> orders.start("order-1")
            b'OK'
            >>> orders.worker().run_once().applied
            paid with rec-77
            1
        """

        self._raise_if_uncertain()
        previous = self.job
        resolved_lease_ms = self._lease_ms(to_state) if lease_ms is None else lease_ms
        if callable(run):

            def run_with_lease() -> Any:
                self._update_active_lease_ms(resolved_lease_ms)
                return run()

            step_run: Callable[[], Any] = run_with_lease
        else:
            step_run = run
        try:
            refreshed, result = self.client.step(
                previous,
                name=name,
                run=step_run,
                to_state=to_state,
                lease_ms=resolved_lease_ms,
                now_ms=now_ms,
            )
        except DurableStepOutcomeUnknownError as exc:
            self._record_uncertain_step(exc.original)
            raise exc.original from exc
        self._record_step_result(previous, refreshed, result)
        self._update_active_lease_ms(resolved_lease_ms)
        return result

    def wait_for_children(
        self,
        children: Sequence[ChildSpec],
        *,
        wait_state: str,
        success: str,
        failure: str,
        group_id: str = "default",
        wait: str = "all",
        on_child_failed: str | None = None,
        on_parent_closed: str | None = None,
        max_active_ms: int | float | str | None = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
    ) -> None:
        """Start child Flows and let this Flow wait for them, without a worker.

        One write does both. The children live in this Flow's partition, so their workers claim
        that partition, or ``"ANY"``. Return nothing from the handler afterwards. When the children
        are done the server moves this Flow to ``success`` or ``failure``, and the handler of
        that state reads the results with ``ctx.flow.child_results(group_id)``.

        Args:
            children: One :class:`ChildSpec` for each child, up to 100,000.
            wait_state: The state this Flow waits in. It needs no handler.
            success: The state it goes to when the children succeeded.
            failure: The state it goes to when they did not.
            group_id: A name for these children. Give each group of a Flow its own.
            wait: ``"all"`` moves this Flow on when every child is done, ``"any"`` at the
                first one that works.
            on_child_failed: ``"fail_parent"`` sends this Flow to ``failure`` at the first
                failed child and is the default. ``"ignore"`` waits for the others.
            on_parent_closed: What happens to children that still run when this Flow ends.
                ``"cancel_children"`` is the default.
            max_active_ms: Give up on a child this many milliseconds after it was created.
            values: Named values for every child.
            value_refs: Named values for every child, given by reference.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            ValueError: ``children`` or a state is empty, or ``wait`` is something else.

        Example:
            Make two sizes of a photo at the same time, then publish:

            >>> from ferricstore import ChildSpec, WorkflowClient
            >>> flows = WorkflowClient(client)
            >>> resizes = flows.workflow(type="resize")
            >>> @resizes.state("queued")
            ... def resize(ctx):
            ...     return b"photo-" + ctx.payload + b".jpg"
            >>> photos = flows.workflow(type="photo", initial_state="split")
            >>> @photos.state("split")
            ... def split(ctx):
            ...     sizes = ["small", "large"]
            ...     ctx.wait_for_children(
            ...         [ChildSpec(f"{ctx.id}:{size}", "resize", payload=size) for size in sizes],
            ...         wait_state="resizing",
            ...         success="publish",
            ...         failure="failed",
            ...     )
            >>> @photos.state("publish")
            ... def publish(ctx):
            ...     group = ctx.flow.child_results()
            ...     return b" ".join(sorted(child.result for child in group.children))
            >>> photos.start("photo-1", partition_key="album")
            b'OK'
            >>> first, second = (
            ...     photos.worker(partition_key="album"),
            ...     resizes.worker(partition_key="album"),
            ... )
            >>> for worker in (first, second, first):
            ...     done = worker.run_once()
            >>> photo = client.get("photo-1", partition_key="album", payload=True)
            >>> photo.result
            b'photo-large.jpg photo-small.jpg'
        """

        options = wait_for_children_options(
            children,
            wait_state=wait_state,
            success=success,
            failure=failure,
            group_id=group_id,
            wait=wait,
            on_child_failed=on_child_failed,
            on_parent_closed=on_parent_closed,
            max_active_ms=max_active_ms,
            values=values,
            value_refs=value_refs,
        )
        self._raise_if_uncertain()
        self.client.spawn_children(
            self.job.id,
            list(children),
            partition_key=self.job.partition_key,
            lease_token=self.job.lease_token,
            fencing_token=self.job.fencing_token,
            **options,
        )
        self._applied_step = AppliedWorkflowStep(self.job, parked=True)

    def _record_step_result(
        self,
        previous: FlowRecord | ClaimedFlow,
        refreshed: ClaimedFlow,
        result: Any,
    ) -> None:
        self.job = refreshed
        self.state_name = refreshed.run_state or self.state_name
        if (
            refreshed.lease_token != previous.lease_token
            or refreshed.fencing_token > previous.fencing_token
        ):
            self._applied_step = AppliedWorkflowStep(refreshed, result)

    def _record_applied_step(self, job: ClaimedFlow, result: Any = None) -> None:
        self.job = job
        self.state_name = job.run_state or self.state_name
        self._applied_step = AppliedWorkflowStep(job, result)

    def _record_uncertain_step(self, error: Exception) -> None:
        self._applied_step = AppliedWorkflowStep(
            self.job,
            error=error,
            uncertain=True,
        )

    def _raise_if_uncertain(self) -> None:
        if self._applied_step is not None and self._applied_step.uncertain:
            error = self._applied_step.error
            if isinstance(error, BaseException):
                raise error


class AsyncDurableWorkflowContextMixin:
    """Durable steps for a workflow context."""

    client: Any
    job: FlowRecord | ClaimedFlow
    state_name: str
    _applied_step: AppliedWorkflowStep | None

    def _lease_ms(self, target_state: str | None = None) -> int:
        """Tell how long the worker holds this Flow, which is what it renews with."""
        raise NotImplementedError

    def _update_active_lease_ms(self, lease_ms: int) -> None:
        """Keep the new active lease length and tell the lease keeper."""
        return None

    async def advance(
        self,
        *,
        to_state: str,
        lease_ms: int | None = None,
        now_ms: int | None = None,
    ) -> ClaimedFlow:
        """Store that the handler reached another state, and go on in the same handler.

        When the worker dies afterwards, the Flow goes on from ``to_state``, with the handler
        of that state. Use :func:`transition` instead to leave the rest to another handler,
        and ``step`` to store the result of the work as well.

        Args:
            to_state: The state that says how far you are. Give it a handler: after a crash
                the Flow goes on there.
            lease_ms: How long you hold the Flow from now, in milliseconds. As long as the
                worker holds it when left out, which then renews it in time.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The Flow with its new lease, a :class:`ClaimedFlow`. ``ctx`` uses it from now on.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FlowWrongStateError: The Flow is not where you think it is.

        Example:
            After a crash a long import goes on with the second half:

            >>> from ferricstore import AsyncWorkflowClient
            >>> imports = AsyncWorkflowClient(client).workflow(
            ...     type="import", initial_state="customers", states=["customers", "orders"]
            ... )
            >>> @imports.state("customers")
            ... async def customers(ctx):
            ...     print("importing customers")
            ...     await ctx.advance(to_state="orders")
            ...     return await orders(ctx)
            >>> @imports.state("orders")
            ... async def orders(ctx):
            ...     print("importing orders")
            ...     return "imported"
            >>> await imports.start_flow("import-1")
            b'OK'
            >>> (await imports.run_once()).applied
            importing customers
            importing orders
            1
        """

        self._raise_if_uncertain()
        resolved_lease_ms = self._lease_ms(to_state) if lease_ms is None else lease_ms
        try:
            refreshed = cast(
                ClaimedFlow,
                await self.client.advance(
                    self.job,
                    to_state=to_state,
                    lease_ms=resolved_lease_ms,
                    now_ms=now_ms,
                ),
            )
        except DurableStepOutcomeUnknownError as exc:
            self._record_uncertain_step(exc.original)
            raise exc.original from exc
        self._record_applied_step(refreshed)
        self._update_active_lease_ms(resolved_lease_ms)
        return refreshed

    async def step(
        self,
        *,
        name: str,
        run: Callable[[], Any],
        to_state: str,
        lease_ms: int | None = None,
        now_ms: int | None = None,
    ) -> Any:
        """Do one piece of work, store its result, and go on in the same handler.

        The result is stored as a named value in the same write that moves the Flow to
        ``to_state``. When the worker dies later, the handler of ``to_state`` reads it with
        ``ctx.value(name)`` instead of doing the work again. When the worker dies while
        ``run`` works, ``run`` is called again: give the outside service an idempotency key.

        Args:
            name: The name to keep the result under.
            run: The work. It is called with nothing, and may be an ``async`` function.
            to_state: The state that says that this step is done. Give it a handler: after
                a crash the Flow goes on there.
            lease_ms: How long you hold the Flow from now, in milliseconds. As long as the
                worker holds it when left out, which then renews it in time.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            What ``run`` returned.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FlowWrongStateError: The Flow is not where you think it is.

        Example:
            A crash after the charge does not charge again:

            >>> from ferricstore import AsyncWorkflowClient
            >>> orders = AsyncWorkflowClient(client).workflow(
            ...     type="order", initial_state="charge", states=["charge", "ship"]
            ... )
            >>> async def charge_card():
            ...     return b"rec-77"
            >>> @orders.state("charge")
            ... async def charge(ctx):
            ...     receipt = await ctx.step(name="receipt", run=charge_card, to_state="ship")
            ...     print("paid with", receipt.decode())
            ...     return await ship(ctx)
            >>> @orders.state("ship")
            ... async def ship(ctx):
            ...     return "on its way"
            >>> await orders.start_flow("order-1")
            b'OK'
            >>> (await orders.run_once()).applied
            paid with rec-77
            1
        """

        self._raise_if_uncertain()
        previous = self.job
        resolved_lease_ms = self._lease_ms(to_state) if lease_ms is None else lease_ms
        if callable(run):

            def run_with_lease() -> Any:
                self._update_active_lease_ms(resolved_lease_ms)
                return run()

            step_run: Callable[[], Any] = run_with_lease
        else:
            step_run = run
        try:
            refreshed, result = await self.client.step(
                previous,
                name=name,
                run=step_run,
                to_state=to_state,
                lease_ms=resolved_lease_ms,
                now_ms=now_ms,
            )
        except DurableStepOutcomeUnknownError as exc:
            self._record_uncertain_step(exc.original)
            raise exc.original from exc
        self._record_step_result(previous, refreshed, result)
        self._update_active_lease_ms(resolved_lease_ms)
        return result

    async def wait_for_children(
        self,
        children: Sequence[ChildSpec],
        *,
        wait_state: str,
        success: str,
        failure: str,
        group_id: str = "default",
        wait: str = "all",
        on_child_failed: str | None = None,
        on_parent_closed: str | None = None,
        max_active_ms: int | float | str | None = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
    ) -> None:
        """Start child Flows and let this Flow wait for them, without a worker.

        One write does both. The children live in this Flow's partition, so their workers claim
        that partition, or ``"ANY"``. Return nothing from the handler afterwards. When the children
        are done the server moves this Flow to ``success`` or ``failure``, and the handler of
        that state reads the results with ``ctx.flow.child_results(group_id)``.

        Args:
            children: One :class:`ChildSpec` for each child, up to 100,000.
            wait_state: The state this Flow waits in. It needs no handler.
            success: The state it goes to when the children succeeded.
            failure: The state it goes to when they did not.
            group_id: A name for these children. Give each group of a Flow its own.
            wait: ``"all"`` moves this Flow on when every child is done, ``"any"`` at the
                first one that works.
            on_child_failed: ``"fail_parent"`` sends this Flow to ``failure`` at the first
                failed child and is the default. ``"ignore"`` waits for the others.
            on_parent_closed: What happens to children that still run when this Flow ends.
                ``"cancel_children"`` is the default.
            max_active_ms: Give up on a child this many milliseconds after it was created.
            values: Named values for every child.
            value_refs: Named values for every child, given by reference.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            ValueError: ``children`` or a state is empty, or ``wait`` is something else.

        Example:
            Make two sizes of a photo at the same time, then publish:

            >>> from ferricstore import ChildSpec, AsyncWorkflowClient
            >>> flows = AsyncWorkflowClient(client)
            >>> resizes = flows.workflow(type="resize", partition_key="album", claim_payload=True)
            >>> @resizes.state("queued")
            ... async def resize(ctx):
            ...     return b"photo-" + ctx.payload + b".jpg"
            >>> photos = flows.workflow(
            ...     type="photo",
            ...     initial_state="split",
            ...     states=["split", "publish"],
            ...     partition_key="album",
            ... )
            >>> @photos.state("split")
            ... async def split(ctx):
            ...     sizes = ["small", "large"]
            ...     await ctx.wait_for_children(
            ...         [ChildSpec(f"{ctx.id}:{size}", "resize", payload=size) for size in sizes],
            ...         wait_state="resizing",
            ...         success="publish",
            ...         failure="failed",
            ...     )
            >>> @photos.state("publish")
            ... async def publish(ctx):
            ...     group = await ctx.flow.child_results()
            ...     return b" ".join(sorted(child.result for child in group.children))
            >>> await photos.start_flow("photo-1", partition_key="album")
            b'OK'
            >>> order = (photos, resizes, photos)
            >>> for worker in order:
            ...     done = await worker.run_once()
            >>> photo = await client.get("photo-1", partition_key="album", payload=True)
            >>> photo.result
            b'photo-large.jpg photo-small.jpg'
        """

        options = wait_for_children_options(
            children,
            wait_state=wait_state,
            success=success,
            failure=failure,
            group_id=group_id,
            wait=wait,
            on_child_failed=on_child_failed,
            on_parent_closed=on_parent_closed,
            max_active_ms=max_active_ms,
            values=values,
            value_refs=value_refs,
        )
        self._raise_if_uncertain()
        await self.client.spawn_children(
            self.job.id,
            list(children),
            partition_key=self.job.partition_key,
            lease_token=self.job.lease_token,
            fencing_token=self.job.fencing_token,
            **options,
        )
        self._applied_step = AppliedWorkflowStep(self.job, parked=True)

    def _record_step_result(
        self,
        previous: FlowRecord | ClaimedFlow,
        refreshed: ClaimedFlow,
        result: Any,
    ) -> None:
        self.job = refreshed
        self.state_name = refreshed.run_state or self.state_name
        if (
            refreshed.lease_token != previous.lease_token
            or refreshed.fencing_token > previous.fencing_token
        ):
            self._applied_step = AppliedWorkflowStep(refreshed, result)

    def _record_applied_step(self, job: ClaimedFlow, result: Any = None) -> None:
        self.job = job
        self.state_name = job.run_state or self.state_name
        self._applied_step = AppliedWorkflowStep(job, result)

    def _record_uncertain_step(self, error: Exception) -> None:
        self._applied_step = AppliedWorkflowStep(
            self.job,
            error=error,
            uncertain=True,
        )

    def _raise_if_uncertain(self) -> None:
        if self._applied_step is not None and self._applied_step.uncertain:
            error = self._applied_step.error
            if isinstance(error, BaseException):
                raise error
