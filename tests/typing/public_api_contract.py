"""Programs that must pass a strict type check. Read by mypy, never run."""

from __future__ import annotations

from typing import Any

from ferricstore import (
    AsyncFlowClient,
    AsyncWorkflowClient,
    AsyncWorkflowContext,
    ClaimedFlow,
    FencedItem,
    FlowClient,
    JobMutation,
    MutationKind,
    Queue,
    QueueClient,
    QueueFlowWorker,
    Workflow,
    WorkflowClient,
    WorkflowContext,
    state,
    transition,
)


def check_queue(client: FlowClient) -> int:
    queue: Queue = QueueClient(client).queue(type="mail")
    worker: QueueFlowWorker = queue.worker()
    queue.missing()  # type: ignore[attr-defined]
    return worker.run_once(lambda job: job.id).completed


def check_batches(client: FlowClient, fenced: list[FencedItem], jobs: list[ClaimedFlow]) -> None:
    client.complete_many("shop", fenced)
    client.retry_many("shop", fenced)
    client.fail_many("shop", fenced)
    client.release_many("shop", fenced)
    client.complete_many("shop", jobs)
    client.complete_jobs(jobs, result=b"sent")
    client.apply_job_mutations([JobMutation(MutationKind.COMPLETE, job, {}) for job in jobs])
    client.complete_many("shop", ["order-1"])  # type: ignore[list-item]


async def check_async_batches(client: AsyncFlowClient, fenced: list[FencedItem]) -> None:
    await client.complete_many("shop", fenced)
    await client.retry_many("shop", fenced)
    await client.fail_many("shop", fenced)
    await client.release_many("shop", fenced)


class Order(Workflow):
    """A workflow written as a class."""

    type = "order"
    initial_state = "charge"

    @state("charge")
    def charge(self, ctx: WorkflowContext) -> object:
        """Return what comes next."""
        return transition("ship")

    @state("ship")
    def ship(self, ctx: WorkflowContext) -> str:
        """Return a plain value, which completes the Flow."""
        return f"shipped {ctx.id}"

    def label(self, ctx: WorkflowContext) -> str:
        """Call a handler as the method it is."""
        return self.ship(ctx)


def check_workflow(client: WorkflowClient) -> None:
    orders = client.workflow(type="order", initial_state="charge")

    @orders.state("charge")
    def charge(ctx: WorkflowContext) -> dict[str, Any]:
        return {"paid": ctx.payload}

    @orders.on("ship")
    def ship(ctx: WorkflowContext) -> None:
        return None


def check_async_workflow(client: AsyncWorkflowClient) -> None:
    orders = client.workflow(type="order", initial_state="charge")

    @orders.state("charge")
    async def charge(ctx: AsyncWorkflowContext) -> str:
        return ctx.id
