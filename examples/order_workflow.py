from ferricstore import WorkflowClient, complete, transition

client = WorkflowClient.from_url("ferric://127.0.0.1:6388")
order = client.workflow(
    type="order",
    initial_state="created",
    partition_by=("tenant_id", "order_id"),
)


def charge_card(payload: bytes, *, idempotency_key: str) -> bytes:
    print(f"charge {payload!r} with idempotency key {idempotency_key}")
    return b"charge-accepted"


@order.state("created", lease_ms=30_000, claim_payload=True)
def created(ctx):
    ctx.step(
        name="charge-customer:v1",
        run=lambda: charge_card(
            ctx.payload,
            idempotency_key=f"{ctx.id}:charge-customer:v1",
        ),
        to_state="charge_recorded",
    )
    return charge_recorded(ctx)


# When a worker dies right after the step, another one goes on here and does not charge again.
@order.state("charge_recorded", lease_ms=30_000)
def charge_recorded(ctx):
    return transition("receipt_pending", payload=ctx.value("charge-customer:v1"))


@order.state("receipt_pending", lease_ms=30_000, claim_payload=True)
def receipt_pending(job):
    return complete(result=b"ok")


if __name__ == "__main__":
    order.start(
        "order-1",
        tenant_id="tenant-a",
        order_id="order-1",
        payload=b"order payload",
    )
    partition_key = order.partition_key({"tenant_id": "tenant-a", "order_id": "order-1"})
    worker = order.worker(partition_key=partition_key, block_ms=1_000)
    while client.get("order-1", partition_key=partition_key).state != "completed":
        worker.run_once()
    print(client.get("order-1", partition_key=partition_key))
