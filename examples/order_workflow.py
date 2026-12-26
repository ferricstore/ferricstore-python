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


# The step moves the order to "charge_recorded". When the worker dies right after it, another one
# goes on in that state: the same step then gives the stored receipt, and charges nothing.
@order.state("created", lease_ms=30_000, claim_payload=True)
@order.state("charge_recorded", lease_ms=30_000, claim_payload=True)
def charge(ctx):
    receipt = ctx.step(
        name="charge-customer:v1",
        run=lambda: charge_card(
            ctx.payload,
            idempotency_key=f"{ctx.id}:charge-customer:v1",
        ),
        to_state="charge_recorded",
    )
    return transition("receipt_pending", payload=receipt)


@order.state("receipt_pending", lease_ms=30_000, claim_payload=True)
def receipt_pending(job):
    print(f"send receipt {job.payload!r}")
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
