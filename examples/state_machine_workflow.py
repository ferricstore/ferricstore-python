from __future__ import annotations

from ferricstore import WorkflowClient, WorkflowWorker, complete, transition


def create_account(payload: bytes, *, idempotency_key: str) -> bytes:
    print(f"create account from {payload!r} with idempotency key {idempotency_key}")
    return b"account-created"


def main() -> None:
    client = WorkflowClient.from_url("ferric://127.0.0.1:6388")
    signup = client.workflow(
        type="signup",
        initial_state="created",
        partition_by=("tenant_id", "user_id"),
    )

    # The step moves the signup to "account_created". When the worker dies right after it, another
    # one goes on in that state: the same step then gives the stored account, and makes no other.
    @signup.state("created", claim_payload=True)
    @signup.state("account_created", claim_payload=True)
    def create(ctx):
        account = ctx.step(
            name="create-account:v1",
            run=lambda: create_account(
                ctx.payload,
                idempotency_key=f"{ctx.id}:create-account:v1",
            ),
            to_state="account_created",
        )
        return transition("email_pending", payload=account)

    @signup.state("email_pending", claim_payload=True)
    def email_pending(job):
        print(f"finish signup {job.id} with {job.payload!r}")
        return complete(result=b"ok")

    partition_key = signup.partition_key({"tenant_id": "tenant-a", "user_id": "signup-1"})
    signup.start(
        "signup-1",
        tenant_id="tenant-a",
        user_id="signup-1",
        payload=b"user payload",
    )

    worker = WorkflowWorker(signup, partition_key=partition_key, block_ms=1_000)
    while client.get("signup-1", partition_key=partition_key).state != "completed":
        worker.run_once()


if __name__ == "__main__":
    main()
