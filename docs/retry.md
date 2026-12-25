# Retries and Errors

Things go wrong while work is done: a service does not answer, a card is refused, a
machine is switched off. This page is about telling these cases apart, so that work
that can still succeed is tried again and work that cannot is not.

The worker of a [queue](worker.md) and of a [workflow](workflow.md) act the same way.

## What to do when

| What happened | In the handler | Then |
| --- | --- | --- |
| It may work later: a timeout, a busy service | let the error out, or `return retry(...)` | It is tried again after a wait that grows. |
| It will never work: the card does not exist | `return fail(...)` | The Flow ends as `failed`. |
| Nothing is wrong with the work, but this machine cannot do it | `return release(...)` | Another worker takes it, and no attempt is used up. |
| The business says no, and there is a next step | `return transition("ask_other_card")` | It goes on there. Not every no is an error. |
| The worker died | nothing | The lease runs out and another worker takes it. |

## When the handler raises

An error that leaves the handler is an unexpected one, and most of those pass. So the
worker tries the Flow again later. You need not catch anything for this:

```python
from ferricstore import QueueClient, RetryPolicy

client = QueueClient.from_url("ferric://127.0.0.1:6388")
reports = client.queue(type="report")
reports.install_policy(retry_policy=RetryPolicy(max_retries=5, base_ms=200, max_ms=60_000))
reports.enqueue("report-may")

answers = [TimeoutError("the database is busy"), "42 sales"]


def write_report(job):
    answer = answers.pop(0)
    if isinstance(answer, Exception):
        print("trying:", answer)
        raise answer
    print("written:", answer)


worker = reports.worker(block_ms=1_000)
while answers:
    worker.run_once(write_report)
```

```text
trying: the database is busy
written: 42 sales
```

`exception_policy` of a worker or of a workflow's state changes what an error does:

| `exception_policy` | An error in the handler |
| --- | --- |
| `"retry"`, the default | tries the Flow again after a wait |
| `"fail"` | ends the Flow as `failed` at once, for work that must not run twice |
| `"raise"` | leaves the worker, which stops. For tests: the Flow is free again when its lease runs out |

## Say it yourself

When the handler knows what is wrong, it returns an outcome:

```python
from ferricstore import WorkflowClient, complete, fail, retry, transition

flows = WorkflowClient.from_url("ferric://127.0.0.1:6388")
payments = flows.workflow(type="payment", initial_state="charge")


def charge_card(card):
    return {"4242": "paid", "4000": "declined", "5555": "busy"}[card]


@payments.state("charge")
def charge(ctx):
    answer = charge_card(ctx.payload.decode())
    if answer == "busy":
        return retry(error="the card service is busy")
    if answer == "declined":
        return fail(error="card declined")
    return transition("receipt")


@payments.state("receipt")
def receipt(ctx):
    return complete(result="receipt sent")


for card in ("4242", "4000", "5555"):
    payments.start(f"pay-{card}", payload=card)

payments.worker(states=["charge"], block_ms=1_000).run_once()
for card in ("4242", "4000", "5555"):
    flow = flows.get(f"pay-{card}")
    print(card, flow.state, "attempts:", flow.attempts)
```

```text
4242 receipt attempts: 0
4000 failed attempts: 0
5555 charge attempts: 1
```

`retry(run_at_ms=...)` chooses the time itself, for example when the other service says
"come back in a minute". It counts as an attempt like any other.

## How often, and how long to wait

A retry policy belongs to a type, or to one state of it. The server keeps it, so
install it once when you deploy and it holds for every worker:

```python
from ferricstore import FlowStatePolicy

policy = flows.install_policy(
    "payment",
    retry_policy=RetryPolicy(max_retries=5, backoff="exponential", base_ms=1_000),
    states={
        "charge": FlowStatePolicy.parallel(
            retry=RetryPolicy(
                max_retries=10,
                backoff="exponential",
                base_ms=2_000,
                max_ms=60_000,
                jitter_pct=20,
                exhausted_to="needs_help",
            )
        )
    },
)
print(policy.states["charge"]["retry"]["max_retries"])
```

```text
10
```

| Setting | What it does | In `RetryPolicy()` | Server without a policy |
| --- | --- | --- | --- |
| `max_retries` | How many times to try again after the first time, up to 1,000. | 3 | 3 |
| `backoff` | How the wait grows: `none`, `fixed`, `linear` or `exponential`. | `fixed` | `exponential` |
| `base_ms` | The first wait. | 100 | 1,000 |
| `max_ms` | The longest wait. | 1,000 | 30,000 |
| `jitter_pct` | How much to vary each wait, so that a thousand Flows that failed together do not come back together. | 0 | 20 |
| `exhausted_to` | The state a Flow goes to when all tries are used up. | `failed` | `failed` |

The two columns differ: a `RetryPolicy()` that you install without settings tries again
sooner than the server does by itself.

A queue and a workflow also take the policy when you make them, and send it with
`install_policy()`:

```python
videos = client.queue(type="video", retry_policy=RetryPolicy(max_retries=20, max_ms=600_000))
videos.install_policy()
```

What you leave out of `install_policy` keeps its old setting on a queue or a client. A
workflow replaces the whole policy, because the program says all there is to say about
it; pass `replace=False` to change only what you name. When two deployments may run at
once, give `expected_generation=client.policy_get("video").generation`: the second then
gets `StalePolicyGenerationError` and does not undo the first.

## When all tries are used up

The Flow ends as `failed` and is kept for 7 days. Look at what went wrong, fix it, and
send the Flow back with [`rewind`](history.md#go-back):

```python
fragile = client.queue(type="import")
fragile.install_policy(retry_policy=RetryPolicy(max_retries=0))
fragile.enqueue("import-9", payload="customers.csv")


def import_file(job):
    raise ValueError("line 7 has no e-mail")


fragile.worker(block_ms=1_000).run_once(import_file)

flow = client.get("import-9", payload=True)
print(flow.state, "-", flow.error.decode())
```

```text
failed - line 7 has no e-mail
```

To keep such Flows from ending, set `exhausted_to` to a state of your own, such as
`needs_help`. No worker claims it, a [query](queries.md) lists it, and a
[signal](signals.md) or a transition moves the Flow on when somebody has looked.

## Hand a Flow back

`release()` gives a Flow back when the worker is the reason, and not the work: the GPU
is gone, or this machine lacks a file. It goes to the state it came from, and no
attempt is used up. This needs ferricstore2 0.2.11 or newer.

```python
from ferricstore import release

pictures = client.queue(type="render")


def render(job):
    if not gpu_is_there():
        return release(reason="gpu lost")
    return draw(job.payload)
```

`reason`, up to 64 bytes, is kept in the history. With `run_at_ms` the Flow is not due
before that time. After 100 releases a further one counts as a retry, so a Flow that
stops every worker still comes to an end; `install_policy(max_releases=...)` sets
another number, and `flow.releases` reads the count.

[`worker.drain()`](worker.md#stop-a-worker) releases what a worker has not started when
your program is asked to stop.

## Errors of the SDK

Every error is a `FerricStoreError`, so you can catch that one. These tell you more:

| Error | What it means | What to do |
| --- | --- | --- |
| `FlowAlreadyExistsError` | There is a Flow with this id. | In a producer that repeats its calls, use `idempotent=True`. |
| `FlowNotFoundError` | There is no such Flow. | Give the `partition_key` it was created with. It may also have ended more than 7 days ago. |
| `FlowWrongStateError` | It is not in the state you said. | Read it again: somebody moved it. |
| `StaleLeaseError` | You no longer hold it: the lease ran out and another worker has it. | Stop, and do not repeat the work. In a worker this is counted as `lost`. |
| `TransactionAbortedError` | A key that the [transaction](key-value.md) watches changed, so nothing was done. | Read again and repeat the block. |
| `GovernanceError` | A budget, a limit or an effect policy said no. | `error.reason` says which: see [Governance](governance.md#when-the-answer-is-no). |
| `LockNotOwnedError` | Somebody else holds the [lock](key-value.md) now. | Stop what the lock protects. |
| `InvalidCommandError` | The call was written wrong. Nothing was sent. | Correct it: the same call never works. |
| `OverloadedError` | The server is too busy, and did not do it. | The SDK has waited and tried again already. Send less. |
| `RequestOutcomeUnknownError` | The connection was lost before the answer came. | The server may have done it or not. Read the Flow, or repeat with `idempotent=True`. |
| `FlowQueryError` | A query was refused. | `str(error)` says where and why. See [Queries](queries.md). |

A handler need not catch these, and most do not end a worker: a Flow that another worker took
is counted as `lost`, and a worker that loses the server asks again until it is back.
[Production](production.md#keep-workers-running) says what does end one.

## Next

- [Troubleshooting](troubleshooting.md): by what you see.
- [Effects](governance.md#effects): for a call that must not be made twice, to a
  service that takes no idempotency key.
