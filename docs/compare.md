# If You Know Celery, Temporal, or DBOS

You have used one of these, and want to know what the same thing is called here, and what is
different.

| You know | Here |
| --- | --- |
| Celery: a task, `delay()` | A Flow, `queue.enqueue(...)` |
| Celery: a worker | `queue.worker(...).run(handler)` |
| Celery: the broker and the result backend | The server. There is one, and it keeps both. |
| Celery beat | A [schedule](schedules.md) |
| Celery: a group, a chord | [Children](children.md) |
| Temporal: a workflow | A Flow with states |
| Temporal: a task queue | The type of the Flow, and its state |
| Temporal: an activity | A state's handler, or `ctx.step(...)` in a handler |
| Temporal: a signal, a timer, a child workflow | [`signal`](signals.md), `run_at_ms`, `ctx.wait_for_children(...)` |
| DBOS: a queued workflow | `QueueClient` |
| DBOS: a workflow with steps | `WorkflowClient` with a state for each step |

## Compared with Celery

Celery hands tasks to workers through a broker. Here the server keeps each piece of work until
it has ended, with its state and its history. A worker that dies loses nothing, and you can
look at a Flow while it runs and after it.

```python
from ferricstore import JsonCodec, QueueClient

client = QueueClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
emails = client.queue(type="email")


def send_email(job):  # @app.task def send_email(to): ...
    print("sending to", job.payload["to"])


emails.enqueue("email-1", payload={"to": "ann@example.com"})  # send_email.delay("ann@...")
emails.worker(block_ms=1_000).run_once(send_email)  # celery worker
print(client.get("email-1").state)  # result.state
```

```text
sending to ann@example.com
completed
```

What to look out for:

- You choose the id. The same id twice is one piece of work.
- A failed task is tried again by itself: 3 times, unless a [policy](retry.md) says otherwise.
- `None` as a result is a result. An exception means "try again".

## Compared with Temporal

You deploy the same way: a web server starts work, and workers of yours do it. What differs is
how a workflow goes on after a crash.

Temporal runs your workflow function again from the top and replays its history, so the
function must do the same each time. Here nothing is replayed. A Flow is in a *state*, and goes
on with the handler of that state. So a point that must survive a crash becomes a state:

```python
from ferricstore import WorkflowClient, complete, transition

flows = WorkflowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
orders = flows.workflow(type="order", initial_state="charge")


@orders.state("charge")
def charge(ctx):  # await workflow.execute_activity(charge, ...)
    print("charge", ctx.payload["total"])
    return transition("ship")


@orders.state("ship")
def ship(ctx):  # await workflow.execute_activity(ship, ...)
    print("ship")
    return complete()


orders.start("order-1", payload={"total": 30})
worker = orders.worker()
while flows.get("order-1").state != "completed":
    worker.run_once()
```

```text
charge 30
ship
```

- A handler may use the clock, random numbers and the network as it likes.
- There is no limit on the length of a history that a worker has to replay.
- A loop over many steps is a state that goes to itself.
- You can change the code while Flows run, as long as the old states keep a handler:
  [Change a workflow that is running](workflow.md#change-a-workflow-that-is-running).

[Coming from Temporal](https://github.com/ferricstore/ferricstore#coming-from-temporal) goes
through all concepts one by one.

## Compared with DBOS

DBOS stores the steps of an ordinary function in your Postgres database. Here the server is a
program of its own, and workers in any language can take part. `ctx.step` is the closest to a
DBOS step: it runs a function, stores the result, and does not run it again after a crash. See
[Several steps in one handler](workflow.md#several-steps-in-one-handler).

## See also

- [Concepts](concepts.md): the words used here.
- [Which API to use](sdk.md).
