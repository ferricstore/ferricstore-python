# Async APIs

For a program that runs on `asyncio`: a FastAPI or aiohttp server, a bot, a worker that waits
for many slow services at once. Every client has an async twin with the same names, and you
write `await` before each call.

| Sync | Async |
| --- | --- |
| `QueueClient` | `AsyncQueueClient` |
| `WorkflowClient` | `AsyncWorkflowClient` |
| `FlowClient` | `AsyncFlowClient` |

Do not use a sync client in an event loop: while it waits for the server, nothing else in your
program goes on.

## A queue

```python
import asyncio

from ferricstore import AsyncQueueClient, CreateItem, JsonCodec


async def send_email(job):
    await asyncio.sleep(0.01)  # your mail service
    print("sent to", job.payload["to"])


async def main():
    client = AsyncQueueClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
    emails = client.queue(type="email")
    await emails.enqueue("welcome-ann", payload={"to": "ann@example.com"})

    worker = emails.worker(concurrency=100, batch_size=100)
    result = await worker.run_once(send_email)
    print(result.completed, "done")

    await worker.close()
    await client.close()


await main()
```

```text
sent to ann@example.com
1 done
```

In a program of your own the last line is `asyncio.run(main())`.

One process handles hundreds of jobs at once, as long as each one waits with `await`. A handler
that computes for a long time holds up all others: move that part to a thread with
`await asyncio.to_thread(resize, picture)`, or use a [sync worker](worker.md) with more
processes.

## A worker that stops well

`run` works until it is told to stop. This program goes on after a lost connection, and hands
back what it cannot finish when it gets `SIGTERM`:

<!-- not run: works until the process is told to stop -->
```python
import signal

from ferricstore import FerricStoreError


async def work():
    client = AsyncQueueClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
    stopping = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stopping.set)

    while not stopping.is_set():
        worker = client.queue(type="email").worker(concurrency=100, batch_size=100)
        running = asyncio.create_task(worker.run(send_email))
        waiting = asyncio.create_task(stopping.wait())
        await asyncio.wait({running, waiting}, return_when=asyncio.FIRST_COMPLETED)
        try:
            if stopping.is_set():
                await worker.drain(timeout=25, reason="deploy")
            await running
        except (FerricStoreError, OSError) as error:
            print("the worker ended and starts again:", repr(error))
            await asyncio.sleep(1)
        finally:
            waiting.cancel()
            await worker.close()

    await client.close()


asyncio.run(work())
```

The worker goes on by itself when the connection is lost. The loop is for what it cannot get
over, such as a server that is not there when the program starts. More about this in
[Production](production.md#keep-workers-running).

## A workflow

An async workflow is its own worker. It loads payloads only when you ask with
`claim_payload=True`:

```python
from ferricstore import AsyncWorkflowClient, complete, transition


async def order_flow():
    flows = AsyncWorkflowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
    orders = flows.workflow(
        type="order",
        initial_state="charge",
        states=["charge", "ship"],
        claim_payload=True,
        claim_values=["receipt"],
    )

    @orders.state("charge")
    async def charge(ctx):
        print("charging", ctx.payload["total"])
        return transition("ship", values={"receipt": "R-1"})

    @orders.state("ship")
    async def ship(ctx):
        return complete(result=await ctx.value("receipt"))

    await orders.start_flow("order-1", payload={"total": 30})
    while (await flows.get("order-1")).state != "completed":
        await orders.run_once()

    await orders.close()
    await flows.close()


await order_flow()
```

```text
charging 30
```

In a worker program call `await orders.run()` in place of the loop. `orders.start_workers()`
does the same in the background and returns at once.

`ctx.value`, and all calls through `ctx.flow` and `ctx.client`, need `await`. Name the values
that your handlers read in `claim_values` of the workflow. They then come with the claim; one
that is not named costs a request of its own.

## Many calls at once

One client serves all tasks of an event loop. Send calls together with `gather`, some hundred
at a time:

```python
async def add_many():
    client = AsyncQueueClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
    clicks = client.queue(type="click")
    await asyncio.gather(*(clicks.enqueue(f"click-{n}") for n in range(100)))
    await clicks.enqueue_many([CreateItem(f"view-{n}") for n in range(1_000)])
    print((await client.stats("click"))["count"])
    await client.close()


await add_many()
```

```text
1100
```

For Flows that you have at hand, `enqueue_many` does more with less than `gather`.

## What is different from the sync API

| | |
| --- | --- |
| A client belongs to one event loop. | A second loop, such as in another thread, needs its own. |
| `AsyncQueue.worker()` takes only Flows without a partition. | For others make the worker yourself: `AsyncQueueFlowWorker(client, type="email", partition_key="ANY")`. |
| A handler that computes for long without an `await` stops everything else, the renewal of its lease too. | `await asyncio.to_thread(...)` for such work. |
| Payloads of workflows are not loaded. | `claim_payload=True`. |
| A cancelled call may still have been done. | Cancelling a task stops the waiting, not the server. |
| Methods that return a future, and `autobatch`, are missing. | Make tasks. |

## See also

- [Web servers](web.md): FastAPI with a worker beside it.
- [Queue workers](worker.md) and [Workflows](workflow.md): everything else is the same there.
