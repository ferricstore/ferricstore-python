# Quickstart

FerricStore keeps work safe between the program that asks for it and the program
that does it. A web server writes down "send Ann the welcome e-mail" and goes on.
A worker takes that piece of work, does it, and says that it is done. If the
worker crashes half way, another one takes the work over.

On this page you start a server, send e-mails through a queue, and then run an
order through several steps. It takes about ten minutes.

## Install the SDK

You need Python 3.10 or newer:

```bash
pip install ferricstore
```

## Start a server

`ferricstore2` is one program without dependencies. Download it and start it:

```sh
VERSION=0.2.14 PLATFORM=darwin-arm64  # or darwin-x64, linux-x64, linux-arm64
curl -L https://github.com/ferricstore/ferricstore2/releases/download/v$VERSION/ferricstore2-v$VERSION-$PLATFORM.tar.gz | tar -xz
./ferricstore2-v$VERSION-$PLATFORM/ferricstore2 --data-dir ./flows --http-enabled true --http-console-enabled true
```

It prints `READY port=6388` when you can connect, and stays in the foreground:
leave it running and use a second terminal. Your work is kept in `./flows`. You
can watch it in the browser at `http://127.0.0.1:8080/console`; the user is
`default`, and any password will do. (From ferricstore2 0.2.14 on,
`npx @ferricstore/ferricstore2 --data-dir ./flows` does the same.)

There is a second server, FerricStore. It runs the same work and also has
key-value commands. You need it only for [those](key-value.md).

## A queue

A queue is for work that is done in one go: an e-mail, a thumbnail, a report. This
program puts one e-mail into the queue `email`:

```python
from ferricstore import QueueClient

client = QueueClient.from_url("ferric://127.0.0.1:6388")
emails = client.queue(type="email")

emails.enqueue("welcome-ann", payload="ann@example.com")
```

`"welcome-ann"` is the **id** of this piece of work. FerricStore calls one piece of
work a **Flow**. The server has stored it on disk when `enqueue` returns.

The worker is usually another program, on as many machines as you like. It takes
Flows from the queue and calls your function, the **handler**, with each:

```python
def send_email(job):
    print("sending to", job.payload.decode())


worker = emails.worker(concurrency=10, block_ms=1_000)
worker.run_once(send_email)
```

```text
sending to ann@example.com
```

`run_once` does what is there now and returns, which is handy to try things out.
`block_ms=1_000` lets it wait up to a second when there is nothing to do yet. A
real worker calls `worker.run(send_email)`, which goes on until the program is
stopped.

What happens to the Flow depends on the handler:

- It returns: the Flow is done.
- It raises an error: the Flow is tried again a little later.
- The worker crashes: after 30 seconds the Flow is given to another worker.

So a handler can run twice for one Flow, for example when the worker crashes just
after it sent the e-mail. Make that safe: most e-mail and payment services take an
idempotency key, and the Flow's id is a good one.

The payload arrives as bytes. To send and receive dicts, make the client with
`QueueClient.from_url(url, codec=JsonCodec())`; see [codecs](codecs.md).

## A workflow

A workflow is for work with several steps, where each step must be done even when
the program dies in between. An order is paid, then shipped. Each step is a
**state**, and each state has a handler that says which state comes next:

```python
from ferricstore import JsonCodec, WorkflowClient, complete, transition

flows = WorkflowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
orders = flows.workflow(type="order", initial_state="charge")


def charge_card(order, idempotency_key):
    print("charging", order["total"], "euro")
    return {"charge_id": "ch-1"}


@orders.state("charge")
def charge(ctx):
    receipt = charge_card(ctx.payload, idempotency_key=f"{ctx.id}:charge")
    return transition("ship", values={"receipt": receipt})


@orders.state("ship", claim_values=["receipt"])
def ship(ctx):
    print("shipping, paid with", ctx.value("receipt")["charge_id"])
    return complete(result={"parcel": "P-1"})


orders.start("order-1", payload={"total": 30})

worker = orders.worker(block_ms=1_000)
while worker.run_once().claimed:
    pass
```

```text
charging 30 euro
shipping, paid with ch-1
```

`transition` stores the receipt and moves the order to `ship` in one write. From then
on the card is not charged again, whatever happens to the worker: another one goes on
with `ship` and finds the receipt.

The worker can also die in the middle of `charge`, after the payment and before the
write. The next worker then calls `charge_card` a second time. That is what the
idempotency key is for: the payment service sees the same key and charges once.

## See what happened

Every change of a Flow is written down:

```python
for event_id, event in flows.history("order-1"):
    print(event[b"event"].decode())
```

```text
created
claimed
transitioned
claimed
completed
```

The console shows the same as a page. [History](history.md) tells more, and
[queries](queries.md) find Flows by type, state and facts of your own.

## In asyncio programs

Every client, queue and workflow has an async twin with the same names:

```python
from ferricstore import AsyncQueueClient


async def main():
    client = AsyncQueueClient.from_url("ferric://127.0.0.1:6388")
    emails = client.queue(type="email")
    await emails.enqueue("welcome-ben", payload="ben@example.com")

    async def send_email(job):
        print("sending to", job.payload.decode())

    await emails.worker(concurrency=100, block_ms=1_000).run_once(send_email)
    await client.close()


await main()
```

```text
sending to ben@example.com
```

In a program of your own, write `asyncio.run(main())` in place of the last line.
More in [Async APIs](async.md).

## Which client do I need?

| You have | Use |
| --- | --- |
| Work that is done in one go | `QueueClient`, `AsyncQueueClient` |
| Work with several steps | `WorkflowClient`, `AsyncWorkflowClient` |
| Your own loop, or a tool that looks at Flows | `FlowClient`, `AsyncFlowClient` |
| A LangGraph graph that must survive a crash, and a FerricStore server | [`FerricStoreSaver`](langgraph.md) |

## Next steps

- [Concepts](concepts.md): the ten words that the other pages use.
- [Queue workers](worker.md) and [Workflows](workflow.md): everything they can do.
- [Retries and errors](retry.md): how often to try again, and when to give up.
- [An embedded node](embedded.md): the same server, started by your program or test.
- [Production](production.md): read it before the first deployment.
- [Troubleshooting](troubleshooting.md): when a Flow does not do what you expect.
