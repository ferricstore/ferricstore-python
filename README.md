# FerricStore Python SDK

Work that must not get lost: an e-mail to send, a payment to take, an order with five steps,
an agent that waits for an approval. Your program hands it to a FerricStore server, which
writes it to disk. Workers do it, on as many machines as you like. When one of them dies half
way, another goes on.

This package is the Python client: queues, workflows, schedules, approvals and queries, sync
and async.

```python
from ferricstore import QueueClient

client = QueueClient.from_url("ferric://127.0.0.1:6388")
emails = client.queue(type="email")

emails.enqueue("welcome-ann", payload="ann@example.com")


def send_email(job):
    print("sending to", job.payload.decode())


emails.worker(concurrency=10, block_ms=1_000).run_once(send_email)
```

```text
sending to ann@example.com
```

A real worker calls `run(send_email)` and goes on until you stop it. When the handler raises,
the e-mail is tried again a little later.

## Install

```bash
pip install ferricstore
```

Python 3.10 or newer. Then start a server on your machine:

```sh
VERSION=0.2.18 PLATFORM=darwin-arm64  # or darwin-x64, linux-x64, linux-arm64
curl -L https://github.com/ferricstore/ferricstore2/releases/download/v$VERSION/ferricstore2-v$VERSION-$PLATFORM.tar.gz | tar -xz
./ferricstore2-v$VERSION-$PLATFORM/ferricstore2 --data-dir ./flows
```

The [Quickstart](docs/quickstart.md) takes you from here to a workflow in ten minutes.

## Work with several steps

Each step is a state, and each state has a handler that says what comes next. What a handler
returned is on disk before the next one starts:

```python
from ferricstore import JsonCodec, WorkflowClient, complete, transition

flows = WorkflowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
orders = flows.workflow(type="order", initial_state="charge")


@orders.state("charge")
def charge(ctx):
    print("charging", ctx.payload["total"], "euro")
    return transition("ship", values={"receipt": "R-556"})


@orders.state("ship")
def ship(ctx):
    print("shipping", ctx.id)
    return complete()


orders.start("order-7", payload={"total": 30})

worker = orders.worker(block_ms=1_000)
while flows.get("order-7").state != "completed":
    worker.run_once()
```

```text
charging 30 euro
shipping order-7
```

A handler is an ordinary function, and the server never replays it to find out where it was.
It can run twice for one step, when a worker dies between the work and the answer. So give
other services an idempotency key.

## What is in it

| | |
| --- | --- |
| [Queue workers](docs/worker.md) | Retries, priorities, order, batches, preferred states, worker pools, clean shutdown. |
| [Workflows](docs/workflow.md) | States, durable steps, waiting without holding a worker. |
| [Retries and errors](docs/retry.md) | How often, how long between, and what then. |
| [Children](docs/children.md) | Split work up, and go on when all parts are done. |
| [Signals](docs/signals.md) | Wait for a payment, a webhook, a person. |
| [Schedules](docs/schedules.md) | Every night at two, or once next Tuesday. |
| [Governance](docs/governance.md) | Approvals, budgets, limits, and calls that must not happen twice. |
| [Queries](docs/queries.md) and [history](docs/history.md) | What failed today, and why. Go back and run it again. |
| [Archive](docs/archive.md) | Keep finished Flows in S3, read, list, restore, and erase them. |
| [Push](docs/push.md) | The server sends the work, for things a user waits for. |
| [Security](docs/security.md) | ACL users, temporary logins, and automatic worker self-renewal. |
| [LangGraph and LangChain](docs/langgraph.md) | A graph as a step of a workflow, with retries and questions to a person. |
| [Check a workflow](docs/check.md) | `python -m ferricstore.check .` finds states that lead nowhere before you run anything. |
| [Key-value stores](docs/key-value.md) | Deprecated legacy KV API (not served by `ferricstore2`). |

[All guides](docs/index.md). Every class and method also has a comment with an example:
`help(ferricstore.QueueClient)`.

## Server

Python SDK `0.24.0` targets Rust [`ferricstore2`](https://github.com/ferricstore/ferricstore2)
(`v0.2.18`), a single workflow-only binary for queues, workflows, schedules, governance,
queries, push delivery, and S3 archive.

Clients connect with `ferric://`, `ferrics://` (TLS), or `https://` (HTTP/1.1 JSON or
MessagePack): see [Connect to a server](docs/transports.md).

## Status

Public alpha `0.24.0`. The API may change before `1.0`; the
[changelog](https://github.com/ferricstore/ferricstore-python/blob/main/CHANGELOG.md) says
what did. [Project status](docs/status.md) says what is stable enough to try, and
[Production](docs/production.md) what to set before you rely on it.

## More

- Whole programs are in [`examples/`](https://github.com/ferricstore/ferricstore-python/tree/main/examples):
  a queue worker, an order workflow, children, an agent with LangGraph.
- [Local development](docs/local-development.md): work on the SDK itself.
- [Contributing](CONTRIBUTING.md), [code of conduct](CODE_OF_CONDUCT.md),
  [security reports](SECURITY.md), [releases](RELEASE.md).
