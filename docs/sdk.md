# Which API to Use

The SDK has three clients, one above the other. This page helps you choose, and shows what
they share: one connection, one set of defaults, one way to answer.

| You want to | Use | In asyncio programs |
| --- | --- | --- |
| Do pieces of work that are done in one go: send, resize, index | `QueueClient` | `AsyncQueueClient` |
| Do work with several steps, waits or decisions: an order, a sign-up, an agent | `WorkflowClient` | `AsyncWorkflowClient` |
| Write a worker loop of your own, or a tool that looks at Flows | `FlowClient` | `AsyncFlowClient` |
| Run a LangGraph graph as a workflow step | [`LangGraphFlow`](langgraph.md) | `AsyncLangGraphFlow` |
| Legacy key-value helpers (deprecated; not served by `ferricstore2`) | [Key-value stores](key-value.md) | [Key-value stores](key-value.md) |

Begin with a queue. When one handler does two things that must not both be repeated, make it a
workflow with a state for each.

## They work on the same Flows

A queue and a workflow are two ways to say the same thing: Flows of one type, in states. So a
web server may add work with one, and a worker may take it with another:

```python
from ferricstore import JsonCodec, QueueClient, WorkflowClient, complete

address = "ferric://127.0.0.1:6388"

web = QueueClient.from_url(address, codec=JsonCodec())
web.queue(type="invoice").enqueue("invoice-1", payload={"total": 30})

flows = WorkflowClient.from_url(address, codec=JsonCodec())
invoices = flows.workflow(type="invoice", initial_state="queued")


@invoices.state("queued")
def send_invoice(ctx):
    return complete(result={"sent": ctx.payload["total"]})


invoices.worker(block_ms=1_000).run_once()
print(web.get("invoice-1").state)
```

```text
completed
```

`web.get` is a method of `FlowClient`. The high-level clients pass on every call that they do
not have themselves, so you need no second client to read a Flow, send a signal or make a
schedule. [The client, call by call](client.md) lists them all.

## One client for the whole program

Make one client when the program starts, use it from every thread, and close it at the end. It
opens its connection by itself, and opens a lost one again. A queue or a workflow is a small
object on top: make as many as you like.

`with closing(client):` from `contextlib` closes a client at the end of a block. The clients
themselves cannot be used in `with`.

## Defaults in one place

What you set on the client counts for all its queues, workflows and workers. What you say
later, closer to the work, wins:

```python
from ferricstore import RetryPolicy, WorkerConfig

client = QueueClient.from_url(
    address,
    codec=JsonCodec(),
    timeout=10,
    retry_policy=RetryPolicy(max_retries=10, backoff="exponential", base_ms=500, max_ms=60_000),
    worker_config=WorkerConfig(concurrency=20, batch_size=40),
)

emails = client.queue(type="email")
films = client.queue(type="encode", retry_policy=RetryPolicy(max_retries=2))

emails.worker()  # 20 threads
films.worker(concurrency=1, batch_size=1)  # one film at a time
```

A retry policy lives on the server. Call `install_policy()` once when the program starts, or
the server uses its own: [Retries and errors](retry.md#how-often-and-how-long-to-wait).
[Configuration](configuration.md) lists every setting.

## What you import

| For | From `ferricstore` |
| --- | --- |
| What a workflow handler returns | `transition`, `complete`, `retry`, `fail`, `release` |
| Many Flows in one call | `CreateItem`, `ChildSpec` |
| What a claim gives you, and what a `_many` call takes | `FlowRecord`, `ClaimedFlow`, `FencedItem` |
| Settings | `RetryPolicy`, `FlowStatePolicy`, `ExceptionPolicy`, `WorkerConfig`, `ValueConfig`, `BudgetPolicy`, `BackpressurePolicy` |
| Payloads | `JsonCodec`, `RawCodec`, or [your own](codecs.md) |
| Queries | `FlowQuery`, `FlowFields`, `flow_param` |
| Errors | `FerricStoreError` and [those below it](retry.md#errors-of-the-sdk) |

`help(name)` shows what each is for, with an example. The package has types, so an editor and
mypy know them all.

Some parts need more packages. Install them with the SDK:

| Install | For |
| --- | --- |
| `ferricstore[langgraph]`, `ferricstore[langchain]` | [LangGraph and LangChain](langgraph.md) |
| `ferricstore[http2]` | Many requests at once over one HTTPS connection (through an HTTP/2 gateway) |
| `ferricstore[compact]` | Smaller HTTP requests, for payloads of `bytes` |

## Versions

```python
import ferricstore

print("ferricstore", ferricstore.__version__)
```

```text
ferricstore ...
```

This SDK targets Rust `ferricstore2` (`v0.2.17`). Calls that need a newer server release say
so in their comments. A server that does not know a call refuses it with an error; nothing
else happens.

## See also

- [Quickstart](quickstart.md): the first queue and the first workflow.
- [Async APIs](async.md): the same in asyncio programs.
- [Connect to a server](transports.md): addresses, users, TLS, timeouts.
