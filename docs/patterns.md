# Patterns

You know the problem and look for the part of the SDK that solves it. Each row leads to an
example that runs.

| You want | Use | Where |
| --- | --- | --- |
| Do something after the web request | A queue | [Web servers](web.md) |
| Never do the same thing twice | A Flow id from your own data, `idempotent=True`, and an idempotency key for other services | [Production](production.md#make-every-step-safe-to-repeat) |
| Go on where it stopped after a crash | A state for each step | [Workflows](workflow.md#a-complete-workflow) |
| Undo the first steps when a later one fails | States that go back | [An order that can be undone](use-cases.md#an-order-that-can-be-undone) |
| Wait for a payment, a webhook, a person | A state without a handler, and a signal | [Signals](signals.md#wait-for-a-payment) |
| Wait, but only for a while | The same state with `run_at_ms` and a handler for the time-out | [Signals](signals.md#wait-but-not-for-ever) |
| Ask a person, on record | An approval | [Governance](governance.md#approvals) |
| Do a thousand parts at once, then go on | Children | [Children](children.md) |
| Handle the messages of one customer in order | A partition for the customer, and a `fifo` state | [Queue workers](worker.md#one-at-a-time-in-order) |
| Let urgent work go first | `priority` | [Queue workers](worker.md#priorities) |
| Do something every night | A schedule | [Schedules](schedules.md) |
| Do something in three days | `run_at_ms` | [Workflows](workflow.md#wait-for-a-time) |
| Call a service at most 100 times a second | A limit | [Governance](governance.md#limits) |
| Stop when the money is spent | A budget | [Governance](governance.md#budgets) |
| Leave a service alone while it is down | A circuit | [Governance](governance.md#circuits) |
| Share a large input between Flows | A stored value and its reference | [Payloads and values](data.md#one-value-for-many-flows) |
| Answer a user in the fewest milliseconds | Push | [Push](push.md) |
| Find what failed, and run it again | `failures`, and `rewind` | [Queries](queries.md#lists), [history](history.md#go-back) |
| Try two versions of a step on real work | Copies of a Flow | [History](history.md#try-another-way-with-copies) |
| Keep the state of an agent | The LangGraph saver, on a FerricStore server | [LangGraph](langgraph.md) |
| Keep a result that is slow to make | `fetch_or_compute`, on a FerricStore server | [Key-value stores](key-value.md#cache-slow-work) |

## Where to put data

| Data | Place |
| --- | --- |
| What every step needs, and is small | The payload |
| What only one step needs, or is large | A named value |
| The same for many Flows | `value_put`, and a reference in each Flow |
| What a step found out, for later steps | A named value: `transition(..., values={...})` |
| What came out in the end | The result: `complete(result=...)` |
| What you want to search by | Attributes |
| Files of many megabytes | Your object storage, and its address in the payload |

[Payloads and values](data.md) explains each of them.

## The smallest whole pattern

A step that calls another service, safe to repeat:

```python
from ferricstore import JsonCodec, WorkflowClient, complete, transition

flows = WorkflowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
refunds = flows.workflow(type="refund", initial_state="pay_back")


def pay_back_at_bank(cents, idempotency_key):
    return f"receipt for {idempotency_key}"


@refunds.state("pay_back")
def pay_back(ctx):
    receipt = pay_back_at_bank(ctx.payload["cents"], idempotency_key=f"{ctx.id}:pay_back")
    return transition("tell_customer", values={"receipt": receipt})


@refunds.state("tell_customer")
def tell_customer(ctx):
    print("mail with", ctx.value("receipt"))
    return complete()


refunds.start("refund-1", payload={"cents": 900}, idempotent=True)
worker = refunds.worker()
while flows.get("refund-1").state != "completed":
    worker.run_once()
```

```text
mail with receipt for refund-1:pay_back
```

More: [whole examples](use-cases.md).
