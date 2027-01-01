# Workflows and States

A workflow is for work with several steps that must all happen, also when the
program dies in between: charge the card, pack the parcel, ship it, write the
invoice. Each step is a **state**, and a state has a **handler**, a function that does
the step and says which state comes next. The server keeps how far each order has
come, so any worker can go on where another one stopped.

For work that is done in one go, a [queue](worker.md) is simpler. For asyncio
programs see [Async APIs](async.md): the names are the same.

## A complete workflow

```python
from ferricstore import JsonCodec, WorkflowClient, complete, transition

flows = WorkflowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
orders = flows.workflow(type="order", initial_state="charge")


def charge_card(total, idempotency_key):
    print("charging", total, "euro")
    return {"charge_id": "ch-1"}


@orders.state("charge")
def charge(ctx):
    receipt = charge_card(ctx.payload["total"], idempotency_key=f"{ctx.id}:charge")
    return transition("ship", values={"receipt": receipt})


@orders.state("ship", claim_values=["receipt"])
def ship(ctx):
    print("shipping", ctx.id, "paid with", ctx.value("receipt")["charge_id"])
    return complete(result={"parcel": "P-1"})
```

Start an order, in the web server for example. Then run the worker, usually in
another program that has the same handlers:

```python
orders.start("order-1", payload={"total": 30})

worker = orders.worker(block_ms=1_000)
while worker.run_once().claimed:
    pass
```

```text
charging 30 euro
shipping order-1 paid with ch-1
```

`run_once` works on one state and returns; the states take turns. A worker program
calls `worker.run()`, which goes on until `stop()` or `drain()`.

A handler that raises an error is called again after a wait, and so is the handler of
a worker that died. So each handler can run more than once: give every outside
service an idempotency key made of the Flow's id and the step, as `charge_card` gets
here.

`python -m ferricstore.check .` reads your code and [tells you](check.md) when a state has no
handler, a `return` is missing, or a Flow can never end. Run it after each change.

## What a handler gets

The one argument of a handler is its context:

| Attribute | What it is |
| --- | --- |
| `ctx.id`, `ctx.partition_key` | Which Flow this is. |
| `ctx.payload` | The input, as the codec returns it. |
| `ctx.value("receipt")` | A [named value](data.md). Loaded with the Flow when it is in `claim_values`, else fetched now. |
| `ctx.correlation_id`, `ctx.parent_flow_id` | What it belongs to, when that was given. |
| `ctx.fencing_token` | A number that goes up with every claim, to give to your own database. |
| `ctx.flow` | More calls about this Flow: `extend_lease`, `signal`, `child_results` and others. |
| `ctx.step`, `ctx.effect`, `ctx.budget` | See [Several steps in one handler](#several-steps-in-one-handler) and [Governance](governance.md). |

## What a handler returns

| Return | The Flow |
| --- | --- |
| `transition("ship")` | moves to the state `ship`. Can also set `payload`, `values`, `attributes_merge` and `run_at_ms`. |
| `complete(result=...)` | ends as `completed`. Any other value you return does the same. |
| `retry(error=...)` | is tried again after the wait of its policy, or at `run_at_ms`. |
| `fail(error=...)` | ends as `failed`: trying again would not help. |
| `release(reason=...)` | goes back untouched, for another worker. Needs ferricstore2 0.2.11 or newer. |

[Retries and errors](retry.md) says when to choose which.

## Settings of a state

```python
@orders.state("invoice", lease_ms=120_000, claim_values=["receipt"], exception_policy="fail")
def invoice(ctx):
    return complete(result=f"invoice for {ctx.value('receipt')['charge_id']}")
```

| Setting | Default | What it is for |
| --- | --- | --- |
| `lease_ms` | 30,000 | How long the Flow of a crashed worker waits for another one. A worker that lives [renews it](worker.md#long-work) until the handler is done. |
| `claim_values` | none | Named values to load together with the Flow. |
| `retry_policy` | the workflow's | How often to try again. Sent to the server by `orders.install_policy()`. |
| `exception_policy` | `"retry"` | What an error in the handler does: `"retry"`, `"fail"` or `"raise"`. |
| `mode` | `"parallel"` | `"fifo"` handles the Flows of one partition one at a time, in order. |
| `budget` | none | A [spending limit](governance.md#budgets) around the handler. |

## Wait for a time

Move the Flow to a state with `run_at_ms`. A Flow that waits does not occupy a worker,
and a week is as good as a second:

```python
import time

trials = flows.workflow(type="trial", initial_state="welcome")


@trials.state("welcome")
def welcome(ctx):
    print("welcome", ctx.payload["name"])
    in_a_week = int(time.time() * 1000) + 7 * 24 * 60 * 60 * 1000
    return transition("remind", run_at_ms=in_a_week)


@trials.state("remind")
def remind(ctx):
    print("your trial ends tomorrow")
    return complete()


trials.start("trial-ann", payload={"name": "Ann"})
trials.worker(block_ms=1_000).run_once()
print(trials.get("trial-ann").state)
```

```text
welcome Ann
remind
```

## Wait for a person or another system

Move the Flow to a state without a handler. It stays there until a
[signal](signals.md) moves it on. Give this state no handler, or a worker takes the Flow at once:

```python
refunds = flows.workflow(type="refund", initial_state="ask")


@refunds.state("ask")
def ask(ctx):
    print("mail to the manager: may we refund", ctx.payload["total"], "euro?")
    return transition("waiting_for_manager")


@refunds.state("pay")
def pay(ctx):
    print("paid back, approved by", ctx.value("manager"))
    return complete()


refunds.start("refund-7", payload={"total": 80})
worker = refunds.worker(block_ms=1_000)
worker.run_once()

# Later, in the web server, when the manager clicks:
refunds.signal(
    "refund-7",
    signal="approved",
    if_state="waiting_for_manager",
    transition_to="pay",
    values={"manager": "Eve"},
)
while not worker.run_once().claimed:
    pass
```

```text
mail to the manager: may we refund 80 euro?
paid back, approved by Eve
```

## Several steps in one handler

Usually one state for each thing that must not be done twice is all you need. When a
handler should go on by itself after such a step, without letting go of the Flow, use
`ctx.step`. It runs a function, and stores what it returned in the same write that
moves the Flow to `to_state`:

```python
trips = flows.workflow(type="trip", initial_state="flight")


def book(what, idempotency_key):
    print("booking the", what)
    return {"ticket": f"{what}-77"}


@trips.state("flight")
def flight(ctx):
    ctx.step(
        name="flight",
        run=lambda: book("flight", idempotency_key=f"{ctx.id}:flight"),
        to_state="hotel",
    )
    return hotel(ctx)


@trips.state("hotel")
def hotel(ctx):
    ctx.step(
        name="hotel",
        run=lambda: book("hotel", idempotency_key=f"{ctx.id}:hotel"),
        to_state="confirm",
    )
    return confirm(ctx)


@trips.state("confirm")
def confirm(ctx):
    print("booked:", ctx.value("flight")["ticket"], ctx.value("hotel")["ticket"])
    return complete()


trips.start("trip-1")
print(trips.worker(block_ms=1_000).run_once().applied, trips.get("trip-1").state)
```

```text
booking the flight
booking the hotel
booked: flight-77 hotel-77
1 completed
```

The three states were worked on in one go. If the worker had died after the flight,
the next one would have started with the state `hotel` and found the ticket with
`ctx.value("flight")`. For that:

- Give every state that a step or `advance` moves to a handler that can go on from there.
- The step's `name` is how the server finds the stored result. It
  must remain stable across retries, and across your deployments. A step whose result is
  stored is not run again: the stored result comes back.
- The worker can still die between the booking and the write. The next one then books
  again, so give the airline a stable provider idempotency key, as above.

In a loop of your own, without `WorkflowClient`, the client has the same two calls.
Both return the job with its new state and lease:

```python
from ferricstore import FlowClient

client = FlowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
client.create("trip-2", type="tour", state="check")

[job] = client.claim_flows("tour", state="check", worker="w1", include_state=True, block_ms=1_000)
job = client.advance(job, to_state="flight")
job, ticket = client.step(
    job,
    name="flight",
    run=lambda: book("flight", idempotency_key="trip-2:flight"),
    to_state="hotel",
)
print(job.run_state, ticket)
```

```text
booking the flight
hotel {'ticket': 'flight-77'}
```

`advance` only moves the Flow and keeps it. The older `step_continue()` does the same
with every token given by hand; use `advance` in new code.

## Run the workers

```python
worker = orders.worker(states=["charge", "ship"], batch_size=20, block_ms=5_000)
```

| Setting | Default | What it is for |
| --- | --- | --- |
| `states` | all with a handler | Let some machines do only some steps, such as those with a GPU. |
| `batch_size` | 10 | How many Flows to take at once. They are handled one after the other. |
| `block_ms` | off | With nothing to do, let the server answer the moment there is work. `0` waits without a server-side timeout (`BLOCK 0`), so `run_once()` waits until work arrives instead of returning on an idle queue. |
| `partition_key` | none | One partition, or `"ANY"` for all. Without it the worker sees only Flows made without a partition. |
| `prefer_states` | none | States to take Flows from first (up to 16; needs `ferricstore2` 0.2.18+). Shares `prefer_window_ms` with `prefer_partitions` and automatically uses multi-state claiming so preferences apply across states. |
| `prefer_window_ms` | 60,000 | How long a Flow may be passed over for a preferred partition or state, in milliseconds. |
| `worker_pool` | none | Opt-in `WorkerPoolConfig` for server-coordinated preferred partition rendezvous (`ferricstore2` 0.2.18+). Cannot be combined with `prefer_partitions`. |
| `priority` | all, highest first | Only this priority. |
| `apply_async_depth` | 0 | Handle this many batches at the same time as the next is claimed. |

A workflow worker runs its handlers one after the other. For more at once, start more
processes, or use [`AsyncWorkflowClient`](async.md) when handlers wait for other
services. `drain()` stops a worker and hands back what it has not started, as for a
[queue worker](worker.md#stop-a-worker).

When a worker dies, its Flow comes to the next worker of this type that claims, also to
one that asked for another state. That worker then runs the handler of the state the Flow
is in. When it does not work on that state, it puts the Flow back: an order whose cashier
died comes to a packer, waits in `charge` again, and goes to the next cashier. So give
every state that `step` or `advance` moves to a handler; without one, a Flow whose worker
dies there stays in that state.

## Partitions from your own facts

To keep the orders of a customer together, name the facts that make up the partition.
`start` then takes them as arguments:

```python
sales = flows.workflow(type="sale", initial_state="charge", partition_by=["customer"])
sales.start("sale-1", customer="acme", payload={"total": 12})

print(sales.partition_key({"customer": "acme"}))
```

```text
fpk:4:acme
```

Workers then need `partition_key="ANY"`, or that key.

## Change a workflow that is running

Flows live longer than your code. An order that waits in `ship` today is handled by
the program you deploy tomorrow:

- Add states freely. Keep the handler of a state you no longer enter until no Flow is
  in it. `flows.stats("order", state="ship")["count"]` counts them; add the
  `partition_key` for Flows that have one.
- Keep the names of states and steps, and keep reading payloads of the old shape.
- To send a Flow back to a state after a fix, use [`rewind`](history.md#go-back).

## A workflow as a class

When handlers share helpers, or you want to test a workflow by itself, write it as a
class:

```python
from ferricstore import Workflow, state


class Signup(Workflow):
    type = "signup"
    initial_state = "create_account"

    @state("create_account")
    def create_account(self, ctx):
        return transition("say_hello", payload={"name": ctx.payload["name"].title()})

    @state("say_hello")
    def say_hello(self, ctx):
        print("hello", ctx.payload["name"])
        return complete()


signups = Signup(client)
signups.enqueue("signup-1", payload={"name": "ann"})
worker = signups.worker(block_ms=1_000)
while worker.run_once().claimed:
    pass
```

```text
hello Ann
```

## Next

- [Check a workflow](check.md): find mistakes in the states before you run it.
- [Payloads and values](data.md): what to put where between two states.
- [Children](children.md): split work up, and go on when all parts are done.
- [Governance](governance.md): budgets, approvals, and limits around a state.
- [History](history.md) and [Queries](queries.md): what happened to one order, and
  which orders are stuck.
