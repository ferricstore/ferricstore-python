# Whole Examples

Each part of this page is a small but complete solution to a real problem. Copy the one that
is closest to yours. The functions that stand for other systems, such as a bank or a mail
service, only print here.

| Example | It shows |
| --- | --- |
| [An order that can be undone](#an-order-that-can-be-undone) | Steps, and steps back when a later one fails |
| [Update many devices](#update-many-devices) | Children, and answers that come from outside |
| [An agent with a review](#an-agent-with-a-review) | Model calls, a person who asks for changes |
| [Read a batch of documents](#read-a-batch-of-documents) | Split large input without copying it |
| [A webhook that comes twice](#a-webhook-that-comes-twice) | Work that is created once |
| [A subscription](#a-subscription) | A Flow that lives for years |

They share this beginning:

```python
import time

from ferricstore import ChildSpec, JsonCodec, WorkflowClient, complete, fail, transition

flows = WorkflowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
MINUTE = 60_000
DAY = 24 * 60 * MINUTE


def now_ms():
    return int(time.time() * 1000)
```

## An order that can be undone

An order takes a lamp from the shelf, charges the card, and sends the parcel. When the card
is refused, the lamp must go back. Give each step a state, and each step back as well:

```python
class CardRefused(Exception):
    pass


def shelf(action, item, idempotency_key):
    print("shelf:", action, item)


def charge(cents, card, idempotency_key):
    if card == "empty":
        raise CardRefused
    print("bank: charged", cents, "cents")
    return f"receipt-{idempotency_key}"


orders = flows.workflow(type="order", initial_state="reserve")


@orders.state("reserve")
def reserve(ctx):
    shelf("take", ctx.payload["item"], idempotency_key=f"{ctx.id}:reserve")
    return transition("charge")


@orders.state("charge")
def charge_card(ctx):
    order = ctx.payload
    try:
        receipt = charge(order["cents"], order["card"], idempotency_key=f"{ctx.id}:charge")
    except CardRefused:
        return transition("put_back")
    return transition("ship", values={"receipt": receipt})


@orders.state("ship")
def ship(ctx):
    return complete(result={"shipped": True, "receipt": ctx.value("receipt")})


@orders.state("put_back")
def put_back(ctx):
    shelf("put back", ctx.payload["item"], idempotency_key=f"{ctx.id}:put_back")
    return fail(error="the card was refused")


orders.start("order-1", payload={"item": "lamp", "cents": 4200, "card": "good"})
orders.start("order-2", payload={"item": "lamp", "cents": 4200, "card": "empty"})

worker = orders.worker()
while {flows.get(id).state for id in ("order-1", "order-2")} != {"completed", "failed"}:
    worker.run_once()
```

```text
shelf: take lamp
shelf: take lamp
bank: charged 4200 cents
shelf: put back lamp
```

- A refused card is not an error of your program, so it is a transition. A bank that does not
  answer is one: let the exception out, and the step is [tried again](retry.md).
- Each call has an idempotency key made of the order and the step. A step that runs twice
  then charges once.
- To undo when *any* step has used up its tries, look at `client.failures("order", …)`, or
  give the state a policy that [ends elsewhere](retry.md#when-all-tries-are-used-up).

## Update many devices

A new version goes to a thousand thermostats. Each one has to confirm it, and some are
switched off. The rollout starts a child for each device. The child sends the command and
waits for the answer, but not for ever:

```python
rollouts = flows.workflow(type="rollout", initial_state="start")
devices = flows.workflow(type="device_update")


@rollouts.state("start")
def start_devices(ctx):
    ctx.wait_for_children(
        [
            ChildSpec(
                f"{ctx.id}:{device}",
                "device_update",
                payload={"device": device, "version": ctx.payload["version"]},
            )
            for device in ctx.payload["devices"]
        ],
        wait_state="updating",
        success="report",
        failure="report",
        on_child_failed="ignore",
    )


@devices.state("queued")
def send_update(ctx):
    print("to", ctx.payload["device"], "- install", ctx.payload["version"])
    return transition("sent", run_at_ms=now_ms() + 10 * MINUTE)


@devices.state("sent")
def no_answer(ctx):
    return fail(error="no answer in ten minutes")


@devices.state("confirmed")
def confirmed(ctx):
    return complete(result="updated")


@rollouts.state("report")
def report(ctx):
    summary = ctx.flow.child_results().summary
    print(summary.completed, "updated,", summary.failed, "did not answer")
    return complete()


def on_device_message(rollout, device):
    """Your MQTT or HTTP endpoint calls this when a device confirms."""
    flows.signal(
        f"{rollout}:{device}",
        partition_key="rollouts",
        signal="confirmed",
        if_state="sent",
        transition_to="confirmed",
    )


rollouts.start(
    "fw-9",
    partition_key="rollouts",
    payload={"version": "9.1", "devices": ["hall", "kitchen"]},
)
workers = [rollouts.worker(partition_key="rollouts"), devices.worker(partition_key="rollouts")]


def work_until(id, state):
    while (flow := flows.get(id, partition_key="rollouts")) is None or flow.state != state:
        for worker in workers:
            worker.run_once()


work_until("fw-9:hall", "sent")
work_until("fw-9:kitchen", "sent")

on_device_message("fw-9", "hall")
on_device_message("fw-9", "kitchen")
work_until("fw-9", "completed")
```

```text
to hall - install 9.1
to kitchen - install 9.1
2 updated, 0 did not answer
```

- A child starts in the state `queued`, in the partition of its parent. Whoever signals or
  reads a child needs that partition, so give the rollout one that you know.
- The state `sent` has a handler that runs only when the time is up. A signal that comes
  before moves the Flow away from it.
- `on_child_failed="ignore"` lets the rollout go on when some devices stay silent.

## An agent with a review

An agent looks things up, writes an answer, and a person reads it before it goes out. The
person may ask for changes, as often as needed. Each model call is a state, so a crash does
not pay for the same call twice:

```python
def search(question):
    return ["page about lamps"]


def write(question, sources, notes):
    return f"Lamps last 15 years{' (see our test)' if notes else ''}."


answers = flows.workflow(type="answer", initial_state="search")


@answers.state("search")
def look_up(ctx):
    return transition("write", values={"sources": search(ctx.payload["question"])})


@answers.state("write")
def draft(ctx):
    text = write(ctx.payload["question"], ctx.value("sources"), notes=ctx.value("notes"))
    return transition("in_review", values={"draft": text}, override_values=["draft"])


@answers.state("send")
def send(ctx):
    print("sent:", ctx.value("draft"))
    return complete()


answers.start("answer-1", payload={"question": "How long does a lamp last?"})
worker = answers.worker()


def write_until(state):
    while flows.get("answer-1").state != state:
        worker.run_once()


write_until("in_review")
flows.signal(
    "answer-1",
    signal="change",
    if_state="in_review",
    transition_to="write",
    values={"notes": "say where that comes from"},
    override_values=["notes"],
)

write_until("in_review")
flows.signal("answer-1", signal="approve", if_state="in_review", transition_to="send")
write_until("completed")
```

```text
sent: Lamps last 15 years (see our test).
```

- `in_review` has no handler, so the Flow waits there, for a minute or a month.
- `override_values` says which named values may be replaced. All others keep what was written
  first.
- To stop a model that spends too much, put a [budget](governance.md#budgets) around the
  state. To keep a LangGraph agent this way, see [LangGraph](langgraph.md).

## Read a batch of documents

An archive holds hundreds of documents. Each is read by itself, on any machine, and then the
results are put together. Store each document once and give the child a reference, so that no
Flow carries it around:

```python
batches = flows.workflow(type="batch", initial_state="split")
documents = flows.workflow(type="document")


@batches.state("split")
def split(ctx):
    children = []
    for name, text in ctx.payload["files"].items():
        stored = ctx.client.value_put(text, partition_key=ctx.partition_key, ttl_ms=7 * DAY)
        children.append(
            ChildSpec(f"{ctx.id}:{name}", "document", value_refs={"text": stored[b"ref"]})
        )
    ctx.wait_for_children(children, wait_state="reading", success="join", failure="join")


@documents.state("queued")
def read(ctx):
    return complete(result=len(ctx.value("text").split()))


@batches.state("join")
def join(ctx):
    words = {child.id: child.result for child in ctx.flow.child_results().children}
    print(sorted(words.items()))
    return complete()


batches.start(
    "batch-1",
    partition_key="acme",
    payload={"files": {"a.txt": "one two three", "b.txt": "four five"}},
)

batch_worker = batches.worker(partition_key="ANY")
document_worker = documents.worker(partition_key="ANY")
while flows.get("batch-1", partition_key="acme").state != "completed":
    batch_worker.run_once()
    document_worker.run_once()
```

```text
[('batch-1:a.txt', 3), ('batch-1:b.txt', 2)]
```

- Children live in the partition of their parent, and a stored value belongs to a partition:
  hence `partition_key=ctx.partition_key`.
- Files of many megabytes belong in object storage. Put their address in the payload.

## A webhook that comes twice

Other services send the same event again when your answer was slow. Take the event's own id
as the Flow's id. The second one then changes nothing, and gets the same answer:

```python
from ferricstore import QueueClient

queue = QueueClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
events = queue.queue(type="webhook")


def on_webhook(event):
    events.enqueue(f"stripe:{event['id']}", payload=event, idempotent=True)
    return 200


print(on_webhook({"id": "evt_7", "type": "paid"}), on_webhook({"id": "evt_7", "type": "paid"}))
print(queue.stats("webhook")["count"])
```

```text
200 200
1
```

Answer the service at once and do the work in a worker. If the event belongs to a Flow that
waits for it, [signal](signals.md) that Flow in place of making a new one.

## A subscription

A subscription is billed every month until it is cancelled. It needs no table and no nightly
job: it is a Flow that sleeps between two bills.

```python
subscriptions = flows.workflow(type="subscription", initial_state="bill")


@subscriptions.state("bill")
def bill(ctx):
    print("bill", ctx.payload["customer"])
    return transition("bill", run_at_ms=now_ms() + 30 * DAY)


subscriptions.start("sub-ann", payload={"customer": "ann"})
subscriptions.worker(block_ms=1_000).run_once()
print(flows.get("sub-ann").state)
```

```text
bill ann
bill
```

To end it, signal it to a state of its own, or cancel it:

```python
sleeping = flows.get("sub-ann")
flows.cancel("sub-ann", fencing_token=sleeping.fencing_token, reason="moved away")
print(flows.get("sub-ann").state)
```

```text
cancelled
```

The month counts from the moment the bill was sent. For the first of each month use a
[schedule](schedules.md).
