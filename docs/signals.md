# Signals

Much work has to wait for something outside: the customer pays, a manager approves, a
webhook comes, a person answers an e-mail. The Flow then waits in a state that no worker
claims, and holds no worker and no connection. Whoever learns of the event sends the Flow
a **signal**, which says what happened and moves the Flow on.

## Wait for a payment

The first worker sends the invoice and lets the Flow wait. `awaiting_payment` has no
handler, so it stays there:

```python
from ferricstore import JsonCodec, WorkflowClient, complete, transition

flows = WorkflowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
orders = flows.workflow(type="order", initial_state="invoice")


@orders.state("invoice")
def invoice(ctx):
    print("invoice for", ctx.payload["total"], "euro sent")
    return transition("awaiting_payment")


@orders.state("ship", claim_values=["receipt"])
def ship(ctx):
    print("paid with", ctx.value("receipt"))
    return complete()


orders.start("order-7", payload={"total": 30})
worker = orders.worker(block_ms=1_000)
worker.run_once()
```

```text
invoice for 30 euro sent
```

Days later the payment service calls your web server. That handler sends the signal:

```python
from ferricstore import FerricStoreError


def on_payment(event):
    try:
        flows.signal(
            event["order"],
            signal="paid",
            if_state="awaiting_payment",
            transition_to="ship",
            idempotency_key=event["id"],
            values={"receipt": event["receipt"]},
        )
    except FerricStoreError:
        if flows.get(event["order"]).state == "awaiting_payment":
            raise  # not handled yet: let the payment service send it again


on_payment({"id": "evt_81", "order": "order-7", "receipt": "R-556"})
on_payment({"id": "evt_81", "order": "order-7", "receipt": "R-556"})  # sent twice

while flows.get("order-7").state != "completed":
    worker.run_once()
```

```text
paid with R-556
```

Payment services send the same event more than once. The second signal cannot move the
order again, because the order is no longer in `awaiting_payment`. ferricstore2 also knows
the `idempotency_key` and answers a repeat like the first. FerricStore refuses the repeat
with `ERR flow state mismatch`, which is why the function looks at the state.

## What a signal can do

| Argument | What it is for |
| --- | --- |
| `signal` | What happened, in a name of your own. Kept in the history. |
| `transition_to` | Move the Flow to this state. Needs `if_state`. |
| `if_state` | Move it only from this state, or from one of a list. |
| `idempotency_key` | The event's own id. The same key with other content is refused. |
| `values` | Named values to leave with the Flow for the next handler. |
| `override_values` | Which of these may replace a value that is there. |
| `run_at_ms` | With a move: do not start before this time. |
| `partition_key` | The partition the Flow was created with. |

A signal needs no lease, so a web server can send one while a worker holds the Flow.

## Only leave a note

Without `transition_to` the Flow stays where it is. The signal goes into its history and
its values are there for the next handler:

```python
from ferricstore import FlowClient

client = FlowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
client.create("ticket-1", type="ticket", state="open")
client.signal("ticket-1", signal="customer_wrote", values={"last_message": "any news?"})

ticket = client.get("ticket-1", values=["last_message"])
print(ticket.state, ticket.values)
```

```text
open {'last_message': 'any news?'}
```

`if_state` is not looked at in this case: a signal that moves nothing is stored whatever
state the Flow is in.

## When the Flow is somewhere else

A signal that should move the Flow is refused when the Flow is not in `if_state`, for
example because the order was cancelled in the meantime. Decide in the web server what
that means:

```python
try:
    client.signal("ticket-1", signal="solved", if_state="waiting", transition_to="close")
except FerricStoreError as error:
    print(error)
```

```text
ERR flow state mismatch
```

A signal can also come before the Flow is there, or before it has reached the waiting
state. Then nothing is stored. Create the Flow before you ask for the payment, and let
the web server answer the webhook with an error, so that the payment service sends it
again.

## Wait, but not for ever

A Flow in a state without a handler waits until somebody moves it. To give up after a
week, give its type a `max_active_ms`, or give the waiting state a handler and a time:
move to it with `run_at_ms` a week from now. If the signal comes first, the Flow goes on;
if not, the handler runs and writes a reminder:

```python
import time

trips = flows.workflow(type="trip", initial_state="offer")


@trips.state("offer")
def offer(ctx):
    a_moment = int(time.time() * 1000) + 200  # a week, in a real program
    return transition("awaiting_answer", run_at_ms=a_moment)


@trips.state("awaiting_answer")
def no_answer(ctx):
    print("no answer yet, writing a reminder")
    return complete()


trips.start("trip-1")
worker = trips.worker(block_ms=1_000)
while flows.get("trip-1").state != "completed":
    worker.run_once()
```

```text
no answer yet, writing a reminder
```

## A signal or an approval?

For "may we do this?" there is also the [approval](governance.md#approvals), which keeps
who asked, who answered and until when an answer is accepted. Use a signal for facts, and
an approval for decisions that somebody may want to check later.
