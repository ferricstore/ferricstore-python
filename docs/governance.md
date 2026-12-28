# Governance: effects, approvals, budgets, limits, circuits

Work that spends money, writes to other systems or acts for a person needs more than a
queue: do not charge twice, ask first, stop at a budget, do not flood a service. The
server keeps the books for this next to the Flows, so every worker sees the same answer.

| You want to | Use |
| --- | --- |
| know after a crash whether the card was already charged | [Effects](#effects) |
| ask a person first, and keep what they said | [Approvals](#approvals) |
| spend no more than so much an hour | [Budgets](#budgets) |
| let only so many run at the same time | [Limits](#limits) |
| leave a service alone while it is down | [Circuits](#circuits) |
| see everything that was decided | [Look at the books](#look-at-the-books) |

**The server writes down; your code acts.** An approval that is granted moves no Flow, and
an open circuit stops no claim. Your worker asks, and does what the answer says.

A **scope** is a name of your own for what is counted, such as `"openai"`, `"refunds"` or
`"sms:tenant-7"`. It is made when you first use it.

## Effects

A worker can crash after it charged the card and before it said so. The next worker gets
the same Flow and must know. An effect is a note about one call to the outside world: it
is written *before* the call, and its outcome after it.

`ctx.effect` does this around a function:

```python
from ferricstore import JsonCodec, WorkflowClient, complete

flows = WorkflowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
orders = flows.workflow(type="order", initial_state="charge")


class Bank:
    """Stands in for a payment service that knows idempotency keys."""

    def __init__(self):
        self.payments = {}

    def pay(self, cents, key):
        return self.payments.setdefault(key, f"pay-{len(self.payments) + 1}")


bank = Bank()


@orders.state("charge")
def charge(ctx):
    cents, key = ctx.payload["cents"], f"{ctx.id}:charge"
    effect = ctx.effect(
        "charge",
        "payment",
        operation_digest=f"{cents} cents",
        idempotency_key=key,
        external_id=str,
        replay=lambda note: note.external_id or bank.pay(cents, key),
    )
    return complete(result=effect.call(bank.pay, cents, key))


orders.start("order-7", payload={"cents": 1_250})
orders.worker(block_ms=1_000).run_once()

note = flows.effect_get("order-7", "charge")
print(note.status, note.external_id)
```

```text
confirmed pay-1
```

What happens when the handler runs again for the same Flow depends on the note:

| The note's `status` | What happened | What the second run may do |
| --- | --- | --- |
| no note | The call was not made. | Make it. `ctx.effect` does. |
| `confirmed` | It was made, and `external_id` is what came back. | Use that. |
| `reserved` | The worker died around the call. Nobody knows. | Ask the other service, with the idempotency key. |
| `failed` | The call raised an error. | Make it again if the error allows it. |

For the last three `ctx.effect` does not make the call. It calls `replay` with the note, or
raises `EffectAlreadyReservedError` when you gave none.

**Give a `replay`, or catch that error.** Without either, one timeout is enough to end the Flow:
each retry finds the note, raises the error again, and after the last one the Flow is `failed`.

The example can pay again in both unclear cases, because the bank does nothing twice for the
same key. When the other service has no such keys, for example for an e-mail, let `replay`
decide what is worse: sending it twice or not at all.

- The server requires an `idempotency_key`. Send the same key to the other service.
- An effect is for one call, also within one run. A second try in a loop, after a timeout,
  finds the note `failed`.
- `operation_digest` says what exactly is asked, such as the amount. The same effect with
  another digest is refused, so a retry cannot charge another sum.
- `confirmed` and `failed` are final. To undo a payment, reserve a new effect such as
  `"refund"`.
- Only the worker that holds the Flow can write effects.

### Around a block of code

`with ctx.effect(...)` does the same for lines that do not fit in one function. `replay` is not
used there. When there is a note already, the block does not run and `with` raises
`EffectAlreadyReservedError`. Catch it, and decide by the note. Here the handler fails after the
mail was sent, and runs again:

```python
from ferricstore import EffectAlreadyReservedError, RetryPolicy

mails = flows.workflow(
    type="mail", initial_state="send", retry_policy=RetryPolicy(base_ms=1, max_ms=1)
)
sent = []


@mails.state("send")
def send(ctx):
    try:
        with ctx.effect("mail", "email", idempotency_key=f"{ctx.id}:mail") as effect:
            sent.append(ctx.id)
            effect.confirm(external_id=f"mail-{len(sent)}")
            print("sent", effect.effect_key, "for", ctx.id)
    except EffectAlreadyReservedError as error:
        note = error.reservation
        if note.status != "confirmed":
            raise  # Nobody knows whether it was sent. The Flow fails, and a person looks.
        print("not sent again, it is", note.external_id)
        return complete(result=note.external_id)
    raise ConnectionError("lost before the Flow moved on")


mails.start("order-7-mail")
mailer = mails.worker(block_ms=1_000)
while flows.get("order-7-mail").state != "completed":
    mailer.run_once()
```

```text
sent mail for order-7-mail
not sent again, it is mail-1
```

### Outside a workflow

Call the parts yourself, with `client.effect_reserve`, `effect_confirm` and `effect_fail`.
`client.effect_compensate` is for something that was reserved and then let go, such as a hotel
room.

## Approvals

An approval is a question to a person and the answer, on record: who asked, who decided,
when and why. The Flow asks, and waits in a state without a handler. Your screen lists what
is open. When the person decides, your code [signals](signals.md) the Flow:

```python
from ferricstore import transition

refunds = flows.workflow(type="refund", initial_state="check")


@refunds.state("check")
def check(ctx):
    if ctx.payload["euro"] <= 100:
        return transition("pay_back")
    ctx.client.approval_request(
        f"{ctx.id}:approval",
        flow_id=ctx.id,
        scope="refunds",
        reason="over 100 euro",
        requested_by="refund-worker",
        assignees=["ann", "bob"],
        timeout_ms=86_400_000,
    )
    return transition("waiting_for_approval")


@refunds.state("pay_back")
def pay_back(ctx):
    return complete(result="paid back")


refunds.start("refund-9", payload={"euro": 140})
worker = refunds.worker(block_ms=1_000)
worker.run_once()
```

This is the part behind the "Approve" button:

```python
def approve(approval_id, person):
    approval = flows.approval_approve(approval_id, approver=person, reason="parcel lost")
    flows.signal(
        approval.flow_id,
        signal="approved",
        if_state="waiting_for_approval",
        transition_to="pay_back",
    )


for question in flows.approval_list(status="pending", scope="refunds"):
    print(question.id, "-", question.reason)
    approve(question.id, "ann")

while flows.get("refund-9").state != "completed":
    worker.run_once()
print(flows.approval_get("refund-9:approval").approver)
```

```text
refund-9:approval - over 100 euro
ann
```

- The first answer counts. A second `approval_approve` or `approval_reject` is refused.
- After `timeout_ms` the question can no longer be answered. The Flow still waits: give it
  a way out, as in [Wait, but not for ever](signals.md#wait-but-not-for-ever).
- `assignees` is for your screen. The server does not check who answers.

## Budgets

A budget is so much of something in a window of time: 100 euro a day, a million tokens an
hour. **Reserve** what a call may cost before you make it, and **commit** what it did cost.
So ten workers together stay under the budget, also while their calls are still running.

In a handler, `ctx.budget` reserves and gives the rest back. When the budget is used up,
let the Flow wait for the next window:

```python
from ferricstore import FerricStoreError

questions = flows.workflow(type="question", initial_state="ask")


def ask_model(text):
    return {"answer": text.upper(), "tokens": 450}


@questions.state("ask")
def ask(ctx):
    try:
        with ctx.budget("tokens", 600, limit=1_000, window_ms=3_600_000) as budget:
            reply = ask_model(ctx.payload)
            budget.commit(reply["tokens"], usage={"model": "small"})
    except FerricStoreError:
        used_up = ctx.client.budget_get("tokens")
        return transition("ask", run_at_ms=used_up.window_start_ms + used_up.window_ms)
    return complete(result=reply["answer"])


questions.start("question-1", payload="why is the sky blue?")
questions.start("question-2", payload="and at night?")
worker = questions.worker(block_ms=1_000)
worker.run_once()
worker.run_once()

print(sorted(flows.get(f"question-{n}").state for n in (1, 2)))
print(flows.budget_get("tokens").remaining, "tokens left")
```

```text
['ask', 'completed']
550 tokens left
```

The first question reserved 600 tokens and used 450. The second needs 600, and only 550 are
left, so it starts again when the hour is over. `transition` does not count as a failed
try, so the Flow can wait as often as it has to.

- `limit` and `window_ms` are needed the first time a budget is used. Later calls may leave
  them out.
- When the block raises before `commit`, the whole amount goes back.
- `commit` may be more than was reserved. The budget is then overdrawn, and nobody gets
  more until the next window.

**For a fixed price** there is a shorter way. `BudgetPolicy` on a state reserves before the
handler and spends the amount when it returns:

```python
from ferricstore import BudgetPolicy

messages = flows.workflow(type="message", initial_state="send")


@messages.state(
    "send",
    budget=BudgetPolicy(
        scope=lambda ctx: f"sms:{ctx.payload['tenant']}",
        amount=1,
        limit=100,
        window_ms=3_600_000,
    ),
)
def send(ctx):
    return complete()


messages.start("message-1", payload={"tenant": "tenant-7", "text": "Your parcel is here"})
messages.worker(block_ms=1_000).run_once()
print(flows.budget_get("sms:tenant-7").remaining)
```

```text
99
```

When this budget is used up, the handler is not called and the Flow has used one of its
tries. With the default of three tries it fails within seconds. Give the state an
`exception_policy` that waits long enough, or use `ctx.budget` as above.

Outside a workflow the same calls are `client.budget_reserve`, `budget_commit` and
`budget_release`.

## Limits

A limit is how many may run **at once**, such as five connections to an old database.

First look at what you already have. A [queue worker](worker.md) runs at most `concurrency`
handlers at once, so three processes with `concurrency=5` never make more than fifteen calls
at a time. That is often enough. The commands here are for a limit that many processes share, however many of
them there are.

A limit is a number of **credits**. Each process leases some, spends one for each thing it
starts, and releases it when that ends:

```python
from ferricstore import FlowClient

client = FlowClient.from_url("ferric://127.0.0.1:6388")
process = 0  # a number for each process: 0, 1, 2 ...

client.limit_lease("old-db", shard_id=process, amount=2, limit=5, ttl_ms=30_000)

spent = client.limit_spend("old-db", shard_id=process, amount=1)
try:
    print("running", spent["lease"]["in_use"], "of", spent["owner"]["limit"])
finally:
    client.limit_release("old-db", shard_id=process, reservation_ids=spent["reservation_ids"])
```

```text
running 1 of 5
```

- `limit_lease` keeps the credits for `ttl_ms`. Call it again before that to keep them. The
  credits of a process that dies come back when its time is over.
- `limit_spend` is refused with a `FerricStoreError` when the process has no credit left.
- `shard_id` is a number from 0, below the server's number of shards (16 by default on `ferricstore2`).

The server can also cap how many Flows of one state run at once, by itself. You then need no
credits, and the workers need no change: they claim fewer Flows when the cap is near.

```python
from ferricstore import FlowStatePolicy

client.install_policy("migration", states={"queued": FlowStatePolicy(max_running=2)})
for number in range(5):
    client.create(f"table-{number}", type="migration", partition_key="old-db")

held = client.claim_flows(
    "migration", worker="w1", partition_key="old-db", limit=2, lease_ms=60_000, block_ms=1_000
)
print("running", len(held))
```

```text
running 2
```

A claim that asks for more than are free is refused as a whole with a `GovernanceError`. The
SDK's workers then ask for fewer by themselves.

**How many per minute** is another question. For Flows, a budget with `window_ms=60_000`
and an amount of 1 does it.

## Circuits

A circuit is a switch that all workers can see. The worker that finds out that a service is
down opens it. The others look first and leave the service alone:

```python
import time


def is_down(service):
    circuit = client.circuit_get(service)
    if circuit is None or circuit.status == "closed":
        return False
    return time.time() * 1_000 < circuit.opened_at_ms + circuit.open_ms


receipts = flows.workflow(type="receipt", initial_state="mail")


def send_mail(address):
    raise ConnectionError("mail server does not answer")


@receipts.state("mail")
def mail(ctx):
    if is_down("smtp"):
        return transition("mail", run_at_ms=int(time.time() * 1_000) + 60_000)
    try:
        send_mail(ctx.payload["to"])
    except ConnectionError:
        client.circuit_open("smtp", open_ms=60_000)
        return transition("mail", run_at_ms=int(time.time() * 1_000) + 60_000)
    client.circuit_close("smtp")
    return complete()


receipts.start("receipt-7", payload={"to": "ann@example.com"})
receipts.worker(block_ms=1_000).run_once()
print(is_down("smtp"))
```

```text
True
```

You open the circuit and you close it. The server does not watch your calls, and `status`
stays `open` until somebody closes it. That is why `is_down` also looks at the time: after
`open_ms` one worker tries again, and closes the circuit when that works.

`circuit_open` takes more arguments, such as `failure_threshold` and `window_ms`. They are
rules of your own that are kept with the circuit, so that all workers read the same ones.

## When the answer is no

A refusal raises a `GovernanceError`, and `error.reason` says why:

| `error.reason` | It means |
| --- | --- |
| `"budget_exhausted"` | The budget has not that much left. `error.retry_after_ms` says when it starts anew. |
| `"limit_exhausted"` | No credits are left, or as many Flows run as the policy allows. |
| `"effect_denied"` | A policy does not allow this effect. |

Two refusals have no reason, because no rule is behind them. An effect that was reserved with
another digest raises `FlowAlreadyExistsError`, and a second answer to an approval a plain
`FerricStoreError`.
Both are a `FerricStoreError`, so catch that and read the budget, approval or effect to see
what is the matter, as the examples on this page do.

## Look at the books

```python
overview = client.governance_overview()
print(overview.counts["budgets"], "budgets,", overview.counts["open_circuits"], "circuit open")

for entry in client.governance_ledger("order-7"):
    print(entry["kind"], entry["effect_key"])
```

```text
2 budgets, 1 circuit open
effect_reserved charge
effect_confirmed charge
```

`governance_overview` is made for an operator's page: approvals, budgets, limits and
circuits together, with counts. `governance_ledger` is the audit of one Flow: what was
decided about its effects, in order. `approval_list`, `budget_list` and `limit_list` show
one kind.

## See also

- [Signals](signals.md): how a decision moves a Flow on.
- [Retries and errors](retry.md): what a try is, and how to wait.
- [Production](production.md): idempotency in the rest of your system.
