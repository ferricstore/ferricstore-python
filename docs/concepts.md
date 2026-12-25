# Concepts

The words that every other page uses, each with what it is for. To try them, start
with the [Quickstart](quickstart.md).

FerricStore remembers pieces of work and hands them out. For each one it keeps
what it is, how far it has come, who works on it now and what happened so far.
Your workers do the work and say how it went.

It does not run your code, and it does not replay it. A workflow here is not a
function that starts again from the top after a crash. It is a record that moves
from state to state when a worker says so. What was moved stays moved:

```text
create -> claim -> handler -> transition / complete / retry / fail
```

## Flow, type and state

A **Flow** is one piece of work: one order, one e-mail, one video. It has

- an **id** that you choose. Take one that says what it is, such as `order-1042`.
  Creating it a second time is refused, so a web request that is sent twice cannot
  start the work twice;
- a **type**, such as `order`. Workers ask for work by type;
- a **state**, which says what has to happen next. An order may go `charge`,
  `pack`, `ship`. You need not declare states before you use them;
- a **payload**, the input. At the end it has a **result** or an **error**.

Three states are ends: `completed`, `failed` and `cancelled`. A Flow that has
ended is kept for 7 days and then removed, unless its policy says otherwise.

One state for each step that can fail or wait by itself is a good size. Things
that must be repeated together belong in one state.

`QueueClient` is for Flows with one step, `WorkflowClient` for Flows with several.
Both hide the commands below. Here they are with the plain `FlowClient`, to show
what happens:

```python
from ferricstore import FlowClient

client = FlowClient.from_url("ferric://127.0.0.1:6388")

client.create("order-1", type="order", state="charge", payload="2 lamps")
print(client.get("order-1").state)
```

```text
charge
```

## Claim, lease and tokens

A worker takes work by **claiming** it: "give me orders that wait for `charge`".
What it gets is its own for the time of a **lease**, 30 seconds unless it asks for
more. While it is held, no other worker gets it and its state is `running`:

```python
[job] = client.claim_flows(
    "order", state="charge", worker="cashier-1", lease_ms=60_000, block_ms=1_000
)
print(job.id, client.get("order-1").state)
```

```text
order-1 running
```

The worker must finish the Flow, move it, or extend the lease in time. If it does
not, because it crashed or lost its network, the Flow is due again and another
worker takes it. Nobody has to notice the crash. The SDK's workers extend it by
themselves for as long as your handler runs.

Two values prove that you hold a Flow, and go with every change:

- the **lease token** names this claim;
- the **fencing token** is a number that goes up with every claim. Give it to other
  systems that you write to, and they can refuse a write from a worker that is
  behind.

```python
client.transition(
    job.id,
    from_state="running",
    to_state="ship",
    lease_token=job.lease_token,
    fencing_token=job.fencing_token,
)
print(client.get("order-1").state)
```

```text
ship
```

A worker that was only slow, and answers after another one took the Flow, is
refused with `StaleLeaseError`. So a Flow *moves* once, however many workers tried.

## A step can run twice

The *work* can still be done twice. A worker charges a card and loses power before
it can say so. The order is due again, and the next worker charges the card again.
No queue can prevent this, because the card and the order are in two systems.

- **Make the step safe to repeat.** Give the payment service an idempotency key made
  of the Flow's id and the step, such as `order-1:charge`. It then charges once.
- **Where the other system takes no key**, write down what you are about to do with
  an [effect](governance.md#effects), so that the next worker can look before it
  acts.

## Attempts and retries

A handler that fails is tried again after a wait that grows. Each try is an
**attempt**. When the attempts are used up the Flow ends as `failed`.

| What happened | Say | Then |
| --- | --- | --- |
| It may work later: a timeout, a busy service | `retry` | It comes back after a wait. |
| It will never work: the card does not exist | `fail` | It ends as `failed`. |
| Nothing is wrong, but this worker has to stop | `release` | Another worker takes it, and no attempt is used up. |
| Nobody wants it any more | `cancel` | It ends as `cancelled`. |
| The worker died | nothing | The lease ends and another worker takes it. |

How often and how long to wait is a **policy** of the type, or of one state. See
[Retries and errors](retry.md).

## Priority

A Flow has a priority of 0, 1 or 2. Workers get the higher ones first, and within
one priority those that are due longest:

```python
client.create("mail-news", type="email", payload="December news")
client.create("mail-password", type="email", payload="Reset your password", priority=2)

[first] = client.claim_flows("email", worker="mailer-1", limit=1, block_ms=1_000)
print(first.id)
```

```text
mail-password
```

## Partition

A **partition** is a group that a Flow belongs to: a tenant, a customer, a
conversation. It is optional. Give a `partition_key` when

- you want to ask questions about the group: a [query](queries.md) looks into one
  partition;
- workers should take the work of one group, or one Flow of a group at a time in
  order ([`fifo` states](worker.md#one-at-a-time-in-order));
- a user of the server may see only their own Flows.

The partition is then part of the Flow's name. Every command about the Flow must
say it, and the same id in two partitions is two Flows:

```python
client.create("order-1", type="sale", partition_key="tenant-a", payload="a lamp")
client.create("order-1", type="sale", partition_key="tenant-b", payload="a chair")

print(client.claim_flows("sale", worker="w1"))
[job] = client.claim_flows("sale", worker="w1", partition_key="tenant-b", block_ms=1_000)
print(job.partition_key)
[job] = client.claim_flows("sale", worker="w1", partition_key="ANY", block_ms=1_000)
print(job.partition_key)
```

```text
[]
tenant-b
tenant-a
```

A claim without a partition takes the Flows that were made without one. Say
`"ANY"` to take all. Children live in the partition of their parent, and a
[shared value](data.md#one-value-for-many-flows) can be used by the Flows of its
partition only.

## Payload, values and attributes

| Put it in | When | Example |
| --- | --- | --- |
| the **payload** | It is the input of the work. | the lines of the order |
| a **named value** | One step makes it and a later one needs it. It is sent only when asked for. | the receipt, a 40 MB scan |
| an **attribute** | You want to find or count Flows by it. | `region="eu"`, `plan="free"` |

The server sees payloads and values as bytes. The client's
[codec](codecs.md) turns your objects into bytes and back. More in
[Payloads and values](data.md).

## Waiting

A Flow that waits holds no worker and no connection:

- **for a time:** give `run_at_ms` or `delay_ms` when you create or move it;
- **for something outside:** move it to a state that no worker claims, such as
  `awaiting_payment`, and send a [signal](signals.md) when the webhook comes;
- **for other Flows:** start [children](children.md), and the parent goes on when
  they are done;
- **every night at three:** make a [schedule](schedules.md).

## What "stored" means

When a command returns without an error, the server has written the change to disk.
In a group of servers most of them have it. After a crash the Flow is there with
the last change that was answered.
