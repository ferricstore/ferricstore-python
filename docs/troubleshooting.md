# Troubleshooting

Find what you see, then what to do. If it is an error, look for its text first:
[error messages](#error-messages) are at the end.

## Look at the Flow first

Most questions are answered by the Flow itself. This function says what it waits for:

```python
import time

from ferricstore import FlowClient, JsonCodec

client = FlowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())


def describe(flow_id, partition_key=None):
    flow = client.get(flow_id, partition_key=partition_key)
    if flow is None:
        return "not there: wrong id, wrong partition, or it ended long ago"
    raw = flow.raw or {}
    if flow.state == "running":
        return f"{raw[b'lease_owner'].decode()} works on it, in state {flow.run_state}"
    minutes = ((flow.next_run_at_ms or 0) - time.time() * 1000) / 60_000
    if minutes > 0:
        return f"in state {flow.state}, not before {minutes:.0f} minutes from now"
    return f"in state {flow.state}, due, priority {raw[b'priority']}"


in_an_hour = int(time.time() * 1000) + 3_600_000
client.create("order-1", type="order", state="ship", priority=1)
client.create("order-2", type="order", state="ship", run_at_ms=in_an_hour)
client.create("order-3", type="order", state="pack", partition_key="shop-7")
client.claim_flows("order", state="pack", worker="worker-1", partition_key="shop-7", block_ms=1_000)

print(describe("order-1"))
print(describe("order-2"))
print(describe("order-3"))
print(describe("order-3", partition_key="shop-7"))
```

```text
in state ship, due, priority 1
in state ship, not before 60 minutes from now
not there: wrong id, wrong partition, or it ended long ago
worker-1 works on it, in state pack
```

`client.history(flow_id)` tells what happened before: every claim, retry and move, with the
time. See [History](history.md).

## The worker finds nothing

The Flow is there, and the worker claims 0. A worker takes a Flow only when all of these fit:

| Look at | Why it does not fit | Do |
| --- | --- | --- |
| The type | `type="email"` and `type="emails"` are two queues. | Use one constant for both programs. |
| The state | The Flow is in `created`, the worker asks for `queued`. | Give the worker `states=[...]`, or a handler for that state. [`python -m ferricstore.check .`](check.md) finds states without one. |
| The partition | The Flow has a `partition_key`. Without one a worker sees only Flows that have none. | `partition_key="ANY"` in the worker. |
| The priority | The worker has a `priority=...`, and the Flow another one. | Leave the setting out: the worker then takes all. |
| The time | `run_at_ms` is later, or the Flow waits before its next try. | Wait, or look at the attempts. |
| Another worker | The Flow is `running`. | Wait: it comes back when the lease runs out. |
| `fifo` | The Flow before it in the partition is not done. | Look at that one. |

On a FerricStore server a Flow created just now may take some milliseconds to be found. A
worker that runs all the time does not notice; a test with `run_once` tries again.

## A Flow was done twice

This can happen after a crash, and no queue can prevent it: [A step can run
twice](concepts.md#a-step-can-run-twice). When it happens without a crash, a worker could not
renew its lease for too long. Another worker then got the Flow, and the first one counts it as
`lost` and writes a warning to the log `ferricstore`.

- The connection was gone for longer than the lease: take a longer `lease_ms`.
- An async handler computed for long without an `await`, so nothing else could run: use
  `asyncio.to_thread`.
- `lease_renewal=False` is set, or you claim without a worker: [extend the
  lease](worker.md#long-work) during the work.
- Give the other system an [idempotency
  key](production.md#make-every-step-safe-to-repeat), so that twice does no harm.

## A Flow stays `running`

Its worker died, or forgot to finish it. It comes back when the lease runs out, but only to a
worker that claims. If it stays, no worker is running for this type and partition:
`client.stuck(type, partition_key=…)` lists such Flows.

A loop of your own must end every Flow it claimed, also when your code raises.

## A worker has stopped

`run()` ended with an error, and the process is still there. That happens when the connection
is lost or a handler overstays its lease. Start it again: [Keep workers
running](production.md#keep-workers-running).

## A Flow failed, and you want to know why

`get` does not return the error, only where it is. Read it like this:

```python
client.create("order-4", type="parcel", partition_key="shop-7")
[flow] = client.claim_flows("parcel", worker="worker-1", partition_key="shop-7", block_ms=1_000)
client.fail(
    flow.id,
    lease_token=flow.lease_token,
    fencing_token=flow.fencing_token,
    partition_key=flow.partition_key,
    error="no such address",
)

failed = client.get("order-4", partition_key="shop-7", payload=True)
if failed is not None:
    print(failed.state, "-", failed.error)
```

```text
failed - no such address
```

A Flow whose [parent or budget](governance.md) ended it has no text of its own: look at its
history.

## The payload is not what you expect

| You see | Because | Do |
| --- | --- | --- |
| `b'{"to": ...}'` | The client has no codec. | `codec=JsonCodec()`, in the producer **and** the worker. |
| `json.JSONDecodeError` | The producer sent plain bytes, the worker reads JSON. | Use the same codec in both. |
| `None` from `client.get(...).payload` | `get` never returns the payload. | [Read it by its reference](data.md#payload). |
| `None` in an `AsyncWorkflow` handler | Async workflows do not load payloads by themselves. | `claim_payload=True` on the state. |
| A named value is missing | The worker did not ask for it. | `claim_values=["address"]`, or `ctx.value("address")`. |
| `KeyError: 'ref'` | The answer of `value_put` has `bytes` for keys. | `meta[b"ref"]` |

## A query finds nothing

- The query names no partition, or another one. A query looks in one partition.
- The attribute was stored as the text `"5"`, and you ask for the number `5`.
- On a FerricStore server, lists and queries are a moment behind. `get` is not.

[Find Flows](queries.md#when-a-query-is-refused) explains the errors of queries.

## It is slow

| What is slow | Look at |
| --- | --- |
| Work waits, though the workers have little to do | Use `block_ms=5_000`: the worker then gets work the moment it is there, and does not sleep between polls. |
| Work waits, and the workers are busy | More `concurrency`, or more processes. A sync *workflow* worker runs one handler at a time: start several, or use the async one. |
| Creating Flows | `enqueue_many` in place of one call for each. |
| An async program | A sync client, or a slow function without `await`, in the event loop stops everything else. |
| Large payloads | Keep them in [named values](data.md#named-values), and load only what a handler needs. |
| Every call | Make one client for the program, not one for each request. |

## Error messages

| Text | What it means | What to do |
| --- | --- | --- |
| `ERR flow not found` | There is no Flow with this id in this partition. | Give the `partition_key` it was created with. |
| `ERR flow already exists` | The id is taken. | If you may be repeating yourself, `idempotent=True`. |
| `ERR flow idempotency conflict` | The id is taken by a Flow with other content. | It is other work: choose another id. |
| `ERR stale flow lease` | You no longer hold the Flow. | Stop working on it. Use a longer lease. |
| `ERR flow wrong state` | It is not in the state that you named. | Read it: somebody moved it. |
| `ERR flow is terminal; use FLOW.REWIND` | It has ended. | Leave it, or [`rewind`](history.md#go-back) it. |
| `CROSSSLOT Flow dependency keys …` | A parent and its children are in different partitions. | Give all of them the parent's partition. |
| `CROSSSLOT Flow shared value refs …` | A shared value is in another partition than the Flow. | `value_put(..., partition_key=…)` with the Flow's. |
| `ERR command … is not supported by this server` | It is a key-value command, and the server is ferricstore2. | Use a [FerricStore](key-value.md) server for it. |
| `ERR native unknown flow option …`, `unsupported opcode` | The server is older than this option or call. | Look in the call's comment which version it needs. |
| `NOAUTH` | You did not sign in. The server asks everybody to as soon as one user has a password. | [Sign in](transports.md#sign-in). |
| `WRONGPASS` | The name or the password is wrong. | [Sign in](transports.md#sign-in). |
| `NOPERM` | The user may not do this, or not in this partition. | [Allow it](security.md). |
| `unsafe learned endpoint` | A cluster member named a host you did not allow. | Add it to `trusted_hosts`. |
| `ConnectionRefusedError` | Nothing listens at this address. | Is the server running? Is it the port of the right protocol? |
| `RequestOutcomeUnknownError` | The connection was lost before the answer. | The change may have been made. Read the Flow, or repeat with `idempotent=True`. |
| `duplicate protocol map key while decoding` | FerricStore 0.12.26 and older send governance refusals in a form that this client cannot read. | Read the budget or the limit to see what it was. See [When the answer is no](governance.md#when-the-answer-is-no). |
| `worker already started` | A worker object of the async clients is used a second time. | Make a new one. |

The [server's own list](https://github.com/ferricstore/ferricstore2/blob/main/docs/errors.md)
has them all.

## Ask for help

[Open an issue](https://github.com/ferricstore/ferricstore-python/issues) with the versions
of the SDK (`ferricstore.__version__`), Python and the server, the whole error, and the
Flow's `history`. Take payloads, tokens and passwords out first.
