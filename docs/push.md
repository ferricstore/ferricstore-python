<!-- examples run on: ferricstore2 -->
# Push: let the server send the work

A user waits for the answer of a chat, a payment page, a thumbnail. Every millisecond
between "the Flow is there" and "a worker has it" counts. With a **push subscription** the
server sends each due Flow to your process as soon as there is one, and the next one while
you still work on the last.

You seldom need it. A normal worker with `block_ms` also waits at the server and starts at
once when it is idle. Push pays off when Flows are small and many, so that asking for each
batch takes as long as the work. It costs you the comfort of a worker: you finish each Flow
yourself, and you handle errors yourself.

| | [Queue worker](worker.md) | Push subscription |
| --- | --- | --- |
| Who asks | The worker, for each batch | Nobody. You grant credits. |
| Finish, retry, fail | Done for you | You call `complete`, `retry` or `fail` |
| Payload | Comes with the Flow | You read it |
| Works with | native and HTTP | native (`ferric://`, `ferrics://`) |

## A push worker

```python
from ferricstore import FlowClient

client = FlowClient.from_url("ferric://127.0.0.1:6388")
for number in range(3):
    client.create(f"thumb-{number}", type="thumbnail", payload=f"cat-{number}.png")


def read_payload(job):
    flow = client.get(job.id, partition_key=job.partition_key)
    [payload] = client.value_mget([flow.payload_ref])
    return payload.decode()


def make_thumbnail(name):
    return f"small-{name}".encode()


done: list[str] = []
with client.open_push_subscription(
    "thumbnail",
    worker="thumbs-1",
    initial_credits=8,
    lease_ms=30_000,
    reclaim_expired=True,
) as jobs:
    while len(done) < 3:
        for job in jobs.recv(timeout=5) or []:
            lease = {
                "lease_token": job.lease_token,
                "fencing_token": job.fencing_token,
                "partition_key": job.partition_key,
            }
            try:
                result = make_thumbnail(read_payload(job))
            except Exception as error:
                client.retry(job.id, error=str(error).encode(), **lease)
            else:
                client.complete(job.id, result=result, **lease)
                done.append(job.id)
            jobs.grant_credits(1)

print(sorted(done))
```

```text
['thumb-0', 'thumb-1', 'thumb-2']
```

A real worker loops for ever: `while running:` in place of `while len(done) < 3:`.

## Credits

A credit is the right to send you one Flow. With `initial_credits=8` the server sends up to
eight and then stops. Grant one credit for each Flow you have finished, and you never hold
more than eight.

Take as many credits as you can finish well within `lease_ms`. The lease runs from the
moment the server sends a Flow, also while it waits in your process. A Flow whose lease ran
out is given to somebody else, and your `complete` is then refused with `StaleLeaseError`.

`max_batch` is how many Flows one `recv` returns at most.

## What to know

- **The payload is not in what you get.** Read it as above, or leave it out: often the id
  of the Flow says enough, such as the id of the picture.
- **`recv` returns `None`** when nothing came within `timeout` seconds. Use that moment to
  look whether you should stop.
- **Flows of a dead worker** are sent only with `reclaim_expired=True`. Without it, let
  another worker of the type claim them.
- **Partitions:** without `partition_key` you get the Flows that were created without a
  partition. `"ANY"` gives you all.
- **Preferred states and worker pools (`ferricstore2` 0.2.18+):** pass `prefer_states` (and
  optionally `prefer_window_ms`) to prefer specific states on multi-state push subscriptions,
  or pass `worker_pool=WorkerPoolConfig(...)` to coordinate preferred partitions automatically
  via `FLOW.WORKER_HEARTBEAT`. When the
  effective preferences change (or when you call `resubscribe(...)`), the SDK opens the new
  push subscription with `0` initial credits, routes all subsequent `grant_credits(...)` calls
  to the new subscription, and keeps the previous subscription open until its remaining credits
  are delivered (or the server closes it), unsubscribing it only once its credits drain to `0`.
  Because preferences are advisory and draining avoids leaking leased Flows, up to as many Flows
  as the previous subscription's remaining credits may still arrive under the previous preference
  while it drains.
- **To get the state as well**, pass `include_state=True`, and `include_attributes=True` for
  the attributes. These come empty from ferricstore2 up to 0.2.13; `client.get` has them.
- One connection carries up to 64 subscriptions. `AsyncFlowClient.open_push_subscription`
  is the same with `async with` and `await`.

## When the connection is lost

`recv` raises a `FerricStoreError`. The Flows you hold are still yours until their lease
ends, and finishing them works as soon as the client is connected again. Open a new
subscription in a loop:

```python
import time

from ferricstore import FerricStoreError


def listen(handle, running):
    while running():
        try:
            with client.open_push_subscription(
                "thumbnail", worker="thumbs-1", initial_credits=8, reclaim_expired=True
            ) as jobs:
                while running():
                    for job in jobs.recv(timeout=1) or []:
                        handle(job)
                        jobs.grant_credits(1)
        except (FerricStoreError, OSError):
            time.sleep(1)
```

To stop, leave the `with` block. Flows that the server had sent and you did not finish go
to another worker when their lease ends.

## See also

- [Queue workers](worker.md): start here.
- [Claim Flows yourself](client.md): the calls between a worker and push.
