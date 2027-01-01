# Queue Workers

A queue is for work that is done in one go: send an e-mail, resize a picture,
index a document. One program puts the work in, and workers, on as many machines
as you like, take it out and do it. A worker that crashes loses nothing: its work
goes to another one.

This page is about putting work in and running the workers. For work of several
steps see [Workflows](workflow.md). For asyncio programs see
[Async APIs](async.md): the names are the same.

## Put work in

```python
import time

from ferricstore import CreateItem, JsonCodec, QueueClient

client = QueueClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
emails = client.queue(type="email")

emails.enqueue("welcome-ann", payload={"to": "ann@example.com"})
emails.enqueue_many(
    [
        CreateItem("news-ben", payload={"to": "ben@example.com"}),
        CreateItem("news-cy", payload={"to": "cy@example.com"}),
    ]
)

tomorrow = int(time.time() * 1000) + 24 * 60 * 60 * 1000
emails.enqueue("reminder-ann", payload={"to": "ann@example.com"}, run_at_ms=tomorrow)
```

The first argument is the Flow's id. Choose one that names the work. The same id a
second time raises `FlowAlreadyExistsError`, so a web request that is sent twice
does not send two e-mails. With `idempotent=True` a repeat with the same content is
accepted without an error, which suits a producer that retries.

| Option of `enqueue` | What it is for |
| --- | --- |
| `payload` | The input of the handler. |
| `run_at_ms` | Do not start before this time, in milliseconds since 1970. |
| `partition_key` | The tenant, customer or conversation it belongs to. |
| `values` | Large inputs with names, loaded only by the workers that ask for them. |
| `attributes` | Facts to find or count Flows by, such as `{"campaign": "summer"}`. |
| `priority` | 0, 1 or 2. See [Priorities](#priorities). |
| `max_active_ms` | Give up on it this long from now. |
| `idempotent` | Accept the same content a second time. |

## Take work out

A handler is a function that gets one Flow, here called the job:

```python
def send_email(job):
    print("sending", job.id, "to", job.payload["to"])


worker = emails.worker(concurrency=10, batch_size=50, block_ms=1_000)
result = worker.run_once(send_email)
print("done:", result.completed)
```

```text
sending ...
sending ...
sending ...
done: 3
```

`run_once` takes one batch and returns. Use it in tests and scripts. A worker
program calls one of these:

| Call | What it does |
| --- | --- |
| `worker.run(handler)` | Works until `stop()` or `drain()` is called. |
| `worker.start(handler)` | The same in a thread of its own, and returns at once. |

What the handler does decides what happens to the Flow:

| The handler | The Flow |
| --- | --- |
| returns something, or nothing | is `completed`, and keeps what was returned as its result |
| raises an error | is tried again after a wait, 3 times unless a policy says otherwise |
| returns `retry(...)`, `fail(...)` or `release(...)` | does what it says; see [Retries and errors](retry.md) |
| never comes back, because the machine died | is given to another worker when the lease runs out |
| returns something that the codec cannot store | is `failed`, and the error says so: the work was done, so it is not done again |

## The settings that matter

```python
worker = emails.worker(
    concurrency=20,
    batch_size=40,
    lease_ms=60_000,
    block_ms=5_000,
)
```

| Setting | Default | How to choose |
| --- | --- | --- |
| `concurrency` | 1 | How many handlers run at once, each in a thread. For work that waits for other services take 10 to 100. For work that uses the processor run more processes instead. |
| `batch_size` | 10 | How many Flows one claim takes. One to three times `concurrency` keeps the threads busy. |
| `lease_ms` | 30,000 | How long the work of a crashed worker waits for another one. It need not cover the work itself: see [Long work](#long-work). |
| `block_ms` | off | With nothing to do, let the server hold the request this long and answer the moment there is work. 5,000 is a good value: less delay and fewer requests than asking again and again. `0` waits without a server-side timeout (`BLOCK 0`), so `run_once()` waits until work arrives instead of returning on an idle queue. |
| `state`, `states` | the queue's state | Which states to take work from. |
| `partition_key` | none | See [Partitions](#partitions). |
| `priority` | all | See [Priorities](#priorities). |
| `claim_values` | none | Names of the [named values](data.md) to load with each Flow. |
| `claim_payload` | `True` | `False` leaves the payload on the server, for handlers that need only the id. |
| `exception_policy` | `"retry"` | What to do when the handler raises. See [Retries and errors](retry.md#when-the-handler-raises). |

## Long work

A worker holds each Flow with a **lease**, and renews it until the handler is done. A film
that takes an hour to encode needs no other setting than a mail:

```python
films = client.queue(type="encode")
films.enqueue("film-1", payload={"seconds": 2})


def encode(job):
    time.sleep(job.payload["seconds"])


result = films.worker(lease_ms=1_000, block_ms=1_000).run_once(encode)
print("done:", result.completed, "lost:", result.lost)
```

```text
done: 1 lost: 0
```

So `lease_ms` says only how long the work of a machine that died waits for another one. The
worker renews when a third of the lease is over. When the server cannot be reached for a whole
lease, another worker may take the Flow. This one then finishes its handler, and counts the
Flow as `lost`: the other worker's result is the one that is kept.

With `lease_renewal=False` a handler that takes longer than `lease_ms` loses its Flow. That is
a way to give up on handlers that hang. To stop such work for good use `max_active_ms`.

In an async worker a handler that computes for long without an `await` stops the event loop,
and the renewal with it. Do such work in a thread: `await asyncio.to_thread(encode, film)`.

When you claim yourself, without a worker, nobody renews: call `client.extend_lease` during
the work.

## Partitions

A worker sees the Flows that were made without a partition. When you give your
Flows a `partition_key`, say so in the worker too:

```python
emails.enqueue("invoice-7", payload={"to": "dee@example.com"}, partition_key="acme")

print(emails.worker().run_once(send_email).claimed)
print(emails.worker(partition_key="ANY", block_ms=1_000).run_once(send_email).claimed)
```

```text
0
sending invoice-7 to dee@example.com
1
```

`partition_key="acme"` takes the work of one partition, `partition_keys=[...]` of
several, and `"ANY"` of all, the Flows without a partition included.

### Take some partitions first

A GPU worker that has a model loaded is quicker with work for that model. It can
take that work first, and other work when there is none. This needs ferricstore2
0.2.12 or newer:

```python
loaded = ["model:llama"]
pictures = client.queue(type="render")

worker = pictures.worker(
    partition_key="ANY",
    prefer_partitions=lambda: loaded,
    prefer_window_ms=60_000,
)
```

`prefer_partitions` is a list of up to 16, best first, or a function that the worker
calls before each claim. `prefer_window_ms` keeps other work from waiting without
end: a Flow is not passed over for one that fell due so much later. The worker must
be allowed to claim the partitions it prefers, so use `"ANY"` or name them in
`partition_keys`.

### One at a time, in order

The messages of one conversation must be handled in the order they came. Put the
conversation in the partition and make the state `fifo`:

```python
from ferricstore import FlowStatePolicy

messages = client.queue(type="message")
client.install_policy("message", states={"queued": FlowStatePolicy.fifo()})

for number, text in enumerate(["hi", "are you there?", "never mind"]):
    messages.enqueue(f"chat-7:{number}", payload=text, partition_key="chat-7")

worker = messages.worker(partition_key="ANY", concurrency=10, block_ms=1_000)
while worker.run_once(lambda job: print(job.payload)).claimed:
    pass
```

```text
hi
are you there?
never mind
```

The next message of a conversation waits until the one before is done, its retries
included. Other conversations go on at the same time. Flows in a `fifo` state need
a partition and cannot have a priority.

## Priorities

`priority` is 0, 1 or 2. Workers take the Flows with the higher number first:

```python
emails.enqueue("news-dee", payload={"to": "dee@example.com"})
emails.enqueue("password-ann", payload={"to": "ann@example.com"}, priority=2)

worker = emails.worker(batch_size=1, block_ms=1_000)
while worker.run_once(send_email).claimed:
    pass
```

```text
sending password-ann to ann@example.com
sending news-dee to dee@example.com
```

With `priority=2` a worker takes only the urgent ones. Keep some workers for them when the
others are often busy for long.

## Many Flows at once

When the work itself is cheaper in one go, such as rows for a database, take the
whole batch in one call of the handler:

```python
clicks = client.queue(type="click")
clicks.enqueue_many([CreateItem(f"click-{n}", payload={"page": n}) for n in range(500)])


def store(jobs):
    print("storing", len(jobs), "rows")


clicks.worker(batch_size=500, block_ms=1_000).run_batch_once(store)
```

```text
storing 500 rows
```

`run_batch_forever(handler)` goes on until it is stopped. An error makes the whole
batch try again, so the handler must be able to see the same row twice.

## Stop a worker

`drain()` ends a worker without losing time. It claims no more, lets running
handlers finish for up to 25 seconds, and hands the rest back, so another worker
takes it at once and not after the lease:

```python
worker = emails.worker(concurrency=10, block_ms=1_000)
worker.start(send_email)

result = worker.drain(timeout=25, reason="deploy")
worker.close()
print("handed back:", result.released)
```

```text
handed back: 0
```

In a program, call it when the system asks the process to stop:

<!-- not run: works until the process is told to stop -->
```python
import signal

worker = emails.worker(concurrency=10, block_ms=5_000)
signal.signal(signal.SIGTERM, lambda *_: worker.drain(timeout=25))
worker.run(send_email)
worker.close()
```

A Flow that is handed back uses up no attempt. A sync handler that is still running
when the time is up cannot be stopped, because Python cannot stop a thread, but
nothing it still sends for its Flow is taken.

Handing back requires `ferricstore2` 0.2.11 or newer.

| Call | Flows that run | Flows claimed but not started |
| --- | --- | --- |
| `drain()` | finish, or are handed back when the time is up | are handed back |
| `stop()` | finish | are done as well |
| `close()` | finish within 5 seconds, or it raises `CloseTimeoutError` | are done as well |

## Temporary logins and automatic self-renewal

Needs `ferricstore2` 0.2.17 or newer.

When a worker (`QueueFlowWorker`, `AsyncQueueFlowWorker`, `WorkflowWorker`, `AsyncWorkflow`,
or a push subscription) connects using a temporary login issued with `max_seconds`, the SDK
automatically keeps the login alive with zero extra configuration:

- Static/default users (`username=None`, `""`, or `"default"`) perform no probe and send zero
  extra commands.
- Non-default logins send an initial `ACL RENEW <username> TTL 604800` probe on worker start.
  Static users and non-renewable logins (issued without `max_seconds`) silently disable renewal
  with no errors or retries.
- Renewable logins schedule background renewals centered at half of the remaining lifetime
  with random jitter (±20% of half-time), clamped to any remaining headroom before
  `max_expires_at_ms`.
- **Clock-skew safety**: the SDK never relies blindly on local wall time. Reaching
  `max_expires_at_ms` is checked purely against server timestamps
  (`expires_at_ms >= max_expires_at_ms`). Remaining time is tracked on `time.monotonic()`
  calibrated from server timing hints, HTTP `Date` headers (with a conservative 1 s margin),
  and Flow claim lease deadlines, with a bounded fallback if local wall time is skewed before
  calibration.
- **Graceful drain at `MAX` or revocation**: when `expires_at_ms >= max_expires_at_ms` or an
  active login is revoked/expired, the worker immediately stops claiming new Flows, lets active
  handlers finish cleanly, invokes `on_login_expiring(event)` (with a `LoginExpiringEvent`
  containing `username`, `expires_at_ms`, `max_expires_at_ms`, and `reason` — never the
  password), and exits cleanly.

<!-- not run: waits until the temporary login reaches max_seconds -->
```python
from ferricstore import LoginExpiringEvent, QueueClient


def on_expiring(event: LoginExpiringEvent) -> None:
    print(f"Draining worker for {event.username}: {event.reason}")


worker_client = QueueClient.from_url(
    "ferrics://db.example.com:6388",
    username=login.username,
    password=login.password,
)
worker = worker_client.queue(type="email").worker(
    partition_key="shop-7",
    on_login_expiring=on_expiring,
)
worker.run(send_email)
worker.close()
worker_client.close()
```

You can also set `on_login_expiring` once on `WorkerConfig` to apply it across every worker
created by a client.

## Preferred states and worker pool rendezvous

Needs `ferricstore2` 0.2.18 or newer.

- **`prefer_states`**: when a worker claims from multiple states (`states=["urgent", "normal"]`),
  pass `prefer_states=["urgent"]` (up to 16 unique non-empty states; `"running"` and `"any"`
  are refused) to take Flows from those states first before falling back to other states.
  `prefer_states` shares `prefer_window_ms` (server default 60,000 ms) with `prefer_partitions`,
  and the combined footprint `max(1, len(prefer_partitions)) * max(1, len(prefer_states))` must
  not exceed 64.
- **Opt-in worker pool (`worker_pool`)**: pass `worker_pool=WorkerPoolConfig(pool=..., partition_keys=...)`
  to let `ferricstore2` divide a pool's partitions across live workers via periodic
  `FLOW.WORKER_HEARTBEAT` calls (every `ttl_ms / 3`). Off by default — workers without
  `worker_pool` send zero heartbeat commands. `worker_pool` cannot be combined with an explicit
  `prefer_partitions`. Unless `WorkerPoolConfig(worker=...)` is set explicitly, each worker
  instance registers under its own unique generated pool member name so multiple processes
  sharing a deployment `worker` label do not overwrite each other. While the server reports
  `settling=True`, a worker keeps its previously held non-empty partitions (and adopts an
  assignment whenever it currently holds none); once `settling=False`, it always adopts the
  server's answer. On clean stop/drain, held Flows finish or are released first, then the
  heartbeat loop stops and `FLOW.WORKER_LEAVE` is sent with a short timeout.

- **Direct pool membership commands**: for custom worker loops or operator tooling, `FlowClient`
  and `AsyncFlowClient` expose `worker_heartbeat(pool, worker, partition_keys, ttl_ms=...)`,
  `worker_leave(pool, worker)`, and `list_workers(pool, limit=...)`.
- **Push subscriptions**: `open_push_subscription` also accepts `prefer_states`,
  `prefer_window_ms`, and `worker_pool=WorkerPoolConfig(...)`. See
  [Push](push.md#what-to-know) for how draining old subscriptions preserves leased Flows while
  switching preferences.

<!-- not run: illustrates multi-worker pool coordination -->
```python
from ferricstore import FlowClient, QueueFlowWorker, WorkerPoolConfig

flow_client = FlowClient.from_url("ferric://127.0.0.1:6388")
pool = WorkerPoolConfig(
    pool="render",
    partition_keys=["anime", "photo", "comic", "sketch"],
    ttl_ms=30_000,
)
worker = QueueFlowWorker(
    flow_client,
    type="render",
    states=["urgent", "normal"],
    partition_key="ANY",
    prefer_states=["urgent"],
    worker_pool=pool,
)
```

## The older `Worker` class

`Worker` runs the handlers of one [workflow](workflow.md) in a small loop.
`workflow.worker()` does the same and also has `drain()`, so use that in new code.

## Next

- [Retries and errors](retry.md): how often to try again, and what to do in the end.
- [Payloads and values](data.md): inputs that are large, or that only some workers need.
- [Push subscriptions](push.md): have the server send the work, for the least delay.
- [Production](production.md): what to set and to watch before you rely on it.
