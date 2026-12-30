# Configuration

Every setting of the SDK in one place: what it does, and what it is when you say nothing. You
need few of them. These are the ones that most programs set:

```python
from ferricstore import JsonCodec, QueueClient, RetryPolicy, WorkerConfig

client = QueueClient.from_url(
    "ferric://127.0.0.1:6388",
    codec=JsonCodec(),
    timeout=10,
    retry_policy=RetryPolicy(
        max_retries=10, backoff="exponential", base_ms=500, max_ms=60_000, jitter_pct=20
    ),
    worker_config=WorkerConfig(concurrency=20, batch_size=40, lease_ms=60_000, block_ms=5_000),
)
```

## Which setting wins

What you say closest to the work wins:

```text
argument of worker(...) or @workflow.state(...)
  then the queue or workflow
    then the client
      then the SDK's own default
```

```python
emails = client.queue(type="email")

emails.worker()  # 20 threads, 40 Flows at a time
emails.worker(batch_size=5)  # 20 threads, 5 Flows at a time
```

## RetryPolicy

How often failed work is tried again, and how long it waits. The policy lives on the server:
it counts from the moment you call `install_policy()`.

```python
emails.install_policy()
print(client.policy_get("email").retry["max_retries"])
```

```text
10
```

| Setting | Default | What it does |
| --- | --- | --- |
| `max_retries` | 3 | How many more tries after the first. 0 never tries again. |
| `backoff` | `"fixed"` | How the wait grows: `"none"`, `"fixed"`, `"linear"`, `"exponential"`. |
| `base_ms` | 100 | The first wait. |
| `max_ms` | 1,000 | The longest wait. |
| `jitter_pct` | 0 | Change each wait by up to so many percent, so that not all come back at once. |
| `exhausted_to` | `"failed"` | The state after the last try. |

Without any policy the server tries 3 times more, 1 second apart at first and doubling up to 30
seconds. [Retries and errors](retry.md) shows how to choose.

## ExceptionPolicy

What a worker does when your handler raises. It decides *whether* to try again; the
`RetryPolicy` decides when.

| Value | What happens |
| --- | --- |
| `ExceptionPolicy.RETRY`, `"retry"` | The Flow is tried again. The default. |
| `ExceptionPolicy.FAIL`, `"fail"` | The Flow ends as `failed`. |
| `ExceptionPolicy.RAISE`, `"raise"` | The error leaves the worker, which stops. For tests. |

## WorkerConfig

These are also the names of the arguments of `worker(...)`. A kind of worker that does not
know a setting ignores it, so look at the columns: sync queue, sync workflow, async queue,
async workflow.

| Setting | Default | What it does | Queue | Workflow | Async queue | Async workflow |
| --- | --- | --- | --- | --- | --- | --- |
| `concurrency` | 1 | Handlers at the same time. | yes | no | yes | yes |
| `workers` | 1 | Claim loops. | no | no | yes | yes |
| `batch_size` | 10 | Flows in one claim. | yes | yes | yes | yes |
| `lease_ms` | 30,000 | How long a claimed Flow is held. | yes | yes, or at the state | yes | yes |
| `lease_renewal` | `True` | Hold it until the handler is done, however long that takes. | yes | yes | yes | yes |
| `block_ms` | off | How long the server may hold a claim until there is work, in milliseconds. `0` waits without a server-side timeout (`BLOCK 0`), so `run_once()` waits until work arrives instead of returning on an idle queue (and `close()` can hit its timeout while waiting). | yes | yes | yes | yes |
| `idle_sleep_s` | 0.1 | The wait after a claim that found nothing. | yes | yes | yes | yes |
| `max_idle_sleep_s` | off | Let that wait double up to this. | yes | yes | yes | no |
| `priority` | all, highest first | Only Flows of this priority. | yes | yes | yes | yes |
| `claim_payload` | `True` | Load the payload. | yes | at the state | yes | yes, and `False` by default |
| `claim_values` | none | Named values to load. | yes | at the state | yes | yes |
| `exception_policy` | `"retry"` | See above. | yes | yes | yes | yes |
| `reclaim_expired` | the server's, `True` | Also take Flows whose worker died. | yes | yes | no | no |
| `on_login_expiring` | `None` | Callback invoked with `LoginExpiringEvent` when a self-renewing temporary login reaches `max_seconds` or is revoked/expired and the worker drains. | yes | yes | yes | yes |

These are for workers that must do many thousand Flows a second. Measure before and after:

| Setting | What it does |
| --- | --- |
| `complete_async_depth`, for workflows `apply_async_depth` | Finish so many batches in the background while the next ones run. |
| `claim_prefetch` | Have so many claims waiting at the server while handlers run. Needs `block_ms`. |
| `fuse_complete_claim` | End a batch and claim the next in one request. Needs `claim_payload=False` and no `claim_values`, and in sync workers `claim_drain_batches` of 2 or more. |
| `claim_connections`, `command_connections` | Connections for claims, and for the rest. |
| `server_shards`, `producer_loop_thread` | Async only: how partitions are divided, and a thread of its own for new Flows. |

`help(WorkerConfig)` has the rest.

## ValueConfig

`ValueConfig(local_cache=True)` keeps a value that `ctx.value(...)` has read for the rest of the
handler. It is off by default, because it costs memory. `value_max_bytes` leaves out larger
values; see [large values](data.md#large-values).

## BackpressurePolicy

A server that has too much to do refuses new Flows and queries, and says that nothing was
done. The client then waits and asks again by itself. It never repeats a call whose answer was
lost.

| Setting | Default | What it does |
| --- | --- | --- |
| `max_elapsed_ms` | 30,000 | Give up after this long, with `OverloadedError`. |
| `max_retries` | no limit | Give up after so many tries. |
| `base_delay_ms`, `max_delay_ms` | 5, 500 | The first and the longest wait. A longer one that the server asks for wins. |
| `shared` | `True` | All clients of one server in this program wait together. |
| `enabled` | `True` | `False` gives you the refusal at once. |

```python
from ferricstore import BackpressurePolicy

impatient = QueueClient.from_url(
    "ferric://127.0.0.1:6388", backpressure=BackpressurePolicy(max_elapsed_ms=500)
)
```

## The connection

Give these to `from_url`. [Connect to a server](transports.md) says when to change them.

| Setting | Native | HTTP | What it does |
| --- | --- | --- | --- |
| `codec` | `RawCodec()` | `RawCodec()` | How payloads become bytes: [codecs](codecs.md). |
| `username`, `password` | none | none | Who signs in. |
| `timeout` | 30 s | 30 s | How long to wait for an answer. `None` waits for ever. |
| `ssl_context` | the system's | the system's | Your own certificates. |
| `max_connections` | 1 | 1 | Connections. In a cluster: for each server. |
| `client_name` | `ferricstore-python` | – | The name that the server's `CLIENT LIST` shows. |
| `lanes` | 8 | – | Queues that share a connection without waiting for each other. |
| `heartbeat_interval` | 30 s | – | Check a silent connection so often. |
| `compression` | `"none"` | – | `"zlib"` for a slow network. |
| `http2` | – | `False` | Many requests at once over one connection. Needs `ferricstore[http2]`. |
| `max_concurrent_requests` | – | as connections, 100 with `http2` | Requests under way at once. |
| `compact` | – | `False` | MessagePack in place of JSON. Needs `ferricstore[compact]`. |
| `coalesce_window_ms` | – | 0 | Let commands of several threads travel in one request. |
| `bearer_token`, `headers` | – | none | For a gateway in front of the server. |

An option of one kind is refused by the other.

### Limits that protect your program

Each is there so that a mistake ends in an error and not in a full memory. `None` switches a
native one off.

| Setting | Native | HTTP | It limits |
| --- | --- | --- | --- |
| `max_batch_items` | 10,000 | 1,000 | Commands in one batch. |
| `max_request_bytes` | server `max_frame_bytes` (default 16 MiB) | 1 MiB | One request. Native connections enforce the server-advertised `max_frame_bytes` locally before sending (raising `InvalidCommandError` without dropping the connection); workers fail only the affected oversized Flow. |
| `max_response_bytes` | 64 MiB | 16 MiB | One answer. |
| `max_decompressed_response_bytes` | 128 MiB | – | One answer after decompression. |
| `max_response_chunks` | 1,024 | – | Pieces of one answer. |
| `max_decoded_collection_items` | 100,000 | – | List and map items in one answer. |
| `max_inflight_requests` | 4,096 | – | Requests under way on one connection. |
| `max_pending_request_bytes` | 64 MiB | – | Bytes under way on one connection. |
| `max_event_queue_size` | 10,000 | – | Events that wait for `wait_event`. |

## Mistakes the SDK refuses

- A single text where a list belongs: `states="queued"`. Write `states=["queued"]`.
- Two names for one thing: `state` with `states`, `partition_key` with `partition_keys`,
  `retry` with `retry_policy`.
- Times that are negative, not numbers, or too long for the system's clock.

## See also

- [Production](production.md): which of these to set first.
- [Queue workers](worker.md#the-settings-that-matter): how to choose the numbers.
