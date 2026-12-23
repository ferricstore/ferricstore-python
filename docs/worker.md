# Worker

`Worker` is a small polling loop around one workflow.

```python
from ferricstore import Worker

worker = Worker(
    workflow,
    worker="worker-1",
    states=["created", "charged"],
    partition_key=None,
    limit=10,
    idle_sleep_s=0.1,
)

worker.run_forever()
```

## `run_once`

For tests, cron jobs, or custom schedulers:

```python
processed = worker.run_once()
```

Returns number of jobs handled.

## Polling Strategy

FerricFlow uses pull-based workers:

* no required PubSub
* no hidden background lease recovery
* workers decide polling cadence
* `claim_due(reclaim_expired=True)` can reclaim expired leases when desired

Use `block_ms` for production workers so idle queues wait server-side instead of
polling:

```python
worker = queue.worker(
    state="queued",
    concurrency=200,
    batch_size=1000,
    block_ms=5_000,
)
```

Long timers do not require a different worker. FerricStore may hibernate
far-future `run_at_ms` flows out of hot memory; normal workers promote and claim
them when due.

## Shutting Down

`drain()` stops a worker and hands back what it does not finish, so another
worker takes it at once instead of after the lease:

```python
import signal
import threading

stopping = threading.Event()
signal.signal(signal.SIGTERM, lambda *_: stopping.set())

worker.start(handler)
stopping.wait()
worker.drain(timeout=25, reason="deploy")
worker.close()
```

* No more Flows are claimed.
* Claimed Flows whose handler has not started are released at once.
* Running handlers may finish until `timeout` (25 seconds by default, under the
  30 that Kubernetes gives).
* After that, finished Flows are settled and the others are released. An async
  handler is cancelled. Python cannot stop a thread, so a sync handler runs on,
  but nothing it still sends for its Flow is taken.

A release spends no attempt. `drain()` returns the worker's totals, with the
Flows handed back in `released`, and the worker can be started again.
`queue.worker()` and `workflow.worker()` have it, and so do the async queue and
workflow, where it is awaited. The `Worker` loop above only has `stop()`.

It needs ferricstore2 0.2.11 or newer. Another server refuses the release:
`drain()` then raises after it settled what was finished, and the other Flows
wait for their lease to end.

A handler hands its own Flow back with `return release(reason="spot")`, see
[Retry and Errors](retry.md#handing-a-flow-back).

## Preferring Partitions

A worker that is quicker with some work than with other, such as a GPU worker
with a model loaded, can take that work first (ferricstore2 0.2.12 or newer):

```python
loaded = ["model:llama"]

worker = queue.worker(
    partition_key="ANY",
    prefer_partitions=lambda: loaded,
    prefer_window_ms=60_000,
)
```

`prefer_partitions` is a list, best first, or a function the worker calls before
each claim. A claim that is already waiting on the server keeps the list it was
sent with. When the preferred partitions have no due Flow, the worker takes the
oldest of the others; no Flow is passed over for one that fell due
`prefer_window_ms` or more after it.

The worker has to claim from the partitions it prefers: use
`partition_key="ANY"` or put them in `partition_keys`. It then claims from all
its `partition_keys` at once, whatever `claim_partition_batch_size` says;
`run_batch_once_for_partition_keys` prefers only among the ones you give it. Queue
and workflow workers take both options, and so do `AsyncQueueFlowWorker` and
`AsyncWorkflow`.

## Production Notes

Use multiple worker processes for parallelism. Partition keys decide ordering:

* same partition key: ordered on same shard
* different partition keys: parallel work

Keep handlers idempotent. Worker crash can cause a later reclaim.

Production checklist:

| Concern | Recommendation |
| --- | --- |
| Lease duration | Set `lease_ms` above handler p99 plus margin. |
| Long handlers | Call `extend_lease` or split work into states. |
| Handler exceptions | Use `exception_policy=ExceptionPolicy.RETRY` for transient failures and `exception_policy=ExceptionPolicy.FAIL` for permanent failures. |
| Hot queues | Prefer `QueueClient.queue(...).worker(...)` over manual claim/complete loops. |
| Idle queues | Set `block_ms=1000-5000` instead of aggressive local polling. |
| Many partitions | Start with `claim_partition_batch_size=16`; increase if claim batches are underfilled. |
| Payloads | Use `claim_values` and `value_max_bytes` instead of hydrating everything. |
| Shutdown | Call `drain()`, then `close()`. Before ferricstore2 0.2.11: `stop()`, `join()`, then `close()`. |
| Metrics | Count claimed, completed, retried, failed, empty claims, and handler latency. |

For the full production checklist, see [Production Readiness](production.md).
