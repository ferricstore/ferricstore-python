# Production

Read this page before real work depends on your workers. It says how to run them, what to
do about crashes, deployments and too much work, and which numbers to watch.

The parts of a normal setup:

| Part | What it does |
| --- | --- |
| Your web server, script or function | Creates Flows and returns at once. It does not do the work. |
| Worker processes, on any number of machines | Claim Flows and do the work. They run all the time. |
| The server | Holds every Flow on disk. It is the only thing that must not be lost. |

The web server and the workers share two names: the type of the Flow and its states. Put
these and the client in one module that both import. [Web servers and serverless
functions](web.md) shows the three files.

## A worker process

This is a whole worker program. It works until it is told to stop, goes on after a lost
connection, and hands back what it cannot finish:

<!-- not run: works until the process is told to stop -->
```python
import os
import signal
import threading

from ferricstore import FerricStoreError, JsonCodec, QueueClient

stopping = threading.Event()


def send_email(job):
    print("sending", job.id, "to", job.payload["to"])


client = QueueClient.from_url(os.environ["FERRICSTORE_URL"], codec=JsonCodec(), timeout=10)
worker = client.queue(type="email").worker(
    concurrency=20, batch_size=40, lease_ms=60_000, block_ms=5_000
)


def stop(*_):
    stopping.set()
    worker.drain(timeout=25, reason="deploy")


signal.signal(signal.SIGTERM, stop)

while not stopping.is_set():
    try:
        worker.run(send_email)
    except (FerricStoreError, OSError) as error:
        print("the worker ended and starts again:", repr(error))
        stopping.wait(1)

worker.close()
client.close()
```

[Queue workers](worker.md#the-settings-that-matter) explains the settings and how to choose
them.

### Keep workers running

`run()` ends with an error when something is wrong between it and the server. No work is
lost: what it held comes back when the lease runs out. But nobody works until you start it
again.

| It ends with | Because |
| --- | --- |
| `RequestOutcomeUnknownError` | The connection was lost, or the server was started again. |
| `ConnectionRefusedError` or another `OSError` | The server cannot be reached. |
| `StaleLeaseError` | A handler took longer than its lease, and another worker has the Flow. Take a longer lease, or [extend it](worker.md#long-work). |

An error that your *handler* raises does not end the worker: the Flow is
[tried again](retry.md#when-the-handler-raises).

Either start `run` again, as the program above does, or let the process end and have your
service manager start it: `Restart=always` in systemd, a Deployment in Kubernetes. Do one of
the two for every worker.

Queue workers and workflow workers, and the async `AsyncQueueFlowWorker`, can run again.
`AsyncQueue` and `AsyncWorkflow` objects cannot: make a new one, or let the process end.

### Stop without losing time

When you deploy, the old processes get `SIGTERM`. `drain()` claims no more, waits for the
handlers that run, and hands the rest back, so that the new processes take it at once. Give
the system's own limit a few seconds more than `drain`: in Kubernetes
`terminationGracePeriodSeconds: 30` for `timeout=25`.

A worker that is killed without a warning loses only time: its Flows wait until their leases
run out. Handing back needs ferricstore2 0.2.11 or newer; with another server the Flows that
did not finish wait for their leases too. See [Stop a worker](worker.md#stop-a-worker).

## Make every step safe to repeat

A worker can lose power after it charged the card and before it said so. The next worker
then does the step again. Give the other system a key that is the same each time, made of
the Flow's id and the step:

```python
from ferricstore import JsonCodec, QueueClient

client = QueueClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec(), timeout=10)
charges: dict[str, str] = {}


def charge_card(cents, idempotency_key):
    """Your payment service. It knows a key it has seen."""
    return charges.setdefault(idempotency_key, f"charge of {cents} cents")


def charge(job):
    return charge_card(job.payload["cents"], idempotency_key=f"{job.id}:charge")


payments = client.queue(type="payment")
payments.enqueue("order-1", payload={"cents": 4200}, idempotent=True)
payments.worker(block_ms=1_000).run_once(charge)
print(charges)
```

```text
{'order-1:charge': 'charge of 4200 cents'}
```

- Do not put the attempt, the time or the lease token into the key: they differ the next
  time.
- When the other system takes no key, write down what you are about to do with an
  [effect](governance.md#effects).
- **In the program that creates Flows**, take an id from your own data, such as the number
  of the order, and pass `idempotent=True`. A request that comes twice then makes one Flow.
  That also answers a `RequestOutcomeUnknownError`: send it again.

## Keep too much work out

- `concurrency` is how hard you hit the systems behind you. Set it to what they can take,
  not to what your processor can.
- To limit all workers together, such as 100 calls a second to one service, use a
  [limit](governance.md#limits) or a [budget](governance.md#budgets). To stop calling a
  service that is down, use a [circuit](governance.md#circuits).
- Create many Flows with `enqueue_many`, some hundreds at a time.
- Work that is worth nothing after an hour gets `max_active_ms=3_600_000`. The server then
  ends it, and it does not stand in the way of new work.

When the server itself has too much to do, it refuses new Flows and says when to come back.
The client waits and tries again for up to 30 seconds, then raises `OverloadedError`. A web
server should give up sooner and answer 503:

```python
from ferricstore import BackpressurePolicy

web = QueueClient.from_url(
    "ferric://127.0.0.1:6388",
    codec=JsonCodec(),
    timeout=5,
    backpressure=BackpressurePolicy(max_elapsed_ms=500),
)
web.queue(type="payment").enqueue("order-2", payload={"cents": 900}, idempotent=True)
```

## Watch it

Ask the server how much waits, runs and failed, and send the numbers to your monitoring
every minute:

```python
from ferricstore import RetryPolicy

shop = "shop-7"
invoices = client.queue(type="invoice", retry_policy=RetryPolicy(max_retries=0))
invoices.install_policy()
for number in (1, 2, 3):
    invoices.enqueue(f"invoice-{number}", payload={"number": number}, partition_key=shop)


def print_invoice(job):
    if job.payload["number"] == 1:
        raise ValueError("no address")


invoices.worker(partition_key=shop, batch_size=2, block_ms=1_000).run_once(print_invoice)
```

```python
import time

counts = client.info("invoice", partition_key=shop)
waiting = client.list("invoice", partition_key=shop, state="queued", count=1)
stuck = client.stuck("invoice", partition_key=shop, older_than_ms=60_000, count=100)

print("waiting:", counts[b"queued"])
print("failed:", counts[b"failed"])
print("stuck:", len(stuck))
oldest_ms = waiting[0].raw[b"updated_at_ms"]
print("oldest waits for", int(time.time() - oldest_ms / 1_000) // 60, "minutes")
```

```text
waiting: 1
failed: 1
stuck: 0
oldest waits for 0 minutes
```

| Number | What it tells you |
| --- | --- |
| How long the oldest Flow waits | The best single alarm. When it grows, there are too few workers, or none. |
| Failed Flows | Work that is not going to be done unless somebody looks. `client.failures(type, partition_key=…)` lists them. |
| Stuck Flows | Their worker is gone and no other one claims. Is any worker running? |
| `worker.stats` | What this process did since it started: `claimed`, `completed`, `retried`, `failed`. |
| How long your handler takes | Measure it in the handler. The longest should be far below `lease_ms`. |

`worker.is_running` is the answer for a health check of the worker process. States of your
own, such as `ship`, are counted with `client.stats(type, state="ship")`. More under
[Find Flows](queries.md).

ferricstore2 also serves health checks and Prometheus metrics of its own with
`--health-port`; see its
[configuration](https://github.com/ferricstore/ferricstore2/blob/main/docs/configuration.md).

## Change code while Flows wait

An order that waits today is handled by the program you deploy tomorrow. Keep the handlers
of old states, and keep reading old payloads, until no such Flow is left:
[Change a workflow that is running](workflow.md#change-a-workflow-that-is-running).

When a mistake made many Flows fail, repair the code and send them back with
[`rewind`](history.md#go-back).

## Before you start

- [ ] Every worker is started again when it ends, by a loop or by the service manager.
- [ ] `SIGTERM` calls `drain()`, and the system waits longer than `drain` does.
- [ ] Each step that changes another system gives it an idempotency key.
- [ ] Programs that create Flows use ids of their own and `idempotent=True`.
- [ ] `lease_ms` is longer than a whole batch takes, or the handler extends the lease.
- [ ] A [retry policy](retry.md#how-often-and-how-long-to-wait) is installed, and somebody
      sees the Flows that failed.
- [ ] `timeout` is set: about 10 seconds for a worker, less for a web server.
- [ ] Each program has a [user of its own](transports.md#sign-in), and the connection is
      encrypted.
- [ ] The age of the oldest waiting Flow raises an alarm.
- [ ] A test kills a worker in the middle of a Flow, and another worker finishes it.
- [ ] The server's data is backed up. The SDK does not do that.

## See also

- [Troubleshooting](troubleshooting.md): by what you see.
- [Retries and errors](retry.md): every error, and what to do.
- [Testing](testing.md): test handlers and workers.
