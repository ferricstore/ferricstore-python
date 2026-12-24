# FerricStore Python SDK

Python SDK for FerricStore and FerricFlow.

Status: public alpha `0.20.0`. APIs may change before `1.0`, but the SDK is
tested against command construction, queue/workflow handlers, leases, retries,
history, indexed attributes, named values, idempotent create, worker loops,
async flows, and local FerricStore integration scenarios.

Python SDK `0.20.0` requires FerricStore `0.11.4` or newer. With FerricStore
0.11.11 it negotiates compact Stream mode 34 for homogeneous auto-ID `XADD`
batches, compact Pub/Sub mode 35 for homogeneous `PUBLISH` pipelines, and the
`pubsub_batch_v1` event codec for compatible subscriptions. Native wire
protocol v1 and generic compatibility paths remain.

Rewind reason persistence requires FerricStore OSS 0.11.19 or newer; the SDK's
general compatibility floor remains 0.11.4.

FerricFlow keeps each workflow or job's state and history in one durable place. It
is an explicit durable state pipeline, not a hidden deterministic replay engine:

```text
create -> claim -> handler -> transition/complete/retry/fail
```

Handlers should be idempotent because work can be retried after lease expiry,
worker crash, or explicit retry.

Durability is the default contract. A workflow command returns success only
after the state change is accepted through FerricStore's quorum path and written
to disk.

## First 10 minutes

### 1. Install

```bash
pip install ferricstore
```

For local development from this repo:

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -e ".[dev]"
```

### 2. Start FerricStore

Use a local FerricStore server with the FerricStore protocol listener enabled:

```bash
ferricstore start
```

If you are running from the FerricStore source repo, use that repo's documented
server command. The SDK examples assume:

```text
ferric://127.0.0.1:6388
```

The same clients can send the same commands through a FerricStore HTTP endpoint:

```python
from ferricstore import FlowClient

client = FlowClient.from_url(
    "https://ferricstore.example.com",
    username="platform_worker",
    password="service-secret",
)
client.kv_set("key", "value")
assert client.kv_get("key") == b"value"
```

The path is `Python SDK -> HTTP(S) endpoint -> FerricStore`. The endpoint can be
the in-process `ferricstore-http` server or a compatible gateway. Use `http://`
/ `https://` for HTTP and `ferric://` / `ferrics://` for a direct native
connection. HTTP is a deliberate request/response transport:
ordinary commands and pipelines use the same client API, while live or
connection-affine sessions such as Pub/Sub, `WATCH`, and transactions remain
native-only. The current JSON envelope accepts JSON-compatible values; byte
arguments use an automatic tagged Base64 envelope when arbitrary bytes or maps
must cross JSON. See
[Command executors](docs/adapters.md#http-transport-scope) for the complete
boundary.

For HTTP ACL authentication, the SDK sends the username and password using
standard HTTP Basic authentication. This mode requires `https://`. Static
`bearer_token` authentication remains available for compatible endpoint deployments.
The SDK keeps a bounded pool of HTTP/TLS connections to the endpoint, so
successive commands avoid repeated TCP and TLS handshakes.
For multiplexing through an HTTP/2-capable TLS gateway, install
`ferricstore[http2]` and pass `http2=True`; use `max_connections` to cap physical
sockets and `max_concurrent_requests` to cap in-flight commands independently.
Binary-heavy callers can install `ferricstore[compact]` and pass `compact=True`
to use the endpoint's MessagePack envelope without changing command methods.

Run the repository's complete HTTP-compatible integration surface through a
real TLS listener and ACL boundary with:

```bash
FERRICSTORE_IMAGE=quay.io/ferricstore/ferricstore:0.12.19@sha256:91364b8a9f1e20fc530154068c9a0dedbf11b2d134b92692b258feeb784eff7d \
  scripts/run_http_integration.sh
```

The runner creates a private CA, rejects an unauthenticated probe and a
restricted user's forbidden `SET`, and supplies `FERRICSTORE_USERNAME`,
`FERRICSTORE_PASSWORD`, and `FERRICSTORE_CA_FILE` to the SDK tests. Native-only
sessions continue to run in `scripts/run_native_integration.sh`.

#### `ferricstore2` / child-process mode

`ferricstore2` (and embedded nodes) serve the **Flow API only** — queues,
workflows, `FLOW.QUERY`, `FLOW.HISTORY`, named values, schedules, and
governance. They do **not** serve KV, Streams, Pub/Sub, transactions, or legacy
`FERRICSTORE.TELEMETRY` commands.

To run `ferricstore2` locally as a child process on an ephemeral port, start it
with stdin-bound shutdown:

```bash
ferricstore2 --host 127.0.0.1 --port 0 --data-dir <dir> --stop-with-stdin true
```

Read `READY port=<port>` from stdout and connect with
`FlowClient.from_url(f"ferric://127.0.0.1:{port}")`; closing stdin stops the
process cleanly. The TypeScript and Elixir SDKs provide managed embedded
wrappers for this lifecycle, while Python applications connect to a running or
child-spawned `ferricstore2` process via `from_url(...)`.

### 3. Query durable runs

Use parameterized FQL1 (`client.query(...)` / `FLOW.QUERY`) for bounded,
partition-scoped reads. Cursors are opaque `@param` values (5-minute TTL, bound
to the query digest, and invalidated on server restart) and must be reused with
the same query and parameters.

```python
from ferricstore import FlowClient

client = FlowClient.from_url("ferric://127.0.0.1:6388")
query = """
FROM runs
WHERE partition_key = @partition AND type = @type AND state = @state
ORDER BY updated_at_ms DESC
LIMIT 25
RETURN RECORDS
"""
params = {"partition": "partition-a", "type": "invoice", "state": "queued"}

result = client.query(query, params)
plan = client.explain(query, params)
indexes = client.query_indexes()
```

`FROM runs` collections accept 1–2 distinct built-in integer `ORDER BY` fields,
each with explicit `ASC` or `DESC`: `updated_at_ms`, `created_at_ms`,
`next_run_at_ms` (not `run_at_ms`), `lease_deadline_ms`, `version`, `priority`,
`attempts`, and `max_active_ms`.

Other common FQL1 query shapes:

```python
# Point lookup (partition_key is optional; run_id maps to "id" in returned record maps)
point = client.query(
    "FROM runs WHERE run_id = @id AND partition_key = @partition RETURN RECORD",
    {"id": "inv-1", "partition": "partition-a"},
)

# Exact count (requires exactly one partition_key = @p equality predicate)
total = client.query(
    "FROM runs WHERE partition_key = @partition AND type = @type AND state = @state RETURN COUNT",
    {"partition": "partition-a", "type": "invoice", "state": "queued"},
)

# Cursor pagination (LIMIT is an integer literal 1..100; CURSOR must be a @param)
if result.page is not None and result.page.cursor is not None:
    next_page = client.query(
        """
        FROM runs
        WHERE partition_key = @partition AND type = @type AND state = @state
        ORDER BY updated_at_ms DESC
        LIMIT 25
        CURSOR @cursor
        RETURN RECORDS
        """,
        {**params, "cursor": result.page.cursor},
    )

# Attribute predicate (use attribute['name'] or attribute.name — never attr.*)
# State metadata uses state_meta.<state>.<name> or state_meta['<state>']['<name>'].
by_customer = client.query(
    """
    FROM runs
    WHERE partition_key = @partition AND attribute['customer'] = @customer
    ORDER BY updated_at_ms DESC
    LIMIT 25
    RETURN RECORDS
    """,
    {"partition": "partition-a", "customer": "acme"},
)

# Event history via FQL1 (requires run_id = @id and ORDER BY event_id ASC|DESC)
events = client.query(
    """
    FROM events
    WHERE run_id = @id AND partition_key = @partition
    ORDER BY event_id ASC
    LIMIT 50
    RETURN RECORDS
    """,
    {"id": "inv-1", "partition": "partition-a"},
)
```

> **Common FQL1 Pitfalls (`unsupported_query_shape`)**
>
> - **Missing partition scope:** `FROM runs ... RETURN RECORDS` and
>   `RETURN COUNT` require exactly one `partition_key = @p` equality predicate.
>   Point reads (`RETURN RECORD`) require `run_id = @id` (with optional
>   `partition_key = @p`); `FROM events` requires `run_id = @id` (with optional
>   `partition_key = @p`) and `ORDER BY event_id ASC|DESC LIMIT n RETURN RECORDS`.
> - **Wrong metadata syntax:** use `attribute.<name>` / `attribute['<name>']`
>   (not `attr.*`) and `state_meta.<state>.<name>` /
>   `state_meta['<state>']['<name>']`.
> - **Invalid `ORDER BY` field or missing direction:** use 1–2 distinct built-in
>   integer fields (`updated_at_ms`, `created_at_ms`, `next_run_at_ms` — not
>   `run_at_ms` — `lease_deadline_ms`, `version`, `priority`, `attempts`,
>   `max_active_ms`) with explicit `ASC` or `DESC`.
> - **`LIMIT` / `CURSOR` parameter rules:** `LIMIT` must be an integer literal
>   `1..=100` (not `@limit`), while `CURSOR @cursor` must be a `@param`.
> - **Range operators:** `FROM ... TO ...` is half-open `[a, b)` on the four
>   timestamp fields only (`created_at_ms`, `updated_at_ms`, `next_run_at_ms`,
>   `lease_deadline_ms`); `BETWEEN ... AND ...` is closed `[a, b]`.
> - **Returned record key name:** `run_id` in `WHERE`/`RETURN` maps to `"id"` in
>   returned record maps.

Catch `FlowQueryError` to inspect structured server diagnostics (its string form
includes `[code]`, source position, `detail`, and `Hint:` while `exc.message`
preserves the raw server message):

```python
from ferricstore import FlowQueryError

try:
    client.query(
        "FROM runs WHERE type = @type ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS",
        {"type": "invoice"},
    )
except FlowQueryError as exc:
    print(exc)
    print(exc.code, exc.detail, exc.hint, exc.position)
```

> Do not use the deprecated `telemetry_flow_query()` / `flow_query()` wrappers
> for Flow reads: they send legacy Elixir-only `FERRICSTORE.TELEMETRY` commands
> and are unsupported on `ferricstore2` / embedded nodes.

`query_indexes()` exposes each generation's bounded `covering_fields` and
opaque `format` codec identities alongside build, validation, retirement, and
statistics status. `format.counter` is `None` when an index has no exact-count
prefix. A format change means the derived query projection must be rebuilt;
authoritative Flow state is not rewritten.

For bounded request execution, pass `deadline_ms` as an absolute Unix timestamp
in milliseconds to `query`, `explain`, or `explain_analyze`.

For reusable, composable queries, use the immutable query builder. It compiles
to the same parameterized FQL1 and can be passed directly to `query` or
`explain`:

```python
from ferricstore import FlowFields, FlowQuery, flow_param

queued_invoices = (
    FlowQuery.runs()
    .where(
        FlowFields.partition_key.eq(flow_param("partition")),
        FlowFields.type.eq("invoice"),
        FlowFields.state.eq("queued"),
    )
    .order_by(FlowFields.updated_at_ms.desc())
    .limit(25)
    .return_records(FlowFields.run_id, FlowFields.state, FlowFields.updated_at_ms)
    .bind(partition="partition-a")
)

result = client.query(queued_invoices)
```

### 4. Create a durable queue item

```python
from ferricstore import FlowClient, QueueClient

client = QueueClient.from_url("ferric://127.0.0.1:6388")
emails = client.queue(type="email")

emails.enqueue("email-1", payload=b"welcome:user-1", idempotent=True)
```

Use `attributes` for small indexed metadata you want to filter/count later:

```python
emails.enqueue(
    "email-2",
    payload=b"welcome:user-2",
    partition_key="account-a",
    attributes={"account": "acme", "campaign": "summer"},
    idempotent=True,
)

flow = FlowClient.from_url("ferric://127.0.0.1:6388")
records = flow.list(
    "email",
    partition_key="account-a",
    attributes={"account": "acme"},
)
stats = flow.stats(
    "email",
    partition_key="account-a",
    attributes={"account": "acme"},
)
```

Attributes are not payload bytes. Use named values/value refs for large data.

FIFO Flow state policy is opt-in per state:

```python
from ferricstore import FlowStatePolicy

flow.install_policy("email", states={"queued": FlowStatePolicy.fifo()})
emails.enqueue("email-3", payload=b"welcome", partition_key="account-a:email")
```

FIFO states require a `partition_key`; priority is for parallel states.

Policy writes are deep patches by default and return a typed snapshot with a
monotonic generation. Use compare-and-swap when coordinating policy writers:

```python
from ferricstore import StalePolicyGenerationError

snapshot = flow.policy_get("email")
try:
    snapshot = flow.install_policy(
        "email",
        expected_generation=snapshot.generation,
        states={"queued": FlowStatePolicy.fifo()},
    )
except StalePolicyGenerationError:
    snapshot = flow.policy_get("email")
```

Workflow `install_policy()` calls default to full replacement because the
workflow definition is the source of truth. Pass `replace=False` to request a
patch explicitly.

### 4. Run a queue worker

```python
from ferricstore import QueueClient

client = QueueClient.from_url("ferric://127.0.0.1:6388")
emails = client.queue(type="email")


def send_email(job):
    print(f"send {job.id}: {job.payload!r}")
    return b"sent"


emails.worker(concurrency=10, batch_size=100).run(send_email)
```

If the handler raises, the default worker policy is retry.

### Large payloads

Payloads up to the request limit work like small ones. Reads return a payload
inline up to 64 KiB and the server keeps larger ones on disk; a claim fetches
those by reference in one extra request per batch, so queue workers, workflow
handlers and their async forms always get the whole payload:

```python
docs = client.queue(type="index-documents")

# About 500 KB of text.
docs.enqueue("doc-1", payload=handbook_text.encode())


def index(job):
    return {"words": len(job.payload.split())}  # the whole document


docs.worker(batch_size=10).run_once(index)
```

`claim_payload=False` claims without payloads, for handlers that work from
the Flow id or from named values (`claim_values`) alone; the claim is
smaller. `AsyncWorkflow` and the low-level `QueueFlowWorker` claim that way
unless given `claim_payload=True`. A claim that sets `payload_max_bytes` keeps its limit: a larger
payload stays out, and the record names it by `payload_ref`, with
`payload_size` and `payload_omitted`; `value_mget` reads it:

```python
[record] = flow.claim_due(
    "doc", state="queued", worker="w", include_record=True, payload_max_bytes=1_000
)
if record.payload_omitted:
    [payload] = flow.value_mget([record.payload_ref], max_bytes=record.payload_size)
```

Keep data beyond the request limit in object storage and pass a reference.

### 5. Create a workflow/state machine

Use workflows when one durable flow moves through named states.

```python
from ferricstore import WorkflowClient, complete, transition

client = WorkflowClient.from_url("ferric://127.0.0.1:6388")
order = client.workflow(
    type="order",
    initial_state="created",
    partition_by=("account_id", "order_id"),
)


@order.state("created")
def created(ctx):
    charge_result = ctx.step(
        name="charge-customer:v1",
        run=lambda: charge_card(
            ctx.payload,
            idempotency_key=f"{ctx.id}:charge-customer:v1",
        ),
        to_state="charge_recorded",
    )
    return transition("receipt_pending", payload=charge_result)


@order.state("receipt_pending")
def receipt_pending(job):
    send_receipt(job.id)
    return complete(result=b"ok")


order.start(
    "order-1",
    account_id="account-a",
    order_id="order-1",
    payload=b"order payload",
    idempotent=True,
)

order.worker(states=["created", "receipt_pending"], concurrency=10, batch_size=100).run()
```

`ctx.step(...)` is the easiest durable boundary inside a workflow handler. It
stores the closure result, moves the workflow, and makes the refreshed lease
available to the handler automatically. Its `name` must remain stable across retries.
External calls still need a stable provider idempotency key because a worker can
stop after the provider succeeds but before FerricStore commits the result.

For custom claim loops, use the same operations directly:

```python
job = client.advance(job, to_state="validated")
job, result = client.step(
    job,
    name="charge-customer:v1",
    run=charge_customer,
    to_state="charge_recorded",
)
```

Both methods infer the workflow identity, current state, lease, and fencing
token from `job`. `step_continue()` remains only as a deprecated low-level
migration alias.

Derived workflow partitions use collision-free `fpk:<byte-length>:<value>`
encoding in 0.6.0. Drain flows created with the old colon-joined derived keys
before upgrading. Explicit `partition_key` values are unchanged.

### 6. Store and fetch named values

Use named values when different states need different pieces of data. Values are
stored as FerricFlow value refs and are only hydrated when requested.

```python
emails.enqueue(
    "email-2",
    payload=b"small routing bytes",
    values={
        "template": b"welcome template bytes",
        "profile": b"user profile snapshot",
    },
    idempotent=True,
)

emails.worker(claim_values=["template"]).run(send_email)
```

Fetch one or many values directly when needed:

```python
profile = client.value_get(owner_flow_id="email-2", name="profile")
values = client.value_mget(
    owner_flow_id="email-2",
    names=["template", "profile"],
)
```

Use `ValueConfig` or `value_max_bytes` in production to cap large value reads.

### 7. Inspect history

```python
record = emails.get("email-1")
history = emails.history("email-1")

print(record)
for event in history:
    print(event)
```

`client.history(...)` (and `emails.history(...)`) sends `FLOW.HISTORY`, which
is supported on both FerricStore and `ferricstore2` / embedded nodes. For
cursor-paginated event queries, use `client.query(...)` with `FROM events`.
Avoid the deprecated `flow_history()` and `telemetry_flow_query()` /
`flow_query()` methods — they send legacy Elixir-only `FERRICSTORE.TELEMETRY`
commands and are unsupported on `ferricstore2`.

History is for debugging and audit. Handlers should use claimed job data and
requested values, not history replay.

To rerun a step under new code without touching the run, fork it at a history
event (FerricStore 0.12.25+). Forks go to an isolated lane that only claims
naming the fork group and arm see:

```python
fork = client.fork("email-1", to_event=event_id, group="bench-retry-fix", arm="b", count=5)

jobs = client.claim_flows(
    "email", state="sending", worker="bench-v2", fork=("bench-retry-fix", "b")
)

summary = client.fork_get("bench-retry-fix")  # counts and runs by arm
client.fork_cancel("bench-retry-fix")
```

### 8. Common errors

| Error | Meaning | Usual fix |
| --- | --- | --- |
| `FlowAlreadyExistsError` | The flow id already exists. | Use `idempotent=True` for safe producer retries or generate a new id. |
| `FlowNotFoundError` | The flow does not exist or was retained/expired. | Check id, partition inputs, and retention policy. |
| `FlowWrongStateError` | The command expected a different current state. | Check worker state filters and handler transitions. |
| `StaleLeaseError` | A worker tried to complete with an old lease. | Keep handlers under `lease_ms` or renew/retry safely. |
| `FlowQueryError` | Server rejected an FQL1 query with a structured diagnostic. | Inspect `str(exc)` (`code`, `position`, `detail`, `hint`) and check partition scope, field names, and `ORDER BY`/`LIMIT` rules. |
| `OverloadedError` | Server backpressure rejected a safe operation. | Let the SDK retry/back off; reduce request rate under sustained pressure. |

### 9. Persist LangGraph and LangChain threads

Install the optional integration and compile a graph with a FerricStore-backed
checkpointer:

```bash
pip install "ferricstore[langgraph]"
```

```python
from ferricstore import FlowClient
from ferricstore.langgraph import FerricStoreSaver

client = FlowClient.from_url("ferric://127.0.0.1:6388")
checkpointer = FerricStoreSaver(client)
graph = builder.compile(checkpointer=checkpointer)

config = {"configurable": {"thread_id": "conversation-123"}}
result = graph.invoke({"messages": messages}, config)
```

LangChain's modern `create_agent` API accepts the same checkpointer plus a
`FerricStoreStore` for memory shared across conversation threads. Install
`ferricstore[langchain]`, then pass both adapters when creating the agent:

```python
from ferricstore.langgraph import FerricStoreSaver, FerricStoreStore

agent = create_agent(
    model=model,
    tools=tools,
    checkpointer=FerricStoreSaver(client),
    store=FerricStoreStore(client),
)
```

Reusing a `thread_id` restores one conversation; an explicit store namespace
can be read from different thread IDs.

The graph definition remains application code. FerricStore persists thread
checkpoints, metadata, pending writes, and interrupt/resume state. Use
`AsyncFerricStoreSaver` with `AsyncFlowClient` for native asynchronous I/O.
Use `LangGraphFlow` or `AsyncLangGraphFlow` inside a FerricFlow state handler
when the graph also needs an outer business state machine, durable retries,
leases, schedules, signals, or governance. The bridge maps each Flow identity
to a collision-safe LangGraph thread and translates graph completion or
interrupts into normal Flow outcomes.
See [LangGraph and LangChain persistence](docs/langgraph.md) for the complete
contract, LangChain example, and the distinction between thread checkpoints
and cross-thread memory.

## What you use

- `QueueClient` / `AsyncQueueClient` for durable queues.
- `WorkflowClient` / `AsyncWorkflowClient` for explicit durable state machines.
- `FlowClient` / `AsyncFlowClient` for advanced command-level control.
- `FerricStoreSaver` / `AsyncFerricStoreSaver` for LangGraph checkpoints and
  `FerricStoreStore` / `AsyncFerricStoreStore` for cross-thread agent memory.
- `ScheduleRecord`, `ScheduleFireResult`, `ScheduleFireDueResult`, `EffectResult`, `ApprovalResult`, `CircuitBreakerStatus`,
  `BudgetResult`, and `GovernanceOverview` for typed admin/governance responses
  with dict fallback.
- `RetryPolicy`, `WorkerConfig`, `ValueConfig`, and `ExceptionPolicy` for runtime defaults.
- `RawCodec` by default, `JsonCodec` when you want JSON payloads.
- `client.command(...)` as the FerricStore low-level command escape hatch.

## Async quickstart

```python
import asyncio

from ferricstore import AsyncQueueClient


async def main():
    client = AsyncQueueClient.from_url("ferric://127.0.0.1:6388")
    emails = client.queue(type="email")

    async def handler(job):
        await send_email_async(job.payload)

    await emails.worker(concurrency=100, batch_size=500).run(handler)


asyncio.run(main())
```

## Production shape

Use one process/service to create work and a separate long-lived worker service
to claim and complete work.

```text
web/serverless producer -> FerricStore -> worker service
```

Before production, configure timeouts, lease duration, backpressure behavior,
graceful shutdown, and value hydration caps. The `ferric://` transport defaults
to one multiplexed connection with 8 request lanes; only raise connection or
lane counts after profiling shows client-side saturation.

## Docs

- [Documentation index](docs/index.md)
- [Quickstart](docs/quickstart.md)
- [SDK guide](docs/sdk.md)
- [Configuration](docs/configuration.md)
- [Production readiness](docs/production.md)
- [Data in workflows](docs/data.md)
- [Worker runtime](docs/worker.md)
- [Async APIs](docs/async.md)
- [LangGraph and LangChain persistence](docs/langgraph.md)
- [Use cases](docs/use-cases.md)
- [Testing](docs/testing.md)
- [Troubleshooting](docs/troubleshooting.md)

## Examples

- `examples/order_workflow.py`: two-state workflow.
- `examples/queue_worker.py`: queue producer and worker.
- `examples/async_queue_worker.py`: async queue producer and worker.
- `examples/state_machine_workflow.py`: explicit workflow runner.
- `examples/fanout_workflow.py`: fan out to child Flows, wait for all of them, and read their results.
- `examples/langgraph_checkpoint.py`: LangGraph state persisted in FerricStore.
- `examples/langgraph_flow.py`: run a checkpointed LangGraph from FerricFlow.
- `examples/protocol_commands.py`: FerricStore command helpers.
- `examples/protocol_kv_benchmark.py`: protocol SET/GET benchmark.
- `examples/protocol_dbos_benchmark.py`: protocol DBOS-style queued workflow benchmark.
- `examples/dbos_style_benchmark.py`: DBOS-style throughput benchmark.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md), [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md),
[SECURITY.md](SECURITY.md), and [RELEASE.md](RELEASE.md).
