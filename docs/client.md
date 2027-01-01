# The Client, Call by Call

`FlowClient` has one method for each thing the server can do. Use it for a worker loop of
your own, for tools that look at Flows, for tests, and whenever `QueueClient` or
`WorkflowClient` do not have what you need. It does what you say and nothing more: it starts
no threads, and finishes no Flow for you.

This page shows such a loop, says what all calls have in common, and lists them by what you
want to do. Each method has a comment with every option and an example:
`help(FlowClient.create)`.

## A worker loop of your own

```python
from ferricstore import FlowClient, JsonCodec

client = FlowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
client.create("order-1", type="order", state="charge", payload={"cents": 4200})


def charge(order_id, order):
    return {**order, "receipt": f"r-{order_id}"}


for flow in client.claim_due("order", state="charge", worker="worker-1", limit=10, block_ms=1_000):
    if flow.run_state != "charge":
        continue
    client.transition(
        flow.id,
        from_state="running",
        to_state="ship",
        payload=charge(flow.id, flow.payload),
        lease_token=flow.lease_token,
        fencing_token=flow.fencing_token,
        partition_key=flow.partition_key,
    )

print(client.get("order-1").state)
```

```text
ship
```

What a worker of the SDK would have done for you, you do yourself:

- **Pass on what the claim gave you:** `lease_token`, `fencing_token` and `partition_key`.
  They prove that you still hold the Flow.
- **A claimed Flow is in the state `running`.** The state it was claimed from is its
  `run_state`.
- **Look at `run_state`.** A claim also returns Flows whose worker died, whatever state they
  were in. The loop above leaves such a Flow alone, and it comes back later.
  `reclaim_expired=False` asks for none of them; then another program must.
- **End every Flow you claimed:** `transition`, `complete`, `retry`, `fail` or `release`.
  One that you forget comes back when its lease runs out, 30 seconds after the claim.
- **Extend the lease** when the work takes longer, with `extend_lease`.

A loop that must not wait for the next poll passes `block_ms=5_000`: the server then answers
the moment there is work.

## What all calls have in common

**The partition.** A Flow that was created with a `partition_key` is found only with it.
Without it, `get` returns `None` and the other calls say that there is no such Flow. Flows
created without one need nothing. [Partitions](worker.md#partitions) says when to use them.

**The answer.** A call that changes a Flow answers `b"OK"`. `return_record=True` gives you the
new `FlowRecord`, for one request more. `get` returns `None` when there is no such Flow; the
others raise. [Errors of the SDK](retry.md#errors-of-the-sdk) lists what they raise.

**Payloads and values** go through the client's [codec](codecs.md). What the server sends in
`raw` and in query records has `bytes` for keys and texts.

**Times** are in milliseconds. A name that ends in `_at_ms` is a moment since 1970; `lease_ms`,
`ttl_ms` and the like are lengths.

**Asyncio.** `AsyncFlowClient` has the same methods with `await`. Only those that return a
future, and `autobatch`, are missing: there you use tasks.

## Many at once

The calls that end in `_many`, and those for lists of claims, send one request for a whole
batch:

```python
from ferricstore import CreateItem

client.create_many(
    "shop-7",
    [CreateItem(f"mail-{n}", payload={"n": n}) for n in range(3)],
    type="email",
)

claims = client.claim_flows(
    "email", worker="worker-1", partition_key="shop-7", limit=100, block_ms=1_000
)
print(len(claims))
print(client.complete_jobs(claims, result="sent", return_ok_on_success=True))
```

```text
3
b'OK'
```

In one partition, a `_many` call is all or nothing: one refused Flow, and none is changed. Say
`independent=True` to have each decided on its own. The answer is then a list in the order of
your items, with `[b"error", reason]` for each refused one:

```python
answers = client.create_many(
    "shop-7",
    [CreateItem("mail-2"), CreateItem("mail-3")],
    type="email",
    independent=True,
)
print([answer[0] == b"error" if isinstance(answer, list) else False for answer in answers])
```

```text
[True, False]
```

`claim_flows` returns small `ClaimedFlow` rows: the id, the tokens and the attributes. Use it
when the id is all you need. `claim_due` returns whole records with the payload.

## All methods

| Area | Methods |
| --- | --- |
| Create | `create`, `enqueue`, `create_many`, `enqueue_many`, `start_and_claim`, `run_steps_many` |
| Claim | `claim_due`, `claim_flows`, `reclaim`, `extend_lease`, `open_push_subscription`, `subscribe_flow_wake`, `wait_event` |
| Go on | `transition`, `transition_many`, `advance`, `step`, `step_continue` (deprecated) |
| End | `complete`, `complete_many`, `complete_jobs`, `complete_job_results`, `complete_job_mutations`, `apply_job_mutations`, `retry`, `retry_many`, `fail`, `fail_many`, `cancel`, `cancel_many` |
| End and claim in one request | `complete_flows_and_claim_flows` |
| Hand back | `release`, `release_many` |
| Read | `get`, `history`, `child_results` |
| Query | `list`, `search`, `failures`, `terminals`, `stuck`, `by_parent`, `by_root`, `by_correlation`, `info`, `stats`, `attributes`, `attribute_values`, `query`, `explain`, `explain_analyze`, `query_indexes` |
| Values and signals | `value_put`, `value_mget`, `signal`, `flow_signal` (older name) |
| Children and copies | `spawn_children`, `rewind`, `fork`, `fork_get`, `fork_cancel` |
| Schedules | `schedule_create`, `schedule_get`, `schedule_list`, `schedule_pause`, `schedule_resume`, `schedule_fire`, `schedule_fire_due`, `schedule_delete` |
| Effects | `effect_reserve`, `effect_confirm`, `effect_fail`, `effect_compensate`, `effect_get` |
| Approvals | `approval_request`, `approval_approve`, `approval_reject`, `approval_get`, `approval_list` |
| Budgets | `budget_reserve`, `budget_commit`, `budget_release`, `budget_get`, `budget_list` |
| Limits | `limit_lease`, `limit_spend`, `limit_release`, `limit_get`, `limit_list` |
| Circuits | `circuit_open`, `circuit_close`, `circuit_get` |
| Governance as a whole | `governance_ledger`, `governance_overview` |
| Worker pools | `worker_heartbeat`, `worker_leave`, `list_workers` |
| Archive | `archive_status`, `archive_get`, `archive_list`, `iter_archive_list` (`aiter_archive_list` on `AsyncFlowClient`), `archive_restore`, `archive_erase` |
| Policies and cleaning up | `install_policy`, `policy_get`, `retention_cleanup` |
| Connection | `from_url`, `from_urls`, `close`, `capabilities`, `route`, `refresh_topology`, `command`, `pipeline`, `autobatch` |
| Send now, wait later | `submit_create_many`, `claim_due_future`, `claim_flows_future`, `submit_complete_flows_and_claim_flows` |
| Older names | `claim_jobs`, `claim_jobs_future`, `complete_jobs_and_claim_jobs`, `submit_complete_jobs_and_claim_jobs` |
| Users | `acl_set_user`, `acl_get_user`, `acl_list_users`, `acl_del_user`, `acl_save`, `issue_temporary_login`, `renew_temporary_login`, `list_temporary_logins`, `revoke_temporary_logins` |
| Roles in a cluster | `cluster_role`, `cluster_promote`, `cluster_demote` |

The guides show most of these at work: [workflows](workflow.md), [data](data.md),
[children](children.md), [signals](signals.md), [schedules](schedules.md),
[governance](governance.md), [queries](queries.md), [history](history.md) and
[push](push.md).

### Deprecated legacy APIs (not served by `ferricstore2`)

Rust `ferricstore2` is workflow-only and serves Flows only. The following legacy methods
remain in the SDK for backwards compatibility, but `ferricstore2` refuses them:

| Area | Methods |
| --- | --- |
| [Key-value data](key-value.md), legacy: not on `ferricstore2` | A method for each command, such as `kv_set`, `incr`, `hset`, `zadd`, `xadd`, `publish`; `pubsub_session`, `transaction` |
| Locks, limits and caches | `cas`, `lock`, `extend_lock`, `unlock`, `ratelimit_add`, `fetch_or_compute`, `fetch_or_compute_result`, `fetch_or_compute_error`, `key_info` |
| The cluster | `cluster_info`, `cluster_health`, `cluster_status`, `cluster_stats`, `cluster_slots`, `cluster_keyslot`, `cluster_join`, `cluster_leave`, `cluster_failover`, `cluster_features`, `cluster_features_raise` |
| The store | `ferricstore_config`, `ferricstore_metrics`, `ferricstore_metrics_text`, `ferricstore_hotness`, `ferricstore_blobgc` |
| Management reads/writes | `ensure_namespace`, `get_namespace`, `list_namespaces`, `delete_namespace`, `namespace_usage`, `set_quota`, `get_quota`, `quota_usage`, `invocation_definition_put`, `invocation_definition_get`, `invocation_definition_list`, `invocation_create`, `invocation_get`, `invocation_partition_list`, `telemetry_flow_query` (deprecated), `flow_history` (deprecated) |

Use `query` and `history` in place of the deprecated telemetry helpers.

## Answers without waiting

`submit_...` and `..._future` send the request and return at once. Send several, then wait for
all of them. That saves the waiting time between them, not the server's work:

```python
sent = [
    client.submit_create_many(f"shop-{n}", [CreateItem(f"{n}-mail")], type="email")
    for n in range(3)
]
print([answer.result() for answer in sent])
```

```text
[b'OK', b'OK', b'OK']
```

When many threads each create or end one Flow at a time, `autobatch` puts their calls
together:

```python
batching = client.autobatch(max_batch=100, max_delay_ms=1)

answers = [batching.create_async(f"click-{n}", type="click") for n in range(200)]
print({answer.result() for answer in answers})
batching.close()
```

```text
{b'OK'}
```

- A call waits up to `max_delay_ms` for others to join it.
- Each call gets its own answer. One that is refused does not harm the others.
- With `max_pending` calls waiting, 10,000 unless you say otherwise, the next one blocks until
  there is room.

## Send any command

`command` sends a command by its name, for one that is newer than this SDK. The answer comes
as the server gives it:

```python
answer = client.command("FLOW.STATS", "order", "STATE", "ship")
print(answer[b"count"])
```

```text
1
```

`client.pipeline()` sends several of them in one request. It only saves time: they are
separate commands all the same.

## What explain returns

`explain` and `explain_analyze` return a `FlowExplainResult`. For most queries it has the
plan, the statistics, the decision and the other plans that were looked at. A specialized
planned explain is shorter: it has a map `capabilities` with the lists `requested`,
`available`, and `missing`, and `None` in the fields that it leaves out. So look before you
use one of those. [What a query costs](queries.md#what-a-query-costs) shows how to read them.

## See also

- [Which API to use](sdk.md): the clients compared.
- [Archive](archive.md): `archive_status`, `archive_get`, `archive_list`, `iter_archive_list`, `archive_restore`, `archive_erase`.
- [Queue workers](worker.md#preferred-states-and-worker-pool-rendezvous): `prefer_states`, `worker_heartbeat`, `worker_leave`, `list_workers`, and `WorkerPoolConfig`.
- [Connect to a server](transports.md): addresses, users, TLS, timeouts.
- [Production](production.md): shutdown, monitoring, repeated work.
