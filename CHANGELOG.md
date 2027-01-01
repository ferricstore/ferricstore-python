# Changelog

All notable changes to the FerricStore Python SDK will be documented here.

The project is currently public alpha. APIs may change before `1.0`.

## Unreleased

## 0.24.0 - 2027-01-01

- Added **Preferred States** (`ferricstore2` `0.2.18`+, ADR-066):
  - Added `prefer_states` (and shared `prefer_window_ms`) on sync and async `claim_due`,
    `claim_flows`, `complete_flows_and_claim_flows` (plus sync `*_future` and `submit_*`
    variants), `open_push_subscription`, queue workers (`QueueFlowWorker`, `AsyncQueueFlow`,
    `AsyncQueueFlowWorker`), and workflow workers (`WorkflowWorker`, `AsyncWorkflow`,
    automatically enabling multi-state claiming so preferences apply across states).
  - Added compact binary claim/push encoding (`PREFERS_STATES` bit `0x40`), validation for
    up to 16 unique non-empty states (refusing `"running"` and `"any"`) and combined
    preference footprint (`max(1, len(prefer_partitions)) * max(1, len(prefer_states)) <= 64`),
    handshake `claim_state_preference` capability gating, and older-server refusal
    translation (`requires ferricstore2 0.2.18 or newer`).
- Added **Worker Heartbeat & Opt-in Worker Pool Rendezvous** (`ferricstore2` `0.2.18`+, ADR-067):
  - Added typed sync and async client methods `worker_heartbeat`, `worker_leave`, and
    `list_workers` (`FLOW.WORKER_HEARTBEAT`, `FLOW.WORKER_LEAVE`, `FLOW.WORKERS`) with models
    `WorkerHeartbeatResult`, `WorkerPoolList`, `PoolWorkerInfo`, and `WorkerPoolConfig`,
    leader routing, and `worker_heartbeat` handshake capability gating (`requires ferricstore2
    0.2.18 or newer`).
  - Added opt-in `worker_pool=WorkerPoolConfig(...)` across sync and async queue workers,
    workflow workers, and push subscriptions: sends zero heartbeat commands when omitted;
    generates a unique pool member name per worker instance when `WorkerPoolConfig(worker=...)`
    is not set explicitly so multiple workers sharing a deployment label do not overwrite each
    other; keeps previously held non-empty partitions while `settling=True` (adopting an
    assignment when currently empty, and always adopting once `settling=False`); and finishes
    or releases held Flows before stopping heartbeats and sending `FLOW.WORKER_LEAVE`.
  - Hardened sync and async push preference switches and subscribe lifecycles: zero-leak
    per-subscription-ID draining switches (opening the replacement subscription with `0`
    initial credits, routing subsequent `grant_credits(...)` to the new subscription, and
    unsubscribing the previous subscription only after its remaining credits drain to `0` or
    close); per-heartbeat retry with deduplicated warnings when a pool push switch is refused
    or draining slots are temporarily full; and best-effort `UNSUBSCRIBE` cleanup (never
    reusing ambiguous subscription IDs) when an initial or replacement `SUBSCRIBE` times out,
    is cancelled, or fails with an unknown outcome. See
    [Queue Workers](docs/worker.md#preferred-states-and-worker-pool-rendezvous) and
    [Push](docs/push.md#what-to-know).
- Added **Finished Flow S3 Archive** (`ferricstore2` `0.2.18`+, ADR-068):
  - Added type-level `archive` policy support on `install_policy` (preserving existing settings
    when omitted, `archive=None` to clear, and `PolicySnapshot.archive`).
  - Added typed sync and async client methods `archive_status`, `archive_get`, `archive_list`,
    deduplicating iterators `iter_archive_list` / `aiter_archive_list`, `archive_restore`, and
    `archive_erase` (60s default timeout, never retried automatically), typed archive models
    (`ArchiveStatus`, `ArchiveClassStatus`, `ArchivedFlow`, `ArchiveLocation`,
    `ArchivedFlowSummary`, `ArchiveListPage`, `ArchiveEraseResult`, `ArchiveEraseNodeState`,
    `UnreadablePack`), leader/shard routing, and `flow_archive` handshake capability gating
    (`requires ferricstore2 0.2.18 or newer`). See [Archive](docs/archive.md).
- Updated `scripts/ensure_ferricstore2.sh` and documentation to target `ferricstore2` `v0.2.18`.

## 0.23.0 - 2026-12-31

- Added temporary logins API (`issue_temporary_login`, `renew_temporary_login`,
  `list_temporary_logins`, and `revoke_temporary_logins`) on sync and async `FlowClient`,
  along with typed models `TemporaryLogin` (with password redaction in `repr`/`str`),
  `IssuedTemporaryLogin`, `TemporaryLoginRenewal`, and `LoginExpiringEvent` (requires
  `ferricstore2` `0.2.17` or newer). See [Security](docs/security.md#temporary-logins).
- Added zero-config automatic worker self-renewal for renewable temporary logins across
  sync and async queue workers, workflow workers, and push subscriptions: non-default logins
  are probed on start, renewed in the background on monotonic timers calibrated against
  server timestamps (clock-skew safe), and drained cleanly when `max_expires_at_ms` is
  reached or the login is revoked/expired, invoking an optional `on_login_expiring` callback
  (per worker or via `WorkerConfig`). See
  [Queue Workers](docs/worker.md#temporary-logins-and-automatic-self-renewal).
- **Fixed: `with ctx.effect(...)` could make an outside call twice.** Its block ran on each run
  of the handler, whatever the note of the effect said. A payment in it was made again when
  the handler failed after it, or when the worker stopped in between. After an error in the
  block it was made again on every retry, and the Flow still ended as `failed` with "Effect is
  already terminal". Now the block does not run when the effect has a note, and the `with`
  raises `EffectAlreadyReservedError`, as `effect.call(...)` without a `replay` does. Every
  earlier version that has `ctx.effect` has this fault, sync and async.
  **What to change:** code that read `effect.reservation` in the block must catch the error
  around the `with` and read `error.reservation`. See
  [Around a block of code](docs/governance.md#around-a-block-of-code).
- **Fixed: an effect that was used twice in one run made the call twice**, for example in a
  loop that tries again after a timeout. The second time asks the server now, so it calls
  `replay` or raises `EffectAlreadyReservedError`. A function decorated with one effect that
  you call for several things needs one effect for each.
- `EffectAlreadyReservedError` says which effect it is about and what its note says.
- `python -m ferricstore.check` finds a wrong first state in the program that starts the
  Flows, also when the handlers are in another file: `client.create(..., state="chrage")`,
  `start(id, state=...)` and a workflow whose `initial_state` has no handler are FLOW002.
  Before, nothing was said.
- `python -m ferricstore.check` no longer guesses. A handler that returned what a call gave
  which it could not follow, such as a function of another package, was shown as
  "completed", with false warnings about the states after it. That is a `?` under
  `not checked` now. It also follows more calls: functions and outcomes in a table,
  `functools.partial`, `asyncio.gather`, and methods of your own objects.
- `python -m ferricstore.check` ends in a moment on code whose functions all call each other
  and hand a client on. It seemed to hang there.
- The guide to [LangGraph](docs/langgraph.md) and its examples use `LangGraphFlow` with a
  checkpointer of LangGraph, and run on `ferricstore2`. They showed `FerricStoreSaver`,
  which needs key-value commands that `ferricstore2` does not have.
- Comments say which commands `ferricstore2` does not support, in place of describing two
  servers. [Troubleshooting](docs/troubleshooting.md) has the exact texts of "is not
  supported by this server".
- The guide to [queries](docs/queries.md) says what decides the order of Flows with the same
  time, and its example no longer depends on it.
- Migrated CI, publish workflows, integration test runners (`scripts/ensure_ferricstore2.sh`,
  `scripts/run_native_integration.sh`, `scripts/run_http_integration.sh`), and documentation
  to target Rust [`ferricstore2`](https://github.com/ferricstore/ferricstore2) (`v0.2.17`)
  directly over native TCP (`ferric://`, `ferrics://`) and authenticated TLS HTTP/1.1 (JSON
  and MessagePack), removing Docker Compose and legacy server compatibility harnesses.

## 0.22.0 - 2026-12-27

- Added `python -m ferricstore.check PATH...`. It reads your workflows without running
  them or connecting to a server, shows the states of each and what follows them, and
  finds states without a handler, forgotten `return`s, and Flows that can never end. It
  has `--json`, exit codes for CI, and `# flow:` comments for what is meant to be so.
  See the [guide](docs/check.md), which also has a text for your `AGENTS.md`.
- `python -m ferricstore.check` also recommends how to make work safe to run twice:
  an outside call without an idempotency key (FLOW101), a key that is another one on each
  run (FLOW102), and SQL that adds to a number or adds a row without a conflict clause
  (FLOW103). A recommendation never changes the exit code.
- The guide to children says now that a child always starts in `queued`, whatever the
  `initial_state` of its workflow is.
- Fixed `examples/order_workflow.py` and `examples/state_machine_workflow.py`. Both used
  `ctx.step` to move to a state without a handler, so a Flow whose worker died right after
  the step stayed there. Each state has a handler now, and both programs run until the
  Flow is completed.
- Fixed `ctx.value(name)` for the result of a step, sync and async. The guides and comments
  say that a later state reads what `ctx.step(name="flight", ...)` stored with
  `ctx.value("flight")`, but it returned `None`, also after a crash.
- Fixed fused `FLOW.COMPLETE_AND_CLAIM` (`0x025C`), unfused sequential batch
  fallbacks, and multi-shard 1-item topology batch refusals (sync and async) so
  `error.results` and `error.claimed` are always populated, partial completion
  failures are never swallowed when claiming hits a running limit, and `wait_s`
  is forwarded for blocking claims and native `_OP_PIPELINE` batches.
- Fixed `install_policy` over HTTP (`HttpAdapter` and `AsyncHttpAdapter`) by
  encoding `FLOW.POLICY.SET` through the structured native descriptor (`0x021E`)
  and preserving text-normalized arguments on the `COMMAND_EXEC` fallback for
  type-level retention options.
- Fixed `WaitingLanes` unbounded heap growth over long-lived connections,
  prevented premature lane reuse when a sync submitted request times out while
  the server is still blocked, and reset waiting lanes on disconnect/reconnect.
- Fixed `FLOW.CLAIM_DUE ... BLOCK 0` wait calculation so it returns `math.inf`
  matching the SDK contract and server semantics.
- Fixed `TransactionSession.__exit__` and `AsyncTransactionSession.__aexit__`
  crashing with `AttributeError` when `discard()` fails on normal exit with
  `multi=False`.
- Fixed lazy `AsyncProtocolAdapter` first batch negotiation and gated compact
  `_OP_PIPELINE` emission (`FLOW.STEP_CONTINUE`, `FLOW.START_AND_CLAIM`,
  `FLOW.VALUE.PUT`, and `_submit_pipeline_request`) on `_compact_pipeline`.
- Fixed worker lease renewal, refusal draining, local encoding error isolation,
  crashed-flow routing, async `FencedItem` validation parity, scoped duplicate
  map key tolerance on non-OK error frames, `__slots__`/frozen exception origin
  marking, and omitted-payload hydration when `payload_size` is missing.
- Fixed an async lease-keeper CPU spin where `AsyncLeaseKeeper._renew_due`
  repeatedly scheduled 0ms timers while an in-flight renewal was still pending.
- Capped sync `LeaseKeeper.close()` daemon-thread joins to `0.25s` so stuck
  background lease renewals cannot block `worker.close()` for the full deadline
  or trigger `CloseTimeoutError`.
- Documented `block_ms=0` indefinite server blocking behavior on sync and async
  worker configuration and runtime docstrings.
- Enforced server-advertised native request frame limits (`max_frame_bytes` /
  `max_request_bytes`) locally before writing to the socket so oversized
  requests fail cleanly with `InvalidCommandError` without disconnecting shared
  connections, and isolated oversized native and HTTP (`request_too_large`)
  handler results per Flow across sync and async queue and workflow workers.

## 0.21.0 - 2026-12-26

- Fixed workflow workers that ran the handler of the wrong state after a crash,
  sync and async. A claim for one state also brings Flows whose lease ran out in
  another one, and the worker ran the handler of the state it had asked for: an
  order whose worker died in `charge` could be shipped without a charge. The
  worker now runs the handler of the state the Flow is in, and puts the Flow back
  when it does not work on that state. So a state that `step` or `advance` moves
  to needs a handler. `Workflow.run_once`, `run_batch_once` and
  `handle_claimed_batch` follow the same rule.
- Fixed workflow workers with `block_ms` and several states. A Flow that waited in
  a state without a handler, for a signal for example, stopped the worker with
  `ValueError`; the worker now asks for its own states only. The `lease_ms` of the
  states was ignored, and is used now.
- Workers renew the lease of every Flow they hold until its handler is done, in
  queue and workflow workers, sync and async. A handler may now take longer than
  `lease_ms`, which says only how long the work of a crashed worker waits for
  another one. `lease_renewal=False` turns it off.
- Workers go on after trouble that used to end them: a Flow that another worker
  took is counted in the new `lost` of the result, and after a lost connection the
  worker asks again until the server is back. A worker ends when the server refuses
  its password or rights, when it never reached the server, and with
  `exception_policy="raise"`. An async worker can be started again after it ended.
- Fixed Flows that ran twice or got stuck when one Flow of a batch was refused. The
  others keep their results, and a refused batch raises its first error with all
  answers in `error.results` (`complete_job_results`, `apply_job_mutations`,
  `submit_commands`, pipelines and autobatch included).
- A handler that returns something the codec cannot store ends its Flow as `failed`
  with a clear error. It used to end the worker after the work was done.
- **Changed:** workers, `claim_flows`, `complete_flows_and_claim_flows` and
  `subscribe_flow_wake` take Flows of every priority, highest first, unless you name
  one. The default was priority 0 only, so urgent Flows were never taken.
- Workers of a type with a running limit ask for fewer Flows when the limit is near,
  and wait when it is reached. They used to be refused for ever.
- The server's clock counts for single commands and claims. The SDK no longer sends
  this machine's time unless you set `now_ms`, so a wrong clock no longer delays new
  work or shortens leases.
- Commands that wait at the server (`block_ms`, `blpop`, `xread` with `block`) no
  longer hold up other calls on the same connection, and get their waiting time on
  top of the client's `timeout`. They used to raise `RequestOutcomeUnknownError`,
  and the item that was taken could be lost.
- `WorkerConfig(lease_ms=...)` reaches async queues and all workflow workers, and
  `AsyncQueue.worker()` takes `priority`.
- `ctx.value(...)` loads a value that did not come with the claim, whatever the
  worker's settings.
- Fixed `step`, `value_mget` and `child_results` for values over 64 KiB on
  ferricstore2. A step that was done before answered `{"value_size": ...}` or an error
  where its result belongs, and so did the others. Values now come whole unless you
  give a `max_bytes`.
- `client.get(id, payload=True)` returns the payload, the result and the error of a
  Flow. `FlowRecord` has `attempts`, `created_at_ms`, `updated_at_ms`,
  `next_run_at_ms`, `result_ref`, `error_ref` and the sizes as properties.
- `install_policy` takes `indexed_attributes`, `retention_ttl_ms` and
  `history_max_events` on every client, and `FlowStatePolicy` takes
  `retention_ttl_ms`, `history_max_events` and `max_running`.
- New error classes: `GovernanceError` with a `reason`, `LockNotOwnedError` and
  `TransactionAbortedError`. A missing sketch or ACL user is no longer a
  `FlowNotFoundError`, and an existing consumer group no `OverloadedError`.
- Governance refusals of FerricStore 0.12.26 and older no longer end the connection.
- Transactions: typed methods work inside the block (they answer `QUEUED`),
  `client.transaction(watch=[...], multi=False)` lets you read before you call
  `multi()`, and a block whose watched key changed raises `TransactionAbortedError`.
- Fixed calls that always failed: `open_push_subscription(include_state=True)`,
  `Workflow.start` with `parent_flow_id`, `root_flow_id` or `correlation_id`,
  `step_continue` without `from_state`, `spawn_children(wait="none")` without
  `success` and `failure`, `transition_many` for Flows that wait, `by_parent`,
  `by_root` and `by_correlation` with `attributes` or `terminal_only`, and batches of
  `FLOW.GET` or `FLOW.HISTORY` on ferricstore2.
- `Queue.enqueue_many` takes ids and tuples as the async one does, `limit_spend` takes
  `ttl_ms`, `zadd` takes `nx`, `xx`, `gt`, `lt` and `ch`, and numbers can be keys,
  values and members in every command.
- **Changed:** every `ok` of a many command is `b"OK"`, `acl_get_user` returns the same
  dict on both servers and `None` for an unknown user, `ferricstore_hotness` lists all
  `prefixes`, and claimed Flows know their `type`.
- Types: `Queue` and `QueueClient` are no longer `Any`, handlers that are methods pass
  a type check, `complete_many` and its siblings take `FencedItem`, and `JobMutation`
  and `MutationKind` are exported.
- Clearer messages for numbers the protocol cannot carry, and for a caller that waited
  too long in `fetch_or_compute`.
- Documented the whole SDK. Every public class, method, function and field now has
  a comment that says what it is for, with an example, and the guides in `docs/`
  cover every feature, from the quickstart to production and troubleshooting. The
  tests check that no comment is missing and that every example fits the SDK, and
  the integration tests run the examples on a server.
- `ctx.step`, `ctx.advance`, `ctx.flow.step_continue` and `ctx.flow.extend_lease` in a
  handler hold the Flow for the lease of the worker unless you give a `lease_ms`. They
  cut a longer lease to 30 seconds, so it could run out before the worker renewed it,
  and another worker did the same work again.
- Fixed `complete_and_claim` at a full running limit: the claim's error is again a
  `GovernanceError` with `reason="limit_exhausted"`, so workers wait for room
  instead of taking it for an unknown error.

## 0.20.0 - 2026-12-24

- Formatted `FlowQueryError.__str__` to include `[code]`, optional source
  `position`, `detail`, and `Hint:` in tracebacks and logs while keeping
  `FlowQueryError.message` as the raw server message.
- Expanded FQL1, `FLOW.HISTORY`, `FlowQueryError`, and `ferricstore2`
  child-process documentation in `README.md`, `docs/client.md`, and the sync /
  async query method docstrings.
- Deprecated the legacy Elixir-only `FERRICSTORE.TELEMETRY` flow wrappers
  (`flow_query`, `telemetry_flow_query`, and `flow_history`) on `FlowClient`
  and `AsyncFlowClient` (unsupported on `ferricstore2` / embedded nodes). Use
  `query()` (`FLOW.QUERY` / FQL1) and `history()` (`FLOW.HISTORY`) instead.

## 0.19.0 - 2026-12-23

- Release (ferricstore2 0.2.11 or newer): `release(id, ...)` and
  `release_many(partition_key, jobs, ...)` on `FlowClient` and
  `AsyncFlowClient` hand claimed Flows back with no attempt spent, due at once
  or at `run_at_ms`, with an optional `reason` for the history. Queue and
  workflow handlers may return `release(reason=..., run_at_ms=...)`.
  `install_policy(max_releases=...)` (across `FlowClient`, `QueueClient`,
  `Queue`, `WorkflowClient`, and their async counterparts) limits how often,
  and `FlowRecord.releases` counts them. Native opcodes 0x0261 and 0x0262.
- `drain(timeout=25, reason="drain")` on every worker, sync and async: no more
  claims, waiting Flows released, running handlers may finish, and at the
  timeout the finished ones are settled and the rest released. Worker results
  count them as `released`.
- Preferred partitions (ferricstore2 0.2.12 or newer): `prefer_partitions` and
  `prefer_window_ms` on `claim_due`, `claim_flows`, `reclaim`,
  `complete_flows_and_claim_flows` and `open_push_subscription`, sync and
  async. A claim takes the due Flows of those partitions first, in the order
  given, and any other in its scope after them. Queue and workflow workers take
  a list or a function they call before each claim, claiming up to the server's
  64 partition-state footprint per batch and negotiating compact
  `FLOW.CLAIM_DUE` when the server advertises `claim_preference`.
- Fixed `complete_flows_and_claim_flows`, and workers with
  `fuse_complete_claim=True`, over HTTP: the completion was refused with
  `ERR syntax error`, because it carried an option only the native protocol
  has. The claim of the same request still ran, so its Flows were held until
  their leases ended.
- Pre-release hardening for claim preference, worker drain, and compact codec
  handling: strict validation of `prefer_partitions` and `prefer_window_ms`
  (including push subscriptions, dynamic callbacks, and u32 bounds), narrowed
  preference scoping on subset claims, atomic drain bookkeeping with no
  post-drain claims or leaked batches, clean restart after drain, accurate
  `AppliedWorkflowStep.error` / `applied` accounting, and `max_releases` /
  `prefer_partitions` facade parity.

## 0.18.0 - 2026-12-10

- Push delivery (ferricstore2 0.2.2 or newer, which advertises
  `flow_push_batch_v1`): `open_push_subscription(type, worker=...,
  initial_credits=..., max_batch=...)` on `FlowClient` and `AsyncFlowClient`.
  The server claims for you and pushes at most as many Flows as you granted
  credits; read batches of `ClaimedFlow` with `recv(timeout)`, add credits
  with `grant_credits(n)` (no reply by default) and stop with `close()` or a
  `with` block. Other servers raise `FerricStoreError`. Native opcodes
  0x025D-0x0260.
- A pipeline of exactly `FLOW.COMPLETE_MANY` then a compact `FLOW.CLAIM_DUE`
  goes out as one `FLOW.COMPLETE_AND_CLAIM` (0x025C) when the server
  advertises `flow_complete_and_claim_v1`, and as two commands otherwise.

## 0.17.0 - 2026-12-05

- Flow forks (FerricStore 0.12.25+): `fork(id, to_event=..., group=..., arm=..., count=...)`
  copies a Flow as it stood at a history event into isolated runs of a fork
  group's arm; `fork_get(group)` summarizes a group by arm and
  `fork_cancel(group)` closes it, on `FlowClient` and `AsyncFlowClient`.
  `claim_due` and `claim_flows` take `fork=(group, arm)` to claim one arm (not
  with a partition). Native opcodes 0x0259-0x025B.

## 0.16.0 - 2026-12-04

- Queue workers never gave their handlers a payload: they claimed compact
  jobs, so `job.payload` was `None` for every job, whatever the README showed.
  `queue.worker()`, sync and async, now claims payloads by default
  (`claim_payload=True`, as the sync workflow worker already did); pass
  `claim_payload=False` for the compact claims. `QueueFlowWorker`,
  `AsyncQueueFlowWorker` and `AsyncWorkflow` keep their compact claims and take
  `claim_payload=True` to claim payloads.
- Claims returned `None` for a payload above 64 KiB: the server returns such
  payloads as a reference, and the SDK never read it. `claim_due`,
  `claim_due_future` and `reclaim`, sync and async, now read every omitted
  payload in one `FLOW.VALUE.MGET` per batch; a claim that sets
  `payload_max_bytes` keeps its limit.
- `FlowRecord.payload_ref`, `payload_size` and `payload_omitted` report where a
  payload left out of a read is and how big it is.
- README section on large payloads.

## 0.15.1 - 2026-11-14

- The `compact` extra requires msgpack 1.2.3 or newer: earlier releases leak
  memory when `strict_map_key` rejects a map (GHSA-j586-36cw-2gc2), and compact
  HTTP responses are decoded with msgpack.
- Over HTTP, `spawn_children` and `ctx.wait_for_children(...)` send
  `FLOW.SPAWN_CHILDREN` as a structured command, like `FLOW.CREATE`. The text
  form has no syntax for values, so a fan-out with shared `values` or per-child
  `values` failed over HTTP. The native protocol was not affected. The HTTP
  integration lane now runs the child-group tests.
- `spawn_children` and `ctx.wait_for_children(...)` send `ChildSpec.attributes`.
  They were dropped without an error on every transport, so children were
  created without their attributes. A spawn with any child attributes now sends
  one map per child (`ITEMS_MAPS`), as the Go and Java SDKs do.

## 0.15.0 - 2026-11-09

- `ctx.wait_for_children(...)` (sync and async) spawns a child group and parks
  the parent in its wait state in one fenced command. The documented pattern,
  `spawn_children(...)` followed by `return transition(wait_state)`, raced with
  children that finished first: the transition then failed with
  `FlowWrongStateError`, which ended a running `WorkflowWorker`.
- `client.child_results(...)` and `ctx.flow.child_results(group_id)` (sync and
  async) return a `ChildGroupResults`: each child's status and decoded result
  or error, in one `FLOW.GET` and one `FLOW.VALUE.MGET`.
- `examples/fanout_workflow.py` and a live test that runs it. `docs/children.md`
  documents the group policies and that fan-in needs FerricStore 0.11.19 or
  newer.
- Test against the immutable FerricStore OSS 0.12.19 image (from 0.12.18).
  The 0.11.4 compatibility floor remains unchanged.

## 0.14.1 - 2026-11-07

- Test against the immutable FerricStore OSS 0.12.18 image (from 0.12.17).
  The 0.11.4 compatibility floor remains unchanged.

## 0.14.0 - 2026-11-01

- Route the commands FerricStore 0.12.16 and 0.12.17 added by their keys and
  cover them in the live suite: ZUNION, ZINTER, ZDIFF and their STORE forms,
  ZINTERCARD, ZRANGESTORE, ZRANGEBYLEX, ZREVRANGEBYLEX, ZLEXCOUNT,
  ZREMRANGEBYRANK/SCORE/LEX, ZMPOP, the blocking BZPOPMIN, BZPOPMAX and BZMPOP
  (on the session connection, as BLPOP), the stream group commands XPENDING,
  XCLAIM, XAUTOCLAIM and XSETID, and HMSET, TOUCH, TIME, LATENCY, LMPOP, LCS,
  SORT, SORT_RO, BITFIELD, BITFIELD_RO, HEXPIREAT, HPEXPIREAT, HPEXPIRETIME,
  BF.INSERT, CF.INSERT and CF.INSERTNX.
- Refresh current-server integration and documentation pins to the immutable
  FerricStore OSS 0.12.17 image, so CI exercises the sharded Pub/Sub and other
  commands it added. The 0.11.4 compatibility floor remains unchanged.

- Add sharded Pub/Sub: `spublish()`, `ssubscribe()` and `sunsubscribe()` on the
  sync and async clients and Pub/Sub sessions. Shard messages arrive as
  `PubSubMessage(kind="smessage")`. Closing a session that used SSUBSCRIBE
  also leaves its shard channels; other sessions close as before, so older
  servers are unaffected. Needs a FerricStore server with SSUBSCRIBE.

- Add `cluster_features()` and `cluster_features_raise(level)` on the sync and
  async clients for FerricStore 0.12.0 cluster feature levels (`CLUSTER.FEATURES`
  0x0311 and `CLUSTER.FEATURES.RAISE` 0x0312). Retries treat `CLUSTER.FEATURES`
  as read-only and a raise as a mutation.

## 0.13.5 - 2026-09-22

- Harden HTTP retry metadata and response validation against malformed,
  non-finite, oversized, and platform-invalid values, while keeping zero-delay
  sync and async retries cooperative.
- Refresh the pinned current-server integration image to FerricStore OSS 0.11.21
  and validate the release against its immutable manifest.

## 0.13.4 - 2026-09-20

- Refresh the pinned current-server integration image to FerricStore OSS 0.11.20
  and validate the release against its immutable manifest.

## 0.13.3 - 2026-09-19

- Encode `FLOW.CREATE` over HTTP with the native structured descriptor so
  payloads, attributes, state metadata, and named values preserve their
  typed fields; retain the generic compatibility fallback for indexed state
  metadata and other non-`CREATE` commands.
- Exercise claim, policy, and rewind HTTP contract regressions through the
  default authenticated HTTP/1.1 and HTTP/2 integration selections.

## 0.13.2 - 2026-09-17

- Request complete `RECORDS` claim responses whenever `claim_due` or `reclaim`
  asks for full records, preserving leases, selected named values, and
  attributes across native protocol decoding.
- Encode policy retry settings under the nested `retry` and `backoff` fields
  expected by the FerricStore policy contract.
- Align the beta rewind API with the `reason` protocol field, codec-encode the
  supplied reason, and reject the removed `reason_ref` keyword before network
  I/O.
- Refresh the pinned current-server integration image to FerricStore OSS 0.11.19
  while retaining the FerricStore 0.11.4 compatibility-floor lane.

## 0.13.1 - 2026-09-01

- Reject whitespace-only and malformed-Unicode durable step names before any
  network I/O so distinct logical operations cannot collapse onto the same
  journal identity.
- Refresh locked patch releases for the SDK development and optional framework
  integration dependency sets.

## 0.13.0 - 2026-08-31

- Add chainable synchronous and asynchronous `advance(job, to_state=...)`
  APIs that infer workflow identity, logical state, lease, and fencing data
  from the claimed job and return the refreshed claim.
- Add durable synchronous and asynchronous
  `step(job, name=..., run=..., to_state=...)` APIs with stable cross-SDK
  journal names, codec-consistent replay, external-idempotency guidance, and a
  deprecated low-level `step_continue()` migration alias.
- Integrate durable operations with real sync and async workers, including
  refreshed-claim continuation, waiting-state release, stale-writer fencing,
  pre-commit retry, external-effect idempotency, committed-response-loss
  recovery, and mixed-batch isolation.
- Fail closed on malformed result references, missing committed blobs,
  incomplete full-record responses, and uncertain commit outcomes so workers
  never issue a stale retry, failure, or second transition.
- Exercise the recovery matrix over native TCP, TLS HTTP/1.1, and HTTP/2 while
  preserving the existing TCP and HTTP command suites.

## 0.12.0 - 2026-08-27

- Add optional LangGraph 1.2 checkpoint persistence with synchronous and
  asynchronous FerricStore savers backed by one shared command-plan storage
  core, plus sync and async FerricFlow bridges for durable retries, signals,
  interrupt/resume workflows, governance context, thread cleanup,
  documentation, examples, and live-server integration coverage. Add a
  `langchain` installation extra, direct `create_agent` persistence tests, and
  full LangChain-agent-to-FerricFlow integration coverage. Add synchronous and
  native-async LangGraph `BaseStore` adapters with batched operations,
  hierarchical namespaces, structured filters, deterministic pagination, and
  live cross-thread LangChain memory coverage. Make checkpoint publication and
  thread deletion safe under overlapping operations, keep latest-checkpoint
  selection monotonic, and use cleaned, ordered per-item store indexes for
  bounded-memory pagination without namespace tombstones. Add ordered
  checkpoint-ID indexes, hashed per-thread namespace catalogs, distributed
  mutation locking across sync and async adapters, and recursive JSON-object
  key validation so concurrent cleanup remains exact and stored values cannot
  change shape silently. Make checkpoint and BaseStore visibility recoverable
  across interrupted multi-command mutations, renew held mutation locks with
  `EXTEND`, and replace global thread scans with a paginated ordered checkpoint
  locator index.

## 0.11.9 - 2026-08-23

- Run the complete HTTP-compatible integration surface against an authenticated
  TLS listener in CI and publish validation while retaining native-only session
  tests in their existing gate.
- Preserve validated `FLOW.QUERY` absolute deadlines in synchronous and
  asynchronous HTTP structured payloads.
- Reject direct and `COMMAND_EXEC`-wrapped `FETCH_OR_COMPUTE*` commands locally
  because their ownership lifecycle requires a persistent native session.
- Document the reproducible HTTPS integration runner, keep its temporary TLS
  directory owner-only, and delete the CA key before the container starts.

## 0.11.8 - 2026-08-23

- Keep long-lived single-request blocking commands available over HTTP, extend
  implicit client deadlines by finite server waits, and let `BLOCK 0` disable
  only the SDK-created default deadline while preserving caller cancellation.
- Isolate blocking requests from independent HTTP micro-batches, preserve
  deliberately ordered mixed pipelines, and retain bounded async capacity until
  cancelled worker requests actually finish.
- Reject connection-affine controls through direct, nested, and structured
  command forms before network I/O while retaining blocking command policy for
  gateways that implement those single-request operations.
- Validate the native TCP integration surface against the immutable FerricStore
  0.11.10 multi-architecture image while retaining FerricStore 0.11.4 as the
  minimum supported server and native wire protocol v1.

## 0.11.7 - 2026-08-22

- Add synchronous and asynchronous HTTP(S) transports behind the existing
  client command surface, with pooled HTTP/1.1 connections, optional HTTP/2,
  Basic or bearer authentication, bounded concurrency, redirect support, TLS
  verification, and JSON or MessagePack envelopes.
- Preserve the native Flow query contract over HTTP, including query-builder
  parameters, absolute deadlines, typed projections, structured errors, and
  projection-visibility waits.
- Keep direct `ferric://` and `ferrics://` behavior unchanged and validate both
  the TCP and HTTP paths against FerricStore 0.11.8.

## 0.11.6 - 2026-08-19

- Validate the unchanged native protocol v1 and FerricStore 0.11.4 compatibility
  floor against FerricStore 0.11.6.
- Move live integration from GHCR to the immutable FerricStore 0.11.6 image on
  Quay.io.
- Update the package validation toolchain to Twine 7 for current core metadata.

## 0.11.5 - 2026-08-03

- Negotiate FerricStore 0.11.5's compact Stream producer capability and encode
  homogeneous `XADD key * field value...` batches with mode 34. Servers that do
  not advertise the mode, plus explicit IDs, trimming, `NOMKSTREAM`, malformed
  pairs, and unsupported values, retain the generic native pipeline path.
- Encode homogeneous `PUBLISH channel message` pipelines with compact mode 35
  when advertised, otherwise retaining the generic native pipeline path.
- Negotiate `pubsub_batch_v1` only when the server advertises the typed event
  opcode, and expand each batch into ordered, legacy-compatible Pub/Sub messages
  before applying client queue limits.
- Retain FerricStore 0.11.4 as the minimum server and native wire protocol v1.

## 0.11.4 - 2026-07-28

- Decode and validate the complete durable-schedule recurrence response,
  including creation time, interval period, cron expression, timezone, and
  overlap retry configuration.
- Require FerricStore 0.11.4 while retaining native wire protocol v1.

## 0.8.2 - 2026-07-27

- Expose specialized-plan capabilities as a public immutable typed result.
- Reject unsupported quality values, malformed compact cursors, inconsistent
  usage counters, and result-count mismatches before exposing query results.
- Keep the compact result corpus byte-for-byte aligned with FerricStore 0.11.3
  and pin live integration to its immutable release image while retaining
  FerricStore 0.11.0 as the compatibility floor and native wire v1.

## 0.8.1 - 2026-07-26

- Validate the unchanged compact FQL1 query/result contract against
  FerricStore 0.11.2's fused index execution and corrected compact
  `EXPLAIN ANALYZE` response path.
- Pin live integration to the immutable FerricStore 0.11.2 image while keeping
  0.11.0 as the minimum compatible server and native wire protocol v1.

## 0.8.0 - 2026-07-26

- Require FerricStore 0.11.0 while retaining native wire protocol v1 and the
  existing FQL1 query/result contracts.
- Expose bounded query-index `covering_fields` and opaque per-generation
  `format` codec identities, including the nullable exact-counter format.
- Validate dynamic covering selectors, identity/index coverage, counter
  consistency, duplicates, UTF-8, and response-size bounds before exposing
  index status, with sync and async live OSS integration coverage.
- Accept covered QueryRow pages whose result records require no authoritative
  log hydration while retaining server-aligned scan and residual-check bounds.
- Preserve startup retry when peer shutdown races restoration of the temporary
  socket write timeout on macOS.

## 0.7.1 - 2026-07-24

- Require FerricStore 0.10.3 for result projections and the negotiated compact
  FQL1 result codec while retaining native wire protocol v1.
- Validate the compact FQL1 decoder against the byte-for-byte shared server and
  SDK golden corpus.

- Add an immutable, composable `FlowQuery`/`FlowFields` FQL1 builder with
  parameter binding, source-aware run/event projections, safe metadata and
  event-field selectors, point/count/event shapes, deterministic compilation,
  and cursor pages that retain the original query bindings; sync and async
  query/explain APIs accept either raw FQL or this DSL.
- Expose absolute `deadline_ms` on sync and async query/explain calls without
  reserving or colliding with FQL parameter names, and classify the generic
  `FLOW.QUERY.INDEXES` transport as a retry-safe read after ambiguous I/O.
- Add fully typed query-index status sections, bounded malformed-response and
  property coverage, live async/TLS/failover query scenarios, executable query
  documentation, and eager predicate-budget rejection for large metadata maps.
- Rename the legacy management telemetry helper to `telemetry_flow_query`;
  retain `flow_query` as a deprecated compatibility alias so it cannot be
  mistaken for the FQL execution API.

## 0.7.0

- Require FerricStore 0.10.0 and negotiate the complete OSS FQL1 request,
  result, explain, index-status, capability, and schema contracts during HELLO.
- Add typed synchronous and asynchronous `query`, `explain`,
  `explain_analyze`, and `query_indexes` APIs with bounded parameters, opaque
  cursors, actionable diagnostics, and exact unsigned 64-bit index metadata.
- Compile collection convenience methods to bounded, partition-scoped FQL and
  remove the superseded collection opcodes from the native command surface.
- Add live pagination, count, explain/analyze, index-status, eventual
  projection, convenience, and scoped query ACL integration coverage.
- Pin live server integration to the immutable FerricStore 0.10.2 release
  while retaining FerricStore 0.10.0 as the minimum negotiated contract.
- Reject incompatible index-status contracts during HELLO and preserve the
  server's UTF-8 and metadata-normalization rules before query transport.
- Reject collection shapes without a bounded server index and explicit empty
  index identifiers before sync or async transport.
- Reject malformed Unicode query response text and quality labels over 64
  bytes before exposing server metadata to callers.
- Parse `FERRICSTORE.METRICS` Prometheus samples instead of treating them as
  INFO sections, and add lossless sync and async `ferricstore_metrics_text`
  helpers for labels, comments, duplicate series, and timestamps.

## 0.6.2

- Stabilized live release validation for eventually projected binary Flow
  claims and removed an SDK test dependency on server-internal LMDB migration
  health.

## 0.6.1 (unpublished)

- Preserved arbitrary binary partition keys when decoding Flow effect results
  and added the canonical public `PartitionKey` type alias.
- Made sync and async workflow-context policy installation default to full
  replacement, matching the other declarative workflow APIs.
- Restored complete mapping compatibility for typed policy snapshots and
  removed a redundant recursive normalization pass from policy responses.

## 0.6.0

- Raised the minimum server version to FerricStore `0.9.1` while retaining
  native protocol v1, and now validate HELLO support for policy replacement and
  generation compare-and-swap.
- Added sync/async `replace` and `expected_generation` policy options, typed
  `PolicySnapshot` responses, safe-integer generation validation, and a
  non-retryable `StalePolicyGenerationError`.
- Made direct policy writes deep patches and declarative workflow installation
  full replacement by default, with live coverage for patch, replacement,
  successful CAS, atomic stale-CAS rejection, and FIFO concurrency.
- Replaced collision-prone colon-joined workflow partitions with binary-safe,
  byte-length-prefixed `fpk:` encoding and preserved arbitrary binary partition
  identifiers throughout Flow records and APIs.

## 0.5.1

- Stabilized FerricStore 0.8 release validation by requiring continuous native
  readiness before the live suite, exercising affine `UNWATCH` and `DISCARD`
  transaction paths, and documenting the RESP-only `KEY_INFO` compatibility
  alias without weakening native command-catalog coverage.

## 0.5.0

- Raised the minimum server version to FerricStore `0.8.0` without changing
  native wire protocol v1, and made HELLO the authoritative source for compact
  response codecs and aggregate response limits.
- Added identity-safe multi-frame response assembly for compact MGET and
  `FLOW.VALUE.MGET`, bounded aggregate chunk sizes, and authenticated large
  requests before the unauthenticated 64 KiB limit.
- Adopted the required fetch ownership token, canonical Flow lineage fields,
  `max_active_ms` (including infinity), strict lease/fencing mutation guards,
  the new signal schema, explicit effect routing, and extensible Flow records.
- Removed TopK decay and all tokenless/reserved-auto-partition compatibility
  APIs; added SET `exat`/`pxat`/`keepttl` validation and local same-slot
  validation for MSET/MSETNX.
- Required exact server-issued reservation IDs for distributed-limit release,
  normalized compact single-slot MSET acknowledgements, and kept canonical
  lineage queries interoperable without emitting removed lineage aliases.
- Made retry behavior follow server `retryable`, `safe_to_retry`, and
  `retry_after_ms` metadata, and report unknown outcomes instead of replaying
  mutations after an ambiguous transport failure.
- Split response negotiation/value/retry responsibilities, moved pending
  failure ownership and autobatch dispatch behind dedicated components, and
  retained bounded runtime classes and hot paths.

## 0.4.1

- Fixed topology refresh and sync/async multi-node failover by treating
  `route_epoch` as the protocol's opaque slot-map hash instead of a monotonic
  leader revision, while preserving exact endpoint trust validation.
- Hardened compact pipeline and Flow codecs against lossy numeric coercion,
  booleans and non-finite scores, mixed-case partition modes, byte sentinels,
  malformed counts, truncated payloads, and oversized aggregate wire data.
- Fixed empty async workflow execution batches and budget cleanup, prevented
  implicit replay of already-reserved external effects, and hardened session
  ownership, topology adapter retirement, and autobatch cancellation/accounting.
- Split command schema, compact budgeting, TLS configuration, and transport
  command construction into bounded modules, retaining thin compatibility
  facades and a strict one-thousand-line production-module limit.
- Added property/fuzz tests, high-concurrency sync/async pool stress, full Flow
  payload/workflow boundaries, TLS and ACL integration, prolonged outage
  recovery, dual-client cluster failover, Python 3.10-3.14 and FerricStore
  0.7.4/0.7.5 compatibility, critical coverage gates, and scheduled soak tests.

## 0.4.0

- Aligned native Flow lineage and distributed-limit release with FerricStore 0.7.5, fixed keyed transaction fallback on direct adapters, kept STARTUP uncompressed until zlib negotiation completes, preserved mutable reconnect subscription snapshots, rejected duplicate workflow states and invalid priority values, bounded oversized Unicode inputs before encoding, and reduced routing/workflow hot-path allocations.
- Split worker configuration and workflow budget lifecycles into bounded acyclic modules; made sync/async pool construction transactional; shielded shared async producer startup from waiter cancellation; aligned governance, schedule, advanced-circuit, and distributed-limit validation with the KV contract; and fixed KV state-list query propagation plus bounded schedule reverse/filter ordering.
- Enforced response cardinality after both compact and legacy generic decoding, kept producer-loop clients retryable after close failures, centralized strict numeric and string-sequence validation, bounded async auto-partition shard topology, shared queue/workflow ownership cleanup, and removed default wake-key allocation when protocol hints are disabled.
- Made every thread-backed SDK duration finite and platform-representable, capped untrusted overload retry delays, rejected explicit protocol port `0`, failed queued autobatch futures if their dispatcher terminates, made all async two-client constructors transactional, and kept missing compatibility-facade lookups import-free.
- Prevented pre-dispatch autobatch cancellation from sending mutations, made submitted wire futures report in-flight work honestly, rejected non-finite timing and retry configuration, preserved pre-refactor pickle module identities, routed lazy root exports directly to canonical modules, and generated the async data-command surface from one sync source.
- Made sync and async reconnects wait for completed STARTUP/authentication, isolated worker wake subscriptions on owned connections, enforced topology-wide batch limits before command planning, rejected duplicate generic and compact response-map keys, made generic wire values injective and type-safe, rejected trailing zlib data, preserved canonical class metadata across facades, and decomposed command encoding, async queue APIs, and worker lifecycle contracts behind enforced architecture bounds.
- Made sync write deadlines send-only so concurrent readers cannot inherit them, made async request cancellation return before transport cleanup, hardened wake-subscription shutdown and recovery backoff, preflighted compact pipelines against exact aggregate UTF-8 wire bytes, streamed oversized text routing hashes, consolidated command registries, and replaced dynamic batch host proxying with explicit typed composition.
- Enforced monotonic topology epochs and exact TLS endpoint identity, isolated raw transaction state to acquired sessions, rejected invalid counted command grammars without unbounded parsing, made Flow option planning linear, and split protocol batching/subscriptions, topology routing, and worker claim/completion policy out of the remaining oversized runtime classes behind typed contracts.
- Unified command grammar and prepared execution planning across routing and transports; fixed Flow keyword/cardinality collisions, stream blocking-timeout inference, deep option recursion, semantic native-command fallback, topology refresh handoff races, duplicate routed command builds, and negative worker idle timing.
- Split the remaining oversized async client and sync/async worker/workflow modules into bounded, acyclic components behind compatibility facades; centralized physical Flow routing, made topology trust and seed credentials exact and transport-neutral, assigned every auto-partition worker a non-empty shard-local ownership set, and multiplexed queue wake subscriptions through one broadcast coordinator.
- Replaced the 5,000-line client and 11,000-line protocol monoliths with bounded domain, codec, transport, pool, and topology modules behind API-compatible facades; added architecture dependency/size guards and public signature characterization tests.
- Made worker run/close transitions atomic, bounded blocking sync cleanup by the caller deadline, fixed autobatch mutation and callback-reentrancy races, aligned compact decode budgets with generic nesting, strictly validated protocol limits, removed large-frame and response-slice copies, made pending drains linear, and changed the package root to lazy public imports.
- Bounded pending protocol requests by count and encoded bytes, expired abandoned sync submission futures with one compact deadline scheduler per connection, isolated pipeline-future cancellation, restored pooled-event liveness after session contention, and split async workflow creation from explicit worker startup while retaining a deprecated compatibility alias.
- Scoped sync pending requests to their transport generation, made future completion races cleanup-safe, published async terminal event state before writer teardown, reserved pooled adapters during event polling, serialized topology wake-filter updates, and retried retained adapter cleanup on later lifecycle triggers.
- Invalidated ambiguous sync/async writes, retained transports and retired topology adapters until cleanup succeeds, drained removed endpoints on idle without another refresh, moved topology discovery and endpoint construction outside routing locks with contention-safe singleflight, bounded response chunks, reused sync fanout executors, preserved operation timeouts during shutdown, and rejoined timed-out async close operations.
- Preserved compact mutation order inside async user pipelines without disabling independent batch fanout, made lazy claim-pool creation atomic with sync client shutdown, retained failed topology adapters for close retry, and made direct async socket close rejoinable after caller cancellation.
- Decoded compact Flow-many item statuses consistently, made budget settlement idempotent and cancellation-retryable, made owned client construction and close failure-atomic, enforced sync worker close deadlines for standalone calls, and bounded async compact-batch and wake-subscription fanout.
- Serialized async effect reservation/settlement across cancellation, made async workflow close terminal and retryable, prevented deadline cleanup leaks, globally bounded topology warm/close fanout, added async `partition_by` and `run_steps_many` parity, and cached batch-reference fingerprints on coalescing hot paths.
- Phased async queue shutdown so workers settle before owned transports, made budget commit failures release reservations and follow configured error policy, aligned bounded sync/async fanout failure semantics, retired stale topology adapters after active work drained, and completed async workflow-context Flow command parity.
- Unified sync/async Flow enqueue planning, fixed async explicit-partition shard routing, bounded fanout and handler scheduling memory, enforced one cumulative nested decode budget across generic and compact collections, made async cleanup cancellation-safe, and preserved primary handler/transaction failures when cleanup also fails.
- Made async workflow fail-fast execution retain active sibling ownership, and made queue/workflow composite close attempt every owned resource while preserving the first failure.
- Made worker/pool/topology construction transactional, bounded direct-run workflow shutdown, replaced recursive-slicing protocol decoding with one linear bounded codec, and retained the last healthy HA control seed.
- Fixed explicit-partition Flow routing after flag-form `PAYLOAD`, caller-managed worker shutdown, async topology adapter rollback, and bounded deque-backed autobatching.
- Fixed connection-affine transactions and Pub/Sub sessions when protocol pools are enabled.
- Fixed async request cancellation/startup cleanup, end-to-end request deadlines, bounded zlib response decoding, and native domain-error classification.
- Enforced safe autobatch limits and cancellation handling, and rejected lossy mixed `create_many` metadata.
- Added async parity for `run_steps_many`, compact `step_continue`, OK-only completions, and compact batch protocol paths.
- Made queue/workflow `claim_connections` create a distinct bounded claim pool and honor per-workload overrides.
- Hardened protocol pool lifecycle, affine-session fairness, transaction heartbeat suspension, and dirty Pub/Sub/transaction connection invalidation.
- Replaced polled, list-backed push-event queues with bounded deques and pool-wide notifications, including close/error wakeups.
- Scoped shared producer backpressure by transport and added a default elapsed retry budget.
- Added async wake subscriptions and fused completion-and-claim parity, backed by shared sync/async scheduler and command-building primitives.
- Made autobatching fail closed on response-cardinality mismatches and retain pool leases until underlying wire futures complete.
- Propagated independent many-command item failures through workers, workflows, fused completion, and autobatching instead of counting partial failures as success.
- Made transactions shard-affine with `transaction(key=..., watch=...)`, rejected unsafe direct transaction commands on rotating pools, and routed topology batches per leader.
- Made worker shutdown race-safe and bounded, prevented standalone async fusion from retaining unhandled leases, and replayed wake subscriptions across new/reconnected adapters.
- Pipelined heterogeneous queue/workflow completion results, hardened batch writes and cancelled futures, and added legacy compact-claim fallback parity.
- Split topology routing, wake-subscription state, worker lifecycle/deadlines, and heterogeneous mutation planning into shared sync/async architecture primitives.
- Rejected ambiguous cross-slot multi-key commands and transactions, activated wake subscriptions on newly connected leaders, and refreshed topology after routed batch/connection failures without replaying writes.
- Made worker task failures observable, kept cleanup reliable when tasks fail, preserved in-flight async claims during shutdown, and applied one deadline across shutdown stages.
- Pipelined heterogeneous complete/transition/retry/fail outcomes and distinct worker failures in one routed batch while retaining compact uniform-many fast paths.
- Applied one deadline to whole socket batch writes, routed submitted batches before sending, and made heartbeat replacement interrupt obsolete sleeping threads.
- Routed opaque pre-encoded payloads to the sole learned leader and rejected them before writing when a multi-leader topology makes routing ambiguous.
- Centralized command routing and batch equivalence/response invariants, including strict type-preserving coalescing, exact pipeline cardinality, and unambiguous status-envelope decoding.
- Fixed cold async leader routing, cancellation-safe pending-request teardown, transactional wake-subscription activation, and explicit empty partition handling.
- Added ordered, opt-in bounded fanout for independent auto-partition create groups; native sync and async transports use at most 16 concurrent calls while custom executors remain sequential by default.
- Pinned the fixed `msgpack` release in development tooling so dependency-audit environments do not resolve the vulnerable transitive version.
- Routed topology commands, batches, submitted futures, affine sessions, and opaque payloads by the exact SHARDS endpoint-and-lane destination; Flow IDs now use their effective explicit or canonical auto partition.
- Made TLS topology identity use the actual `native_tls_port`, applied `max_connections` per discovered endpoint, and propagated push listeners and reconnect subscriptions through endpoint pools.
- Strictly validated complete SHARDS slot tables, declared shard counts, epochs, lane IDs, endpoint hosts/ports, and positive protocol pool/lane sizes before opening routed traffic.
- Prevented close/reconnect races from resurrecting sockets and made async socket, pool, and topology cleanup continue safely when the close caller is cancelled.
- Preserved mapping-only Flow-many error diagnostics so `message`, `error`, and `reason` fields retain domain-specific error classification.

## 0.3.3

- Added Flow state mode policy support for FerricStore `0.7.5`, including FIFO/PARALLEL state policy command frames.
- Added sync and async Enterprise invocation helpers over the public native command contract.
- Updated Docker integration defaults to `ghcr.io/ferricstore/ferricstore:0.7.5`.

## 0.3.2

- Updated native protocol coverage for FerricStore `0.7.2`, including opcode parity checks against live `OPTIONS`.
- Added sync and async `FLOW.SEARCH` helpers with attribute and state metadata filters.
- Added sync and async management/control-plane helpers for capabilities, ACL, namespace, quota, and telemetry commands.
- Restricted default learned endpoint trust to exact seed endpoints unless a host is explicitly added to `trusted_hosts`.
- Made async topology `warm_connections=True` open learned adapters instead of only constructing them.
- Updated Docker and CI integration defaults to `ghcr.io/ferricstore/ferricstore:0.7.2`.

## 0.3.1

- Added sync and async native-protocol reconnect handling after heartbeat or idle
  socket drops, while keeping explicit user closes final.

## 0.3.0

- Added state-scoped Flow metadata with `state_meta` on sync and async mutation commands.
- Added `indexed_state_meta` policy support for indexing one state metadata key per workflow type.
- Added `FlowRecord.state_meta` and `FlowRecord.indexed_state_meta` decoding.
- Passed state metadata through queue/workflow outcomes and autobatch-safe mutation paths.
- Updated Docker integration defaults to FerricStore `0.6.0` and covered state metadata in live integration tests.

## 0.1.1

- Fixed Flow command compatibility issues found by live FerricStore integration tests.
- Stabilized claimed-job transition tests to use the claimed/current state.
- Expanded live integration coverage across FerricFlow repair, index, value-ref, signal, and store command paths.
- Relaxed live index assertions where the server returns a valid empty projection.
- Added integration workflow coverage, stronger CI/security gates, and tagged-release PyPI publishing.

- Added a root Apache-2.0 license file and PEP 561 `py.typed` marker for typed consumers.
- Simplified the README around high-level queue/workflow clients and moved examples away from low-level worker internals.
- Added tagged-release PyPI publishing workflow and release checklist.
- OSS readiness docs and CI.
- Expanded SDK docs for configuration, data placement, web/serverless, async,
  testing, security, and comparisons.

## 0.1.0

- Initial public-alpha SDK shape.
- Sync and async Flow clients.
- High-level queue and workflow clients.
- Worker runtimes.
- Retry and exception policy helpers.
- Named values and value refs.
- Query/history helpers.
- DBOS-style benchmark examples.
