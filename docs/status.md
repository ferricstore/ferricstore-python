# Project Status

Read this before you build something important on the SDK: what may still change, and which
servers it was tested with. The FerricStore Python SDK is public alpha.

Current version:

```text
0.24.0
```

Python SDK `0.24.0` targets Rust [`ferricstore2`](https://github.com/ferricstore/ferricstore2)
(`v0.2.18`) and validates the native TCP (`ferric://`, `ferrics://`) and authenticated TLS
HTTP/1.1 (JSON and MessagePack) transports directly against `ferricstore2 v0.2.18`. Native
wire protocol v1 is unchanged.

Rust `ferricstore2` is workflow-only and serves Flows, schedules, governance, queries, ACLs,
push delivery, worker pools, and S3 archive. Deprecated legacy key-value/data-structure helper modules remain in the
Python package for backwards compatibility but are not served by `ferricstore2`.

## What alpha means

- APIs may change before `1.0`.
- Server protocol may change before `1.0`.
- Production-shape testing is welcome.
- The high-level client direction is expected to remain:
  - `QueueClient`
  - `WorkflowClient`
  - `AsyncQueueClient`
  - `AsyncWorkflowClient`

## Stable enough to try

The SDK includes:

- Sync and async Flow clients.
- Sync and async HTTP(S) transport for ordinary commands and pipelines.
- High-level queue and workflow clients.
- Worker runtimes.
- Retry/backoff policy helpers.
- Named values and value refs.
- Query/history helpers and S3 archive operations.
- Preferred states and opt-in worker pool rendezvous.
- LangGraph checkpoint persistence and cross-thread memory stores.
- LangChain agent memory and FerricFlow-to-LangGraph execution bridges.
- Tests for command construction and SDK runtime behavior.

## Not yet stable

Expect changes around:

- Server protocol details.
- Advanced workflow/fanout options.
- Benchmark tuning flags.
- Worker tuning defaults.
- Some low-level `FlowClient` command shapes.

## Feedback wanted

The most useful feedback is:

- Real queue/workflow API friction.
- Serverless/web framework integration gaps.
- Missing production configuration knobs.
- Confusing retry/error semantics.
- Payload/value-ref ergonomics.
