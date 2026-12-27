# Transports of Your Own

A client does two things: it builds commands, and it hands them to a *transport* that sends
them. The SDK has a transport for `ferric://` and one for `https://`, and picks one by the
address. This page is for two readers: those who want to know how HTTP behaves in detail, and
those who want to put something of their own in place of the transport, such as a tunnel, a
recorder or a fake server for tests. To choose an address, read [Connect to a
server](transports.md).

## HTTP in detail

```python
from ferricstore import WorkflowClient

client = WorkflowClient.from_url(
    "https://flows.example.com", username="app", password="change-me", max_connections=8
)
```

One `command(...)` call becomes one `POST /v1/commands` request. One SDK
`pipeline()` becomes one HTTP command batch. The endpoint may be the in-process
`ferricstore-http` server or a compatible gateway. The HTTP adapter keeps a bounded pool of persistent
HTTP/TLS connections and closes it with the SDK client. Its timeout is one
operation deadline, including local capacity waits and redirects. Async clients
use their own bounded worker executor rather than consuming the event loop's
default executor while waiting for HTTP capacity.

Single-request blocking commands such as `BLPOP`, `BLMPOP`, and
`XREAD ... BLOCK` are supported. A finite server wait is added to the configured
client timeout so the ordinary network/capacity budget remains available after
the wait. A zero blocking duration disables only that implicit SDK deadline.
Async task cancellation still stops the caller's wait, but cannot recall a POST
that already reached the endpoint. Sequential blocking waits in one explicit
pipeline are added together.

`ferricstore2` serves HTTP/1.1 directly. When connecting through an HTTP/2-capable
gateway or proxy, optional HTTP/2 keeps the same command behavior while allowing
concurrent requests to share fewer physical TLS connections:

```bash
pip install 'ferricstore[http2]'
```

<!-- not run: needs a gateway that speaks HTTP/2 -->
```python
client = WorkflowClient.from_url(
    "https://flows.example.com",
    http2=True,
    max_connections=1,
    max_concurrent_requests=100,
)
```

The two limits are intentionally separate: `max_connections` is socket capacity,
while `max_concurrent_requests` is application backpressure.

For measured burst workloads, `coalesce_window_ms` and `coalesce_max_items` can
combine concurrent single-command calls into ordered HTTP batches. The feature
is opt-in so latency-sensitive calls do not wait for a batching window. Per-call
results and errors remain isolated even when the wire request is shared.
Blocking calls are never joined to independent requests, although a blocking
command intentionally placed in an explicit ordered pipeline stays in that
pipeline.

The optional `ferricstore[compact]` extra enables `compact=True`, which replaces
the JSON command envelope with MessagePack and carries arbitrary bytes natively.
It changes serialization only; command ordering and response/error behavior are
the same.

### HTTP transport scope

HTTP is intentionally a bounded request/response transport, not a native
session tunnel.

- Ordinary stateless commands and ordered pipelines are supported through the
  same high-level clients and command methods used by the native transport.
- Pub/Sub subscriptions are not supported because they require a live pushed
  connection. `WATCH`/`MULTI` transactions and direct `AUTH` are also
  native-only because their state belongs to one persistent native connection
  across multiple calls. The HTTP endpoint authenticates before dispatching
  commands instead.
- Topology discovery and routing belong to the HTTP endpoint, not to the SDK
  caller.
- The command envelope is JSON with a versioned binary-safe layer. The SDK
  requests that encoding for every command because even a text-only `GET` can
  return arbitrary bytes. It tags bytes with strict Base64 and represents maps
  as encoded key/value pairs; the endpoint decodes them before command dispatch
  and tags response values the same way. Arbitrary bytes and binary map keys
  therefore round-trip without changing the command API. Plain non-SDK JSON
  clients remain supported by the endpoint's legacy envelope.
- Standard HTTP redirects remain enabled. A deployment that adds redirects or
  gateways is responsible for ensuring that authorization headers are sent
  only to destinations it trusts.

Blocking commands that complete within one request are supported. Commands
whose meaning spans requests or depends on one native connection remain
native-only, including transactions, pushed subscriptions, authentication and
handshake controls, `MONITOR`, replica synchronization controls, and
connection-routing controls.

## Custom executor

`FlowClient` takes any object with an `execute_command` method. This one writes down every
command and passes it on:

```python
from ferricstore import FlowClient, ProtocolAdapter


class Recorder:
    def __init__(self, transport):
        self.transport = transport
        self.names = []

    def execute_command(self, *args):
        self.names.append(args[0])
        return self.transport.execute_command(*args)


recorder = Recorder(ProtocolAdapter.from_url("ferric://127.0.0.1:6388"))
client = FlowClient(recorder)
client.create("order-1", type="order")
print(client.get("order-1").state, recorder.names)
```

```text
queued ['FLOW.CREATE', 'FLOW.GET']
```

This minimal executor receives only actual FerricStore command arguments.
Typed query routing hints are local SDK metadata and are not serialized or
passed to `execute_command`.

To support `deadline_ms` on `query`, `explain`, and `explain_analyze`, a custom
executor must also implement the optional query capability:

<!-- not run: my_transport is yours -->
```python
class MyExecutor:
    def execute_command(self, *args):
        return my_transport.send_command(*args)

    def execute_flow_query_command(self, *args, deadline_ms=None, routing_key=None):
        return my_transport.send_flow_query(
            *args,
            deadline_ms=deadline_ms,
            routing_key=routing_key,
        )
```

The capability must encode `deadline_ms` into the native FLOW.QUERY payload.
`routing_key` is only an endpoint-selection hint and must never be placed in the
wire payload. Without this capability, queries still execute through
`execute_command`; requesting a deadline raises `TypeError` instead of silently
dropping it.

Async clients use the corresponding awaitable capability:

<!-- not run: my_transport is yours -->
```python
class MyAsyncExecutor:
    async def execute_command(self, *args):
        return await my_transport.send_command(*args)

    async def execute_flow_query_command(self, *args, deadline_ms=None, routing_key=None):
        return await my_transport.send_flow_query(
            *args,
            deadline_ms=deadline_ms,
            routing_key=routing_key,
        )
```

Both async executor methods must return an awaitable. The same deadline and
routing rules apply; a synchronous return is rejected instead of being accepted
as an already-completed query.

## In tests

A fake transport lets a test see which commands your code sends, without a server.
[Testing](testing.md#without-any-server) has an example, and says when a real node is better.
