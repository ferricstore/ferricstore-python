# Payloads and Values

A Flow carries data: the order to ship, the receipt that one step made for the next,
the film to encode. This page says where to put which, so that workers get what they
need and nothing more.

| Put it in | When | How long it stays |
| --- | --- | --- |
| the **payload** | It is the input of the work. | until the Flow is removed; a transition can replace it |
| a **named value** | A step makes it, or only some steps need it. | until the Flow is removed |
| a **shared value** | Many Flows need the same large input. | until its `ttl_ms` is over, or for good |
| the **result** | It is what came out in the end. | until the Flow is removed |
| an **attribute** | You want to find or count Flows by it. | until the Flow is removed |

A Flow is removed 7 days after its end, unless its type has another setting.

## Payload

```python
from ferricstore import JsonCodec, WorkflowClient, complete, transition

flows = WorkflowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
invoices = flows.workflow(type="invoice", initial_state="draw")

invoices.start("invoice-7", payload={"customer": "acme", "lines": [["lamp", 30]]})
```

The server keeps bytes. The client's [codec](codecs.md) turns your objects into bytes
and back; without one, payloads are bytes and text. Every program that reads the Flows
needs the same codec.

The workers of queues and workflows load the payload with each Flow. One over 64 KiB is
fetched with a second request, which the SDK makes by itself. For work that can start from the id alone, pass
`claim_payload=False` and the payload stays on the server.

Keep files of many megabytes in object storage, and put their address in the payload.

## Named values

A named value is one piece of data beside the payload, such as a receipt. A handler sets
it when it moves the Flow on. A later handler asks for the ones it needs:

```python
@invoices.state("draw")
def draw(ctx):
    pdf = f"PDF for {ctx.payload['customer']}"
    return transition("send", values={"pdf": pdf, "total": 30})


@invoices.state("send", claim_values=["pdf"])
def send(ctx):
    print("sending", ctx.value("pdf"))
    print("of", ctx.value("total"), "euro")
    return complete(result={"sent": True})


worker = invoices.worker(block_ms=1_000)
while worker.run_once().claimed:
    pass
```

```text
sending PDF for acme
of 30 euro
```

`claim_values` loads the value together with the Flow. `ctx.value` fetches others with
a request of its own, each time you ask; `ctx.value(name, local_cache=True)` keeps it
for the rest of the handler. In an async workflow name every value in `claim_values`,
because its claims are smaller: `ctx.value` returns `None` for the others.

You can also give values when you start a Flow, with a [signal](signals.md), or on their
own:

```python
invoices.start("invoice-8", payload={"customer": "bolt"}, values={"note": "by air mail"})

from ferricstore import FlowClient

client = FlowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
client.value_put("fragile", owner_flow_id="invoice-8", name="label")

record = client.get("invoice-8", values=["note", "label"])
print(record.values)
```

```text
{'label': 'fragile', 'note': 'by air mail'}
```

### A name keeps its value

Setting a name again to something else is refused, so two workers cannot overwrite each
other by accident. The same content again is accepted, so a retry is safe. Say which
names may change:

```python
from ferricstore import FerricStoreError

try:
    client.value_put("heavy", owner_flow_id="invoice-8", name="label")
except FerricStoreError as error:
    print(type(error).__name__)

client.value_put("heavy", owner_flow_id="invoice-8", name="label", override=True)
print(client.get("invoice-8", values=["label"]).values["label"])
```

```text
FlowAlreadyExistsError
heavy
```

In a handler it is `transition("send", values={"pdf": new}, override_values=["pdf"])`.

## One value for many Flows

A thousand Flows that need the same price list should not store it a thousand times. Put
it once, and give each Flow the reference:

```python
from ferricstore import CreateItem

prices = client.value_put({"lamp": 30, "pen": 2}, partition_key="shop", ttl_ms=86_400_000)

client.create_many(
    "shop",
    [CreateItem(f"label-{n}", value_refs={"prices": prices[b"ref"]}) for n in range(3)],
    type="label",
)

labels = flows.workflow(type="label")


@labels.state("queued")
def print_label(ctx):
    print(ctx.id, ctx.value("prices")["lamp"])
    return complete()


labels.worker(partition_key="shop", block_ms=1_000).run_once()
```

```text
label-0 30
label-1 30
label-2 30
```

A shared value belongs to a partition, and only Flows of the same partition can use it.
For others the server answers `CROSSSLOT Flow shared value refs must hash to the Flow
shard`. The keys of the answer are bytes: `prices[b"ref"]`.

Choose a `ttl_ms` that is longer than the last Flow lives. A Flow whose shared value is
gone gets `None` for it.

## Large values

`value_mget` leaves out what is larger than its `max_bytes`, which ferricstore2 sets to
64 KiB, and answers the size in its place. Raise the limit to get it:

```python
photo = "x" * 200_000
stored = client.value_put(photo, owner_flow_id="invoice-8", name="photo")

[left_out] = client.value_mget([stored[b"ref"]], max_bytes=65_536)
print(left_out["value_size"])
[whole] = client.value_mget([stored[b"ref"]], max_bytes=1_000_000)
print(len(whole))
```

```text
200002
200000
```

In a handler you need none of this for the payload, and none for a value that is named in
`claim_values`: they come whole. For other values, ferricstore2 answers `ctx.value` with
the same small dict, so name the large ones.

`value_max_bytes`, which many calls and `ValueConfig` take, is meant to leave out large
named values. No server release acts on it yet, so do not count on it to protect a
worker's memory. `payload_max_bytes` does work for payloads.

## Results

What a handler returns at the end is the result. Read it by its reference:

```python
flow = client.get("invoice-7")
print(flow.state, client.value_mget([flow.raw[b"result_ref"]]))
```

```text
completed [{'sent': True}]
```

A parent gets the results of its [children](children.md) in one call,
`ctx.flow.child_results()`.

## Attributes

Attributes are small facts to find Flows by, up to 16 for each. They are not hidden in
the payload, so the server can filter by them:

```python
client.create(
    "ticket-1", type="ticket", partition_key="acme", attributes={"region": "eu", "plan": "pro"}
)
```

```python
for flow in client.list("ticket", partition_key="acme", attributes={"region": "eu"}):
    print(flow.id, flow.attributes["plan"])
```

```text
ticket-1 pro
```

A handler changes them with `transition(..., attributes_merge={"plan": "free"})`.
[Queries](queries.md) shows what else you can ask.
