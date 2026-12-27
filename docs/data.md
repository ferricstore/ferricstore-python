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
for the rest of the handler.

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

`value_mget` brings values whole, whatever their size. With `max_bytes` it leaves out what
is larger and answers the size in its place:

```python
photo = "x" * 200_000
stored = client.value_put(photo, owner_flow_id="invoice-8", name="photo")

[whole] = client.value_mget([stored[b"ref"]])
print(len(whole))
[left_out] = client.value_mget([stored[b"ref"]], max_bytes=65_536)
print(left_out["value_size"])
```

```text
200000
200002
```

In a handler you need none of this: the payload and `ctx.value` come whole.

`value_max_bytes`, which many calls and `ValueConfig` take, leaves out the named values
that are larger, as `payload_max_bytes` does for payloads. The Flow's `value_omitted` then
names them and `value_sizes` has their sizes: `{"photo": 200002}`. In a handler,
`ctx.value("photo")` gives a dict with that `value_size` in place of the value.
`ferricstore2` up to 0.2.13 ignores the limit in a claim and in `get`, and sends every value
whole; `ferricstore2` 0.2.14+ enforces it.

## Results

What a handler returns at the end is the result. `get` leaves it out, because it can be
large; ask for it with `payload=True`:

```python
flow = client.get("invoice-7", payload=True)
print(flow.state, flow.result)
```

```text
completed {'sent': True}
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
