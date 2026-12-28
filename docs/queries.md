# Find Flows

Support asks why an order is stuck. A dashboard shows what failed today. A job starts
again whatever failed because of last night's outage. For all of these you ask the server
for Flows by what they are: their type, state, times and attributes.

Reading is safe: it takes no lease and changes nothing. To get work for a worker you
claim, see [Queue workers](worker.md).

| You want | Call |
| --- | --- |
| one Flow whose id you know | `client.get(id)` |
| the Flows of a type in a state | [`client.list`](#lists) |
| the Flows with an attribute | [`client.search`](#lists) |
| what failed, or what is stuck | [`client.failures`, `client.stuck`](#lists) |
| the children of a Flow | [`client.by_parent`](#lists) |
| a number for a dashboard | [`client.stats`](#count) |
| anything else, or page by page | [`client.query`](#write-a-query) |
| what happened to one Flow | `client.history`, see [History](history.md) |

The page uses these Flows: four orders of one shop, one of which has failed.

```python
import time

from ferricstore import FlowClient

client = FlowClient.from_url("ferric://127.0.0.1:6388")

for number, country in enumerate(["DE", "PT", "PT", "FR"], start=1):
    client.create(
        f"order-{number}",
        type="order",
        partition_key="shop-7",
        correlation_id="black-friday",
        attributes={"country": country},
    )
    time.sleep(0.002)  # each in a millisecond of its own, for the order below

[job] = client.claim_flows("order", worker="w1", partition_key="shop-7", limit=1, block_ms=1_000)
client.fail(
    job.id,
    partition_key=job.partition_key,
    lease_token=job.lease_token,
    fencing_token=job.fencing_token,
    error=b"card refused",
)
failed_id = job.id
```

**A query looks in one partition.** That is the `partition_key` the Flows were created
with. There is no query over all partitions: ask each one, or keep the Flows that you want
to see together in one partition. [Partitions](worker.md#partitions) says how to choose.

## Lists

```python
queued = client.list("order", partition_key="shop-7", state="queued", count=50)
print(len(queued), "orders wait")

failed = client.failures("order", partition_key="shop-7")
print([flow.state for flow in failed], failed[0].id == failed_id)
```

```text
3 orders wait
['failed'] True
```

```python
portugal = client.search("order", partition_key="shop-7", attributes={"country": "PT"})
print(len(portugal), "orders from Portugal")

campaign = client.by_correlation("black-friday", partition_key="shop-7")
print(len(campaign), "orders from the campaign")
```

```text
2 orders from Portugal
4 orders from the campaign
```

| Method | It finds |
| --- | --- |
| `list(type, state=…)` | The Flows of a type, in one state if you name it. |
| `search(type, attributes=…, state_meta=…)` | Those with these attributes, or these facts about a state. |
| `failures(type)` | Those that failed. |
| `terminals(type, state=…)` | Those that ended: `completed`, `failed` or `cancelled`. |
| `stuck(type, older_than_ms=…)` | Those that are claimed, and whose lease ran out so long ago. |
| `by_parent(id)`, `by_root(id)` | The [children](children.md) of a Flow, or all that came from one. |
| `by_correlation(id)` | Those created with one `correlation_id`. |

They all need `partition_key`, return at most 100 Flows (`count`), and take `from_ms` and
`to_ms` for the time of the last change. The oldest change comes first; `rev=True` turns
that around. The three that follow a family also take `attributes`, and `terminal_only=True` for
those that have ended. The records have no payload: `client.get(id, payload=True)` reads one Flow
with its payload, result and error.

Lists and queries on `ferricstore2` read the live index directly and reflect writes
immediately, just like `client.get`.

## Count

```python
print(client.stats("order", partition_key="shop-7", state="queued")["count"])
print(client.stats("order", partition_key="shop-7", attributes={"country": "PT"})["count"])
```

```text
3
2
```

`stats` counts Flows in one state, `"queued"` when you name none. `state="any"` counts over
all states, but only by an attribute that the type's policy names, as below; for any other
the answer is 0.

`client.info("order")` gives the usual states of a type together: queued, running,
completed, failed and cancelled. States of your own are not in it, so count those with
`stats`.

For the filter menu of a dashboard, `client.attributes(type)` lists the attributes that are
in use and `client.attribute_values(type, name)` their values, with counts. These two know
only attributes that the type's policy names. Set that once, before you create the Flows:

```python
client.install_policy("invoice", indexed_attributes=["country"])
client.create("invoice-1", type="invoice", partition_key="shop-7", attributes={"country": "PT"})
```

```python
print(client.attribute_values("invoice", "country", partition_key="shop-7"))
```

```text
[{'count': 1, 'value': 'PT'}]
```

## Write a query

`client.query` takes a query in FQL and its parameters. FQL looks like SQL, but starts with
`FROM` and has four forms:

| To read | Write |
| --- | --- |
| one Flow | `FROM runs WHERE … RETURN RECORD` |
| a page of Flows | `FROM runs WHERE … ORDER BY … LIMIT n RETURN RECORDS` |
| how many | `FROM runs WHERE … RETURN COUNT` |
| the events of one Flow | `FROM events WHERE … ORDER BY event_id … LIMIT n RETURN RECORDS` |

```python
answer = client.query(
    """
    FROM runs
    WHERE partition_key = @shop AND type = 'order' AND state IN ('queued', 'running')
      AND attribute.country = @country
    ORDER BY created_at_ms ASC
    LIMIT 25
    RETURN RECORDS (run_id, state, attribute.country)
    """,
    {"shop": "shop-7", "country": "PT"},
)
for record in answer.records:
    print(record[b"id"].decode(), record[b"state"].decode())
```

```text
order-2 queued
order-3 queued
```

- Give what comes from a user as a **parameter** (`@country`). It can then never change the
  query. The name in the dict has no `@`.
- The keys and texts of a record are `bytes`, and `run_id` comes back as `b"id"`.
- The list after `RETURN RECORDS` chooses the fields, up to 32. Without it you get the whole
  record, but never the payload.
- Flows with the same `created_at_ms` come in an order that stays the same, but is not the
  order in which they were made. A second field, as in
  `ORDER BY created_at_ms ASC, priority DESC`, decides between them.
- There is no `OR`, `NOT`, `<` or `LIKE`. For one of several values write `IN (…)`, for a
  time or number `BETWEEN a AND b`.

A count is in `count`:

```python
answer = client.query(
    "FROM runs WHERE partition_key = @shop AND updated_at_ms BETWEEN @since AND @now RETURN COUNT",
    {
        "shop": "shop-7",
        "since": int(time.time() * 1_000) - 3_600_000,
        "now": int(time.time() * 1_000),
    },
)
print(answer.count, "changed in the last hour")
```

```text
5 changed in the last hour
```

### The fields

| Field | What it is |
| --- | --- |
| `partition_key`, `run_id`, `type`, `state` | Which Flow. `run_id` is its id. |
| `run_state` | The state a claimed Flow was in before it became `running`. |
| `parent_flow_id`, `root_flow_id`, `correlation_id` | Where it comes from. |
| `created_at_ms`, `updated_at_ms`, `next_run_at_ms`, `lease_deadline_ms` | Times, in milliseconds since 1970. `next_run_at_ms` is the `run_at_ms` of a delayed Flow. |
| `priority`, `attempts`, `version`, `max_active_ms` | Numbers. |
| `attribute.country`, `attribute['customer.id']` | An attribute. Use brackets for a name with a dot or a space. |
| `state_meta.waiting.reason` | A fact that was noted about one state. |

A built-in field that is not set matches `IS NULL`; an attribute that was never given
matches `IS MISSING`. The type of an attribute counts: the text `"5"` is not the number 5.

## Page by page

A page has at most 100 records. When there are more, the answer has a **cursor**. Send the
same query again with it:

```python
FIRST = """
    FROM runs WHERE partition_key = @shop AND type = 'order'
    ORDER BY created_at_ms ASC LIMIT 3 RETURN RECORDS (run_id)
"""
NEXT = FIRST.replace("RETURN", "CURSOR @cursor RETURN")


def all_orders(shop):
    answer = client.query(FIRST, {"shop": shop})
    while True:
        yield from (record[b"id"].decode() for record in answer.records)
        if not answer.page.has_more:
            return
        answer = client.query(NEXT, {"shop": shop, "cursor": answer.page.cursor})


print(list(all_orders("shop-7")))
```

```text
['order-1', 'order-2', 'order-3', 'order-4']
```

A cursor lasts 5 minutes, belongs to its query and parameters, and is gone when the server
restarts. Start again from the first page then. The pages show Flows as they are now: one
that changes while you read can appear twice or not at all.

## Build a query in Python

When parts of a query depend on what the user chose, `FlowQuery` is safer than putting text
together. Every value becomes a parameter. A query never changes: each method returns a new
one, so you can keep one and refine it:

```python
from ferricstore import FlowFields, FlowQuery

orders = FlowQuery.runs().where(
    FlowFields.partition_key.eq("shop-7"),
    FlowFields.type.eq("order"),
)


def orders_page(country=None, states=()):
    query = orders
    if country:
        query = query.where(FlowFields.attribute("country").eq(country))
    if states:
        query = query.where(FlowFields.state.in_(*states))
    return (
        query.order_by(FlowFields.created_at_ms.asc())
        .limit(25)
        .return_records(FlowFields.run_id, FlowFields.state)
    )


answer = client.query(orders_page(country="PT", states=["queued"]))
print([record[b"id"].decode() for record in answer.records])
print(client.query(orders.return_count()).count)
```

```text
['order-2', 'order-3']
4
```

The next page is `client.query(query.cursor(answer.page.cursor))`. For a value that you
only know later, write `flow_param("shop")` in its place and give it with
`.bind(shop="shop-7")`. `query.compile()` returns the text and the parameters, for example
to log the text. Do not log the parameters: they may hold what your users typed.

## When a query is refused

The server says what is wrong, where, and what to write instead:

```python
from ferricstore import FlowQueryError

try:
    client.query(
        "FROM runs WHERE state = @state ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS",
        {"state": "failed"},
    )
except FlowQueryError as error:
    print(error.code)
```

```text
unsupported_query_shape
```

Print the whole error while you write a query: it has a `detail` and a `hint`. In a program
decide on `error.code`. The usual mistakes:

| You wrote | Write |
| --- | --- |
| no `partition_key` in a list or a count | Add `partition_key = @p`. Exactly one is needed. |
| `attr.country` | `attribute.country` |
| `id = 'order-1'` | `run_id = 'order-1'` |
| `ORDER BY updated_at_ms` | `ORDER BY updated_at_ms DESC`. The direction is needed. |
| `ORDER BY state` | One or two of the times and numbers in [the fields](#the-fields). |
| `LIMIT @n`, or `LIMIT 500` | The number itself, at most 100. |
| `state = "failed"` | Single quotes, or a parameter. |
| `updated_at_ms > 1000` | `updated_at_ms BETWEEN 1001 AND @now` |

Two mistakes give an empty answer and no error. The Flow was created with a partition and
you asked by id alone. Or an attribute was stored as text and you compare it with a number.

## What a query costs

`partition_key`, `type`, `state` and a range of `updated_at_ms` choose what the server
reads. Everything else, attributes too, is checked on each Flow it has read. So in a big
partition add the type and the state to a search by attribute, and order by
`updated_at_ms` when you can.

`client.explain(query)` returns the plan without running it. `client.explain_analyze(query)`
runs the query and returns the counters: `actual` says how many entries were read.
`client.query_indexes()` lists the indexes of the server. To give up on a slow query, pass
`deadline_ms`: a time in milliseconds since 1970, not a duration.

## See also

- [History](history.md): what happened to one Flow, and how to go back.
- [Data](data.md): attributes, payloads and values.
- [Troubleshooting](troubleshooting.md): a Flow that does not move.
- The whole language, with every error:
  [FQL reference](https://github.com/ferricstore/ferricstore2/blob/main/docs/flow-query.md).
