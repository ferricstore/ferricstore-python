<!-- examples run on: legacy -->
# Key-value stores (deprecated legacy API)

> **Deprecated legacy API — not served by Rust `ferricstore2`.**
> Rust `ferricstore2` (and [embedded nodes](embedded.md)) is a workflow-only server that serves
> Flows only and refuses key-value, hash, list, set, sorted-set, stream, Pub/Sub, lock, cache,
> and transaction commands. These helper methods remain in the Python SDK for backwards
> compatibility; for durable workflow data on `ferricstore2`, use [Flows](quickstart.md) and
> [payloads and named values](data.md).

| You want to keep | Use | First command |
| --- | --- | --- |
| a value by name | [a string](#values) | `kv_set` |
| the fields of one thing | [a hash](#hashes) | `hset` |
| a number that many add to | [a counter](#count-and-limit) | `incr` |
| the result of slow work | [a cache](#cache-slow-work) | `fetch_or_compute` |
| a ranking | [a sorted set](#lists-sets-and-rankings) | `zadd` |
| who has done something | [a set](#lists-sets-and-rankings) | `sadd` |
| a log that several programs read | [a stream](#streams) | `xadd` |
| work that must be done | a [Flow](quickstart.md), not a list | `enqueue` |

## Values

```python
from ferricstore import FlowClient

client = FlowClient.from_url("ferric://127.0.0.1:6388")

client.kv_set("session:8f2c", "ann", ex=1_800)
print(client.kv_get("session:8f2c"))
print(client.kv_get("session:gone"))
print(client.ttl("session:8f2c") > 1_700)
```

```text
b'ann'
None
True
```

`ex=1_800` removes the session after 30 minutes. Without it a value stays until you delete
it with `kv_delete`. `expire(key, seconds)` sets a time later.

What you read comes back as `bytes`: the client keeps values as they are. Give it a codec to
store and read Python values:

```python
from ferricstore import JsonCodec

shop = FlowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
shop.kv_set("cart:ann", {"items": ["lamp"], "total": 30})
print(shop.kv_get("cart:ann")["items"])
```

```text
['lamp']
```

`mset` and `mget` write and read many at once.

## Hashes

A hash holds the fields of one thing. You can change one field without reading the rest, and
two programs that change different fields do not undo each other's work:

```python
client.hset("user:42", {"name": "Ann", "plan": "free"})
client.hset("user:42", plan="pro")

print(client.hget("user:42", "plan"))
print(sorted(client.hgetall("user:42")))
```

```text
b'pro'
[b'name', b'plan']
```

## Count and limit

`incr` adds one at the server, so no count is lost when many programs count at once:

```python
print(client.incr("downloads:report.pdf"))
print(client.incrby("downloads:report.pdf", 5))
```

```text
1
6
```

To let nobody do something too often, `ratelimit_add` counts within a sliding window and
says whether there is room:

```python
def log_in(address):
    allowed = client.ratelimit_add(f"login:{address}", window_ms=60_000, max=3)
    if not allowed.allowed:
        return "too many tries"
    return "please enter your password"


print([log_in("203.0.113.7") for _ in range(4)][-2:])
```

```text
['please enter your password', 'too many tries']
```

## Only one at a time

A lock lets one program of many do something. It ends by itself after `ttl_ms`, so a program
that dies does not hold it for ever:

```python
from ferricstore import LockHeldError


def send_daily_report(server):
    try:
        client.lock("daily-report", owner=server, ttl_ms=60_000)
    except LockHeldError:
        return f"{server}: somebody else is on it"
    try:
        return f"{server}: sent"
    finally:
        client.unlock("daily-report", owner=server)


client.lock("daily-report", owner="web-1", ttl_ms=60_000)
print(send_daily_report("web-2"))
client.unlock("daily-report", owner="web-1")
print(send_daily_report("web-2"))
```

```text
web-2: somebody else is on it
web-2: sent
```

Use an `owner` that no other program uses. Work that takes longer than `ttl_ms` calls
`extend_lock` now and then, and stops when that raises `LockNotOwnedError`.

Two smaller tools often do instead of a lock:

```python
# Handle a webhook once, even when it is delivered twice.
first = client.kv_set("webhook:evt-81", "seen", nx=True, ex=86_400)
again = client.kv_set("webhook:evt-81", "seen", nx=True, ex=86_400)
print(bool(first), bool(again))

# Change a value only when it is still what you read.
client.kv_set("stock:lamp", "5")
print(client.cas("stock:lamp", expected="5", value="4"))
print(client.cas("stock:lamp", expected="5", value="3"))
```

```text
True False
True False
```

## Cache slow work

A report takes ten seconds to make, and a hundred people open the page at once. With a plain
cache all hundred would start making it when the old one runs out. `fetch_or_compute` gives
the work to one of them and lets the others wait for the answer:

```python
def build_report():
    print("building")
    return "42 orders"


def report():
    result = client.fetch_or_compute("report:today", ttl_ms=30_000)
    if result.hit:
        return result.value.decode()
    try:
        text = build_report()
    except Exception as error:
        client.fetch_or_compute_error("report:today", result.ownership_token, str(error))
        raise
    client.fetch_or_compute_result("report:today", result.ownership_token, text, ttl_ms=300_000)
    return text


print(report())
print(report())
```

```text
building
42 orders
42 orders
```

The first `ttl_ms` is how long making it may take: after that somebody else gets the job. The
second is how long the result is good.

## Lists, sets and rankings

```python
client.lpush("recent:ann", "page-1", "page-2", "page-3")
client.ltrim("recent:ann", 0, 1)
print(client.lrange("recent:ann", 0, -1))

client.sadd("visitors:monday", "ann", "bob", "ann")
print(client.scard("visitors:monday"), "visitors")

client.zadd("scores", {"ann": 120, "bob": 95, "eve": 130})
print(client.zrevrange("scores", 0, 1))
```

```text
[b'page-3', b'page-2']
2 visitors
[b'eve', b'ann']
```

- A **list** keeps an order: the last ten pages somebody looked at. Do not build a job queue
  from it: an item that a dead program had taken is lost. A [Flow](worker.md) comes back.
- A **set** holds each thing once: `sismember` asks for one, `sinter` finds what two have in
  common.
- A **sorted set** keeps a number with each member, in order: rankings, or "everything due
  before noon". `zadd(..., gt=True)` keeps the higher of two scores; `nx`, `xx` and `lt` are
  the other conditions.
- `geoadd` and `geosearch` find places by distance.

For very large amounts there are structures that estimate and stay small: `pfadd` counts
different visitors in 16 kB, `bf_add` remembers what was seen, `topk_add` finds the most
frequent, `cms_incrby` counts each of millions of things, `tdigest_add` answers "how slow is
the slowest 1 %".

## Streams

A stream is a log. Programs add entries at the end, and each reader reads from where it
stopped. Unlike a queue, reading removes nothing, so billing and statistics can read the
same orders:

```python
client.xadd("orders", {"id": "order-1", "total": "30"}, maxlen=100_000)

client.xgroup("CREATE", "orders", "billing", "0")
[[_, entries]] = client.xreadgroup("billing", "worker-1", {"orders": ">"}, count=10)
for entry_id, *fields in entries:
    print(fields)
    client.xack("orders", "billing", entry_id)
```

```text
[b'id', b'order-1', b'total', b'30']
```

`maxlen` keeps the newest entries. Without it a stream grows for ever.

## Tell everybody at once

With Pub/Sub, a message goes to everyone who listens at this moment, and to nobody else. Use
it to say "the prices have changed, read them again":

```python
session = client.pubsub_session()
session.subscribe("prices")

client.publish("prices", "changed")
print(session.get_message(timeout=2).message)
session.close()
```

```text
b'changed'
```

A message is not kept. What must not be lost belongs into a stream or a Flow. Needs a native
connection.

## Several commands together

**To save time**, send them in one go. They are separate commands all the same:

```python
with client.pipeline() as pipe:
    pipe.command("SET", "page:home", "hello")
    pipe.command("EXPIRE", "page:home", 60)
print(pipe.results)
```

```text
[b'OK', 1]
```

**To do all or nothing**, use a transaction:

```python
with client.transaction("{acme}:from") as tx:
    tx.decrby("{acme}:from", 30)
    tx.incrby("{acme}:to", 30)
print(client.kv_get("{acme}:to"))
```

```text
b'30'
```

- All keys of a transaction must be in one **slot**, and so must the keys of one command,
  such as `mget`, on a cluster. Keys with the same text in braces are: `{acme}:from` and
  `{acme}:to`.
- Inside the block every method answers `QUEUED`, because nothing is done before the block
  ends. The answers are in `results` of the session afterwards:

```python
session = client.transaction("{acme}:to")
with session as tx:
    tx.incrby("{acme}:to", 5)
print(session.results)
```

```text
[35]
```

**To decide by what a key holds**, watch it, read it, and call `multi()` when you start to
write:

```python
client.incrby("stock", 3)

with client.transaction(watch=["stock"], multi=False) as tx:
    if int(tx.kv_get("stock")) > 0:
        tx.multi()
        tx.decr("stock")
print(client.kv_get("stock"))
```

```text
b'2'
```

When somebody changed `stock` in between, nothing is done, and the block raises
`TransactionAbortedError`. Read again and repeat the block.

## Any other command

Every command has a method, with an example in its comment: `help(FlowClient.zadd)`. For an
option that a method does not have, or a command that is newer than this SDK, there is
`command`. It sends what you give it and returns what the server says:

```python
print(client.command("SET", "greeting", "hello", "EX", 60))
```

```text
b'OK'
```

`AsyncFlowClient` has all of these with `await`.

## Look after the store

| Call | What it does |
| --- | --- |
| `scan(cursor, "MATCH", "cache:*")` | Walks through the keys, a page at a time. |
| `keys("cache:*")` | All in one answer. Not on a large store. |
| `key_info(key)` | Type, size and time to live of one key. |
| `dbsize()`, `server_info()` | How many keys; memory, clients and version. |
| `cluster_health()`, `cluster_slots()` | How the members of a cluster are. |
| `flushdb()` | Removes **everything, the Flows too**. For tests. |

## See also

- [Queue workers](worker.md): for work that must be done.
- [Connect to a server](transports.md): users, TLS and pools.
- `examples/protocol_commands.py`: more of these in one program.
