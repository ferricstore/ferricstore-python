# History: what happened, and going back

"Why did this order take four hours?" The server writes down every step of a Flow: created,
claimed by whom, moved, tried again and with which error, signalled, ended. You read that
to find out what happened. You also need it to go back: to run a failed Flow again from an
earlier point, or to try another way from there with copies.

## Read what happened

```python
from ferricstore import FlowClient

client = FlowClient.from_url("ferric://127.0.0.1:6388")
client.create("invoice-7", type="invoice", payload="30 lamps")


def work_once(outcome):
    [job] = client.claim_flows("invoice", worker="w1", block_ms=5_000)
    lease = {
        "lease_token": job.lease_token,
        "fencing_token": job.fencing_token,
        "partition_key": job.partition_key,
    }
    if outcome == "retry":
        client.retry(job.id, error="printer is offline", run_at_ms=0, **lease)
    else:
        client.fail(job.id, error="font is missing", **lease)


work_once("retry")
work_once("fail")

for event_id, fields in client.history("invoice-7"):
    print(fields[b"event"].decode(), "->", fields[b"state"].decode())
```

```text
created -> queued
claimed -> running
retry -> queued
claimed -> running
failed -> failed
```

Each event is a pair: its id and a dict of facts. Keys and values are `bytes`, also the
numbers. The id begins with the time in milliseconds since 1970, so this is how long the
Flow has taken:

```python
events = client.history("invoice-7")
started, ended = (int(event_id.split(b"-")[0]) for event_id in (events[0][0], events[-1][0]))
print(0 <= ended - started < 60_000)
```

```text
True
```

Without arguments you get the newest 100 events, the oldest of them first. To get less, or
more:

| Argument | What it does |
| --- | --- |
| `count` | At most this many, up to 10,000. |
| `rev=True` | The newest first. |
| `event="retry"` | Only one kind of event. |
| `worker="w1"` | Only what this worker did. |
| `from_ms`, `to_ms` | Only between two times. |
| `values=True` | Adds the payload, result and error of each event. |

```python
[(_, last)] = client.history("invoice-7", rev=True, count=1, values=True)
print(last[b"error"].decode())
```

```text
font is missing
```

- The history belongs to one Flow. For "which orders failed today" see
  [Find Flows](queries.md).
- A Flow keeps its last 100,000 events, and goes away with all of them when its retention
  is over: 7 days after it ended, unless you set another time.
- Do not build your handler on the history. What a later step needs belongs into
  [named values](data.md).
- To read only chosen fields, page by page, `client.query` can ask `FROM events`. The older
  `flow_history` works on FerricStore only.

## Go back

You have fixed the bug that broke the invoice. `rewind` puts the Flow back to where it was
at an event: the state and the payload it had then. A worker takes it as if it were new:

```python
[(created, _), *_] = client.history("invoice-7")
client.rewind("invoice-7", to_event=created, expect_state="failed", reason="font added")

[job] = client.claim_due("invoice", worker="w2", block_ms=5_000)
print(job.run_state, job.payload.decode())
```

```text
queued 30 lamps
```

- `expect_state` makes sure that nobody has changed the Flow in the meantime.
- The history stays, and gets one more event with the `reason`.
  Rewind reason persistence requires FerricStore OSS 0.11.19 or newer, or ferricstore2.
- It is refused while a worker holds the Flow, and for a Flow with children or a parent.
- What your handlers did in the outside world is not undone. A payment that was made is
  still made: see [effects](governance.md#effects).

To start again everything that failed last night, take the ids from a query:

```python
def run_again(type, partition_key, since_ms):
    failed = client.failures(type, partition_key=partition_key, from_ms=since_ms)
    for flow in failed:
        [(created, _), *_] = client.history(flow.id, partition_key=partition_key)
        client.rewind(flow.id, partition_key=partition_key, to_event=created, expect_state="failed")
    return len(failed)
```

`failures` returns at most 100 Flows. Call the function until it returns 0.

## Try another way with copies

Your assistant gave a poor answer. Would another prompt have done better? `fork` makes
copies of the Flow as it was at an event, and leaves the Flow itself alone. So you compare
two ways from the same starting point, on real cases:

<!-- needs: FerricStore 0.12.25 -->
```python
client.create("chat-1", type="agent", state="answer", payload="Where is my order?")
[(asked, _)] = client.history("chat-1")

for arm in ("short", "friendly"):
    client.fork("chat-1", to_event=asked, group="tone", arm=arm, count=2)

for copy in client.claim_due("agent", worker="bench", limit=2, fork=("tone", "short")):
    client.complete(
        copy.id,
        result="It arrives today.",
        lease_token=copy.lease_token,
        fencing_token=copy.fencing_token,
        partition_key=copy.partition_key,
    )

for arm, copies in sorted(client.fork_get("tone")["arms"].items()):
    print(arm, copies["counts"])

client.fork_cancel("tone")
```

```text
friendly {'answer': 2}
short {'completed': 2}
```

- A **group** is one experiment, and an **arm** is one way you try in it.
- Ordinary workers never see the copies. A claim gets them only with
  `fork=(group, arm)`, and the type of the original.
- The copies do what your handler does, also in the outside world. Do not send real
  e-mails from them.
- They go away after 7 days, or `ttl_ms`. `fork_cancel` ends those that are not done.
- Forks need FerricStore 0.12.25 or newer, or ferricstore2.

## See also

- [Retries and errors](retry.md): what happens before a Flow fails.
- [Find Flows](queries.md): many Flows at once.
- [Troubleshooting](troubleshooting.md): a Flow that does not move.
