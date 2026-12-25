# Schedules

A schedule starts work by itself: a report every weekday at nine, a look into a mailbox
every minute, a reminder next Tuesday. The server keeps the schedule and makes a Flow each
time it is due, and your workers do that Flow like any other. So it goes on when your
programs restart, and it runs once however many machines you have. Use it in place of cron
on a machine that nobody remembers.

For one piece of work at a later time you need no schedule: give the Flow a `run_at_ms`.

## Every weekday at nine

```python
from ferricstore import JsonCodec, QueueClient

client = QueueClient.from_url("ferric://127.0.0.1:6388")

schedule = client.schedule_create(
    "daily-report",
    cron="0 9 * * MON-FRI",
    timezone="Europe/Rome",
    target={"type": "report", "payload": "sales"},
    overwrite=True,
)
print(schedule.state, schedule.kind)
```

```text
active cron
```

`cron` has five fields: minute, hour, day of the month, month and day of the week. The
hours are those of `timezone` and follow summer time; without it they are UTC.
`overwrite=True` replaces the schedule of that name, so a program can send its schedules
each time it is deployed.

Do not wait until nine to see whether it works. `schedule_fire` makes the Flow now, and a
worker finds it:

```python
print(client.schedule_fire("daily-report").fired)

reports = client.queue(type="report")
worker = reports.worker(block_ms=1_000)
worker.run_once(lambda job: print("writing the", job.payload.decode(), "report"))
```

```text
1
writing the sales report
```

## Ways to say when

Give exactly one of these:

| Argument | When it runs |
| --- | --- |
| `cron="*/15 * * * *"` | at the times that fit, here every quarter of an hour |
| `every_ms=60_000` | again and again, with this much time between, from now or from `start_at_ms` |
| `delay_ms=3_600_000` | once, this long from now |
| `at_ms=...` | once, at this time, in milliseconds since 1970 |

`end_at_ms` and `max_fires` end a schedule that repeats.

## The Flow it makes

`target` describes the Flow, with the names that `create` uses:

| Field | What it is |
| --- | --- |
| `type` | The Flow's type. Required. |
| `state` | Its first state. `queued` when left out. |
| `payload`, `values` | Its input, up to 8 KiB together. For more, store a [shared value](data.md#one-value-for-many-flows) and give `payload_ref`. |
| `partition_key`, `priority`, `correlation_id` | As in `create`. |
| `id_prefix` | How the ids of the Flows begin. The schedule's own id when left out. |
| `id` | The Flow's id, for a schedule that runs once. |

The payload is sent as you write it and does not go through the client's codec. With a
JSON codec, write the JSON yourself:

```python
import json

orders = QueueClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
orders.schedule_create(
    "stock-check",
    every_ms=60_000,
    overlap_policy="skip",
    target={"type": "stock", "payload": json.dumps({"warehouse": 3})},
)
orders.schedule_fire("stock-check")
worker = orders.queue(type="stock").worker(block_ms=2_000)
worker.run_once(lambda job: print(job.payload["warehouse"]))
```

```text
3
```

## When the last one is still running

A look into a mailbox takes longer than a minute, and the next one is due.
`overlap_policy` says what happens:

| `overlap_policy` | What it does |
| --- | --- |
| `"allow"` | Makes the next Flow all the same. The default. |
| `"skip"` | Leaves this time out. |
| `"queue_after_previous"` | Makes it once the last one has ended. |
| `"fail_schedule"` | Stops the schedule in the state `failed`, for a person to look at. |

When the server was down, a schedule with `every_ms` makes one Flow for all the times it
missed.

## Look at schedules, pause and end them

```python
for schedule in client.schedule_list(state="all"):
    print(schedule.id, schedule.state, schedule.fire_count)

print(client.schedule_pause("daily-report").state)
print(client.schedule_resume("daily-report").state)
client.schedule_delete("daily-report")
```

```text
...
paused
active
```

`schedule_get(id)` reads one. `next_run_at_ms` is when it is next due, `last_target_id`
names the last Flow it made, and `skipped_count` says how many times were left out. A
schedule that has ended can still be read for a while.

## In tests

The server looks for due schedules all the time, so a test only has to use
`schedule_fire`. `schedule_fire_due` asks for that look at once.
