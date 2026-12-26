# Children

Some work splits into parts that can be done at the same time: a photo in three sizes,
a parcel for each warehouse, a film in scenes. A Flow can start a **child** for each
part and wait. Any number of workers do the children, and when all are done the parent
goes on by itself and reads their results. While it waits it holds no worker.

## Start children and wait

The handler of the parent calls `ctx.wait_for_children` and returns nothing after it.
One write starts all the children and moves the parent to `wait_state`:

```python
from ferricstore import ChildSpec, JsonCodec, WorkflowClient, complete

flows = WorkflowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
photos = flows.workflow(type="photo", initial_state="split")
resizes = flows.workflow(type="resize")


@photos.state("split")
def split(ctx):
    ctx.wait_for_children(
        [
            ChildSpec(f"{ctx.id}:{size}", "resize", payload={"file": ctx.payload, "size": size})
            for size in ("small", "medium", "large")
        ],
        wait_state="resizing",
        success="publish",
        failure="give_up",
    )


@resizes.state("queued")
def resize(ctx):
    return complete(result=f"{ctx.payload['size']}-{ctx.payload['file']}")


@photos.state("publish")
def publish(ctx):
    group = ctx.flow.child_results()
    print("publishing", sorted(child.result for child in group.children))
    return complete()


@photos.state("give_up")
def give_up(ctx):
    group = ctx.flow.child_results()
    print("failed:", [child.id for child in group.children if child.status == "failed"])
    return complete()


photos.start("photo-1", payload="cat.jpg")

workers = [photos.worker(), resizes.worker()]
while flows.get("photo-1").state != "completed":
    for worker in workers:
        worker.run_once()
```

```text
publishing ['large-cat.jpg', 'medium-cat.jpg', 'small-cat.jpg']
```

`wait_state` needs no handler: nobody works on the parent while it waits.

**A child always starts in the state `queued`**, so its workflow needs a handler for
`queued`. An `initial_state` counts only for Flows that `start()` makes.

Children are Flows like any other, with their own workers, retries and history. Make their
ids from the parent's, as here. If the handler runs a second time, it then names the same
children, and they are not started twice.

A parent can have up to 100,000 children.

## When does the parent go on?

| Setting | What it does |
| --- | --- |
| `wait="all"` | The parent goes on when every child has ended. The default. |
| `wait="any"` | It goes on with the first child that works, for example the first of three services that answers. |
| `on_child_failed="fail_parent"` | The first child that fails or is cancelled sends the parent to `failure`. The default. |
| `on_child_failed="ignore"` | The parent waits for the others and goes to `success`. The handler there looks at what failed. |
| `on_parent_closed="cancel_children"` | When the parent ends, or goes on early, the children that still run are cancelled. The default. |
| `on_parent_closed="abandon_children"` | They go on by themselves. |
| `max_active_ms` | Give up on a child this long after it was made. |

A child that fails is first tried again, as its own type's
[retry policy](retry.md) says. Only when that is used up does it count as failed.

## Read the results

`ctx.flow.child_results(group_id)` reads all children in one go:

```python
group = flows.child_results("photo-1")

print(group.resolved, group.summary.completed, "of", group.summary.total)
for child in group.children:
    print(child.id, child.status, child.result)
```

```text
success 3 of 3
photo-1:large completed large-cat.jpg
photo-1:medium completed medium-cat.jpg
photo-1:small completed small-cat.jpg
```

`resolved` is `"success"` or `"failure"` once the parent has moved on, and `None` before.
A failed child has its `error` in place of a result.

A parent can wait more than once. Give each round of children its own `group_id`, and
read each with that name.

## Children live in the parent's partition

The server keeps a family together, in the partition of the parent. So leave the
partition of a `ChildSpec` out. A child with another partition is refused with `CROSSSLOT
Flow dependency keys must hash to the same shard`, except for the few names that happen
to be stored in the same place.

A child of a parent without a partition is found by its workers and by
`ctx.flow.child_results`, but not by `flows.get(child_id)` or a signal: for those you need
the partition. When something outside has to reach the children, give the parent a
partition that you know.

When the parent has a partition, the workers of the children have to claim it too, or
`"ANY"`:

```python
photos.start("photo-2", partition_key="album-7", payload="dog.jpg")

workers = [photos.worker(partition_key="ANY"), resizes.worker(partition_key="ANY")]
while flows.get("photo-2", partition_key="album-7").state != "completed":
    for worker in workers:
        worker.run_once()

print(flows.get("photo-2:small", partition_key="album-7").partition_key)
```

```text
publishing ['large-dog.jpg', 'medium-dog.jpg', 'small-dog.jpg']
album-7
```

Work that must run in partitions of its own, such as one for each device, is not made of
children. Start those Flows by themselves with a common `correlation_id`, and
[query](queries.md) by it.

## Without a workflow

In a loop of your own, `client.spawn_children` does the same with the tokens of the
claim. It needs the states and the partition spelled out:

```python
from ferricstore import FlowClient

client = FlowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
client.create("order-1", type="order", partition_key="shop")

[order] = client.claim_flows("order", worker="w1", partition_key="shop", block_ms=1_000)
client.spawn_children(
    order.id,
    [ChildSpec("order-1:books", "parcel"), ChildSpec("order-1:lamp", "parcel")],
    partition_key=order.partition_key,
    lease_token=order.lease_token,
    fencing_token=order.fencing_token,
    group_id="parcels",
    from_state="running",
    wait_state="packing",
    success="packed",
    failure="needs_help",
)
print(client.get("order-1", partition_key="shop").state)
```

```text
packing
```

In a workflow use `ctx.wait_for_children`. A handler that calls `ctx.flow.spawn_children`
and then returns a transition can come too late: fast children may have moved the parent
on already.

## Needs

FerricStore 0.11.19 or newer, or ferricstore2. On an older server the parent does not go
on when its children are done.

There is a program to run in
[`examples/fanout_workflow.py`](../examples/fanout_workflow.py).
