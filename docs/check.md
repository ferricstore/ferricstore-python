# Check a Workflow

A state name with a typing mistake, a forgotten `return`, a step to a state without a handler:
such mistakes show only when a Flow gets there, and then it stands still or ends too early.
`python -m ferricstore.check` finds them before you run anything:

```bash
python -m ferricstore.check .
```

It reads your code. It never runs it, imports nothing of yours, and needs no server. It comes
with the package and uses only Python's own library.

## An example

This workflow has two mistakes:

<!-- not run: it has mistakes on purpose -->
```python
from ferricstore import WorkflowClient, complete, transition

flows = WorkflowClient.from_url("ferric://127.0.0.1:6388")
orders = flows.workflow(type="order", initial_state="charge")


@orders.state("charge")
def charge(ctx):
    transition("pack")


@orders.state("pack")
def pack(ctx):
    return transition("shipp")


@orders.state("ship")
def ship(ctx):
    return complete()
```

The checker says:

```text
order (orders.py:4)
  charge -> completed
  pack -> shipp  (never reached)
  shipp  (no handler: nothing here moves it on)
  ship -> completed  (never reached)

orders.py:9: error FLOW006: "charge" builds transition("pack") but does not return it
  why: only what a handler returns counts, and one that returns nothing completes the Flow
  fix: return transition("pack")

orders.py:14: error FLOW001: "pack" goes to "shipp", which has no handler
  why: no worker takes a Flow in this state, so it stays there
  fix: write "ship" if that is what you mean, or add a handler for it. If the Flow waits there on purpose, for a signal or another program, add no handler, which would end the wait: mark the line with # flow: external

1 workflow, 2 errors, 0 warnings, 0 recommendations, 0 suppressed, 0 not checked
```

**Read the first part too.** It shows each state and what can follow it. Compare it with what
you want the workflow to do: that a refund is missing is something only you can see.

Give it the whole project, and not only the files you changed. A handler or a signal in a file
that it does not see is missing for it.

## What it tells

An **error** can be shown from the code. A **warning** may be right: look at it and decide. When
some of the code cannot be read, an error becomes a warning. A **recommendation** is about work
that is [not safe to run twice](#work-that-may-run-twice). It is advice, and never fails a run.

| Code | It means | What to do |
| --- | --- | --- |
| FLOW001 | A Flow goes to a state without a handler, or to one that only the server may put it in, such as `completed`. | Correct the name, add the handler, or return `complete()`. When the state [waits](#states-that-wait), say so. |
| FLOW002 | New Flows start in a state without a handler. It points at the workflow, or at the call that starts them, such as `client.create(..., state="chrage")` in another program. Without `initial_state` they start in `queued`, and [children](children.md) always do. | Correct the state, or add the handler. |
| FLOW003 | The Flow goes round for ever: nothing on the way completes or fails it. An error when it never waits, and a warning when it does, because a subscription may be made like this. | Return `complete()` or `fail(...)` at some point. |
| FLOW004 | A warning: no Flow comes to this state, or its handler never runs because it has a name such as `cancelled`, where only the server puts a Flow. | Go to it from another state, or change the name. Keep it as long as [older Flows](workflow.md#change-a-workflow-that-is-running) may be in it. |
| FLOW005 | A warning: the name of the next state is computed, so it cannot be checked. | Write the names out, with an `if` for each. |
| FLOW006 | A handler builds `transition(...)` or another outcome, or calls a function that does, and does not return it. A warning when it called a function and returns something else later. | Put `return` before it. A handler that returns nothing completes the Flow. |
| FLOW101 | A recommendation: a call that does something each time, such as `requests.post`, without an idempotency key. | Pass `f"{ctx.id}:<state>"` as the key. When the service takes none, make the call with [`ctx.effect`](governance.md#effects). |
| FLOW102 | A recommendation: an idempotency key made with `uuid4()`, `random`, `time.time()`, `datetime.now()` or the like. A second run sends another key, so the call counts as a new one. | Build it from `ctx.id`, so that a second run sends the same key. |
| FLOW103 | A recommendation: SQL that changes a number by an amount, such as `x = x + 1`. For an `INSERT` without a conflict clause it is a question: a unique constraint may protect it, and the checker does not see your tables. | [Save a key](#a-change-in-a-database) in the same transaction as the change. |
| FLOW000 | A warning: a `# flow:` comment that does nothing. | Write it as shown below. |

It follows `transition`, `ctx.step`, `ctx.advance`, `ctx.wait_for_children`, signals,
`exhausted_to` of a retry policy, and functions of your own that a handler calls, also those in
a table such as `RULES[kind]`. Names of states may be constants, enums, or in a table
such as `NEXT[answer]`. It knows workflows made with `client.workflow(...)` and with a class,
sync and async, and handlers in other files, also those that a function such as
`register(orders)` adds.

## Work that may run twice

A worker can stop after a handler charged a card and before the Flow moved on. The handler then
runs again. FLOW101, FLOW102 and FLOW103 show places where the second run does the work again.

The key is what makes the second run harmless, so it has to be right for the place:

- **The same on each run.** `ctx.id` and the name of the state are. `ctx.attempts`, the time and
  the lease are not.
- **Another one for each piece of work.** Two calls in one state need two keys. In a loop, add
  the id of the item.
- **With the round, when a Flow comes to a state again on purpose**, such as each month. Count
  the rounds in a value, `transition("bill", values={"round": n + 1})`, and add it to the key.
  Without it, the second month is taken for a repeat and is not billed.
- **With `ctx.partition_key`, when you use partitions.** Two of them can have a Flow with the
  same id.

The `fix:` line says which of these count at that place.

### A change in a database

Save the key in the same transaction as the change, in a column where it is unique. Make the
change only when the key was new. Here the handler fails after its change and runs again:

```python
import sqlite3

from ferricstore import JsonCodec, RetryPolicy, WorkflowClient, complete

shop = sqlite3.connect(":memory:", check_same_thread=False)
shop.execute("CREATE TABLE stock (item TEXT PRIMARY KEY, amount INTEGER)")
shop.execute("CREATE TABLE done (key TEXT PRIMARY KEY)")
shop.execute("INSERT INTO stock VALUES ('cup', 10)")
shop.commit()

flows = WorkflowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
packing = flows.workflow(
    type="packing", initial_state="pack", retry_policy=RetryPolicy(base_ms=1, max_ms=1)
)
runs = []


@packing.state("pack")
def pack(ctx):
    runs.append(ctx.id)
    with shop:  # One transaction: the key and the change are saved together, or neither is.
        saved = shop.execute(
            "INSERT INTO done VALUES (?) ON CONFLICT DO NOTHING", (f"{ctx.id}:pack",)
        )
        if saved.rowcount == 1:
            shop.execute("UPDATE stock SET amount = amount - 1 WHERE item = 'cup'")
    if len(runs) == 1:
        raise ConnectionError("lost before the Flow moved on")
    return complete()


packing.start("order-7", payload={})
worker = packing.worker(block_ms=1_000)
while flows.get("order-7").state != "completed":
    worker.run_once()

print("runs:", len(runs))
print("cups:", shop.execute("SELECT amount FROM stock").fetchone()[0])
```

```text
runs: 2
cups: 9
```

Two transactions would not do: a worker that stops between them has saved the key and not made
the change, or the other way round.

### What it knows

**Calls.** The list is short, so that you can trust what is on it: `POST` and `PATCH` with
`requests`, `httpx`, `aiohttp` and `urllib`; `create` of `stripe`; mail with `smtplib`,
`aiosmtplib`, SES of `boto3`, `sendgrid`, `resend` and `send_mail` of Django; messages and calls
with `twilio`; `chat_postMessage` of `slack_sdk`. A function of your own counts when it makes
such a call and has an argument such as `idempotency_key=None` that you do not give.

**SQL** that is written out in the call or in a constant, for `execute`, `executemany`,
`fetchrow` and the like. An f-string or an ORM such as `row.total += 1` is not read.

It says nothing about calls made with `ctx.effect(...).call(...)` or `@ctx.effect(...)`, because
they are not made twice. `with ctx.effect(...)` is different: it writes the call down, but its
body runs each time. What `ctx.step(run=...)` runs is checked as well: its result is stored after
it ran, and a worker can stop in between.

## States that wait

A Flow that [waits for a person or another system](workflow.md#wait-for-a-person-or-another-system)
is in a state without a handler, and that is right. When the signal that moves it on is among
the files, the checker sees it. When another program sends it, mark the line:

<!-- not run: a part of a handler -->
```python
return transition("waiting_for_bank")  # flow: external
```

Do not add a handler to such a state to silence the message. A worker would take the Flow at
once, and nobody would be waited for. `--external waiting_for_bank` does the same as the
comment, for one run.

A wait [with a time limit](signals.md#wait-but-not-for-ever) is different: there the state has
a handler, and the Flow goes to it with `run_at_ms`. The handler runs when the time has come,
unless a signal moves the Flow before:

<!-- not run: a part of a workflow -->
```python
import time

from ferricstore import fail


@orders.state("ask")
def ask(ctx):
    in_a_week = int(time.time() * 1000) + 7 * 24 * 60 * 60 * 1000
    return transition("waiting_for_buyer", run_at_ms=in_a_week)


@orders.state("waiting_for_buyer")
def nobody_answered(ctx):
    return fail(error="no answer in a week")
```

## Keep a message quiet

<!-- not run: a part of a handler -->
```python
return transition("bill", run_at_ms=next_month)  # flow: ignore FLOW003 until it is cancelled
```

The comment names the rules, and counts for its line only. `# flow: ignore FLOW103 id is unique`
says that a table protects itself. The last line of the output says how
many messages were kept quiet. For FLOW002, FLOW003 and FLOW004 it belongs on the line that the
message points to: the one of the workflow, of the handler, or of the call that starts the Flow.

## In CI

The exit code is 0 without errors, 1 with errors, and 2 when a path is missing or a file is not
Python. Warnings and recommendations do not fail the run.

```yaml
- run: pip install ferricstore
- run: python -m ferricstore.check .
```

`--json` writes `workflows`, `errors`, `suppressed` and `not_checked` as numbers, `diagnostics`
as a list with `code`, `severity` (`error`, `warning` or `recommendation`), `file`, `line`,
`workflow`, `state`, `message`, `why` and `fix`, `unread` as a list with the `file` and `line` of each place that is not checked and `what`
is there, and `graph` with the states of each workflow.

## With an AI that writes code

An AI does not know of this command unless you tell it. Put this in the `AGENTS.md` or
`CLAUDE.md` of your project:

```markdown
## FerricStore workflows

After each change to a workflow, run `python -m ferricstore.check .` on the whole project.

1. Compare the states it prints with what the workflow has to do. Look for a step that is missing.
2. Correct each error as its `fix:` line says, and look at each warning. Look at each
   recommendation too: a second run of the handler must not do the work twice. Do what `fix:`
   says when it fits the place. A key that is the same for two payments loses the second one.
3. A state that waits for a signal or a person has no handler. Mark it `# flow: external`. Only
   when the wait has a time limit, go there with `run_at_ms` and write a handler for what happens
   when the time is over. This needs no second workflow.
4. When you add `# flow: ignore`, write the reason in the comment and tell me.
5. No errors means that the states fit together. It does not mean that the code is right: run
   the tests as well.
```

## What it cannot tell

- **Whether a step can run twice without harm.** It recommends a key where it knows the call.
  It does not know every service, does not see your tables, and does not look at the handlers of
  a [queue](worker.md). No recommendations does not mean that a second run is safe. Give every
  outside service an [idempotency key](production.md#make-every-step-safe-to-repeat).
- **Whether a key is the right one.** It sees that a call gets a key and that the key stays the
  same, not that it belongs to this piece of work.
- **Whether the workflow does the right thing.** It knows the way from state to state, not what
  you want.
- **What is decided while the code runs.** It lists the places where it could not read on under
  `not checked`, such as a computed name or a function in another package, and shows a `?` as the
  way on. These are not mistakes: look at them yourself.
- It follows both sides of every `if`, so it may show a way that never happens.

## See also

- [Workflows](workflow.md): states, steps and waits.
- [Testing](testing.md): run a workflow against a real server.
- [Troubleshooting](troubleshooting.md): when a Flow stands still already.
