<!-- examples run on: legacy -->
# LangGraph and LangChain

> **Deprecated legacy storage backend — not served by Rust `ferricstore2`.**
> `FerricStoreSaver`, `AsyncFerricStoreSaver`, `FerricStoreStore`, and `AsyncFerricStoreStore`
> rely on deprecated key-value commands that Rust `ferricstore2` (and an
> [embedded node](embedded.md)) does not serve. The workflow bridge classes (`LangGraphFlow`,
> `AsyncLangGraphFlow`) work with `ferricstore2` when paired with your own LangGraph
> checkpointer.

A LangGraph agent forgets everything when its process ends. With the legacy storage helpers on
this page, a key-value backend keeps its threads and memory, and `LangGraphFlow` runs an agent
as a step of a workflow that waits, retries, and asks a person.

| You want | Use |
| --- | --- |
| A conversation that goes on after a restart | [`FerricStoreSaver`](#keep-a-conversation), LangGraph's "checkpointer" |
| Facts that all conversations of a user share | [`FerricStoreStore`](#remember-facts-about-a-user), LangGraph's "store" |
| The agent as a step of a larger job, with retries | [`LangGraphFlow`](#run-a-graph-as-a-step-of-a-workflow) |
| A question to a person in the middle of a graph | [`interrupt_state`](#ask-a-person-and-go-on) |

Your nodes, tools and model calls run in your program. The server only keeps the state.

```bash
pip install "ferricstore[langgraph]"
```

For LangChain's `create_agent` install `ferricstore[langchain]`. The extras need LangGraph 1.2
or newer.

## Keep a conversation

Give the saver to `compile`. From then on LangGraph stores the state after every step, under
the `thread_id` that you choose:

```python
import operator
from typing import Annotated, TypedDict

from langgraph.graph import END, START, StateGraph

from ferricstore import FlowClient
from ferricstore.langgraph import FerricStoreSaver


class Chat(TypedDict):
    messages: Annotated[list[str], operator.add]


def answer(state):
    return {"messages": [f"reply {len(state['messages'])}"]}  # call your model here


builder = StateGraph(Chat)
builder.add_node("answer", answer)
builder.add_edge(START, "answer")
builder.add_edge("answer", END)

client = FlowClient.from_url("ferric://127.0.0.1:6388")
chat = builder.compile(checkpointer=FerricStoreSaver(client))

ann = {"configurable": {"thread_id": "chat-ann"}}
chat.invoke({"messages": ["hello"]}, ann)
print(chat.invoke({"messages": ["are you there?"]}, ann)["messages"])
```

```text
['hello', 'reply 1', 'are you there?', 'reply 3']
```

The second call knew the first one, and it could have run on another machine. Use a new
`thread_id` for each conversation, and never one for two users.

When a conversation is over, remove it. Checkpoints stay until you do:

```python
FerricStoreSaver(client).delete_thread("chat-ann")
print(chat.get_state(ann).values)
```

```text
{}
```

### In asyncio programs

Use the async client and saver with `ainvoke`:

```python
from ferricstore import AsyncFlowClient
from ferricstore.langgraph import AsyncFerricStoreSaver


async def main():
    client = AsyncFlowClient.from_url("ferric://127.0.0.1:6388")
    chat = builder.compile(checkpointer=AsyncFerricStoreSaver(client))
    ben = {"configurable": {"thread_id": "chat-ben"}}
    print((await chat.ainvoke({"messages": ["hi"]}, ben))["messages"])
    await client.close()


await main()
```

```text
['hi', 'reply 1']
```

`AsyncFerricStoreSaver` refuses the sync methods `invoke`, `get` and `put`. The sync saver works
with `ainvoke` too, from a thread.

## Remember facts about a user

The store is for what should outlive a conversation: a name, a preference, a past order. The
first argument is the *namespace*, the place where the facts of one user are:

```python
from ferricstore.langgraph import FerricStoreStore

memory = FerricStoreStore(client)
about_ann = ("users", "ann")

memory.put(about_ann, "food", {"likes": "pizza", "sure": 0.9})
memory.put(about_ann, "music", {"likes": "jazz", "sure": 0.4})

print(memory.get(about_ann, "food").value)
print([fact.key for fact in memory.search(about_ann, filter={"sure": {"$gte": 0.8}})])
```

```text
{'likes': 'pizza', 'sure': 0.9}
['food']
```

Give it to the graph with `builder.compile(checkpointer=..., store=memory)`. Put the user's
id, and the tenant's, into the namespace: then nobody reads the facts of somebody else.

What it does not do yet: search by meaning (`query=` and `index=` are ignored) and forget by
itself (`ttl=` raises `NotImplementedError`). `AsyncFerricStoreStore` has the same calls with
`await`: `aget`, `aput`, `asearch`, `adelete`.

## LangChain agents

An agent of `create_agent` is a LangGraph graph, so it takes the same two:

<!-- not run: needs a model and its key -->
```python
from langchain.agents import create_agent
from langchain.tools import ToolRuntime, tool


@tool
def remember_name(user_id: str, name: str, runtime: ToolRuntime) -> str:
    """Remember the user's name."""
    if runtime.store is not None:
        runtime.store.put(("users", user_id), "name", {"name": name})
    return "saved"


agent = create_agent(
    model="openai:gpt-5.4",
    tools=[remember_name],
    checkpointer=FerricStoreSaver(client),
    store=memory,
)
agent.invoke(
    {"messages": [{"role": "user", "content": "My name is Ann."}]},
    {"configurable": {"thread_id": "chat-ann"}},
)
```

## Run a graph as a step of a workflow

A graph by itself does not start again when its process dies. A workflow does. `LangGraphFlow`
makes a compiled graph the handler of a state:

```python
from ferricstore import JsonCodec, WorkflowClient, complete, transition
from ferricstore.langgraph import LangGraphFlow

flows = WorkflowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
graph = builder.compile(checkpointer=FerricStoreSaver(flows.flow))

replies = flows.workflow(type="reply", initial_state="think")
think = LangGraphFlow(graph, on_complete=lambda run, ctx: transition("send"))


@replies.state("think")
def run_graph(ctx):
    return think(ctx)


@replies.state("send")
def send(ctx):
    print("mail sent")
    return complete()


replies.start("reply-1", payload={"messages": ["where is my parcel?"]})
worker = replies.worker(block_ms=1_000)
while flows.get("reply-1").state != "completed":
    worker.run_once()
```

```text
mail sent
```

- The payload of the Flow is the input of the graph. `input_factory` makes another one.
- Without `on_complete` the Flow is completed with the graph's output as its result. That must
  be something your codec can write: LangChain messages are not JSON, so take the text out.
- An error in the graph means another attempt, as the state's [retry policy](retry.md) says.
  The next attempt goes on from the last checkpoint and does not begin again.
  `recover_existing=False` begins again each time.
- The `thread_id` is made from the type, partition and id of the Flow. `thread_id=lambda ctx:
  ...` chooses another.
- The graph may take as long as it needs: the worker renews the
  [lease](worker.md#long-work) of the Flow until it is done.

`AsyncLangGraphFlow` is the same for `AsyncWorkflowClient`: `return await think(ctx)`.

## Ask a person, and go on

A node can stop with `interrupt(question)`. `interrupt_state` lets the Flow wait in that state,
without a worker, until a [signal](signals.md) brings the answer:

```python
from langgraph.types import interrupt


class Refund(TypedDict):
    euro: int
    approved: bool


def ask(state):
    return {"approved": interrupt(f"refund {state['euro']} euro?")}


asking = StateGraph(Refund)
asking.add_node("ask", ask)
asking.add_edge(START, "ask")
asking.add_edge("ask", END)

decide = LangGraphFlow(
    asking.compile(checkpointer=FerricStoreSaver(flows.flow)), interrupt_state="waiting"
)
refunds = flows.workflow(type="refund", initial_state="decide")


@refunds.state("decide")
def start_graph(ctx):
    return decide(ctx)


@refunds.state("decided", claim_values=["answer"])
def go_on(ctx):
    return decide.resume(ctx, ctx.value("answer"))


refunds.start("refund-1", payload={"euro": 140})
worker = refunds.worker(block_ms=1_000)
while flows.get("refund-1").state != "waiting":
    worker.run_once()

# Later, when the manager clicks:
refunds.signal(
    "refund-1",
    signal="answered",
    if_state="waiting",
    transition_to="decided",
    values={"answer": True},
)
while flows.get("refund-1").state != "completed":
    worker.run_once()

refund = flows.get("refund-1", payload=True).result
print(refund["approved"], refund["euro"])
```

```text
True 140
```

To keep the question for your screen, give `on_interrupt=lambda run, ctx:
transition("waiting", values={"question": run.interrupt_values[0]})` in place of
`interrupt_state`. Without either, a graph that asks ends the Flow as `failed`.

## Use the Flow inside a node

A tool that sends a mail or spends money can use the Flow's [effects and
budgets](governance.md). Compile the graph with `LangGraphFlowContext`, and the node finds the
handler's context in its runtime:

```python
from langgraph.runtime import Runtime

from ferricstore.langgraph import LangGraphFlowContext


def notify(state, runtime: Runtime[LangGraphFlowContext]):
    ctx = runtime.context.flow

    @ctx.effect("mail", "mail.send", idempotency_key=f"{ctx.id}:mail")
    def send_mail():
        print("one mail for", ctx.id)
        return "sent"

    send_mail()
    return {"approved": True}


builder = StateGraph(Refund, context_schema=LangGraphFlowContext)
builder.add_node("notify", notify)
builder.add_edge(START, "notify")
builder.add_edge("notify", END)

notices = flows.workflow(type="notice", initial_state="notify")
tell = LangGraphFlow(builder.compile(checkpointer=FerricStoreSaver(flows.flow)))
notices.state("notify")(lambda ctx: tell(ctx))

notices.start("notice-1", payload={"euro": 5, "approved": False})
worker = notices.worker(block_ms=1_000)
while flows.get("notice-1").state != "completed":
    worker.run_once()
```

```text
one mail for notice-1
```

The context belongs to the handler that runs now. Do not keep it in the graph's state.

## What to know

- **Checkpoints hold everything your agent saw:** prompts, answers, results of tools. Treat them
  as [sensitive data](security.md#sensitive-data).
- **A checkpoint does not make a tool safe to repeat.** A node that dies after it sent a mail
  runs again. Use an effect, or an idempotency key.
- **Several applications on one server** need a prefix each:
  `FerricStoreSaver(client, key_prefix="support:checkpoints")`. It is `langgraph:checkpoint`
  otherwise, and `langgraph:store` for the store.
- **Only whole threads can be deleted.** Copying a thread, deleting single runs and thinning out
  old checkpoints are not there yet.
- Writes to one thread wait for each other, across all processes. Reads do not wait.

There are programs to run in [`examples/`](../examples): `langgraph_checkpoint.py` and
`langgraph_flow.py`.
