# LangGraph and LangChain

A LangGraph agent stops when its process ends, and nobody starts it again. `LangGraphFlow` runs
it as a step of a [workflow](workflow.md): the server keeps the work, gives it to another worker
when one dies, tries again after an error, and lets it wait hours for a person.

| You want | Use |
| --- | --- |
| The agent as a step of a larger job, with retries | [`LangGraphFlow`](#run-a-graph-as-a-step-of-a-workflow) |
| A question to a person in the middle of a graph | [`interrupt_state`](#ask-a-person-and-go-on) |
| Mails and payments of a node made once, budgets | [`LangGraphFlowContext`](#use-the-flow-inside-a-node) |
| The steps that a graph has done, kept for the next attempt | [a checkpointer of LangGraph](#where-the-steps-of-a-graph-are-kept) |

Your nodes, tools and model calls run in your program.

```bash
pip install "ferricstore[langgraph]"
```

For LangChain's `create_agent` install `ferricstore[langchain]`. The extras need LangGraph 1.2
or newer. An agent of `create_agent` is a LangGraph graph, so all of this page counts for it too.

## Run a graph as a step of a workflow

`LangGraphFlow` makes a compiled graph the handler of a state:

```python
import operator
from typing import Annotated, TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph

from ferricstore import JsonCodec, WorkflowClient, complete, transition
from ferricstore.langgraph import LangGraphFlow


class Chat(TypedDict):
    messages: Annotated[list[str], operator.add]


def answer(state):
    return {"messages": [f"reply {len(state['messages'])}"]}  # call your model here


builder = StateGraph(Chat)
builder.add_node("answer", answer)
builder.add_edge(START, "answer")
builder.add_edge("answer", END)
graph = builder.compile(checkpointer=InMemorySaver())  # for a test: see below

flows = WorkflowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())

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

decide = LangGraphFlow(asking.compile(checkpointer=InMemorySaver()), interrupt_state="waiting")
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
tell = LangGraphFlow(builder.compile(checkpointer=InMemorySaver()))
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

## Where the steps of a graph are kept

After every step LangGraph stores the state of the graph with a *checkpointer*. The next attempt
reads it and goes on from there, so the checkpointer has to keep it where every worker finds it:

| Checkpointer | Keeps it | For |
| --- | --- | --- |
| `InMemorySaver`, comes with LangGraph | in the memory of this process | tests, and the examples on this page |
| `SqliteSaver`, from `langgraph-checkpoint-sqlite` | in a file | a small program on one machine |
| `PostgresSaver`, from `langgraph-checkpoint-postgres` | in PostgreSQL | workers on several machines |

With `InMemorySaver` an agent whose process died begins again, and one that waits for an answer
cannot go on in another process. The server keeps the Flow in all three cases: its state, its
attempts, and the payload that the graph began with.

## What to know

- **Checkpoints hold everything your agent saw:** prompts, answers, results of tools. Treat them
  as [sensitive data](security.md#sensitive-data).
- **A checkpoint does not make a tool safe to repeat.** A node that dies after it sent a mail
  runs again. Use an effect, or an idempotency key.

[`examples/langgraph_flow.py`](../examples/langgraph_flow.py) is a whole program.

## The checkpointer and store of this package

`FerricStoreSaver`, `FerricStoreStore` and their `Async` twins are **legacy**. They keep their data
with key-value commands, which `ferricstore2` does not have, also not an
[embedded node](embedded.md): the first call ends with `is not supported by this server`. They
stay in the package for programs that import them. Take a
[checkpointer of LangGraph](#where-the-steps-of-a-graph-are-kept) in their place, and one of its
stores for facts that several conversations share.
