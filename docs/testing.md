# Testing

Test in two layers. Most tests call your handler as an ordinary function, and need no server.
A few run a worker against a real one, to see that the states fit together. Before both,
`python -m ferricstore.check .` finds [mistakes in the states](check.md) without running anything.

## A handler by itself

A queue handler gets an object with `id` and `payload`. In a test any object will do:

```python
from types import SimpleNamespace

sent = []


def send_email(job):
    sent.append(job.payload["to"])


def test_send_email():
    send_email(SimpleNamespace(id="email-1", payload={"to": "ann@example.com"}))
    assert sent == ["ann@example.com"]


test_send_email()
```

A workflow handler says what happens next by what it returns. Compare that:

```python
from ferricstore import Transition, complete, transition


def check(ctx):
    if ctx.payload["total"] > 100:
        return transition("ask_manager")
    return complete(result="ok")


def test_large_orders_need_a_manager():
    outcome = check(SimpleNamespace(id="order-1", payload={"total": 140}))
    assert isinstance(outcome, Transition)
    assert outcome.to_state == "ask_manager"


test_large_orders_need_a_manager()
```

## With a real server

A test can start its own server: [an embedded node](embedded.md) is one small program, ready in
less than a second. This `conftest.py` starts one for the test run, and gives each test a
client:

<!-- not run: a file for pytest -->
```python
import os
import subprocess

import pytest

from ferricstore import JsonCodec, WorkflowClient


@pytest.fixture(scope="session")
def flow_server(tmp_path_factory):
    node = subprocess.Popen(
        [
            os.environ["FERRICSTORE_BINARY"],
            "--host=127.0.0.1",
            "--port=0",
            f"--data-dir={tmp_path_factory.mktemp('flows')}",
            "--stop-with-stdin=true",
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    ready = node.stdout.readline()  # READY port=54321 shards=8
    port = ready.split("port=")[1].split()[0]
    yield f"ferric://127.0.0.1:{port}"
    node.stdin.close()
    node.wait(timeout=30)


@pytest.fixture
def flows(flow_server):
    client = WorkflowClient.from_url(flow_server, codec=JsonCodec())
    yield client
    client.close()
```

A test then takes a Flow through all its states. `run_once` claims one batch, handles it and
returns, so nothing runs in the background:

```python
import uuid

from ferricstore import JsonCodec, WorkflowClient


def order_workflow(flows, type):
    orders = flows.workflow(type=type, initial_state="charge")

    @orders.state("charge")
    def charge(ctx):
        return transition("ship")

    @orders.state("ship")
    def ship(ctx):
        return complete(result={"sent": True})

    return orders


def test_an_order_is_shipped(flows):
    orders = order_workflow(flows, type=f"order-{uuid.uuid4()}")
    orders.start("order-1", payload={"total": 30}, partition_key="test")

    worker = orders.worker(partition_key="test", block_ms=1_000)
    worker.run_once()
    worker.run_once()

    assert flows.get("order-1", partition_key="test").state == "completed"


test_an_order_is_shipped(WorkflowClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec()))
```

- **Give each test its own names.** A new type, as above, or a new id: then tests do not see
  each other's Flows, and you need no cleaning up.
- `block_ms` lets the claim wait for a moment. A FerricStore server may take some milliseconds
  until a new Flow can be claimed.

## Errors, retries and crashes

Ask for the exception itself, so that a mistake in a handler fails the test at once:

```python
import pytest

from ferricstore import QueueClient, RetryPolicy

queue = QueueClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec())
mails = queue.queue(type="mail", retry_policy=RetryPolicy(max_retries=1, base_ms=0))
mails.install_policy()


def broken(job):
    raise ValueError("no such template")


mails.enqueue("mail-1", payload={})
with pytest.raises(ValueError, match="no such template"):
    mails.worker(exception_policy="raise", lease_ms=100, block_ms=1_000).run_once(broken)
```

That worker "died" and left the Flow claimed. The lease was 100 ms, so another worker gets the
same Flow. This is how to test a crash:

```python
rescuer = mails.worker(block_ms=1_000)
while queue.get("mail-1").state != "completed":
    rescuer.run_once(lambda job: print("again:", job.id))
```

```text
again: mail-1
```

To test what happens after some days, do not wait. Give `now_ms` to `claim_flows`, or see
[Schedules in tests](schedules.md#in-tests).

## Without any server

`FlowClient` takes any object with an `execute_command` method in place of a connection. Use it
to see which commands your code sends:

```python
from ferricstore import FlowClient


class FakeServer:
    def __init__(self):
        self.commands = []

    def execute_command(self, *command):
        self.commands.append(command)
        return b"OK"


server = FakeServer()
FlowClient(server).create("order-1", type="order")
print(server.commands[0][:4])
```

```text
('FLOW.CREATE', 'order-1', 'TYPE', 'order')
```

It proves only what you sent, not that the server would accept it. Prefer a real node.

## See also

- [Check a workflow](check.md): mistyped states, dead ends and forgotten returns, in CI too.
- [An embedded node](embedded.md): the binary, and its settings.
- [Local development](local-development.md): the tests of the SDK itself.
