<!-- examples run on: ferricstore2 -->
# An embedded node

A desktop application, a command-line tool or a small service needs durable jobs too, and
nobody wants to install a server for it. `ferricstore2` can run as a **child process** of
your program: one binary, one directory with the data, and it stops when your program
stops. Tests like it for the same reason.

Your code uses the same clients as with a server. To move to a server later, change the
address.

It serves Flows: queues, workflows, queries, schedules and governance. It has no
[key-value commands](key-value.md), Pub/Sub or transactions.

## Get the binary

Take it from the
[releases](https://github.com/ferricstore/ferricstore2/blob/main/docs/quickstart.md#1-start-a-node)
and put it beside your program. There are builds for Linux and macOS, x64 and arm64. This
SDK does not start a node for you, but it takes few lines:

## Start and stop it

```python
import os
import subprocess
import tempfile
from contextlib import closing, contextmanager

from ferricstore import QueueClient

BINARY = os.environ.get("FERRICSTORE_BINARY", "ferricstore2")


@contextmanager
def flow_node(data_dir):
    """Run ferricstore2 while the block runs, and yield its address."""
    node = subprocess.Popen(
        [
            *(BINARY, "--host", "127.0.0.1", "--port", "0"),
            *("--data-dir", str(data_dir), "--stop-with-stdin", "true"),
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        ready = dict(part.split("=") for part in node.stdout.readline().split()[1:])
        if "port" not in ready:
            raise RuntimeError("ferricstore2 did not start; its messages say why")
        yield f"ferric://127.0.0.1:{ready['port']}"
    finally:
        node.stdin.close()
        node.wait(timeout=30)


data_dir = tempfile.mkdtemp()  # your program takes a directory that it keeps

with flow_node(data_dir) as address, closing(QueueClient.from_url(address)) as client:
    exports = client.queue(type="export")
    exports.enqueue("export-1", payload="march.csv")
    exports.worker().run_once(lambda job: print("exporting", job.payload.decode()))
```

```text
exporting march.csv
```

| Part | Why |
| --- | --- |
| `--host 127.0.0.1` | Only this machine reaches the node. |
| `--port 0` | The system picks a free port. Two programs never collide. |
| `--data-dir` | Where the Flows are kept, also between two runs. One node for each directory: a second one ends with an error. |
| `--stop-with-stdin true` | The node ends when its input closes, so it never outlives your program, however that ends. |
| the first line of its output | `READY port=53124 shards=8`. The node takes commands from then on. |

Messages of the node go to standard error. When it does not start, the reason is there.
Send it to your log file with `stderr=log_file`. Do not use a pipe that nobody reads: the
node would stop when it is full.

## What is kept

What the server has answered is on disk. The next run finds it:

```python
with flow_node(data_dir) as address, closing(QueueClient.from_url(address)) as client:
    client.queue(type="export").enqueue("export-2", payload="april.csv")

with flow_node(data_dir) as address, closing(QueueClient.from_url(address)) as client:
    exports = client.queue(type="export")
    exports.worker().run_once(lambda job: print("exporting", job.payload.decode()))
```

```text
exporting april.csv
```

A Flow that was being worked on when the program ended comes back when its lease is over,
30 seconds after the claim unless you chose another `lease_ms`.

Close the client before the node, as above. A client whose node is gone raises
`RequestOutcomeUnknownError` or `ConnectionRefusedError` at its next call.

## Several processes

Only one process may start the node. A web server with four worker processes starts it once,
before it forks, and hands the address on, for example in an environment variable. If that
gets difficult, run the node as a service of its own.

## Settings worth knowing

| Flag | What it does |
| --- | --- |
| `--max-memory` | How much memory the node may use, in bytes. All of the machine's unless given, so set it when it shares the machine with your program. |
| `--min-free-disk` | How much disk to keep free, in bytes. Below it the node refuses new Flows as busy. |
| `--shards` | How many threads serve Flows: one for each CPU unless given, at most 16. |
| `--http-enabled true --http-port 0` | Adds HTTP, for `curl` and the console. |
| `--backup-dir` | Backs the node up while it runs. |

## See also

- [Testing](testing.md): a node for each test run.
- [Production](production.md): when a server of its own is better.
- [Settings of ferricstore2](https://github.com/ferricstore/ferricstore2/blob/main/docs/configuration.md).
