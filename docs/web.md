# Web Servers and Serverless Functions

A web request should be answered in milliseconds. Sending a mail, charging a card or asking a
model takes longer, and may fail. So the request only creates a Flow and answers. A worker, in
another process, does the work and tries again when it fails.

```text
web server or function  ->  creates a Flow, answers at once
worker process          ->  claims Flows, does the work, runs all the time
```

The two are deployed and scaled by themselves. They share the type of the Flow and the shape
of its payload, so put both in one module that both import.

## Three files

`jobs.py`, for both:

```python
from ferricstore import JsonCodec, QueueClient


def connect():
    return QueueClient.from_url("ferric://127.0.0.1:6388", codec=JsonCodec(), timeout=5)


def emails(client):
    return client.queue(type="email")
```

`api.py`, the web server. This is the part behind any framework:

```python
api = connect()


def create_email(request):
    flow_id = f"email:{request['id']}"
    emails(api).enqueue(flow_id, payload={"to": request["to"]}, idempotent=True)
    return {"id": flow_id}


def email_status(flow_id):
    flow = api.get(flow_id)
    return None if flow is None else {"id": flow_id, "state": flow.state}


print(create_email({"id": 7, "to": "ann@example.com"}))
print(email_status("email:7"))
```

```text
{'id': 'email:7'}
{'id': 'email:7', 'state': 'queued'}
```

`worker.py`, the worker:

```python
def send_email(job):
    print("sending to", job.payload["to"])


worker = emails(connect()).worker(concurrency=10, block_ms=1_000)
worker.run_once(send_email)  # in your program: worker.run(send_email)
print(email_status("email:7"))
```

```text
sending to ann@example.com
{'id': 'email:7', 'state': 'completed'}
```

- **The id comes from the request.** A browser that sends the form twice then creates one
  mail. `idempotent=True` accepts the repeat.
- **The client lives as long as the server.** Make one for each process, not for each request.
- A worker program that starts again by itself and stops well is in
  [Production](production.md#a-worker-process).

## With FastAPI

An async framework needs the async client, or one slow answer holds up all requests:

<!-- not run: needs FastAPI -->
```python
from contextlib import asynccontextmanager

from fastapi import FastAPI

from ferricstore import AsyncQueueClient, JsonCodec


@asynccontextmanager
async def lifespan(app):
    app.state.client = AsyncQueueClient.from_url(
        "ferric://127.0.0.1:6388", codec=JsonCodec(), timeout=5
    )
    yield
    await app.state.client.close()


app = FastAPI(lifespan=lifespan)


@app.post("/emails")
async def create_email(request: dict):
    flow_id = f"email:{request['id']}"
    queue = app.state.client.queue(type="email")
    await queue.enqueue(flow_id, payload={"to": request["to"]}, idempotent=True)
    return {"id": flow_id}
```

In Flask or Django use the sync client, made after the server has started its processes: two
processes cannot share a connection.

## In a serverless function

A function creates Flows like any web server. Make the client outside the handler, so that a
warm function uses it again:

<!-- not run: a function service calls the handler -->
```python
import os

client = QueueClient.from_url(
    os.environ["FERRICSTORE_URL"],  # such as https://flows.example.com
    username=os.environ["FERRICSTORE_USER"],
    password=os.environ["FERRICSTORE_PASSWORD"],
    codec=JsonCodec(),
    timeout=5,
)
mails = client.queue(type="email")


def handler(event, context):
    mails.enqueue(f"email:{event['id']}", payload=event, idempotent=True)
    return {"statusCode": 202}
```

- Functions often reach only HTTP: use an [`https://` address](transports.md#over-http).
- Do not run a worker loop in a function. It ends when the function's time is up. Run workers
  where a process may live: a container, a virtual machine, a Kubernetes Deployment.

## When the server is busy or away

Decide what your user sees. With `timeout=5`, `enqueue` raises after five seconds at the
latest when the server does not answer; a server that is not there refuses at once. Answer
503, and let the browser or the other service send the request again: with the id from the
request, a repeat is safe. [Keep too much work out](production.md#keep-too-much-work-out)
shows the setting for a server that is too busy.

## See also

- [Queue workers](worker.md) and [Workflows](workflow.md): the other side.
- [Signals](signals.md): when a webhook answers something that a Flow waits for.
- [Security](security.md): a user for the web server that may only create Flows.
