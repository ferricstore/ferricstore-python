<!-- examples run on: ferricstore2 -->
# Connect to a server

This page is for the moment when your program leaves your laptop: which address to use, how
to sign in, how to encrypt, how long to wait, and how many connections to open.

| Address | Use it when |
| --- | --- |
| `ferric://host:6388` | Your program and the server are in one private network. The fastest. |
| `ferrics://host:6389` | The same, encrypted with TLS. |
| `https://host` | Only HTTP gets through: a serverless function, a proxy, a firewall. |
| `http://127.0.0.1:8080` | The same without TLS, for a gateway on the same machine. No passwords. |

All clients take all of them: `FlowClient`, `QueueClient`, `WorkflowClient` and their async
twins. The rest of your code stays the same.

```python
import os

from ferricstore import QueueClient

address = os.environ.get("FERRICSTORE_URL", "ferric://127.0.0.1:6388")

client = QueueClient.from_url(address, timeout=10)

emails = client.queue(type="email")
emails.enqueue("email-1", payload="welcome")
print(client.get("email-1").state)

client.close()
```

```text
queued
```

A web server or a worker makes one client when it starts, uses it from all threads, and
closes it when it stops. Do not make a client for each request.

After a `fork`, for example in a web server with several processes, make the client in the
child: two processes cannot share a connection.

## Sign in

A server without passwords lets everybody in. Do that only on your own machine. Make a user for
each program. The program that sends e-mails gets its own:

```python
from ferricstore import FlowClient

admin = FlowClient.from_url("ferric://127.0.0.1:6388")
admin.acl_set_user("mailer", ["on", ">a-long-secret", "+@all", "~*"])

mailer = FlowClient.from_url("ferric://127.0.0.1:6388", username="mailer", password="a-long-secret")
print(mailer.command("ACL", "WHOAMI").decode())
mailer.close()
```

```text
mailer
```

Once one user has a password, every new connection has to sign in, or gets `NOAUTH`. So make a
user for yourself first: [Security](security.md#a-user-for-each-program) shows how, and how to
allow only some commands and some names.

Take the password from the environment or from your secret store. A native address may also
hold it, `ferrics://mailer:secret@db.example.com`; an HTTP address may not. When the name or
the password is wrong, `from_url` raises an error that says so, and no call is made.

## Encrypt

`ferrics://` and `https://` check the server's certificate against the authorities your
system trusts. For a certificate of your own company, give the client its authority:

<!-- not run: needs a server with a certificate of your own -->
```python
import ssl

client = FlowClient.from_url(
    "ferrics://db.example.com",
    username="mailer",
    password=os.environ["FERRICSTORE_PASSWORD"],
    ssl_context=ssl.create_default_context(cafile="/etc/ssl/company-ca.pem"),
)
```

The same `ssl_context` can hold a client certificate (`load_cert_chain`). Never switch the
check off: then anybody in the network can pretend to be your server.

## Over HTTP

```python
web = FlowClient.from_url(
    "https://flows.example.com", username="app", password="change-me", max_connections=8
)
web.create("order-1", type="order", payload="3 books")
print(web.get("order-1").state)
```

```text
queued
```

Each call is one request, and each batch too. What is different:

| | Native | HTTP |
| --- | --- | --- |
| Workers, claims with `block_ms`, queries, batches | yes | yes |
| Subscriptions: Pub/Sub, [push](push.md) | yes | no |
| Transactions with `WATCH` | yes | no |
| Requests under way at once | many on one connection | one for each connection, or `http2=True` |
| Largest request | server `max_frame_bytes` (default 16 MiB); 64 MiB in flight | 1 MiB, unless you raise it here and at the server |
| Sign in | user and password, or none | user and password over `https://`, or a gateway's `bearer_token` |

- `max_connections` is 1 when you leave it out. Give a program with many threads more, and
  a worker with `block_ms` at least two: one waits for work while the other finishes it.
- `http2=True` sends many requests over one connection when connecting through an
  HTTP/2-capable gateway or proxy (`ferricstore2` itself serves HTTP/1.1). Install
  `ferricstore[http2]`.
- `compact=True` sends MessagePack in place of JSON, which is smaller for payloads of
  `bytes`. Install `ferricstore[compact]`.
- `headers={"x-tenant": "acme"}` goes with every request, for a gateway that asks for it.

## How long to wait

`timeout` is how many seconds the client waits for an answer: 30 unless you say otherwise,
and `None` waits for ever. For a web server take less than your own users would wait, such
as 5.

When the time is over, the client raises `RequestOutcomeUnknownError` for a call that
changes something: the server may have done it, and the answer was lost. Send it again only
if twice does no harm. `enqueue` and `create` with an `id` and `idempotent=True` are such
calls. More in [Retries and errors](retry.md) and [Production](production.md).

A call that waits at the server, such as a claim with `block_ms=5_000`, gets that time on
top.

A lost connection is opened again at the next call. The client never sends a change twice by
itself.

## How many connections

One. A native connection carries many requests at once, from all threads, and a worker opens
one more for its claims. Take two or four with `max_connections` only when you have measured
that the connection is what limits you, for example with very large payloads.

## Several servers

A cluster has several members, and each part of the data is led by one of them.
`ferricstore2` can run as a multi-node cluster. Give the client some of the addresses. It
finds the others and sends each command to the right one:

<!-- not run: needs a cluster -->
```python
client = FlowClient.from_urls(
    ["ferrics://db-1.example.com", "ferrics://db-2.example.com"],
    username="mailer",
    password=os.environ["FERRICSTORE_PASSWORD"],
    trusted_hosts=["db-3.example.com"],
)
```

The client connects only to the hosts you gave it. When a member names another one, you get
`unsafe learned endpoint`: add that host to `trusted_hosts`. This is native only; over HTTP
a load balancer does the same work.

## See also

- [Configuration](configuration.md): every option, and defaults for retries and workers.
- [Security](security.md): users, rights and networks.
- [Protocol](protocol.md): limits and routing of the native connection, in detail.
- [Command executors](adapters.md): your own transport, or a fake one for tests.
