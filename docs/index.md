# FerricStore Python SDK: all guides

FerricStore keeps work that must not get lost: orders, mails, uploads, the turns of an agent.
Your program creates a *Flow* for each piece of work, and workers of yours do it, step by
step. If a worker dies, another goes on. These pages show how to do that in Python.

New here? Read them in this order: [Quickstart](quickstart.md), [Concepts](concepts.md), then
[Queue workers](worker.md) or [Workflows](workflow.md), and [Production](production.md) before
you deploy.

## Begin

| Page | What it is for |
| --- | --- |
| [Quickstart](quickstart.md) | Start a server, and run a queue and a workflow. Ten minutes. |
| [Concepts](concepts.md) | The words: Flow, state, claim, lease, partition, attempt. |
| [Which API to use](sdk.md) | Queue, workflow or low-level client, and what they share. |
| [If you know Celery, Temporal or DBOS](compare.md) | What the things you know are called here. |

## Do work

| Page | What it is for |
| --- | --- |
| [Queue workers](worker.md) | Work that is done in one go: batches, priorities, order, long work, shutdown. |
| [Workflows](workflow.md) | Work with several steps, waits and decisions. |
| [Retries and errors](retry.md) | How often to try again, how long between, and what then. |
| [Payloads and values](data.md) | What a Flow carries, large files, results, attributes. |
| [Children](children.md) | Split work into parts, and go on when all are done. |
| [Signals](signals.md) | Wait for a payment, a webhook or a person. |
| [Schedules](schedules.md) | Make a Flow every night at two, or once next Tuesday. |
| [Governance](governance.md) | Calls that must not happen twice, approvals, budgets, limits, circuits. |
| [Push](push.md) | Let the server send the work, for the least delay. |
| [Whole examples](use-cases.md) | An order that can be undone, many devices, an agent with a review, documents, webhooks. |

## Look at work

| Page | What it is for |
| --- | --- |
| [Find Flows](queries.md) | What failed, what waits, how many. Queries of your own. |
| [History](history.md) | What happened to one Flow. Go back, or try another way with copies. |
| [Archive](archive.md) | Keep finished Flows in S3, read, list, restore and erase them. |
| [Troubleshooting](troubleshooting.md) | By what you see, and by error message. |

## Connect and run

| Page | What it is for |
| --- | --- |
| [Connect to a server](transports.md) | Addresses, users, TLS, HTTP, timeouts, several servers. |
| [An embedded node](embedded.md) | A server that your program or test starts by itself. |
| [Web servers and serverless functions](web.md) | Create work in a request, do it elsewhere. |
| [Async APIs](async.md) | The same in asyncio programs. |
| [Configuration](configuration.md) | Every setting and its default. |
| [Production](production.md) | Shutdown, repeated work, monitoring, a checklist. |
| [Security](security.md) | Users, rights, networks, sensitive data. |
| [Check a workflow](check.md) | Find a mistyped state, a forgotten `return` or a dead end before you run anything. |
| [Testing](testing.md) | Test handlers, and workers with a real server. |

## More

| Page | What it is for |
| --- | --- |
| [LangGraph and LangChain](langgraph.md) | A graph as a step of a workflow, with retries and questions to a person. |
| [Key-value stores](key-value.md) | Deprecated legacy KV API (not served by `ferricstore2`). |
| [The client, call by call](client.md) | A worker loop of your own, and a list of all methods. |
| [Payload codecs](codecs.md) | JSON, bytes, or a format of your own. |
| [Patterns](patterns.md) | Which part of the SDK solves which problem. |
| [Transports of your own](adapters.md) | HTTP in detail, and your own connection. |
| [Protocol](protocol.md) | The native connection: limits, routing, requests under way. |

## About the project

[Status](status.md), [local development](local-development.md), [release](release.md),
[benchmarks](benchmark.md), [older protocol benchmarks](protocol-benchmark-history.md) and the
[changelog](../CHANGELOG.md).

Every class and method has a comment that says what it is for, with an example:

```python
from ferricstore import QueueClient

help(QueueClient.queue)
```
