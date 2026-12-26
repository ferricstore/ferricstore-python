"""A server for worker tests that refuses what a test tells it to, for sync and async workers."""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Callable
from typing import Any

from ferricstore import ClaimedFlow, FlowWorkflow
from ferricstore.async_worker import AsyncQueueFlowWorker, AsyncWorkflow
from ferricstore.codecs import JsonCodec
from ferricstore.worker import QueueFlowWorker
from ferricstore.workflow_worker import WorkflowWorker

KINDS = ["sync", "async"]


def job(id: str, state: str | None = None) -> ClaimedFlow:
    return ClaimedFlow(
        id=id, partition_key="p", lease_token=id.encode(), fencing_token=1, run_state=state
    )


class Server:
    """Claims each batch once, and remembers what became of every Flow.

    ``claims`` has what each claim answers: ids, or an error to raise. ``refusals`` has the
    error for each Flow that is refused, and ``down`` an error for every request but claims.
    """

    def __init__(self, *claims: Any, states: dict[str, str] | None = None) -> None:
        self.codec = JsonCodec()
        self.claims = list(claims)
        self.states = states or {}
        self.refusals: dict[str, Exception] = {}
        self.down: Exception | None = None
        self.completed: dict[str, Any] = {}
        self.failed: dict[str, Any] = {}
        self.retried: dict[str, Any] = {}
        self.moved: dict[str, str] = {}
        self.released: list[str] = []
        self.renewed: list[tuple[str, bytes, int]] = []
        #: How many Flows each claim asked for.
        self.asked: list[int] = []
        #: ``run`` stops the worker with it.
        self.out_of_claims: Callable[[], None] = lambda: None

    def _take(self, jobs: Any, into: Callable[[str], None]) -> list[Any]:
        if self.down is not None:
            raise self.down
        answers: list[Any] = []
        for each in jobs:
            if each.id in self.refusals:
                answers.append(self.refusals[each.id])
            else:
                into(each.id)
                answers.append(b"OK")
        return answers

    def claim_flows(self, type: str, **kwargs: Any) -> list[ClaimedFlow]:
        self.asked.append(kwargs.get("limit", 0))
        if not self.claims:
            self.out_of_claims()
            return []
        claim = self.claims.pop(0)
        if isinstance(claim, Exception):
            raise claim
        return [job(id, self.states.get(id)) for id in claim]

    claim_due = claim_flows

    def _store(self, value: Any) -> Any:
        self.codec.encode(value)
        return value

    def complete_jobs(self, jobs: Any, *, result: Any = None, **kwargs: Any) -> Any:
        self._store(result)
        return self._take(jobs, lambda id: self.completed.__setitem__(id, result))

    def complete_many(self, partition_key: Any, jobs: Any, *, result: Any = None, **kw: Any) -> Any:
        return self.complete_jobs(jobs, result=result)

    def complete_job_results(self, results: Any) -> Any:
        for _job, result in results:
            self._store(result)
        return [
            self._take([each], lambda id, result=result: self.completed.__setitem__(id, result))[0]
            for each, result in results
        ]

    def retry_many(self, partition_key: Any, jobs: Any, *, error: Any = None, **kw: Any) -> Any:
        return self._take(jobs, lambda id: self.retried.__setitem__(id, error))

    def fail_many(self, partition_key: Any, jobs: Any, *, error: Any = None, **kw: Any) -> Any:
        return self._take(jobs, lambda id: self.failed.__setitem__(id, error))

    def transition_many(self, partition_key: Any, *, to_state: str, items: Any, **kw: Any) -> Any:
        self._store(kw.get("payload"))
        return self._take(items, lambda id: self.moved.__setitem__(id, to_state))

    def apply_job_mutations(self, mutations: Any) -> Any:
        for mutation in mutations:
            for name in ("result", "payload"):
                self._store(mutation.options.get(name))
        kept = {
            "complete": lambda options: (self.completed, options.get("result")),
            "fail": lambda options: (self.failed, options.get("error")),
            "retry": lambda options: (self.retried, options.get("error")),
            "transition": lambda options: (self.moved, options.get("to_state")),
        }
        answers = []
        for mutation in mutations:
            into, value = kept[mutation.kind.value](mutation.options)
            answers.append(
                self._take(
                    [mutation.job],
                    lambda id, into=into, value=value: into.__setitem__(id, value),
                )[0]
            )
        return answers

    def release_many(self, partition_key: Any, jobs: Any, **kwargs: Any) -> Any:
        return self._take(jobs, self.released.append)

    def extend_lease(self, id: str, lease_token: bytes, *, lease_ms: int, **kwargs: Any) -> Any:
        self.renewed.append((id, lease_token, lease_ms))
        if id in self.refusals:
            raise self.refusals[id]
        if self.down is not None:
            raise self.down
        return b"OK"


class AsyncServer:
    """The same server for ``async`` workers."""

    def __init__(self, server: Server) -> None:
        self._server = server

    def __getattr__(self, name: str) -> Any:
        value = getattr(self._server, name)
        if not inspect.ismethod(value):
            return value

        async def call(*args: Any, **kwargs: Any) -> Any:
            await asyncio.sleep(0)
            return value(*args, **kwargs)

        return call


def queue_worker(kind: str, server: Server, **options: Any) -> Any:
    options = {"type": "t", "state": "queued", "idle_sleep_s": 0.001, **options}
    if kind == "sync":
        return QueueFlowWorker(server, **options)  # type: ignore[arg-type]
    return AsyncQueueFlowWorker(AsyncServer(server), **options)


def workflow_worker(
    kind: str,
    server: Server,
    handlers: dict[str, Any],
    *,
    batch_size: int = 10,
    **options: Any,
) -> Any:
    if kind == "sync":
        lease_ms = options.pop("lease_ms", 30_000)
        policy = options.pop("exception_policy", None)
        workflow = FlowWorkflow(server, type="t")  # type: ignore[arg-type]
        for name, handler in handlers.items():
            workflow.state(
                name,
                claim_payload=False,
                claim_record=False,
                lease_ms=lease_ms,
                exception_policy=policy,
            )(handler)
        return WorkflowWorker(workflow, idle_sleep_s=0.001, batch_size=batch_size, **options)
    async_workflow = AsyncWorkflow(
        AsyncServer(server),
        type="t",
        states=list(handlers),
        idle_sleep_s=0.001,
        batch_size=batch_size,
        **options,
    )
    for name, handler in handlers.items():
        async_workflow.state(name)(handler)
    return async_workflow


def once(kind: str, build: Callable[[], Any], *handler: Any) -> Any:
    """One claim of the worker, and what became of it."""
    if kind == "sync":
        return build().run_once(*handler)

    async def scenario() -> Any:
        return await build().run_once(*handler)

    return asyncio.run(scenario())


def run(kind: str, server: Server, build: Callable[[], Any], *handler: Any) -> Any:
    """Run the worker until the server is out of claims. Gives its totals."""
    if kind == "sync":
        worker = build()
        server.out_of_claims = worker.stop
        worker.run_forever(*handler)
        return worker.stats

    async def scenario() -> Any:
        worker = build()
        server.out_of_claims = worker.stop
        await asyncio.wait_for(worker.run(*handler), 10)
        return await worker.join()

    return asyncio.run(scenario())
