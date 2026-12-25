"""Workers of a state whose policy says how many Flows may run at once."""

from __future__ import annotations

import asyncio
from concurrent.futures import Future
from typing import Any

import pytest

from ferricstore import complete
from ferricstore.errors import FerricStoreError, GovernanceError
from tests.worker_fakes import (
    KINDS,
    AsyncServer,
    Server,
    job,
    once,
    queue_worker,
    run,
    workflow_worker,
)

WORKERS = ["queue", "workflow", "workflow of two states"]


def no_room(limit: int | None = 3) -> GovernanceError:
    raw = {b"code": b"GOVERNANCE_LIMIT_EXCEEDED", b"reason": b"limit_exhausted", b"limit": limit}
    return GovernanceError("Governance credits exhausted for flow-running:x", raw=raw)


def _worker(name: str, kind: str, server: Server, **options: Any) -> tuple[Any, tuple[Any, ...]]:
    if name == "queue":
        return lambda: queue_worker(kind, server, batch_size=10, **options), (lambda job: "done",)
    handlers = {"queued": lambda ctx: complete()}
    if name != "workflow":
        handlers["mail"] = lambda ctx: complete()
    return lambda: workflow_worker(kind, server, handlers, batch_size=10, **options), ()


@pytest.mark.parametrize("name", WORKERS)
@pytest.mark.parametrize("kind", KINDS)
def test_a_worker_takes_what_there_is_room_for(kind: str, name: str) -> None:
    server = Server(no_room(3), ["a", "b"], states={"a": "queued", "b": "queued"})
    build, handler = _worker(name, kind, server)
    assert once(kind, build, *handler).claimed == 2
    assert set(server.completed) == {"a", "b"}
    assert server.asked == [10, 3]


@pytest.mark.parametrize("name", WORKERS)
@pytest.mark.parametrize("kind", KINDS)
def test_a_worker_takes_one_when_the_limit_is_nearly_reached(kind: str, name: str) -> None:
    server = Server(no_room(3), no_room(3), ["a"], states={"a": "queued"})
    build, handler = _worker(name, kind, server)
    assert once(kind, build, *handler).claimed == 1
    assert server.asked == [10, 3, 1]


@pytest.mark.parametrize("name", WORKERS)
@pytest.mark.parametrize("kind", KINDS)
def test_a_full_state_has_nothing_to_do(kind: str, name: str) -> None:
    server = Server(no_room(3), no_room(3), no_room(3))
    build, handler = _worker(name, kind, server)
    assert once(kind, build, *handler).claimed == 0
    assert server.asked == [10, 3, 1]


@pytest.mark.parametrize(("limit", "asked"), [(None, [10, 1]), (1, [10, 1]), (50, [10, 1])])
def test_a_worker_does_not_need_to_know_the_limit(limit: int | None, asked: list[int]) -> None:
    server = Server(no_room(limit), ["a"])
    build, handler = _worker("queue", "sync", server)
    assert once("sync", build, *handler).claimed == 1
    assert server.asked == asked


@pytest.mark.parametrize("name", WORKERS)
@pytest.mark.parametrize("kind", KINDS)
def test_a_running_worker_waits_for_room(kind: str, name: str) -> None:
    server = Server(*[no_room()] * 7, ["a"], states={"a": "queued"})
    build, handler = _worker(name, kind, server)
    assert run(kind, server, build, *handler).claimed == 1


@pytest.mark.parametrize("name", WORKERS)
@pytest.mark.parametrize("kind", KINDS)
def test_other_refusals_of_a_claim_are_raised(kind: str, name: str) -> None:
    refusal = GovernanceError(
        "Governance circuit is open", raw={b"code": b"GOVERNANCE_CIRCUIT_OPEN"}
    )
    server = Server(refusal)
    build, handler = _worker(name, kind, server)
    with pytest.raises(GovernanceError, match="circuit"):
        once(kind, build, *handler)


def test_a_claim_made_ahead_can_find_no_room() -> None:
    class Ahead(Server):
        def claim_flows_future(self, type: str, **kwargs: Any) -> Future[Any]:
            future: Future[Any] = Future()
            try:
                future.set_result(self.claim_flows(type, **kwargs))
            except FerricStoreError as error:
                future.set_exception(error)
            return future

    server = Ahead(no_room(), no_room(), no_room(), no_room(), ["a", "b", "c"])
    worker = queue_worker("sync", server, batch_size=10, claim_prefetch=1)
    assert worker.run_once(lambda job: "done").claimed == 0
    assert worker.run_once(lambda job: "done").completed == 3
    assert server.asked[:5] == [10, 3, 1, 10, 3]
    worker.close()


@pytest.mark.parametrize("kind", KINDS)
def test_a_batch_is_done_when_only_the_next_claim_found_no_room(kind: str) -> None:
    class Fused(Server):
        def complete_flows_and_claim_flows(self, jobs: Any, **kwargs: Any) -> Any:
            self.complete_jobs(jobs, result=kwargs["result"])
            return self.claim_flows(kwargs["type"], limit=kwargs["limit"])

    server = Fused(["a"], no_room())
    options: dict[str, Any] = {"batch_size": 1, "fuse_complete_claim": True}
    if kind == "sync":
        worker = queue_worker(kind, server, claim_drain_batches=2, **options)
        assert worker.run_once(lambda job: "done").completed == 1
    else:

        async def scenario() -> Any:
            worker = queue_worker(kind, server, **options)
            server.out_of_claims = worker.stop
            await asyncio.wait_for(worker.run(lambda job: "done"), 10)
            return await worker.join()

        assert asyncio.run(scenario()).completed == 1
    assert server.completed == {"a": "done"}


def test_the_reason_of_a_refusal_is_on_the_error() -> None:
    assert no_room().reason == "limit_exhausted"
    assert GovernanceError("no", raw={"code": "GOVERNANCE_EFFECT_DENIED"}).reason == "effect_denied"
    assert GovernanceError("no").reason is None
    assert job("a").id == "a"
    assert AsyncServer(Server()).asked == []
