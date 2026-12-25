"""A worker keeps the lease of the Flows it holds."""

from __future__ import annotations

import asyncio
import threading
import time
from concurrent.futures import Future
from typing import Any

import pytest

from ferricstore import ClaimedFlow, WorkerConfig
from ferricstore.errors import OverloadedError, StaleLeaseError
from ferricstore.worker_drain import HeldJobs, WorkerDrain
from ferricstore.worker_lease import LeaseKeeper
from ferricstore.workflow import complete
from tests.worker_fakes import KINDS, AsyncServer, Server, job, once, queue_worker, workflow_worker

LEASE_MS = 90
LONG_S = 0.25


def works_long(kind: str, seconds: float = LONG_S) -> Any:
    if kind == "sync":
        return lambda _job: time.sleep(seconds)

    async def handler(_job: Any) -> None:
        await asyncio.sleep(seconds)

    return handler


def renewed_ids(server: Server) -> list[str]:
    return [id for id, _token, _lease_ms in server.renewed]


@pytest.mark.parametrize("kind", KINDS)
def test_a_queue_worker_renews_what_it_holds(kind: str) -> None:
    server = Server(["a"])
    result = once(kind, lambda: queue_worker(kind, server, lease_ms=LEASE_MS), works_long(kind))
    assert result.completed == 1
    assert 3 <= len(server.renewed) <= 9
    assert set(server.renewed) == {("a", b"a", LEASE_MS)}
    after = len(server.renewed)
    time.sleep(0.1)
    assert len(server.renewed) == after


@pytest.mark.parametrize("kind", KINDS)
def test_flows_that_wait_for_their_turn_are_renewed(kind: str) -> None:
    server = Server(["a", "b"])
    once(kind, lambda: queue_worker(kind, server, lease_ms=LEASE_MS), works_long(kind, 0.12))
    assert set(renewed_ids(server)) == {"a", "b"}


@pytest.mark.parametrize("kind", KINDS)
def test_renewal_can_be_turned_off(kind: str) -> None:
    server = Server(["a"])
    once(
        kind,
        lambda: queue_worker(kind, server, lease_ms=LEASE_MS, lease_renewal=False),
        works_long(kind, 0.12),
    )
    assert server.renewed == []


@pytest.mark.parametrize("kind", KINDS)
def test_renewal_ends_when_the_server_refused_the_same_lease_twice(kind: str) -> None:
    server = Server(["a"])
    server.refusals["a"] = StaleLeaseError("ERR stale flow lease")
    result = once(kind, lambda: queue_worker(kind, server, lease_ms=LEASE_MS), works_long(kind))
    assert renewed_ids(server) == ["a", "a"]
    assert result.lost == 1


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("error", [ConnectionError("gone"), OverloadedError("ERR busy")])
def test_renewal_goes_on_while_the_server_is_away(kind: str, error: Exception) -> None:
    server = Server(["a"])
    server.refusals["a"] = error

    def back() -> None:
        server.refusals.clear()

    threading.Timer(LONG_S * 0.8, back).start()
    result = once(kind, lambda: queue_worker(kind, server, lease_ms=LEASE_MS), works_long(kind))
    assert len(server.renewed) >= 4
    assert result.completed == 1


@pytest.mark.parametrize("kind", KINDS)
def test_a_workflow_worker_renews_with_the_lease_of_the_state(kind: str) -> None:
    server = Server(["a"])

    async def slow(ctx: Any) -> Any:
        await asyncio.sleep(0.12)
        return complete()

    def slow_sync(ctx: Any) -> Any:
        time.sleep(0.12)
        return complete()

    handlers = {"queued": slow if kind == "async" else slow_sync}
    result = once(kind, lambda: workflow_worker(kind, server, handlers, lease_ms=LEASE_MS))
    assert result.applied == 1
    assert set(server.renewed) == {("a", b"a", LEASE_MS)}


@pytest.mark.parametrize("kind", KINDS)
def test_a_workflow_worker_can_leave_renewal_to_the_handler(kind: str) -> None:
    server = Server(["a"])
    handlers = {"queued": lambda ctx: time.sleep(0.05)}
    once(
        kind,
        lambda: workflow_worker(kind, server, handlers, lease_ms=30, lease_renewal=False),
    )
    assert server.renewed == []


def held_jobs(*ids: str, lease_ms: int = 30) -> tuple[Server, LeaseKeeper, HeldJobs]:
    server = Server()
    drain = WorkerDrain()
    keeper = LeaseKeeper(server, drain, lambda _state: lease_ms)
    drain.keeper = keeper
    return server, keeper, drain.hold([job(id) for id in ids])


def wait_for(check: Any) -> None:
    deadline = time.monotonic() + 5
    while not check():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.002)


def test_the_lease_a_step_renewed_is_the_one_to_keep() -> None:
    server, _keeper, held = held_jobs("a")

    class Context:
        job = ClaimedFlow(id="a", partition_key="p", lease_token=b"after step", fencing_token=2)

    held.follow(held[0], Context())
    wait_for(lambda: server.renewed)
    held.settle()
    assert server.renewed[0][1] == b"after step"


def test_a_new_lease_is_renewed_after_the_old_one_was_refused() -> None:
    server, _keeper, held = held_jobs("a")
    server.refusals["a"] = StaleLeaseError("ERR stale flow lease")
    wait_for(lambda: len(server.renewed) == 1)

    class Context:
        job = ClaimedFlow(id="a", partition_key="p", lease_token=b"after step", fencing_token=2)

    held.follow(held[0], Context())
    server.refusals.clear()
    wait_for(lambda: len(server.renewed) == 4)
    held.settle()


def test_a_flow_that_was_handed_back_is_not_renewed() -> None:
    server, _keeper, held = held_jobs("a", "b")
    held.start(0)
    held.drain.begin("drain")
    held.drain.hand_back_waiting()
    wait_for(lambda: len(server.renewed) >= 2)
    held.settle()
    assert set(renewed_ids(server)) == {"a"}


def test_the_thread_ends_when_nothing_is_held() -> None:
    def threads() -> list[threading.Thread]:
        return [each for each in threading.enumerate() if each.name == "ferricstore-worker-leases"]

    before = len(threads())
    _server, keeper, held = held_jobs("a")
    assert len(threads()) == before + 1
    held.settle()
    wait_for(lambda: len(threads()) == before)
    again = held.drain.hold([job("b")])
    assert len(threads()) == before + 1
    again.settle()
    keeper.close()
    wait_for(lambda: len(threads()) == before)


def test_a_batch_with_a_shorter_lease_does_not_wait_for_the_longer_one() -> None:
    server = Server()
    drain = WorkerDrain()
    drain.keeper = LeaseKeeper(server, drain, {"long": 60_000, "short": 30}.__getitem__)
    long = drain.hold([job("long")], "long")
    short = drain.hold([job("short")], "short")
    wait_for(lambda: len(server.renewed) >= 2)
    long.settle()
    short.settle()
    drain.keeper.close()
    assert set(server.renewed) == {("short", b"short", 30)}


def test_flows_claimed_ahead_are_renewed() -> None:
    class ClaimingAhead(Server):
        def claim_flows_future(self, type: str, **kwargs: Any) -> Future[list[ClaimedFlow]]:
            future: Future[list[ClaimedFlow]] = Future()
            future.set_result(self.claim_flows(type))
            return future

    server = ClaimingAhead(["a"], ["b"])
    worker = queue_worker("sync", server, lease_ms=LEASE_MS, block_ms=10, claim_prefetch=2)
    worker.run_once(works_long("sync"))
    assert set(renewed_ids(server)) == {"a", "b"}
    worker.close()


def test_an_async_worker_leaves_nothing_running_when_it_closes() -> None:
    async def scenario() -> None:
        server = Server(["a"])
        worker = queue_worker("async", server, lease_ms=LEASE_MS)
        await worker.run_once(works_long("async", 0.05))
        await worker.close()
        assert asyncio.all_tasks() == {asyncio.current_task()}

    asyncio.run(scenario())


def test_the_config_reaches_every_worker() -> None:
    from ferricstore import QueueClient, WorkflowClient
    from ferricstore.async_worker import AsyncQueueClient, AsyncWorkflowClient

    config = WorkerConfig(lease_ms=7_000, lease_renewal=False)
    server = Server()
    queue = QueueClient(server, worker_config=config).queue(type="t")  # type: ignore[arg-type]
    assert (queue.worker().lease_ms, queue.worker().lease_renewal) == (7_000, False)
    flows = WorkflowClient(server, worker_config=config)  # type: ignore[arg-type]
    workflow = flows.workflow(type="t", initial_state="queued")
    workflow.state("queued")(lambda ctx: None)
    assert workflow.worker().lease_renewal is False
    assert workflow.lease_ms("queued") == 7_000
    workflow.state("long", lease_ms=60_000)(lambda ctx: None)
    assert workflow.lease_ms("long") == 60_000
    plain = WorkflowClient(server).workflow(type="t", initial_state="queued")  # type: ignore[arg-type]
    plain.state("queued")(lambda ctx: None)
    assert plain.lease_ms("queued") == 30_000

    async def scenario() -> None:
        client = AsyncServer(server)
        worker = AsyncQueueClient(client, worker_config=config).queue(type="t").worker()  # type: ignore[arg-type]
        assert (worker.lease_ms, worker.lease_renewal) == (7_000, False)
        built = worker._build_worker(0)
        assert (built.lease_ms, built.lease_renewal) == (7_000, False)
        flow = AsyncWorkflowClient(client, worker_config=config).workflow(type="t")  # type: ignore[arg-type]
        assert (flow.lease_ms, flow.lease_renewal) == (7_000, False)

    asyncio.run(scenario())
