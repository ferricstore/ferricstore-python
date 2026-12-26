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

    async def slow_async(ctx: Any) -> Any:
        await asyncio.sleep(0.05)
        return complete()

    def slow_sync(ctx: Any) -> Any:
        time.sleep(0.05)
        return complete()

    handlers = {"queued": slow_async if kind == "async" else slow_sync}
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
    _server, keeper, held = held_jobs("a")
    first = keeper._thread
    assert first is not None and first.is_alive()
    held.settle()
    wait_for(lambda: keeper._thread is None and not first.is_alive())
    again = held.drain.hold([job("b")])
    second = keeper._thread
    assert second is not None and second.is_alive()
    again.settle()
    keeper.close()
    wait_for(lambda: keeper._thread is None and not second.is_alive())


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


@pytest.mark.parametrize("kind", KINDS)
def test_shorter_explicit_lease_in_advance_and_extend_lease_wakes_keeper(kind: str) -> None:
    from ferricstore import FlowWorkflow
    from ferricstore.async_worker import AsyncWorkflow

    class _StepServer(Server):
        def advance(
            self, job: ClaimedFlow, *, to_state: str, lease_ms: int = 30_000, **_kw: Any
        ) -> ClaimedFlow:
            return ClaimedFlow(
                id=job.id,
                partition_key=job.partition_key,
                lease_token=f"{job.id}:adv".encode(),
                fencing_token=job.fencing_token + 1,
                type=job.type,
                run_state=to_state,
            )

        def step(
            self,
            job: ClaimedFlow,
            *,
            name: str,
            run: Any,
            to_state: str,
            lease_ms: int = 30_000,
            **_kw: Any,
        ) -> tuple[ClaimedFlow, Any]:
            self.extend_lease(
                job.id,
                lease_token=job.lease_token,
                fencing_token=job.fencing_token,
                lease_ms=lease_ms,
                partition_key=job.partition_key,
            )
            value = run()
            return self.advance(job, to_state=to_state, lease_ms=lease_ms), value

    class _AsyncStepServer(AsyncServer):
        async def advance(self, job: ClaimedFlow, **kw: Any) -> ClaimedFlow:
            return self._server.advance(job, **kw)  # type: ignore[attr-defined,no-any-return]

        async def step(self, job: ClaimedFlow, **kw: Any) -> tuple[ClaimedFlow, Any]:
            self._server.extend_lease(
                job.id,
                lease_token=job.lease_token,
                fencing_token=job.fencing_token,
                lease_ms=kw.get("lease_ms", 30_000),
                partition_key=job.partition_key,
            )
            val = kw["run"]()
            if asyncio.iscoroutine(val):
                val = await val
            return self._server.advance(job, to_state=kw["to_state"], lease_ms=kw["lease_ms"]), val  # type: ignore[attr-defined]

    # Long initial lease (60_000 ms), then ctx.advance(..., lease_ms=60) shortens it -> keeper
    # immediately wakes and renews at 60 ms!
    server = _StepServer(["a"])
    if kind == "sync":
        wf = FlowWorkflow(server, type="t", initial_state="slow")  # type: ignore[arg-type]

        @wf.state("slow", lease_ms=60_000, claim_record=False, claim_payload=False)
        def slow(ctx: Any) -> Any:
            ctx.advance(to_state="fast", lease_ms=60)
            time.sleep(0.08)
            return complete()

        worker = wf.worker()
        try:
            worker.run_once()
        finally:
            worker.close()
    else:

        async def run_async() -> None:
            wf = AsyncWorkflow(
                _AsyncStepServer(server),
                type="t",
                states=["slow"],
                initial_state="slow",
                lease_ms=60_000,
                idle_sleep_s=0.001,
            )

            @wf.state("slow", exception_policy="raise")
            async def slow_async(ctx: Any) -> Any:
                await ctx.advance(to_state="fast", lease_ms=60)
                await asyncio.sleep(0.08)
                return complete()

            try:
                await wf.run_once()
            finally:
                await wf.close()

        asyncio.run(run_async())

    assert any(entry == ("a", b"a:adv", 60) for entry in server.renewed)

    # Also test target state's own configured lease_ms in sync FlowWorkflow with ctx.step().
    if kind == "sync":
        target_server = _StepServer(["b"])
        wf2 = FlowWorkflow(target_server, type="t", initial_state="slow")  # type: ignore[arg-type]

        @wf2.state("slow", lease_ms=60_000, claim_record=False, claim_payload=False)
        def slow_to_target(ctx: Any) -> Any:
            ctx.step(name="work", run=lambda: time.sleep(0.08), to_state="fast")
            time.sleep(0.08)
            return complete()

        @wf2.state("fast", lease_ms=60, claim_record=False, claim_payload=False)
        def fast_state(ctx: Any) -> Any:
            return complete()

        worker2 = wf2.worker()
        try:
            worker2.run_once()
        finally:
            worker2.close()
        assert any(entry == ("b", b"b:adv", 60) for entry in target_server.renewed)

    # Explicit longer lease_ms in ctx.advance and shorter lease_ms in ctx.flow.extend_lease.
    longer_server = _StepServer(["c"])
    if kind == "sync":
        wf_long = FlowWorkflow(longer_server, type="t", initial_state="fast")  # type: ignore[arg-type]

        @wf_long.state("fast", lease_ms=60, claim_record=False, claim_payload=False)
        def fast_to_long(ctx: Any) -> Any:
            ctx.advance(to_state="long", lease_ms=60_000)
            time.sleep(0.06)
            ctx.flow.extend_lease(lease_ms=60)
            time.sleep(0.08)
            return complete()

        w_long = wf_long.worker()
        try:
            w_long.run_once()
        finally:
            w_long.close()
    else:

        async def run_long_async() -> None:
            wf_long = AsyncWorkflow(
                _AsyncStepServer(longer_server),
                type="t",
                states=["fast"],
                initial_state="fast",
                lease_ms=60,
                idle_sleep_s=0.001,
            )

            @wf_long.state("fast", exception_policy="raise")
            async def fast_to_long_async(ctx: Any) -> Any:
                await ctx.advance(to_state="long", lease_ms=60_000)
                await asyncio.sleep(0.06)
                await ctx.flow.extend_lease(lease_ms=60)
                await asyncio.sleep(0.08)
                return complete()

            try:
                await wf_long.run_once()
            finally:
                await wf_long.close()

        asyncio.run(run_long_async())

    # After extend_lease(lease_ms=60), both the call and the keeper renewed the advanced lease
    # at 60 ms (>= 2 entries).
    assert longer_server.renewed.count(("c", b"c:adv", 60)) >= 2
    # During the 60s advance window before extend_lease(60), it did not renew at the old 60ms rate
    # with the old pre-advance token.
    assert not any(token == b"c" for _id, token, _ms in longer_server.renewed)


def test_lease_keeper_exits_promptly_on_empty_and_clears_thread_on_error() -> None:
    server = Server()
    drain = WorkerDrain()
    keeper = LeaseKeeper(server, drain, lambda _state: 60_000)
    drain.keeper = keeper

    # Even with a 60s lease, settling wakes _look_again so the thread exits promptly.
    held = drain.hold([job("a")])
    thread = keeper._thread
    assert thread is not None and thread.is_alive()
    started = time.monotonic()
    held.settle()
    wait_for(lambda: keeper._thread is None and not thread.is_alive())
    assert time.monotonic() - started < 1.0

    # close() joins cleanly even if an in-flight renewal is running.
    entered = threading.Event()
    release_renew = threading.Event()

    def slow_extend(*_args: Any, **_kwargs: Any) -> bytes:
        entered.set()
        release_renew.wait(2.0)
        return b"OK"

    server.extend_lease = slow_extend  # type: ignore[method-assign]
    keeper2 = LeaseKeeper(server, drain, lambda _state: 30)
    drain.keeper = keeper2
    held2 = drain.hold([job("b")])
    assert entered.wait(2.0)
    closer = threading.Thread(target=keeper2.close)
    closer.start()
    time.sleep(0.02)
    assert closer.is_alive()
    release_renew.set()
    closer.join(timeout=2.0)
    assert not closer.is_alive()
    assert keeper2._thread is None
    held2.settle()


def test_async_worker_cancel_clears_prefetched_jobs_and_restart_stops_old_keepers() -> None:
    from ferricstore.async_worker import AsyncQueueFlow
    from ferricstore.worker_lease import AsyncLeaseKeeper

    async def scenario() -> None:
        # 1. External cancellation of _run_loop settles _prefetched_jobs so renewal stops.
        server = Server(["a"])
        worker = queue_worker("async", server, lease_ms=60)
        prefetched = worker._drain.hold([job("prefetched")])
        worker._prefetched_jobs = prefetched
        gate = asyncio.Event()

        async def blocking_handler(_job: Any) -> str:
            gate.set()
            await asyncio.sleep(10)
            return "done"

        task = worker.start(blocking_handler)
        await asyncio.wait_for(gate.wait(), timeout=2.0)
        # Re-populate _prefetched_jobs as if fused prefetch happened before cancellation.
        worker._prefetched_jobs = worker._drain.hold([job("orphan")])
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert worker._prefetched_jobs == []
        assert worker._drain.batches() == []
        await worker.close()

        # 2. AsyncQueueFlow.start() restart stops old workers' keepers.
        server2 = Server(["a"])
        flow = AsyncQueueFlow(AsyncServer(server2), type="t", lease_ms=60, idle_sleep_s=0.001)
        server2.out_of_claims = flow.stop
        flow.start(lambda _job: "done")
        first_workers = list(flow._workers)
        await flow.join()
        server2.claims.append(["b"])
        flow.start(lambda _job: "done")
        for old_worker in first_workers:
            keeper = old_worker._drain.keeper
            assert isinstance(keeper, AsyncLeaseKeeper)
            assert keeper._closed is True
            assert keeper._timer is None
        await flow.join()
        await flow.close()

    asyncio.run(scenario())


def test_async_lease_keeper_does_not_spin_while_renewal_is_in_flight() -> None:
    from ferricstore.worker_lease import AsyncLeaseKeeper

    async def scenario() -> None:
        server = Server(["a"])

        class SlowRenewAsyncServer(AsyncServer):
            async def extend_lease(
                self,
                id: str,
                lease_token: bytes,
                *,
                lease_ms: int,
                **kwargs: Any,
            ) -> Any:
                await asyncio.sleep(0.12)
                return self._server.extend_lease(
                    id,
                    lease_token,
                    lease_ms=lease_ms,
                    **kwargs,
                )

        from ferricstore.async_worker import AsyncQueueFlowWorker

        worker = AsyncQueueFlowWorker(
            SlowRenewAsyncServer(server),  # type: ignore[arg-type]
            type="t",
            lease_ms=60,
            idle_sleep_s=0.001,
        )
        keeper = worker._drain.keeper
        assert isinstance(keeper, AsyncLeaseKeeper)

        renew_due_calls = 0
        original_renew_due = keeper._renew_due

        def counting_renew_due(loop: asyncio.AbstractEventLoop) -> None:
            nonlocal renew_due_calls
            renew_due_calls += 1
            original_renew_due(loop)

        keeper._renew_due = counting_renew_due  # type: ignore[method-assign]

        async def slow_handler(_job: Any) -> str:
            await asyncio.sleep(0.22)
            return "done"

        try:
            result = await worker.run_once(slow_handler)
        finally:
            await worker.close()

        assert result.completed == 1
        assert len(server.renewed) >= 1
        # Without excluding renewing batches from next_at, _renew_due spins thousands of times.
        assert renew_due_calls <= 6

        # When one batch is renewing slowly, a second batch with a future deadline still renews.
        server2 = Server()
        drain = WorkerDrain()
        keeper2 = AsyncLeaseKeeper(
            SlowRenewAsyncServer(server2),
            drain,
            {"slow": 30, "other": 60}.__getitem__,
        )
        drain.keeper = keeper2
        calls2 = 0
        orig2 = keeper2._renew_due

        def counting2(loop: asyncio.AbstractEventLoop) -> None:
            nonlocal calls2
            calls2 += 1
            orig2(loop)

        keeper2._renew_due = counting2  # type: ignore[method-assign]
        first = drain.hold([job("slow")], "slow")
        second = drain.hold([job("other")], "other")
        try:
            await asyncio.sleep(0.2)
        finally:
            first.settle()
            second.settle()
            await keeper2.close()

        assert {"slow", "other"} <= set(renewed_ids(server2))
        assert calls2 <= 10

    asyncio.run(scenario())


@pytest.mark.parametrize("worker_kind", ["queue", "workflow"])
def test_sync_worker_close_bounds_stuck_lease_renewal_without_timeout_error(
    worker_kind: str,
) -> None:
    entered = threading.Event()
    release_renew = threading.Event()

    class StuckRenewServer(Server):
        def extend_lease(
            self,
            id: str,
            lease_token: bytes,
            *,
            lease_ms: int,
            **kwargs: Any,
        ) -> Any:
            entered.set()
            release_renew.wait(5.0)
            return super().extend_lease(
                id,
                lease_token,
                lease_ms=lease_ms,
                **kwargs,
            )

    server = StuckRenewServer(["a"])

    def wait_for_stuck_renewal(_arg: Any) -> Any:
        assert entered.wait(2.0)
        return complete() if worker_kind == "workflow" else "done"

    try:
        if worker_kind == "queue":
            q_worker = queue_worker("sync", server, lease_ms=30)
            q_worker.run_once(wait_for_stuck_renewal)
            started = time.monotonic()
            q_worker.close(timeout=5.0)
        else:
            wf_worker = workflow_worker(
                "sync", server, {"queued": wait_for_stuck_renewal}, lease_ms=30
            )
            wf_worker.run_once()
            started = time.monotonic()
            wf_worker.close(timeout=5.0)
        elapsed = time.monotonic() - started
        assert elapsed < 0.6
    finally:
        release_renew.set()
