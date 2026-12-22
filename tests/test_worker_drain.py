"""A draining worker hands back what it has not finished."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future
from typing import Any

import pytest

from ferricstore import ClaimedFlow, FlowWorkflow
from ferricstore.async_worker import AsyncQueueFlow, AsyncQueueFlowWorker, AsyncWorkflow
from ferricstore.errors import FerricStoreError
from ferricstore.worker import QueueFlowWorker
from ferricstore.workflow import complete, release
from ferricstore.workflow_worker import WorkflowWorker


def job(id: str) -> ClaimedFlow:
    return ClaimedFlow(id=id, partition_key="p", lease_token=id.encode(), fencing_token=1)


def ids(jobs: Any) -> list[str]:
    return sorted(item.id for item in jobs)


class FakeClient:
    """Claims each batch once, and remembers what became of every Flow."""

    def __init__(self, *batches: list[str], release_error: str | None = None) -> None:
        self.batches = [[job(id) for id in batch] for batch in batches]
        self.completed: list[str] = []
        self.retried: list[str] = []
        self.released: list[tuple[str, str | None, int | None]] = []
        self.release_error = release_error

    def claim_flows(self, type: str, **kwargs: Any) -> list[ClaimedFlow]:
        return self.batches.pop(0) if self.batches else []

    claim_due = claim_flows

    def complete_jobs(self, jobs: Any, **kwargs: Any) -> Any:
        self.completed.extend(ids(jobs))
        return [b"OK"] * len(jobs)

    def complete_many(self, partition_key: Any, jobs: Any, **kwargs: Any) -> Any:
        return self.complete_jobs(jobs)

    def complete(self, id: str, **kwargs: Any) -> Any:
        self.completed.append(id)
        return b"OK"

    def retry_many(self, partition_key: Any, jobs: Any, **kwargs: Any) -> Any:
        self.retried.extend(ids(jobs))
        return [b"OK"] * len(jobs)

    def release_many(
        self,
        partition_key: Any,
        jobs: Any,
        *,
        reason: str | None = None,
        run_at_ms: int | None = None,
        independent: bool | None = None,
    ) -> Any:
        assert independent is True
        if self.release_error is not None:
            return [[b"error", self.release_error.encode()]] * len(jobs)
        self.released.extend((id, reason, run_at_ms) for id in ids(jobs))
        return [b"OK"] * len(jobs)


class AsyncFakeClient(FakeClient):
    async def claim_flows(self, type: str, **kwargs: Any) -> list[ClaimedFlow]:  # type: ignore[override]
        await asyncio.sleep(0)
        return super().claim_flows(type)

    claim_due = claim_flows  # type: ignore[assignment]

    async def complete_jobs(self, jobs: Any, **kwargs: Any) -> Any:
        return super().complete_jobs(jobs)

    async def complete_many(self, partition_key: Any, jobs: Any, **kwargs: Any) -> Any:
        return super().complete_jobs(jobs)

    async def retry_many(self, partition_key: Any, jobs: Any, **kwargs: Any) -> Any:
        return super().retry_many(partition_key, jobs)

    async def release_many(self, partition_key: Any, jobs: Any, **kwargs: Any) -> Any:  # type: ignore[override]
        return super().release_many(partition_key, jobs, **kwargs)


def released_ids(client: FakeClient) -> list[str]:
    return sorted(id for id, _reason, _run_at in client.released)


def queue_worker(client: FakeClient, **options: Any) -> QueueFlowWorker:
    return QueueFlowWorker(client, type="t", state="queued", idle_sleep_s=0.001, **options)  # type: ignore[arg-type]


@pytest.fixture
def gate() -> Any:
    """Lets a handler that outlives the test's drain end with the test."""
    event = threading.Event()
    yield event
    event.set()


def wait_until(check: Callable[[], bool]) -> None:
    deadline = time.monotonic() + 5
    while not check():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.001)


@pytest.mark.parametrize("concurrency", [1, 2])
def test_drain_finishes_what_runs_and_releases_what_did_not_start(
    concurrency: int, gate: threading.Event
) -> None:
    client = FakeClient(["a", "b", "c", "d", "e"])
    worker = queue_worker(client, concurrency=concurrency)
    started: list[str] = []

    def handler(held: Any) -> None:
        started.append(held.id)
        gate.wait(5)

    worker.start(handler)
    wait_until(lambda: len(started) == concurrency)
    threading.Timer(0.05, gate.set).start()
    result = worker.drain(timeout=5, reason="deploy")

    assert sorted(client.completed) == sorted(started)
    assert len(started) == concurrency
    assert released_ids(client) == sorted(set("abcde") - set(started))
    assert {reason for _id, reason, _run_at in client.released} == {"deploy"}
    assert (result.claimed, result.completed, result.released) == (5, concurrency, 5 - concurrency)
    assert not worker.is_running
    worker.close()


@pytest.mark.parametrize("concurrency", [1, 3])
def test_drain_out_of_time_completes_what_finished_and_releases_the_rest(
    concurrency: int, gate: threading.Event
) -> None:
    client = FakeClient(["a", "b", "c"])
    worker = queue_worker(client, concurrency=concurrency)
    running = threading.Event()

    def handler(held: Any) -> None:
        if held.id == "b":
            running.set()
            gate.wait(5)
        elif held.id == "c":
            running.wait(5)

    worker.start(handler)
    assert running.wait(5)
    if concurrency == 3:
        time.sleep(0.05)
    begun = time.monotonic()
    result = worker.drain(timeout=0.1)
    assert time.monotonic() - begun < 2

    finished = ["a"] if concurrency == 1 else ["a", "c"]
    assert client.completed == finished
    assert released_ids(client) == sorted({"a", "b", "c"} - set(finished))
    assert result.released == 3 - len(finished)

    gate.set()
    worker.close()
    assert client.completed == finished, "a Flow that was handed back was completed too"
    assert client.retried == []


def test_drain_releases_a_batch_whose_handler_runs_out_of_time(gate: threading.Event) -> None:
    client = FakeClient(["a", "b"])
    worker = queue_worker(client)
    running = threading.Event()

    def handler(jobs: Any) -> None:
        running.set()
        gate.wait(5)

    worker.start(handler, batch_handler=True)
    assert running.wait(5)
    assert worker.drain(timeout=0.05).released == 2
    gate.set()
    worker.close()
    assert client.completed == []


def test_a_queue_handler_releases_its_flow() -> None:
    client = FakeClient(["a", "b", "c"], ["d", "e"])
    worker = queue_worker(client)
    result = worker.run_once(
        lambda held: release(reason="wrong model", run_at_ms=9) if held.id == "b" else None
    )
    assert client.released == [("b", "wrong model", 9)]
    assert client.completed == ["a", "c"]
    assert (result.completed, result.released) == (2, 1)

    assert worker.run_batch_once(lambda jobs: release()).released == 2
    assert released_ids(client) == ["b", "d", "e"]


def test_a_lease_that_is_gone_does_not_fail_a_drain(gate: threading.Event) -> None:
    client = FakeClient(["a", "b"], release_error="ERR stale flow lease")
    worker = queue_worker(client)
    running = threading.Event()

    def handler(held: Any) -> None:
        running.set()
        gate.wait(5)

    worker.start(handler)
    assert running.wait(5)
    threading.Timer(0.05, gate.set).start()
    assert worker.drain(timeout=5).released == 0
    worker.close()


def test_a_server_without_release_fails_the_drain_after_the_completions(
    gate: threading.Event,
) -> None:
    client = FakeClient(["a", "b"], release_error="ERR unknown command 'FLOW.RELEASE_MANY'")
    worker = queue_worker(client)
    running = threading.Event()

    def handler(held: Any) -> None:
        running.set()
        gate.wait(5)

    worker.start(handler)
    assert running.wait(5)
    threading.Timer(0.05, gate.set).start()
    with pytest.raises(FerricStoreError, match="unknown command"):
        worker.drain(timeout=5)
    assert client.completed == ["a"]


def test_drain_from_the_workers_own_thread_only_asks() -> None:
    client = FakeClient(["a", "b"])
    worker = queue_worker(client)

    def handler(held: Any) -> None:
        worker.drain(timeout=5)

    worker.run_forever(handler)
    assert client.completed == ["a"]
    assert released_ids(client) == ["b"]
    worker.close()


def test_a_drained_worker_can_run_again() -> None:
    client = FakeClient(["a"])
    worker = queue_worker(client)
    worker.start(lambda held: None)
    wait_until(lambda: client.completed == ["a"])
    worker.drain()
    client.batches.append([job("b")])
    worker.start(lambda held: None)
    wait_until(lambda: client.completed == ["a", "b"])
    worker.close()
    assert client.released == []


@pytest.mark.parametrize("apply_async_depth", [0, 2])
def test_a_workflow_worker_drains(apply_async_depth: int, gate: threading.Event) -> None:
    client = FakeClient(["a", "b", "c"])
    workflow = FlowWorkflow(client, type="t")  # type: ignore[arg-type]
    running = threading.Event()

    @workflow.state("queued", claim_payload=False, claim_record=False)
    def queued(ctx: Any) -> Any:
        running.set()
        gate.wait(5)
        return complete()

    worker = WorkflowWorker(workflow, idle_sleep_s=0.001, apply_async_depth=apply_async_depth)
    worker.start()
    assert running.wait(5)
    threading.Timer(0.05, gate.set).start()
    result = worker.drain(timeout=5)
    assert client.completed == ["a"]
    assert released_ids(client) == ["b", "c"]
    assert (result.applied, result.released) == (1, 2)
    worker.close()


def test_a_workflow_worker_out_of_time_applies_what_finished(gate: threading.Event) -> None:
    client = FakeClient(["a", "b", "c"])
    workflow = FlowWorkflow(client, type="t")  # type: ignore[arg-type]
    running = threading.Event()

    @workflow.state("queued", claim_payload=False, claim_record=False)
    def queued(ctx: Any) -> Any:
        if ctx.id == "b":
            running.set()
            gate.wait(5)
        return complete()

    worker = WorkflowWorker(workflow, idle_sleep_s=0.001)
    worker.start()
    assert running.wait(5)
    result = worker.drain(timeout=0.05)
    assert client.completed == ["a"]
    assert released_ids(client) == ["b", "c"]
    assert (result.applied, result.released) == (1, 2)
    gate.set()
    worker.close()
    assert client.completed == ["a"]


def async_worker(client: AsyncFakeClient, **options: Any) -> AsyncQueueFlowWorker:
    return AsyncQueueFlowWorker(client, type="t", state="queued", idle_sleep_s=0.001, **options)


@pytest.mark.parametrize("concurrency", [1, 2])
def test_an_async_worker_drains(concurrency: int) -> None:
    async def scenario() -> None:
        client = AsyncFakeClient(["a", "b", "c", "d"])
        worker = async_worker(client, concurrency=concurrency)
        started: list[str] = []
        gate = asyncio.Event()
        all_started = asyncio.Event()

        async def handler(held: Any) -> None:
            started.append(held.id)
            if len(started) == concurrency:
                all_started.set()
            await gate.wait()

        worker.start(handler)
        await asyncio.wait_for(all_started.wait(), 5)
        asyncio.get_running_loop().call_later(0.05, gate.set)
        result = await worker.drain(timeout=5, reason="deploy")
        assert sorted(client.completed) == sorted(started)
        assert released_ids(client) == sorted(set("abcd") - set(started))
        assert (result.completed, result.released) == (concurrency, 4 - concurrency)
        await worker.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("batch", [["b"], ["a", "b", "c"]])
@pytest.mark.parametrize("concurrency", [1, 3])
def test_an_async_worker_out_of_time_cancels_what_runs(batch: list[str], concurrency: int) -> None:
    async def scenario() -> None:
        client = AsyncFakeClient(batch)
        worker = async_worker(client, concurrency=concurrency)
        running = asyncio.Event()
        cancelled: list[str] = []

        async def handler(held: Any) -> None:
            if held.id == "b":
                running.set()
                try:
                    await asyncio.sleep(60)
                except asyncio.CancelledError:
                    cancelled.append(held.id)
                    raise

        worker.start(handler)
        await running.wait()
        await asyncio.sleep(0.02)
        result = await worker.drain(timeout=0.02)
        finished = [id for id in batch if id == "a" or (id == "c" and concurrency == 3)]
        assert client.completed == finished
        assert released_ids(client) == sorted(set(batch) - set(finished))
        assert result.released == len(batch) - len(finished)
        await worker.close()
        assert cancelled == ["b"]
        assert client.completed == finished

    asyncio.run(scenario())


def test_an_async_batch_handler_out_of_time_is_cancelled() -> None:
    async def scenario() -> None:
        client = AsyncFakeClient(["a", "b"])
        worker = async_worker(client)
        running = asyncio.Event()

        async def handler(jobs: Any) -> None:
            running.set()
            await asyncio.sleep(60)

        worker.start(handler, batch_handler=True)
        await running.wait()
        assert (await worker.drain(timeout=0.02)).released == 2
        await worker.close()
        assert client.completed == []

    asyncio.run(scenario())


def test_an_async_queue_drains_every_worker() -> None:
    async def scenario() -> None:
        client = AsyncFakeClient(["a"], ["b"])
        queue = AsyncQueueFlow(client, type="t", workers=2, idle_sleep_s=0.001)
        started: list[str] = []
        all_started = asyncio.Event()

        async def handler(held: Any) -> None:
            started.append(held.id)
            if len(started) == 2:
                all_started.set()
            await asyncio.sleep(60)

        queue.start(handler)
        await asyncio.wait_for(all_started.wait(), 5)
        results = await queue.drain(timeout=0.02)
        assert sum(result.released for result in results) == 2
        assert released_ids(client) == ["a", "b"]
        await queue.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("concurrency", [1, 3])
def test_an_async_workflow_drains(concurrency: int) -> None:
    async def scenario() -> None:
        client = AsyncFakeClient(["a", "b", "c"])
        workflow = AsyncWorkflow(
            client, type="t", concurrency=concurrency, idle_sleep_s=0.001, claim_payload=False
        )
        running = asyncio.Event()

        @workflow.state("queued")
        async def queued(ctx: Any) -> Any:
            if ctx.id == "b":
                running.set()
                await asyncio.sleep(60)
            return complete()

        workflow.start_workers()
        await running.wait()
        await asyncio.sleep(0.02)
        result = await workflow.drain(timeout=0.02)
        finished = ["a"] if concurrency == 1 else ["a", "c"]
        assert client.completed == finished
        assert released_ids(client) == sorted({"a", "b", "c"} - set(finished))
        assert (result.applied, result.released) == (len(finished), 3 - len(finished))
        await workflow.close()

    asyncio.run(scenario())


def two_states(client: FakeClient) -> None:
    """One claim that answers Flows of two states."""
    states = {"a": "queued", "b": "queued", "c": "ready"}
    client.batches = [
        [ClaimedFlow(id, b"lease", 1, partition_key="p", run_state=states[id]) for id in states]
    ]


@pytest.mark.parametrize("apply_async_depth", [0, 1])
def test_a_drain_releases_the_states_a_workflow_worker_did_not_reach(
    apply_async_depth: int, gate: threading.Event
) -> None:
    client = FakeClient()
    two_states(client)
    workflow = FlowWorkflow(client, type="t")  # type: ignore[arg-type]
    running = threading.Event()

    def handler(ctx: Any) -> Any:
        running.set()
        gate.wait(5)
        return complete()

    for name in ("queued", "ready"):
        workflow.state(name, claim_payload=False, claim_record=False)(handler)
    worker = WorkflowWorker(
        workflow, idle_sleep_s=0.001, block_ms=10, apply_async_depth=apply_async_depth
    )
    worker.start()
    assert running.wait(5)
    assert worker.drain(timeout=0.05).released == 3
    assert released_ids(client) == ["a", "b", "c"]
    gate.set()
    worker.close()
    assert client.completed == []


def test_a_drain_releases_the_states_an_async_workflow_did_not_reach() -> None:
    async def scenario() -> None:
        client = AsyncFakeClient()
        two_states(client)
        workflow = AsyncWorkflow(
            client,
            type="t",
            states=["queued", "ready"],
            concurrency=1,
            idle_sleep_s=0.001,
            claim_payload=False,
            block_ms=10,
        )
        running = asyncio.Event()

        async def handler(ctx: Any) -> Any:
            running.set()
            await asyncio.sleep(60)

        for name in ("queued", "ready"):
            workflow.state(name)(handler)
        workflow.start_workers()
        await asyncio.wait_for(running.wait(), 5)
        assert (await workflow.drain(timeout=0.02)).released == 3
        assert released_ids(client) == ["a", "b", "c"]
        await workflow.close()

    asyncio.run(scenario())


def test_a_drain_releases_the_flows_claimed_ahead(gate: threading.Event) -> None:
    class PrefetchClient(FakeClient):
        def claim_flows_future(self, type: str, **kwargs: Any) -> Future[list[ClaimedFlow]]:
            future: Future[list[ClaimedFlow]] = Future()
            future.set_result(self.claim_flows(type))
            return future

    client = PrefetchClient(["a"], ["b"], ["c"])
    worker = queue_worker(client, claim_prefetch=2, block_ms=10)
    running = threading.Event()

    def handler(held: Any) -> None:
        running.set()
        gate.wait(5)

    worker.start(handler)
    assert running.wait(5)
    worker.drain(timeout=0.05)
    claimed = sorted({"a", "b", "c"} - {held.id for batch in client.batches for held in batch})
    assert len(claimed) > 1
    assert released_ids(client) == claimed
    gate.set()
    worker.close()
    assert client.completed == []


def test_one_batch_that_fails_does_not_keep_a_drain_from_the_others() -> None:
    class FailingClient(AsyncFakeClient):
        async def complete_many(self, partition_key: Any, jobs: Any, **kwargs: Any) -> Any:
            raise ConnectionError("lost")

    async def scenario() -> None:
        client = FailingClient(["a", "b"], ["c", "d"])
        workflow = AsyncWorkflow(
            client, type="t", workers=2, concurrency=2, idle_sleep_s=0.001, claim_payload=False
        )
        running: set[str] = set()
        both = asyncio.Event()

        @workflow.state("queued")
        async def queued(ctx: Any) -> Any:
            running.add(ctx.id)
            if len(running) == 4:
                both.set()
            if ctx.id in {"b", "d"}:
                await asyncio.sleep(60)
            return complete()

        workflow.start_workers()
        await asyncio.wait_for(both.wait(), 5)
        await asyncio.sleep(0)
        with pytest.raises(ConnectionError, match="lost"):
            await workflow.drain(timeout=0.02)
        assert released_ids(client) == ["b", "d"]
        await workflow.close()

    asyncio.run(scenario())


class ClaimAheadClient(FakeClient):
    """Answers claims made ahead at once, or when ``answer`` is called."""

    def __init__(self, *batches: list[str], hold_from: int | None = None) -> None:
        super().__init__(*batches)
        self.hold_from = hold_from
        self.waiting: list[Future[list[ClaimedFlow]]] = []
        self.asked = 0

    def claim_flows_future(self, type: str, **kwargs: Any) -> Future[list[ClaimedFlow]]:
        future: Future[list[ClaimedFlow]] = Future()
        if self.hold_from is not None and self.asked >= self.hold_from:
            self.waiting.append(future)
        else:
            future.set_result(self.claim_flows(type))
        self.asked += 1
        return future

    def answer(self) -> None:
        for future in self.waiting:
            future.set_result(self.claim_flows("t"))


class Draining:
    """A drain on its own thread, so that a test can look while it waits."""

    def __init__(self, worker: Any, timeout: float = 5) -> None:
        self.result: Any = None
        self.thread = threading.Thread(target=self._run, args=(worker, timeout))
        self.thread.start()

    def _run(self, worker: Any, timeout: float) -> None:
        self.result = worker.drain(timeout=timeout)

    def finish(self) -> Any:
        self.thread.join(5)
        assert not self.thread.is_alive()
        return self.result


@pytest.mark.parametrize("concurrency", [1, 2])
def test_drain_releases_what_did_not_start_while_a_handler_still_runs(
    concurrency: int, gate: threading.Event
) -> None:
    client = FakeClient(["a", "b", "c", "d"])
    worker = queue_worker(client, concurrency=concurrency)
    started: list[str] = []

    def handler(held: Any) -> None:
        started.append(held.id)
        gate.wait(5)

    worker.start(handler)
    wait_until(lambda: len(started) == concurrency)
    draining = Draining(worker)
    wait_until(lambda: len(client.released) == 4 - concurrency)
    assert client.completed == []
    gate.set()
    result = draining.finish()
    assert (result.completed, result.released) == (concurrency, 4 - concurrency)
    assert len(client.released) == 4 - concurrency
    assert sorted(client.completed) == sorted(started)
    worker.close()


@pytest.mark.parametrize("held_back", [False, True])
def test_drain_releases_a_batch_claimed_ahead_once(held_back: bool, gate: threading.Event) -> None:
    client = ClaimAheadClient(["a"], ["b"], hold_from=1 if held_back else None)
    worker = queue_worker(client, claim_prefetch=2, block_ms=10)
    running = threading.Event()

    def handler(held: Any) -> None:
        running.set()
        gate.wait(5)

    worker.start(handler)
    assert running.wait(5)
    draining = Draining(worker)
    if held_back:
        time.sleep(0.02)
        assert client.released == []
        client.answer()
    wait_until(lambda: released_ids(client) == ["b"])
    assert client.completed == []
    gate.set()
    assert draining.finish().released == 1
    worker.close()
    assert released_ids(client) == ["b"], "the batch was handed back twice"
    assert client.completed == ["a"]


def test_a_batch_claimed_ahead_and_released_in_time_is_not_released_again(
    gate: threading.Event,
) -> None:
    client = ClaimAheadClient(["a"], ["b"])
    worker = queue_worker(client, claim_prefetch=2, block_ms=10)
    running = threading.Event()

    def handler(held: Any) -> None:
        running.set()
        gate.wait(5)

    worker.start(handler)
    assert running.wait(5)
    assert worker.drain(timeout=0.05).released == 2
    gate.set()
    worker.close()
    assert released_ids(client) == ["a", "b"]


@pytest.mark.parametrize("apply_async_depth", [0, 1])
def test_a_workflow_worker_releases_other_states_while_a_handler_still_runs(
    apply_async_depth: int, gate: threading.Event
) -> None:
    client = FakeClient()
    two_states(client)
    workflow = FlowWorkflow(client, type="t")  # type: ignore[arg-type]
    running = threading.Event()

    def handler(ctx: Any) -> Any:
        running.set()
        gate.wait(5)
        return complete()

    for name in ("queued", "ready"):
        workflow.state(name, claim_payload=False, claim_record=False)(handler)
    worker = WorkflowWorker(
        workflow, idle_sleep_s=0.001, block_ms=10, apply_async_depth=apply_async_depth
    )
    worker.start()
    assert running.wait(5)
    draining = Draining(worker)
    wait_until(lambda: released_ids(client) == ["b", "c"])
    assert client.completed == []
    gate.set()
    result = draining.finish()
    assert (result.applied, result.released) == (1, 2)
    worker.close()
    assert released_ids(client) == ["b", "c"]
    assert client.completed == ["a"]


@pytest.mark.parametrize("kind", ["queue", "workflow"])
def test_an_async_drain_releases_what_did_not_start_while_a_handler_still_runs(kind: str) -> None:
    async def scenario() -> None:
        client = AsyncFakeClient(["a", "b", "c"])
        running = asyncio.Event()
        gate = asyncio.Event()

        async def handler(held: Any) -> Any:
            running.set()
            await gate.wait()
            return complete() if kind == "workflow" else None

        worker: Any
        if kind == "queue":
            worker = async_worker(client, concurrency=1)
            worker.start(handler)
        else:
            worker = AsyncWorkflow(
                client, type="t", concurrency=1, idle_sleep_s=0.001, claim_payload=False
            )
            worker.state("queued")(handler)
            worker.start_workers()
        await asyncio.wait_for(running.wait(), 5)
        draining = asyncio.create_task(worker.drain(timeout=5))
        for _ in range(1000):
            if client.released:
                break
            await asyncio.sleep(0.001)
        assert released_ids(client) == ["b", "c"]
        assert client.completed == []
        gate.set()
        assert (await draining).released == 2
        assert client.completed == ["a"]
        assert released_ids(client) == ["b", "c"]
        await worker.close()

    asyncio.run(scenario())


def renewed(job: Any) -> ClaimedFlow:
    return ClaimedFlow(job.id, b"renewed", job.fencing_token + 1, partition_key="p")


class AdvancingClient(FakeClient):
    def __init__(self, *batches: list[str]) -> None:
        super().__init__(*batches)
        self.leases: list[tuple[str, bytes, int]] = []

    def advance(self, job: Any, **kwargs: Any) -> ClaimedFlow:
        return renewed(job)

    def release_many(self, partition_key: Any, jobs: Any, **kwargs: Any) -> Any:
        self.leases.extend((job.id, job.lease_token, job.fencing_token) for job in jobs)
        return super().release_many(partition_key, jobs, **kwargs)


class AsyncAdvancingClient(AsyncFakeClient):
    def __init__(self, *batches: list[str]) -> None:
        super().__init__(*batches)
        self.leases: list[tuple[str, bytes, int]] = []

    async def advance(self, job: Any, **kwargs: Any) -> ClaimedFlow:
        return renewed(job)

    async def release_many(self, partition_key: Any, jobs: Any, **kwargs: Any) -> Any:  # type: ignore[override]
        self.leases.extend((job.id, job.lease_token, job.fencing_token) for job in jobs)
        return await super().release_many(partition_key, jobs, **kwargs)


def test_a_drain_releases_the_lease_a_step_renewed(gate: threading.Event) -> None:
    client = AdvancingClient(["a"])
    workflow = FlowWorkflow(client, type="t")  # type: ignore[arg-type]
    running = threading.Event()

    @workflow.state("queued", claim_payload=False, claim_record=False)
    def queued(ctx: Any) -> Any:
        ctx.advance(to_state="queued")
        running.set()
        gate.wait(5)
        return complete()

    worker = WorkflowWorker(workflow, idle_sleep_s=0.001)
    worker.start()
    assert running.wait(5)
    assert worker.drain(timeout=0.02).released == 1
    assert client.leases == [("a", b"renewed", 2)]
    gate.set()
    worker.close()


def test_an_async_drain_releases_the_lease_a_step_renewed() -> None:
    async def scenario() -> None:
        client = AsyncAdvancingClient(["a"])
        workflow = AsyncWorkflow(client, type="t", idle_sleep_s=0.001, claim_payload=False)
        running = asyncio.Event()

        @workflow.state("queued")
        async def queued(ctx: Any) -> Any:
            await ctx.advance(to_state="queued")
            running.set()
            await asyncio.sleep(60)

        workflow.start_workers()
        await asyncio.wait_for(running.wait(), 5)
        assert (await workflow.drain(timeout=0.02)).released == 1
        assert client.leases == [("a", b"renewed", 2)]
        await workflow.close()

    asyncio.run(scenario())
