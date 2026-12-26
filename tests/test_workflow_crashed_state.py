"""A claim also brings Flows whose worker died in another state. Their own state decides."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from ferricstore import ClaimedFlow, FlowRecord, FlowWorkflow
from ferricstore.async_worker import AsyncWorkflow
from ferricstore.errors import FerricStoreError
from ferricstore.workflow import complete


def compact(id: str, state: str | None) -> ClaimedFlow:
    return ClaimedFlow(
        id=id, partition_key="p", lease_token=id.encode(), fencing_token=1, run_state=state
    )


def record(id: str, state: str | None) -> FlowRecord:
    return FlowRecord(
        id=id,
        type="order",
        state="running",
        run_state=state,
        partition_key="p",
        lease_token=id.encode(),
        fencing_token=1,
    )


class FakeClient:
    """Answers the first claim with these Flows, and remembers what became of each."""

    def __init__(self, *flows: Any, stale: bool = False, broken: bool = False) -> None:
        self.flows = list(flows)
        self.stale = stale
        self.broken = broken
        self.claims: list[dict[str, Any]] = []
        self.completed: list[str] = []
        self.moved: list[tuple[str, str, str]] = []

    def claim_flows(self, type: str, **options: Any) -> list[Any]:
        self.claims.append(options)
        claimed, self.flows = self.flows, []
        return claimed

    claim_due = claim_flows

    def complete(self, id: str, **_options: Any) -> bytes:
        self.completed.append(id)
        return b"OK"

    def complete_many(self, _partition: Any, jobs: Any, **_options: Any) -> list[Any]:
        return [self.complete(job.id) for job in jobs]

    def transition_many(
        self, _partition: Any, *, from_state: str, to_state: str, items: Any, independent: bool
    ) -> list[Any]:
        assert independent is True
        if self.stale:
            return [[b"error", b"ERR stale flow lease"] for _ in items]
        if self.broken:
            return [[b"error", b"ERR disk is full"] for _ in items]
        self.moved.extend((item.id, from_state, to_state) for item in items)
        return [b"OK"] * len(items)


COMPACT: dict[str, Any] = {"claim_record": False, "claim_payload": False}


def orders(client: FakeClient, ran: list[tuple[str, str]], **states: Any) -> FlowWorkflow:
    """A workflow with one handler for each state, that notes what it ran."""
    workflow = FlowWorkflow(client, type="order", initial_state="charge")

    def add(state: str, options: dict[str, Any]) -> None:
        @workflow.state(state, **options)
        def handler(ctx: Any) -> Any:
            ran.append((state, ctx.job.id))
            return complete()

    for state, options in states.items():
        add(state, options)
    return workflow


@pytest.mark.parametrize(("make", "options"), [(record, {}), (compact, COMPACT)])
@pytest.mark.parametrize("apply_async_depth", [0, 1])
def test_worker_runs_the_handler_of_the_state_the_flow_is_in(
    make: Any, options: Any, apply_async_depth: int
) -> None:
    client = FakeClient(make("new", "charge"), make("crashed", "ship"))
    ran: list[tuple[str, str]] = []
    workflow = orders(client, ran, charge=options, ship=options)
    worker = workflow.worker(apply_async_depth=apply_async_depth)

    result = worker.run_once()
    flushed = worker.close()

    assert client.claims[0]["state"] == "charge"
    assert ran == [("charge", "new"), ("ship", "crashed")]
    assert sorted(client.completed) == ["crashed", "new"]
    assert client.moved == []
    assert result.claimed == 2
    assert result.applied + flushed.applied == 2


def test_compact_claims_ask_for_the_state() -> None:
    client = FakeClient()
    workflow = orders(client, [], charge=COMPACT)

    workflow.worker().run_once()

    assert client.claims[0]["include_state"] is True


@pytest.mark.parametrize(("make", "options"), [(record, {}), (compact, COMPACT)])
def test_worker_puts_back_a_flow_of_a_state_it_does_not_work_on(make: Any, options: Any) -> None:
    client = FakeClient(make("crashed", "ship"), make("new", "charge"), make("waits", "paid"))
    ran: list[tuple[str, str]] = []
    workflow = orders(client, ran, charge=options, ship=options)

    result = workflow.worker(state="charge").run_once()

    assert ran == [("charge", "new")]
    assert client.moved == [("crashed", "running", "ship"), ("waits", "running", "paid")]
    assert (result.claimed, result.applied, result.released) == (3, 1, 2)


def test_worker_puts_back_a_flow_when_the_claim_did_not_bring_what_its_state_needs() -> None:
    for needs in ({"claim_payload": True}, {"claim_values": ["card"]}, {"lease_ms": 60_000}):
        client = FakeClient(compact("crashed", "ship"))
        ran: list[tuple[str, str]] = []
        workflow = orders(client, ran, charge=COMPACT, ship={**COMPACT, **needs})

        result = workflow.worker().run_once()

        assert ran == []
        assert client.moved == [("crashed", "running", "ship")]
        assert (result.claimed, result.applied, result.released) == (1, 0, 1)


def test_worker_goes_on_when_somebody_else_has_the_flow_by_now() -> None:
    client = FakeClient(record("crashed", "ship"), record("new", "charge"), stale=True)
    ran: list[tuple[str, str]] = []

    result = orders(client, ran, charge={}).worker().run_once()

    assert ran == [("charge", "new")]
    assert (result.claimed, result.applied, result.released) == (2, 1, 0)


def test_worker_reports_why_a_flow_could_not_go_back() -> None:
    client = FakeClient(record("crashed", "ship"), broken=True)

    with pytest.raises(FerricStoreError, match="disk is full"):
        orders(client, [], charge={}).worker().run_once()


def test_worker_takes_the_asked_state_when_the_server_does_not_say_it() -> None:
    client = FakeClient(compact("new", None))
    ran: list[tuple[str, str]] = []

    orders(client, ran, charge=COMPACT, ship=COMPACT).worker().run_once()

    assert ran == [("charge", "new")]


def test_waiting_worker_names_its_states_and_puts_back_the_others() -> None:
    client = FakeClient(compact("new", "charge"), compact("crashed", "paid"))
    ran: list[tuple[str, str]] = []
    options = {**COMPACT, "lease_ms": 60_000}
    workflow = orders(client, ran, charge=options, ship=options)

    result = workflow.worker(block_ms=1_000).run_once()

    assert client.claims[0]["states"] == ["charge", "ship"]
    assert client.claims[0]["lease_ms"] == 60_000
    assert ran == [("charge", "new")]
    assert client.moved == [("crashed", "running", "paid")]
    assert (result.claimed, result.applied, result.released) == (2, 1, 1)


def test_waiting_worker_asks_for_one_state_at_a_time_when_their_leases_differ() -> None:
    client = FakeClient()
    workflow = orders(client, [], charge=COMPACT, ship={**COMPACT, "lease_ms": 60_000})
    worker = workflow.worker(block_ms=1_000)

    worker.run_once()
    worker.run_once()

    assert [(claim["state"], claim["lease_ms"]) for claim in client.claims] == [
        ("charge", 30_000),
        ("ship", 60_000),
    ]


@pytest.mark.parametrize("run", ["run_once", "run_batch_once"])
@pytest.mark.parametrize(("make", "options"), [(record, {}), (compact, COMPACT)])
def test_one_turn_by_hand_follows_the_same_rule(run: str, make: Any, options: Any) -> None:
    client = FakeClient(make("crashed", "ship"), make("waits", "paid"), make("new", "charge"))
    ran: list[tuple[str, str]] = []
    workflow = orders(client, ran, charge=options, ship=options)

    answers = getattr(workflow, run)("charge", worker="shop-1", limit=10)

    assert answers == [b"OK", b"OK"]
    assert ran == [("ship", "crashed"), ("charge", "new")]
    assert client.moved == [("waits", "running", "paid")]


def test_claimed_batch_runs_every_flow_in_its_own_state() -> None:
    client = FakeClient(record("a", "charge"), record("b", "ship"), record("c", "charge"))
    ran: list[tuple[str, str]] = []
    workflow = orders(client, ran, charge={}, ship={})
    jobs = workflow.claim_due("charge", worker="shop-1", limit=10)

    assert workflow.handle_claimed_batch("charge", jobs) == [b"OK"] * 3
    assert ran == [("charge", "a"), ("charge", "c"), ("ship", "b")]
    assert workflow.handle_claimed_batch_count("charge", jobs) == 3


def test_claimed_batch_runs_nothing_when_a_state_has_no_handler() -> None:
    client = FakeClient(record("a", "charge"), record("b", "ship"))
    ran: list[tuple[str, str]] = []
    workflow = orders(client, ran, charge={})
    jobs = workflow.claim_due("charge", worker="shop-1", limit=10)

    with pytest.raises(FerricStoreError, match="no handler for state 'ship'"):
        workflow.handle_claimed_batch("charge", jobs)
    assert ran == []


class AsyncFakeClient(FakeClient):
    async def claim_flows(self, type: str, **options: Any) -> list[Any]:  # type: ignore[override]
        return super().claim_flows(type, **options)

    async def claim_due(self, type: str, **options: Any) -> list[Any]:  # type: ignore[override]
        return super().claim_flows(type, **options)

    async def complete_many(  # type: ignore[override]
        self, partition: Any, jobs: Any, **options: Any
    ) -> list[Any]:
        return super().complete_many(partition, jobs, **options)

    async def transition_many(  # type: ignore[override]
        self, partition: Any, **options: Any
    ) -> list[Any]:
        return super().transition_many(partition, **options)


def async_orders(
    client: FakeClient, ran: list[tuple[str, str]], *handled: str, **options: Any
) -> AsyncWorkflow:
    workflow = AsyncWorkflow(client, type="order", states=list(handled), **options)

    def add(state: str) -> None:
        @workflow.state(state)
        async def handler(ctx: Any) -> Any:
            ran.append((state, ctx.job.id))
            return complete()

    for state in handled:
        add(state)
    return workflow


@pytest.mark.parametrize(("make", "options"), [(record, {"claim_payload": True}), (compact, {})])
def test_async_worker_runs_the_handler_of_the_state_the_flow_is_in(make: Any, options: Any) -> None:
    async def run() -> None:
        client = AsyncFakeClient(
            make("new", "charge"), make("crashed", "ship"), make("waits", "paid")
        )
        ran: list[tuple[str, str]] = []
        workflow = async_orders(client, ran, "charge", "ship", **options)

        result = await workflow.run_once()

        assert client.claims[0]["state"] == "charge"
        assert ran == [("charge", "new"), ("ship", "crashed")]
        assert sorted(client.completed) == ["crashed", "new"]
        assert client.moved == [("waits", "running", "paid")]
        assert (result.claimed, result.applied, result.released) == (3, 2, 1)

    asyncio.run(run())


def test_async_compact_claims_ask_for_the_state() -> None:
    async def run() -> None:
        client = AsyncFakeClient(compact("new", None))
        ran: list[tuple[str, str]] = []

        await async_orders(client, ran, "charge").run_once()

        assert client.claims[0]["include_state"] is True
        assert ran == [("charge", "new")]

    asyncio.run(run())


def test_async_worker_goes_on_when_somebody_else_has_the_flow_by_now() -> None:
    async def run() -> None:
        client = AsyncFakeClient(compact("crashed", "ship"), compact("new", "charge"), stale=True)
        ran: list[tuple[str, str]] = []

        result = await async_orders(client, ran, "charge").run_once()

        assert ran == [("charge", "new")]
        assert (result.claimed, result.applied, result.released) == (2, 1, 0)

    asyncio.run(run())


def test_async_waiting_worker_names_its_states_and_puts_back_the_others() -> None:
    async def run() -> None:
        client = AsyncFakeClient(compact("new", "charge"), compact("crashed", "paid"))
        ran: list[tuple[str, str]] = []

        result = await async_orders(client, ran, "charge", "ship", block_ms=1_000).run_once()

        assert client.claims[0]["states"] == ["charge", "ship"]
        assert ran == [("charge", "new")]
        assert client.moved == [("crashed", "running", "paid")]
        assert (result.claimed, result.applied, result.released) == (2, 1, 1)

    asyncio.run(run())


def test_put_back_failure_releases_held_local_jobs_and_leaves_drain_clean() -> None:
    class _ReleaseTrackingClient(FakeClient):
        def __init__(self, *flows: Any) -> None:
            super().__init__(*flows, broken=True)
            self.released_ids: list[str] = []

        def release_many(self, _partition: Any, items: Any, **_kw: Any) -> list[bytes]:
            self.released_ids.extend(item.id for item in items)
            return [b"OK"] * len(items)

    sync_client = _ReleaseTrackingClient(record("local-ok", "charge"), record("other", "ship"))
    ran: list[tuple[str, str]] = []
    worker = orders(sync_client, ran, charge={}).worker()
    with pytest.raises(FerricStoreError, match="disk is full"):
        worker.run_once()
    assert ran == []
    assert sync_client.released_ids == ["local-ok"]
    assert worker._drain.batches() == []
    worker.close()

    class _AsyncReleaseTrackingClient(_ReleaseTrackingClient):
        async def claim_flows(self, type: str, **options: Any) -> list[Any]:  # type: ignore[override]
            return super().claim_flows(type, **options)

        async def claim_due(self, type: str, **options: Any) -> list[Any]:  # type: ignore[override]
            return super().claim_flows(type, **options)

        async def transition_many(  # type: ignore[override]
            self, partition: Any, **options: Any
        ) -> list[Any]:
            return super().transition_many(partition, **options)

        async def release_many(  # type: ignore[override]
            self, partition: Any, items: Any, **kw: Any
        ) -> list[bytes]:
            return super().release_many(partition, items, **kw)

    async def run_async() -> None:
        async_client = _AsyncReleaseTrackingClient(
            compact("local-ok", "charge"), compact("other", "ship")
        )
        async_ran: list[tuple[str, str]] = []
        wf = async_orders(async_client, async_ran, "charge")
        with pytest.raises(FerricStoreError, match="disk is full"):
            await wf.run_once()
        assert async_ran == []
        assert async_client.released_ids == ["local-ok"]
        assert wf._drain.batches() == []
        await wf.close()

    asyncio.run(run_async())


def test_missing_and_reserved_run_state_are_handled_without_crashing() -> None:
    class _ReleasingClient(FakeClient):
        def __init__(self, *flows: Any) -> None:
            super().__init__(*flows)
            self.released_ids: list[str] = []

        def release_many(self, _partition: Any, items: Any, **_kw: Any) -> list[bytes]:
            self.released_ids.extend(item.id for item in items)
            return [b"OK"] * len(items)

    # Multi-state claim (asked=None) where one job has run_state=None and another has "running".
    sync_client = _ReleasingClient(
        compact("good", "charge"),
        compact("missing", None),
        compact("reserved", "running"),
        compact("terminal", "completed"),
    )
    ran: list[tuple[str, str]] = []
    wf = orders(sync_client, ran, charge=COMPACT, ship=COMPACT)
    result = wf.worker(block_ms=1_000).run_once()
    assert ran == [("charge", "good")]
    assert sync_client.moved == []
    assert sync_client.released_ids == ["missing", "reserved", "terminal"]
    assert (result.claimed, result.applied, result.released) == (4, 1, 3)

    class _AsyncReleasingClient(_ReleasingClient):
        async def claim_flows(self, type: str, **options: Any) -> list[Any]:  # type: ignore[override]
            return super().claim_flows(type, **options)

        async def complete_many(  # type: ignore[override]
            self, partition: Any, jobs: Any, **options: Any
        ) -> list[Any]:
            return super().complete_many(partition, jobs, **options)

        async def release_many(  # type: ignore[override]
            self, partition: Any, items: Any, **kw: Any
        ) -> list[bytes]:
            return super().release_many(partition, items, **kw)

    async def run_async() -> None:
        async_client = _AsyncReleasingClient(
            compact("good", "charge"),
            compact("missing", None),
            compact("reserved", "running"),
        )
        async_ran: list[tuple[str, str]] = []
        a_wf = async_orders(async_client, async_ran, "charge", "ship", block_ms=1_000)
        a_result = await a_wf.run_once()
        assert async_ran == [("charge", "good")]
        assert async_client.moved == []
        assert async_client.released_ids == ["missing", "reserved"]
        assert (a_result.claimed, a_result.applied, a_result.released) == (3, 1, 2)
        await a_wf.close()

    asyncio.run(run_async())
