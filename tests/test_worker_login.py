"""Unit tests for automatic zero-config worker self-renewal and clock-skew-safe scheduling."""

from __future__ import annotations

import asyncio
import queue
import threading
import time
from typing import Any

import pytest

from ferricstore import (
    FerricStoreError,
    FlowRecord,
    HttpError,
    LoginExpiringEvent,
    OverloadedError,
    TemporaryLoginRenewal,
    WorkerConfig,
)
from ferricstore.errors import RequestOutcomeUnknownError
from ferricstore.protocol_push import SyncFlowPushSubscription
from ferricstore.protocol_push_async import AsyncFlowPushSubscription
from ferricstore.worker_login import (
    AsyncLoginKeeper,
    LoginClock,
    LoginKeeper,
    compute_renewal_delay_ms,
    compute_retry_backoff_ms,
)
from ferricstore.worker_recovery import ServerPauses
from ferricstore.workflow import complete
from tests.worker_fakes import KINDS, AsyncServer, Server, queue_worker, workflow_worker


class _TempLoginServer(Server):
    """Fake server supporting configurable ACL RENEW behavior and username."""

    def __init__(
        self,
        *claims: Any,
        username: str | None = "mailer.abc",
        renew_outcomes: list[Any] | None = None,
        server_now_ms: int = 1_700_000_000_000,
        lease_deadline_ms: int | None = None,
    ) -> None:
        super().__init__(*claims)
        self.username = username
        self.renew_outcomes = list(renew_outcomes or [])
        self.renew_calls: list[tuple[str, int]] = []
        self.server_now_ms = server_now_ms
        self.lease_deadline_ms = lease_deadline_ms
        self.renew_event = threading.Event()

    def claim_flows(self, type: str, **kwargs: Any) -> list[Any]:
        jobs = super().claim_flows(type, **kwargs)
        if self.lease_deadline_ms is not None and jobs:
            return [
                FlowRecord(
                    id=j.id,
                    type=type,
                    state="running",
                    partition_key=j.partition_key or "p",
                    run_state=j.run_state or "queued",
                    lease_token=j.lease_token,
                    fencing_token=j.fencing_token,
                    raw={b"lease_deadline_ms": self.lease_deadline_ms},
                )
                for j in jobs
            ]
        return jobs

    claim_due = claim_flows

    def renew_temporary_login(self, username: str, *, ttl_seconds: int) -> TemporaryLoginRenewal:
        self.renew_calls.append((username, ttl_seconds))
        self.renew_event.set()
        if self.renew_outcomes:
            outcome = self.renew_outcomes.pop(0)
            if isinstance(outcome, Exception):
                raise outcome
            if callable(outcome):
                return outcome(username, ttl_seconds)  # type: ignore[no-any-return]
            return outcome  # type: ignore[no-any-return]
        return TemporaryLoginRenewal(
            username=username,
            expires_at_ms=self.server_now_ms + 3_000,
            max_expires_at_ms=self.server_now_ms + 10_000,
        )


def _wait_until(predicate: Any, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, "timed out waiting for condition"
        time.sleep(0.005)


# ---------------------------------------------------------------------------
# Pure 4-tier clock-skew & delay math tests
# ---------------------------------------------------------------------------


def test_clock_tier1_renewal_fields_override_skewed_wall_clock() -> None:
    mono = [100_000]
    # Wall clock wildly skewed +10 years ahead!
    skewed_wall = [2_000_000_000_000]
    clock = LoginClock(monotonic_ms=lambda: mono[0], wall_ms=lambda: skewed_wall[0])

    # Tier 1a: explicit remaining_ms in ACL RENEW
    r1 = TemporaryLoginRenewal(
        username="u.1",
        expires_at_ms=1_700_000_060_000,
        max_expires_at_ms=1_700_000_300_000,
        remaining_ms=60_000,
    )
    assert clock.remaining_ms(r1) == 60_000
    # Tier 3: monotonic clock is now anchored; 10s later monotonic remaining is 50_000!
    mono[0] += 10_000
    r_no_hint = TemporaryLoginRenewal(
        username="u.1",
        expires_at_ms=1_700_000_060_000,
        max_expires_at_ms=1_700_000_300_000,
    )
    assert clock.remaining_ms(r_no_hint) == 50_000

    # Tier 1b: explicit server_now_ms
    clock2 = LoginClock(monotonic_ms=lambda: mono[0], wall_ms=lambda: skewed_wall[0])
    r2 = TemporaryLoginRenewal(
        username="u.1",
        expires_at_ms=1_700_000_050_000,
        max_expires_at_ms=1_700_000_200_000,
        server_now_ms=1_700_000_020_000,
    )
    assert clock2.remaining_ms(r2) == 30_000

    # Tier 1c: explicit ttl_ms
    clock3 = LoginClock(monotonic_ms=lambda: mono[0], wall_ms=lambda: skewed_wall[0])
    r3 = TemporaryLoginRenewal(
        username="u.1",
        expires_at_ms=1_700_000_050_000,
        max_expires_at_ms=1_700_000_200_000,
        ttl_ms=25_000,
    )
    assert clock3.remaining_ms(r3) == 25_000


def test_clock_tier2_http_date_and_flow_claim_calibration() -> None:
    mono = [50_000]
    # Wall clock skewed -2 hours behind server!
    wall = [1_700_000_000_000 - 7_200_000]
    clock = LoginClock(monotonic_ms=lambda: mono[0], wall_ms=lambda: wall[0])

    # Tier 2a: HTTP Date observation (1s granularity -> 1000ms conservative margin).
    clock.observe_server_clock(1_700_000_000_000, margin_ms=1_000)
    renewal = TemporaryLoginRenewal(
        username="u.1",
        expires_at_ms=1_700_000_010_000,
        max_expires_at_ms=1_700_000_060_000,
    )
    assert clock.remaining_ms(renewal) == 9_000

    # Advance monotonic clock by 2_000 ms (wall clock stays stuck/skewed!).
    mono[0] += 2_000
    assert clock.remaining_ms(renewal) == 7_000

    # Tier 2b: Flow claim millisecond-accurate observation replaces coarse HTTP margin!
    clock.observe_server_clock(1_700_000_002_500, margin_ms=0)
    assert clock.remaining_ms(renewal) == 7_500


def test_clock_tier4_uncalibrated_native_fallback_handles_skew() -> None:
    mono = [1_000]
    wall = [1_700_000_000_000]
    clock = LoginClock(monotonic_ms=lambda: mono[0], wall_ms=lambda: wall[0])

    # Sane local clock: 0 < wall_rem <= 604_800_000 -> uses wall_rem.
    renewal = TemporaryLoginRenewal(
        username="u.1",
        expires_at_ms=1_700_000_030_000,
        max_expires_at_ms=1_700_000_120_000,
    )
    assert clock.remaining_ms(renewal) == 30_000

    # Proven skew: local clock 1 hour AHEAD -> wall_rem <= 0 -> safe fallback!
    wall[0] = 1_700_003_600_000
    assert clock.remaining_ms(renewal) == 10_000  # min(10_000, max(1_000, 90_000))

    # Proven skew: local clock 10 days BEHIND -> wall_rem > 604_800_000 -> safe fallback!
    wall[0] = 1_700_000_000_000 - 864_000_000
    short_headroom = TemporaryLoginRenewal(
        username="u.1",
        expires_at_ms=1_700_000_030_000,
        max_expires_at_ms=1_700_000_034_000,
    )
    assert clock.remaining_ms(short_headroom) == 4_000  # min(10_000, max(1_000, 4_000))

    tiny_headroom = TemporaryLoginRenewal(
        username="u.1",
        expires_at_ms=1_700_000_030_000,
        max_expires_at_ms=1_700_000_030_300,
    )
    assert clock.remaining_ms(tiny_headroom) == 1_000  # min(10_000, max(1_000, 300))


def test_delay_jitter_headroom_clamping_and_retry_backoff() -> None:
    # Jitter spans [0.40, 0.60] of remaining_ms (centered at 0.50, ±20% of half-time).
    assert compute_renewal_delay_ms(60_000, headroom_ms=300_000, rng=lambda: 0.0) == 24_000
    assert compute_renewal_delay_ms(60_000, headroom_ms=300_000, rng=lambda: 0.5) == 30_000
    assert compute_renewal_delay_ms(60_000, headroom_ms=300_000, rng=lambda: 1.0) == 36_000

    # Headroom smaller than delay clamps to headroom (with 100ms floor).
    assert compute_renewal_delay_ms(60_000, headroom_ms=500, rng=lambda: 0.5) == 500
    assert compute_renewal_delay_ms(60_000, headroom_ms=40, rng=lambda: 0.5) == 100
    assert compute_renewal_delay_ms(0, headroom_ms=5_000, rng=lambda: 0.5) == 100
    assert compute_renewal_delay_ms(-5_000, headroom_ms=5_000, rng=lambda: 0.5) == 100

    # Transient retry backoff: 1s -> 2s -> 4s -> 8s -> 16s -> 30s -> 30s.
    assert [compute_retry_backoff_ms(attempt) for attempt in range(1, 8)] == [
        1_000,
        2_000,
        4_000,
        8_000,
        16_000,
        30_000,
        30_000,
    ]
    # Capped below remaining time when active and remaining_ms is known.
    assert compute_retry_backoff_ms(4, remaining_ms=3_000) == 1_500
    assert compute_retry_backoff_ms(4, remaining_ms=100) == 100


# ---------------------------------------------------------------------------
# Keeper state machine tests (sync & async)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("username", [None, "", "default"])
def test_default_or_empty_username_is_noop_with_zero_commands(username: str | None) -> None:
    server = _TempLoginServer(username=username)
    drained: list[LoginExpiringEvent] = []

    keeper = LoginKeeper(server, on_drain=drained.append)
    keeper.start()
    time.sleep(0.05)
    keeper.close()
    assert server.renew_calls == []
    assert drained == []

    async def check_async() -> None:
        async_keeper = AsyncLoginKeeper(AsyncServer(server), on_drain=drained.append)
        async_keeper.start()
        await asyncio.sleep(0.05)
        await async_keeper.close()

    asyncio.run(check_async())
    assert server.renew_calls == []
    assert drained == []


@pytest.mark.parametrize(
    "outcome",
    [
        TemporaryLoginRenewal(username="static.1", expires_at_ms=5_000, max_expires_at_ms=None),
        FerricStoreError("NOPERM this user has no permissions to run the 'acl.renew' command"),
        FerricStoreError("ERR no temporary login 'mailer'; issue another"),
        FerricStoreError("ERR unknown subcommand 'renew'"),
        FerricStoreError("ERR ACL RENEW needs format level 4; send CLUSTER.UPGRADE FINALIZE"),
        HttpError("forbidden", status_code=403, retryable=False),
    ],
)
def test_initial_probe_permanent_refusal_or_no_max_silently_disables(outcome: Any) -> None:
    drained: list[LoginExpiringEvent] = []
    server = _TempLoginServer(username="mailer.1", renew_outcomes=[outcome])

    keeper = LoginKeeper(server, on_drain=drained.append)
    keeper.start()
    _wait_until(lambda: len(server.renew_calls) == 1)
    time.sleep(0.08)
    keeper.close()
    assert server.renew_calls == [("mailer.1", 604_800)]
    assert drained == []

    async def check_async() -> None:
        async_server = _TempLoginServer(username="mailer.1", renew_outcomes=[outcome])
        async_keeper = AsyncLoginKeeper(AsyncServer(async_server), on_drain=drained.append)
        async_keeper.start()
        await asyncio.sleep(0.08)
        await async_keeper.close()
        assert async_server.renew_calls == [("mailer.1", 604_800)]

    asyncio.run(check_async())
    assert drained == []


@pytest.mark.parametrize(
    "transient_error",
    [
        OverloadedError("BUSY shard busy", retryable=True),
        FerricStoreError("REROUTE not leader"),
        FerricStoreError("ERR flow store unavailable"),
        ConnectionError("broken pipe"),
        RequestOutcomeUnknownError("protocol connection closed"),
    ],
)
def test_initial_probe_retries_transient_errors_until_confirmed(transient_error: Exception) -> None:
    now_ms = int(time.time() * 1000)
    drained: list[LoginExpiringEvent] = []
    server = _TempLoginServer(
        username="mailer.1",
        renew_outcomes=[
            transient_error,
            TemporaryLoginRenewal(
                username="mailer.1",
                expires_at_ms=now_ms + 5_000,
                max_expires_at_ms=now_ms + 5_000,
            ),
        ],
    )
    keeper = LoginKeeper(server, on_drain=drained.append, retry_base_ms=20)
    keeper.start()
    _wait_until(lambda: len(drained) == 1)
    keeper.close()
    assert len(server.renew_calls) == 2
    assert drained[0].reason == "max_lifetime_reached"


def test_drain_triggers_on_pure_server_clock_even_with_extreme_wall_skew() -> None:
    events: list[LoginExpiringEvent] = []
    # Local wall clock is 10 years behind, yet expires_at_ms >= max_expires_at_ms
    # triggers immediately!
    clock = LoginClock(monotonic_ms=lambda: 1_000, wall_ms=lambda: 100_000)
    server = _TempLoginServer(
        username="mailer.1",
        renew_outcomes=[
            TemporaryLoginRenewal(
                username="mailer.1",
                expires_at_ms=1_700_000_010_000,
                max_expires_at_ms=1_700_000_010_000,
            )
        ],
    )
    keeper = LoginKeeper(server, on_drain=events.append, clock=clock)
    keeper.start()
    _wait_until(lambda: len(events) == 1)
    keeper.close()
    assert events == [
        LoginExpiringEvent(
            username="mailer.1",
            expires_at_ms=1_700_000_010_000,
            max_expires_at_ms=1_700_000_010_000,
            reason="max_lifetime_reached",
        )
    ]


def test_claim_calibration_wakes_sleeping_keeper_when_renewal_is_needed_sooner() -> None:
    # Start with local clock skewed 5 minutes BEHIND server -> uncalibrated keeper thinks
    # 300.5 seconds remain and sleeps for ~150s. Then a Flow claim arrives and calibrates
    # the real server clock (only 200ms remain) -> keeper wakes immediately and renews!
    t0_server = 1_700_000_000_000
    events: list[LoginExpiringEvent] = []
    clock = LoginClock(
        monotonic_ms=lambda: int(time.monotonic() * 1000),
        wall_ms=lambda: t0_server - 300_000,
    )
    server = _TempLoginServer(
        username="mailer.1",
        renew_outcomes=[
            TemporaryLoginRenewal(
                username="mailer.1",
                expires_at_ms=t0_server + 400,
                max_expires_at_ms=t0_server + 2_000,
            ),
            TemporaryLoginRenewal(
                username="mailer.1",
                expires_at_ms=t0_server + 2_000,
                max_expires_at_ms=t0_server + 2_000,
            ),
        ],
    )
    keeper = LoginKeeper(server, on_drain=events.append, clock=clock)
    keeper.start()
    _wait_until(lambda: len(server.renew_calls) == 1)
    # Without calibration it would sleep ~150s. Now calibrate from a claimed job!
    claimed = FlowRecord(
        id="f1",
        type="mail",
        state="running",
        partition_key="acme:1",
        raw={b"lease_deadline_ms": t0_server + 30_200},
    )
    started = time.monotonic()
    keeper.observe_claimed_jobs([claimed], lease_ms=30_000)
    _wait_until(lambda: len(events) == 1, timeout=2.0)
    elapsed = time.monotonic() - started
    keeper.close()
    assert elapsed < 1.5
    assert len(server.renew_calls) == 2
    assert events[0].reason == "max_lifetime_reached"


@pytest.mark.parametrize(
    "auth_error",
    [
        FerricStoreError("WRONGPASS invalid username-password pair or user is disabled."),
        FerricStoreError("NOAUTH Authentication required."),
        FerricStoreError("ERR no temporary login 'mailer.1'; issue another"),
        FerricStoreError("NOPERM this user has no permissions to run the 'acl.renew' command"),
        HttpError("unauthorized", status_code=401, retryable=False),
    ],
)
def test_permanent_auth_error_after_active_triggers_revoked_or_expired_drain(
    auth_error: Exception,
) -> None:
    events: list[LoginExpiringEvent] = []
    t0 = 1_700_000_000_000
    server = _TempLoginServer(
        username="mailer.1",
        renew_outcomes=[
            TemporaryLoginRenewal(
                username="mailer.1",
                expires_at_ms=t0 + 200,
                max_expires_at_ms=t0 + 10_000,
                remaining_ms=200,
            ),
            auth_error,
        ],
    )
    keeper = LoginKeeper(server, on_drain=events.append)
    keeper.start()
    _wait_until(lambda: len(events) == 1, timeout=3.0)
    keeper.close()
    assert events == [
        LoginExpiringEvent(
            username="mailer.1",
            expires_at_ms=t0 + 200,
            max_expires_at_ms=t0 + 10_000,
            reason="revoked_or_expired",
        )
    ]


def test_callback_exception_never_breaks_drain() -> None:
    drained = threading.Event()

    def bad_callback(_event: LoginExpiringEvent) -> None:
        raise RuntimeError("boom inside user callback")

    server = _TempLoginServer(
        username="mailer.1",
        renew_outcomes=[
            TemporaryLoginRenewal(
                username="mailer.1",
                expires_at_ms=10_000,
                max_expires_at_ms=10_000,
            )
        ],
    )
    keeper = LoginKeeper(
        server,
        on_drain=lambda _event: drained.set(),
        on_login_expiring=bad_callback,
    )
    keeper.start()
    assert drained.wait(timeout=2.0)
    keeper.close()


# ---------------------------------------------------------------------------
# End-to-end worker unit tests (sync/async queue & workflow & push workers)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("kind", KINDS)
def test_queue_worker_auto_self_renews_and_drains_cleanly_at_max(kind: str) -> None:
    t0 = 1_700_000_000_000
    events: list[LoginExpiringEvent] = []
    handler_entered = threading.Event()
    release_handler = threading.Event()

    server = _TempLoginServer(
        ["a"],
        ["should-not-claim"],
        username="mailer.1",
        renew_outcomes=[
            TemporaryLoginRenewal(
                username="mailer.1",
                expires_at_ms=t0 + 200,
                max_expires_at_ms=t0 + 1_000,
                remaining_ms=200,
            ),
            TemporaryLoginRenewal(
                username="mailer.1",
                expires_at_ms=t0 + 1_000,
                max_expires_at_ms=t0 + 1_000,
                remaining_ms=0,
            ),
        ],
    )

    if kind == "sync":
        worker = queue_worker("sync", server, on_login_expiring=events.append)

        def sync_handler(job: Any) -> str:
            handler_entered.set()
            release_handler.wait(2.0)
            return "done"

        worker.start(sync_handler)
        assert handler_entered.wait(2.0)
        _wait_until(lambda: len(events) == 1, timeout=3.0)
        release_handler.set()
        stats = worker.join(timeout=3.0)
        worker.close()
        assert stats.completed == 1
        assert "a" in server.completed
        assert "should-not-claim" not in server.completed
        assert len(server.renew_calls) == 2
        assert events[0].reason == "max_lifetime_reached"
    else:

        async def scenario() -> None:
            entered = asyncio.Event()
            release = asyncio.Event()
            expiring_seen = asyncio.Event()
            async_events: list[LoginExpiringEvent] = []

            async def on_expiring(event: LoginExpiringEvent) -> None:
                await asyncio.sleep(0)
                async_events.append(event)
                expiring_seen.set()

            worker = queue_worker("async", server, on_login_expiring=on_expiring)

            async def async_handler(job: Any) -> str:
                entered.set()
                await asyncio.wait_for(release.wait(), timeout=2.0)
                return "done"

            worker.start(async_handler)
            await asyncio.wait_for(entered.wait(), timeout=2.0)
            await asyncio.wait_for(expiring_seen.wait(), timeout=3.0)
            assert len(async_events) == 1
            release.set()
            stats = await asyncio.wait_for(worker.join(), timeout=3.0)
            await worker.close()
            assert stats.completed == 1
            assert "a" in server.completed
            assert "should-not-claim" not in server.completed
            assert async_events[0].reason == "max_lifetime_reached"
            assert asyncio.all_tasks() == {asyncio.current_task()}

        asyncio.run(scenario())


@pytest.mark.parametrize("kind", KINDS)
def test_workflow_worker_auto_self_renews_and_drains_cleanly_at_max(kind: str) -> None:
    t0 = 1_700_000_000_000
    events: list[LoginExpiringEvent] = []
    server = _TempLoginServer(
        ["a"],
        ["never-claimed"],
        username="wf.1",
        renew_outcomes=[
            TemporaryLoginRenewal(
                username="wf.1",
                expires_at_ms=t0 + 200,
                max_expires_at_ms=t0 + 1_000,
                remaining_ms=200,
            ),
            TemporaryLoginRenewal(
                username="wf.1",
                expires_at_ms=t0 + 1_000,
                max_expires_at_ms=t0 + 1_000,
                remaining_ms=0,
            ),
        ],
    )

    if kind == "sync":
        entered = threading.Event()
        release = threading.Event()

        def sync_step(ctx: Any) -> Any:
            entered.set()
            release.wait(2.0)
            return complete(result="ok")

        worker = workflow_worker(
            "sync", server, {"queued": sync_step}, on_login_expiring=events.append
        )
        worker.start()
        assert entered.wait(2.0)
        _wait_until(lambda: len(events) == 1, timeout=3.0)
        release.set()
        stats = worker.join(timeout=3.0)
        worker.close()
        assert stats.applied == 1
        assert "a" in server.completed
        assert "never-claimed" not in server.completed
        assert events[0].reason == "max_lifetime_reached"
    else:

        async def scenario() -> None:
            entered = asyncio.Event()
            release = asyncio.Event()
            expiring_seen = asyncio.Event()

            async def async_step(ctx: Any) -> Any:
                entered.set()
                await asyncio.wait_for(release.wait(), timeout=2.0)
                return complete(result="ok")

            def on_expiring(event: LoginExpiringEvent) -> None:
                events.append(event)
                expiring_seen.set()

            wf = workflow_worker(
                "async", server, {"queued": async_step}, on_login_expiring=on_expiring
            )
            wf.start_workers()
            await asyncio.wait_for(entered.wait(), timeout=2.0)
            await asyncio.wait_for(expiring_seen.wait(), timeout=3.0)
            assert len(events) == 1
            release.set()
            stats = await asyncio.wait_for(wf.join(), timeout=3.0)
            await wf.close()
            assert stats.applied == 1
            assert "a" in server.completed
            assert "never-claimed" not in server.completed
            assert events[0].reason == "max_lifetime_reached"
            assert asyncio.all_tasks() == {asyncio.current_task()}

        asyncio.run(scenario())


def test_worker_config_propagates_on_login_expiring_to_all_workers() -> None:
    from ferricstore import QueueClient, WorkflowClient
    from ferricstore.async_worker import AsyncQueueClient, AsyncWorkflowClient

    cb = lambda _event: None  # noqa: E731
    config = WorkerConfig(on_login_expiring=cb)
    with pytest.raises(ValueError):
        WorkerConfig(on_login_expiring="not-callable")  # type: ignore[arg-type]

    server = _TempLoginServer()
    q_worker = QueueClient(server, worker_config=config).queue(type="t").worker()  # type: ignore[arg-type]
    assert q_worker.on_login_expiring is cb

    wf = WorkflowClient(server, worker_config=config).workflow(type="t", initial_state="queued")  # type: ignore[arg-type]
    wf.state("queued")(lambda ctx: None)
    assert wf.worker().on_login_expiring is cb

    async def check_async() -> None:
        client = AsyncServer(server)
        aq = AsyncQueueClient(client, worker_config=config).queue(type="t").worker()  # type: ignore[arg-type]
        assert aq.on_login_expiring is cb
        aw = AsyncWorkflowClient(client, worker_config=config).workflow(type="t")  # type: ignore[arg-type]
        assert aw.on_login_expiring is cb

    asyncio.run(check_async())


@pytest.mark.parametrize("worker_kind", ["queue", "workflow"])
def test_sync_worker_close_bounds_stuck_login_renewal_without_timeout_error(
    worker_kind: str,
) -> None:
    entered = threading.Event()
    release_renew = threading.Event()

    class _StuckLoginServer(_TempLoginServer):
        def renew_temporary_login(
            self, username: str, *, ttl_seconds: int
        ) -> TemporaryLoginRenewal:
            entered.set()
            release_renew.wait(5.0)
            return super().renew_temporary_login(username, ttl_seconds=ttl_seconds)

    server = _StuckLoginServer(username="mailer.stuck")
    try:
        if worker_kind == "queue":
            worker = queue_worker("sync", server)
            worker.start(lambda _job: "ok")
            assert entered.wait(2.0)
            started = time.monotonic()
            worker.close(timeout=5.0)
        else:
            worker = workflow_worker("sync", server, {"queued": lambda _ctx: complete()})
            worker.start()
            assert entered.wait(2.0)
            started = time.monotonic()
            worker.close(timeout=5.0)
        assert time.monotonic() - started < 0.6
    finally:
        release_renew.set()


def test_push_subscriptions_auto_self_renew_and_drain_at_max() -> None:
    t0 = 1_700_000_000_000
    events: list[LoginExpiringEvent] = []

    class _FakeSyncPushAdapter:
        username = "push.1"

        def __init__(self) -> None:
            self.calls: list[tuple[Any, ...]] = []
            self.unregistered: list[int] = []
            self.requests: list[tuple[int, int, bytes, int]] = []

        def execute_command(self, *args: Any) -> Any:
            self.calls.append(args)
            return {
                b"username": b"push.1",
                b"expires_at_ms": t0 + 1_000,
                b"max_expires_at_ms": t0 + 1_000,
            }

        def _request(self, opcode: int, lane_id: int, payload: bytes, flags: int) -> str:
            self.requests.append((opcode, lane_id, payload, flags))
            return "OK"

        def _response_value(self, response: Any) -> Any:
            return response

        def _unregister_push_subscription(self, subscription_id: int) -> None:
            self.unregistered.append(subscription_id)

    adapter = _FakeSyncPushAdapter()
    inbox: queue.Queue[tuple[str, Any]] = queue.Queue()
    with SyncFlowPushSubscription(adapter, 1, 1, inbox, on_login_expiring=events.append) as sub:
        _wait_until(lambda: len(events) == 1, timeout=2.0)
        assert sub.closed is True
    assert adapter.calls == [("ACL", "RENEW", "push.1", "TTL", "604800")]
    assert events[0].reason == "max_lifetime_reached"

    async def check_async_push() -> None:
        async_events: list[LoginExpiringEvent] = []
        expiring_seen = asyncio.Event()

        def on_push_expiring(event: LoginExpiringEvent) -> None:
            async_events.append(event)
            expiring_seen.set()

        class _FakeAsyncPushAdapter:
            username = "push.2"

            def __init__(self) -> None:
                self.calls: list[tuple[Any, ...]] = []
                self.unregistered: list[int] = []

            async def execute_command(self, *args: Any) -> Any:
                self.calls.append(args)
                return {
                    b"username": b"push.2",
                    b"expires_at_ms": t0 + 1_000,
                    b"max_expires_at_ms": t0 + 1_000,
                }

            async def _request(self, opcode: int, lane_id: int, payload: bytes, flags: int) -> str:
                return "OK"

            def _response_value(self, response: Any) -> Any:
                return response

            def _unregister_push_subscription(self, subscription_id: int) -> None:
                self.unregistered.append(subscription_id)

        aadapter = _FakeAsyncPushAdapter()
        ainbox: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
        async with AsyncFlowPushSubscription(
            aadapter, 2, 1, ainbox, on_login_expiring=on_push_expiring
        ) as asub:
            await asyncio.wait_for(expiring_seen.wait(), timeout=2.0)
            assert len(async_events) == 1
            assert asub.closed is True
        assert aadapter.calls == [("ACL", "RENEW", "push.2", "TTL", "604800")]
        assert asyncio.all_tasks() == {asyncio.current_task()}

    asyncio.run(check_async_push())


def test_reconnect_auth_failure_does_not_spin_worker_recovery() -> None:
    pauses = ServerPauses("w1")
    pauses.reached()
    for error in (
        FerricStoreError("WRONGPASS invalid username-password pair or user is disabled."),
        FerricStoreError("NOAUTH Authentication required."),
        HttpError("unauthorized", status_code=401, retryable=False),
    ):
        with pytest.raises(FerricStoreError):
            pauses.after(error)
