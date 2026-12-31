"""Comprehensive unit tests for push resubscribe draining, worker pool names, and settling."""

from __future__ import annotations

import asyncio
import logging
import struct
import threading
import time
from typing import Any

import pytest

from ferricstore import (
    FerricStoreError,
    RequestOutcomeUnknownError,
    WorkerHeartbeatResult,
    WorkerPoolConfig,
)
from ferricstore.protocol_constants import (
    _OP_FLOW_PUSH_BATCH,
    _OP_FLOW_PUSH_CREDIT,
    _OP_FLOW_PUSH_SUBSCRIBE,
    _OP_FLOW_PUSH_UNSUBSCRIBE,
)
from ferricstore.protocol_push import (
    sync_dispatch_push_batch,
    sync_fail_push_subscriptions,
    sync_open_push_subscription,
)
from ferricstore.protocol_push_async import (
    async_dispatch_push_batch,
    async_fail_push_subscriptions,
    async_open_push_subscription,
)
from ferricstore.worker_heartbeat import MAX_WORKER_NAME_BYTES
from ferricstore.worker_pool_runtime import (
    AsyncWorkerPoolKeeper,
    SyncWorkerPoolKeeper,
    _PoolAssignmentState,
)


def _decode_sub_request(body: bytes) -> tuple[int, int]:
    sub_id = struct.unpack_from(">Q", body, 1)[0]
    initial_credits = struct.unpack_from(">I", body, 9)[0]
    return sub_id, initial_credits


def _decode_credit_request(body: bytes) -> tuple[int, int]:
    sub_id = struct.unpack_from(">Q", body, 1)[0]
    credits = struct.unpack_from(">I", body, 9)[0]
    return sub_id, credits


def _decode_unsub_request(body: bytes) -> int:
    return int(struct.unpack_from(">Q", body, 1)[0])


class _SyncFakePushAdapter:
    def __init__(self, *, request_hook: Any = None) -> None:
        self._push_lock = threading.Lock()
        self._push_subscriptions: dict[int, Any] = {}
        self._claim_preference = True
        self._claim_state_preference = True
        self._worker_heartbeat = True
        self._compact_response_codecs = {_OP_FLOW_PUSH_BATCH: "flow_push_batch_v1"}
        self.timeout = 5.0
        self.lock = threading.Lock()
        self.subscribes: list[tuple[int, int]] = []
        self.credits: list[tuple[int, int, bool]] = []
        self.unsubscribes: list[int] = []
        self.unregistered: list[int] = []
        self._request_hook = request_hook

    def _ensure_connected(self) -> None:
        return None

    def _request(self, opcode: int, _lane: int, body: bytes, _flags: int) -> Any:
        if self._request_hook is not None:
            hook_result = self._request_hook(self, opcode, body)
            if hook_result is not None:
                return hook_result
        with self.lock:
            if opcode == _OP_FLOW_PUSH_SUBSCRIBE:
                self.subscribes.append(_decode_sub_request(body))
            elif opcode == _OP_FLOW_PUSH_CREDIT:
                sub_id, amount = _decode_credit_request(body)
                self.credits.append((sub_id, amount, False))
            elif opcode == _OP_FLOW_PUSH_UNSUBSCRIBE:
                self.unsubscribes.append(_decode_unsub_request(body))
        return b"OK"

    def _send_no_reply(self, opcode: int, _lane: int, body: bytes, _flags: int) -> None:
        if opcode == _OP_FLOW_PUSH_CREDIT:
            with self.lock:
                sub_id, amount = _decode_credit_request(body)
                self.credits.append((sub_id, amount, True))

    def _response_value(self, response: Any) -> Any:
        return response

    def _unregister_push_subscription(self, subscription_id: int) -> None:
        with self._push_lock:
            self._push_subscriptions.pop(subscription_id, None)
        with self.lock:
            self.unregistered.append(subscription_id)


class _AsyncFakePushAdapter:
    def __init__(self, *, request_hook: Any = None) -> None:
        self._push_subscriptions: dict[int, Any] = {}
        self._claim_preference = True
        self._claim_state_preference = True
        self._worker_heartbeat = True
        self._compact_response_codecs = {_OP_FLOW_PUSH_BATCH: "flow_push_batch_v1"}
        self.timeout = 5.0
        self.subscribes: list[tuple[int, int]] = []
        self.credits: list[tuple[int, int, bool]] = []
        self.unsubscribes: list[int] = []
        self.unregistered: list[int] = []
        self._request_hook = request_hook

    async def _ensure_connected(self) -> None:
        return None

    async def _request(self, opcode: int, _lane: int, body: bytes, _flags: int) -> Any:
        if self._request_hook is not None:
            hook_result = self._request_hook(self, opcode, body)
            if asyncio.iscoroutine(hook_result):
                hook_result = await hook_result
            if hook_result is not None:
                return hook_result
        if opcode == _OP_FLOW_PUSH_SUBSCRIBE:
            self.subscribes.append(_decode_sub_request(body))
        elif opcode == _OP_FLOW_PUSH_CREDIT:
            sub_id, amount = _decode_credit_request(body)
            self.credits.append((sub_id, amount, False))
        elif opcode == _OP_FLOW_PUSH_UNSUBSCRIBE:
            self.unsubscribes.append(_decode_unsub_request(body))
        return b"OK"

    async def _send_no_reply(self, opcode: int, _lane: int, body: bytes, _flags: int) -> None:
        if opcode == _OP_FLOW_PUSH_CREDIT:
            sub_id, amount = _decode_credit_request(body)
            self.credits.append((sub_id, amount, True))

    def _response_value(self, response: Any) -> Any:
        return response

    def _unregister_push_subscription(self, subscription_id: int) -> None:
        self._push_subscriptions.pop(subscription_id, None)
        self.unregistered.append(subscription_id)


def _wait_until(predicate: Any, timeout: float = 2.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return bool(predicate())


async def _async_wait_until(predicate: Any, timeout: float = 2.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.01)
    return bool(predicate())


# ---------------------------------------------------------------------------
# Finding 2 & 3: _PoolAssignmentState settling + unique worker pool naming
# ---------------------------------------------------------------------------


def test_pool_assignment_state_adopts_settling_when_currently_empty() -> None:
    """When held share is empty (), a settling=True response with partitions is adopted."""
    state = _PoolAssignmentState()
    assert state.apply(WorkerHeartbeatResult((), epoch=1, settling=False, workers=2))
    assert state.assigned_partitions == ()

    # Same empty share while settling=True is a no-op (no spurious change).
    assert not state.apply(WorkerHeartbeatResult((), epoch=2, settling=True, workers=2))
    assert state.assigned_partitions == ()

    # Even though initialized=True and settling=True, current share is empty so adopt ("a", "b").
    assert state.apply(WorkerHeartbeatResult(("a", "b"), epoch=2, settling=True, workers=2))
    assert state.assigned_partitions == ("a", "b")

    # Now that current share is non-empty, a settling=True response must NOT replace it.
    assert not state.apply(WorkerHeartbeatResult(("c",), epoch=3, settling=True, workers=3))
    assert state.assigned_partitions == ("a", "b")

    # Once settling=False, always adopt even if epoch did not advance.
    assert state.apply(WorkerHeartbeatResult(("c",), epoch=2, settling=False, workers=3))
    assert state.assigned_partitions == ("c",)


def test_worker_pool_keeper_generates_unique_names_when_config_worker_omitted() -> None:
    cfg = WorkerPoolConfig("render", ["p-0", "p-1"])
    sync_a = SyncWorkerPoolKeeper(object(), cfg, default_worker="render")
    sync_b = SyncWorkerPoolKeeper(object(), cfg, default_worker="render")
    async_a = AsyncWorkerPoolKeeper(object(), cfg, default_worker="render")
    async_b = AsyncWorkerPoolKeeper(object(), cfg, default_worker="render")

    names = [sync_a.worker, sync_b.worker, async_a.worker, async_b.worker]
    assert len(set(names)) == 4
    for name in names:
        assert name != "render"
        assert name.startswith("render-")
        suffix = name.rsplit("-", 1)[1]
        assert len(suffix) == 16
        int(suffix, 16)
        assert len(name.encode("utf-8")) <= MAX_WORKER_NAME_BYTES


def test_worker_pool_keeper_preserves_explicit_config_worker_verbatim() -> None:
    cfg = WorkerPoolConfig("render", ["p-0"], worker="gpu-explicit-1")
    sync_k = SyncWorkerPoolKeeper(object(), cfg, default_worker="render")
    async_k = AsyncWorkerPoolKeeper(object(), cfg, default_worker="render")
    assert sync_k.worker == "gpu-explicit-1"
    assert async_k.worker == "gpu-explicit-1"


def test_worker_pool_keeper_name_sanitizes_empty_and_truncates_utf8_safely() -> None:
    cfg = WorkerPoolConfig("render", ["p-0"])

    # Empty / whitespace default_worker falls back to "worker-<16hex>".
    for empty_base in ("", "   ", "---", "\t\n"):
        name = SyncWorkerPoolKeeper(object(), cfg, default_worker=empty_base).worker
        assert name.startswith("worker-")
        assert len(name.encode("utf-8")) <= MAX_WORKER_NAME_BYTES

    # Oversized ASCII & multi-byte UTF-8 (2-, 3-, and 4-byte code points) at 239-byte cut.
    for base in (
        "a" * 300,
        "é" * 150,  # 2-byte UTF-8
        "漢" * 100,  # 3-byte UTF-8
        "🚀" * 80,  # 4-byte UTF-8
        "w" + "🚀" * 70,  # misaligned 4-byte boundary
    ):
        sync_name = SyncWorkerPoolKeeper(object(), cfg, default_worker=base).worker
        async_name = AsyncWorkerPoolKeeper(object(), cfg, default_worker=base).worker
        for generated in (sync_name, async_name):
            encoded = generated.encode("utf-8")
            assert len(encoded) <= MAX_WORKER_NAME_BYTES
            assert encoded.decode("utf-8") == generated
            suffix = generated.rsplit("-", 1)[1]
            assert len(suffix) == 16
            int(suffix, 16)


# ---------------------------------------------------------------------------
# Finding 1: Sync Push Resubscribe State Machine
# ---------------------------------------------------------------------------


def test_sync_resubscribe_immediate_unsub_when_drained_and_off_reader() -> None:
    reader_lock = threading.Lock()
    adapter_calls_under_reader_lock: list[int] = []

    def _hook(adapter: _SyncFakePushAdapter, opcode: int, body: bytes) -> Any:
        # Acquire reader_lock to prove _request is NEVER called synchronously inside dispatch!
        if opcode in (_OP_FLOW_PUSH_UNSUBSCRIBE, _OP_FLOW_PUSH_CREDIT):
            acquired = reader_lock.acquire(blocking=False)
            if not acquired:
                adapter_calls_under_reader_lock.append(opcode)
            else:
                reader_lock.release()
        return None

    adapter = _SyncFakePushAdapter(request_hook=_hook)
    sub = sync_open_push_subscription(
        adapter,
        flow_type="orders",
        worker="w1",
        partition_key="ANY",
        prefer_partitions=["p0"],
        initial_credits=1,
    )
    assert adapter.subscribes == [(1, 1)]

    # Drain sub 1 to 0 credits BEFORE switching.
    sync_dispatch_push_batch(adapter, (1, "jobs", [["j1", "p0", b"t1", 1]]))
    assert sub.recv(timeout=0.5) == [["j1", "p0", b"t1", 1]]

    # Switch while old sub already has credits == 0 and in_flight_grants == 0:
    # must open sub 2 with 0 credits and IMMEDIATELY unsubscribe sub 1 (not in draining).
    assert sub.resubscribe(prefer_partitions=["p1"]) is True
    assert adapter.subscribes == [(1, 1), (2, 0)]
    assert adapter.unsubscribes == [1]
    assert sub._draining == {}

    # Grant 1 credit -> targets active sub 2.
    sub.grant_credits(1, no_reply=False)
    assert adapter.credits == [(2, 1, False)]

    # Switch to sub 3 while sub 2 has 1 credit -> sub 2 stays in draining, sub 3 gets 0 credits.
    assert sub.resubscribe(prefer_partitions=["p2"]) is True
    assert adapter.subscribes == [(1, 1), (2, 0), (3, 0)]
    assert adapter.unsubscribes == [1]
    assert list(sub._draining) == [2]

    # Deliver sub 2's 1 job while holding reader_lock -> UNSUBSCRIBE(2) MUST run off-reader!
    with reader_lock:
        sync_dispatch_push_batch(adapter, (2, "jobs", [["j2", "p1", b"t2", 1]]))
        assert adapter_calls_under_reader_lock == []

    assert _wait_until(lambda: 2 in adapter.unsubscribes)
    assert adapter_calls_under_reader_lock == []
    assert sub._draining == {}
    assert sub.recv(timeout=0.5) == [["j2", "p1", b"t2", 1]]

    sub.close()
    assert 3 in adapter.unsubscribes


def test_sync_early_server_close_of_draining_sub_transfers_credits_without_closing_outer() -> None:
    reader_lock = threading.Lock()
    sync_reader_violations: list[int] = []

    def _hook(adapter: _SyncFakePushAdapter, opcode: int, body: bytes) -> Any:
        if opcode == _OP_FLOW_PUSH_CREDIT and not reader_lock.acquire(blocking=False):
            sync_reader_violations.append(opcode)
        elif opcode == _OP_FLOW_PUSH_CREDIT:
            reader_lock.release()
        return None

    adapter = _SyncFakePushAdapter(request_hook=_hook)
    sub = sync_open_push_subscription(
        adapter,
        flow_type="orders",
        worker="w1",
        partition_key="ANY",
        prefer_partitions=["p0"],
        initial_credits=3,
    )
    # Deliver 1 of 3 on sub 1, leaving 2 credits.
    sync_dispatch_push_batch(adapter, (1, "jobs", [["j1", "p0", b"t1", 1]]))
    assert sub.resubscribe(prefer_partitions=["p1"]) is True
    assert adapter.subscribes == [(1, 3), (2, 0)]
    assert list(sub._draining) == [1]

    # Server closes draining sub 1 early! Must NOT close outer sub, MUST transfer 2 credits to sub 2
    # asynchronously (off reader thread)!
    with reader_lock:
        sync_dispatch_push_batch(adapter, (1, "terminated", FerricStoreError("REROUTE draining")))
        assert sync_reader_violations == []

    assert _wait_until(lambda: (2, 2, False) in adapter.credits)
    assert sync_reader_violations == []
    assert sub.closed is False
    assert sub._draining == {}
    assert sub._active.credits == 2

    # Outer sub still receives jobs normally.
    sync_dispatch_push_batch(adapter, (2, "jobs", [["j2", "p1", b"t2", 1]]))
    assert sub.recv(timeout=0.5) == [["j1", "p0", b"t1", 1]]
    assert sub.recv(timeout=0.5) == [["j2", "p1", b"t2", 1]]
    sub.close()


def test_sync_inflight_grant_races_negative_credits_and_closed_old_sub_recovery() -> None:
    # Case 1: Delivery arrives BEFORE GRANT OK -> negative credits -> exact conservation.
    grant_entered = threading.Event()
    allow_grant_ok = threading.Event()

    def _hook_case1(adapter: _SyncFakePushAdapter, opcode: int, body: bytes) -> Any:
        if opcode == _OP_FLOW_PUSH_CREDIT:
            sub_id, amount = _decode_credit_request(body)
            with adapter.lock:
                adapter.credits.append((sub_id, amount, False))
            if sub_id == 1:
                grant_entered.set()
                allow_grant_ok.wait(timeout=2.0)
            return b"OK"
        return None

    adapter1 = _SyncFakePushAdapter(request_hook=_hook_case1)
    sub1 = sync_open_push_subscription(
        adapter1,
        flow_type="orders",
        worker="w1",
        partition_key="ANY",
        prefer_partitions=["p0"],
        initial_credits=0,
    )
    grant_err: list[BaseException] = []
    grant_thread = threading.Thread(
        target=lambda: _run_capture(lambda: sub1.grant_credits(2, no_reply=False), grant_err)
    )
    grant_thread.start()
    assert grant_entered.wait(timeout=2.0)

    # Switch while GRANT(1, 2) is in flight! Sub 1 must enter draining (in_flight_grants == 1).
    assert sub1.resubscribe(prefer_partitions=["p1"]) is True
    assert list(sub1._draining) == [1]

    # Server pushes 1 job on sub 1 BEFORE GRANT OK arrives (credits becomes -1), then closes sub 1!
    sync_dispatch_push_batch(adapter1, (1, "jobs", [["j-pre", "p0", b"t", 1]]))
    sync_dispatch_push_batch(adapter1, (1, "terminated", FerricStoreError("closed")))
    assert adapter1.credits == [(1, 2, False)]  # No transfer yet while credits == -1!

    # Now GRANT(1, 2) finishes with OK -> -1 + 2 = +1 remaining credit -> transferred to sub 2!
    allow_grant_ok.set()
    grant_thread.join(timeout=2.0)
    assert not grant_err
    assert _wait_until(lambda: (2, 1, False) in adapter1.credits)
    assert sub1._active.credits == 1
    sub1.close()

    # Case 2: In-flight GRANT(old_id, 3) fails with ERR unknown flow push subscription_id ->
    # retries GRANT(3) on current active sub 2!
    grant2_entered = threading.Event()
    allow_grant2_fail = threading.Event()

    def _hook_case2(adapter: _SyncFakePushAdapter, opcode: int, body: bytes) -> Any:
        if opcode == _OP_FLOW_PUSH_CREDIT:
            sub_id, amount = _decode_credit_request(body)
            with adapter.lock:
                adapter.credits.append((sub_id, amount, False))
            if sub_id == 1:
                grant2_entered.set()
                allow_grant2_fail.wait(timeout=2.0)
                raise FerricStoreError("ERR unknown flow push subscription_id")
            return b"OK"
        return None

    adapter2 = _SyncFakePushAdapter(request_hook=_hook_case2)
    sub2 = sync_open_push_subscription(
        adapter2,
        flow_type="orders",
        worker="w1",
        partition_key="ANY",
        prefer_partitions=["p0"],
        initial_credits=0,
    )
    grant2_err: list[BaseException] = []
    grant2_thread = threading.Thread(
        target=lambda: _run_capture(lambda: sub2.grant_credits(3, no_reply=False), grant2_err)
    )
    grant2_thread.start()
    assert grant2_entered.wait(timeout=2.0)

    assert sub2.resubscribe(prefer_partitions=["p1"]) is True
    sync_dispatch_push_batch(adapter2, (1, "terminated", FerricStoreError("closed")))
    allow_grant2_fail.set()
    grant2_thread.join(timeout=2.0)
    assert not grant2_err
    assert adapter2.credits == [(1, 3, False), (2, 3, False)]
    assert sub2._active.credits == 3
    sub2.close()

    # Case 3: Transport disconnect on GRANT must NOT retry on active.
    def _hook_case3(adapter: _SyncFakePushAdapter, opcode: int, body: bytes) -> Any:
        if opcode == _OP_FLOW_PUSH_CREDIT:
            sub_id, amount = _decode_credit_request(body)
            with adapter.lock:
                adapter.credits.append((sub_id, amount, False))
            raise FerricStoreError("protocol connection closed")
        return None

    adapter3 = _SyncFakePushAdapter(request_hook=_hook_case3)
    sub3 = sync_open_push_subscription(
        adapter3,
        flow_type="orders",
        worker="w1",
        partition_key="ANY",
        prefer_partitions=["p0"],
        initial_credits=0,
    )
    with pytest.raises(FerricStoreError, match="protocol connection closed"):
        sub3.grant_credits(1, no_reply=False)
    assert adapter3.credits == [(1, 1, False)]
    sub3.close()


def test_sync_draining_cap_blocks_until_slot_frees_or_active_drains_or_timeout() -> None:
    adapter = _SyncFakePushAdapter()
    sub = sync_open_push_subscription(
        adapter,
        flow_type="orders",
        worker="w1",
        partition_key="ANY",
        prefer_partitions=["p0"],
        initial_credits=1,
        _max_draining=2,
        _draining_wait_timeout_s=0.1,
    )
    # Fill draining slot 1 (sub 1) and draining slot 2 (sub 2), leave active sub 3 with 1 credit.
    assert sub.resubscribe(prefer_partitions=["p1"]) is True
    sub.grant_credits(1, no_reply=False)
    assert sub.resubscribe(prefer_partitions=["p2"]) is True
    sub.grant_credits(1, no_reply=False)
    assert sorted(sub._draining) == [1, 2]
    assert sub._active.sub_id == 3 and sub._active.credits == 1

    # With 2/2 draining slots full and active.credits == 1, resubscribe times out cleanly.
    with pytest.raises(FerricStoreError, match="draining push subscriptions"):
        sub.resubscribe(prefer_partitions=["p3"])

    # Now start a blocking resubscribe in a thread and free slot 1 via delivery -> wakes & succeeds!
    resub_done = threading.Event()
    resub_result: list[bool] = []

    def _do_resub() -> None:
        resub_result.append(sub.resubscribe(prefer_partitions=["p3"], _wait_timeout=2.0))
        resub_done.set()

    t = threading.Thread(target=_do_resub)
    t.start()
    time.sleep(0.05)
    assert not resub_done.is_set()

    # Drain sub 1 -> triggers UNSUBSCRIBE(1) -> frees slot -> wakes resubscribe!
    sync_dispatch_push_batch(adapter, (1, "jobs", [["j1", "p0", b"t1", 1]]))
    assert resub_done.wait(timeout=2.0)
    t.join(timeout=2.0)
    assert resub_result == [True]
    assert sub.subscription_id == 4

    # Close cleans up active (4) AND all remaining draining subs (2, 3)!
    sub.close()
    assert {1, 2, 3, 4}.issubset(set(adapter.unsubscribes))
    assert adapter._push_subscriptions == {}


def test_sync_close_after_active_terminated_still_cleans_up_draining_subs() -> None:
    adapter = _SyncFakePushAdapter()
    sub = sync_open_push_subscription(
        adapter,
        flow_type="orders",
        worker="w1",
        partition_key="ANY",
        prefer_partitions=["p0"],
        initial_credits=1,
    )
    assert sub.resubscribe(prefer_partitions=["p1"]) is True
    assert list(sub._draining) == [1]

    # Server terminates active sub 2; recv raises and marks sub._closed = True.
    sync_dispatch_push_batch(adapter, (2, "terminated", FerricStoreError("REROUTE not leader")))
    with pytest.raises(FerricStoreError, match="REROUTE"):
        sub.recv(timeout=0.5)
    assert sub.closed is True

    # Calling close() MUST STILL unsubscribe draining sub 1!
    sub.close()
    assert 1 in adapter.unsubscribes
    assert adapter._push_subscriptions == {}


def test_sync_pool_heartbeat_never_stalls_when_draining_slots_are_full() -> None:
    adapter = _SyncFakePushAdapter()
    hb_count = 0
    hb_lock = threading.Lock()
    assignments = [("p0",), ("p2",), ("p3",)]

    class _FakeHbClient:
        def worker_heartbeat(self, _pool: str, _worker: str, _parts: Any, *, ttl_ms: Any) -> Any:
            nonlocal hb_count
            with hb_lock:
                idx = min(hb_count, len(assignments) - 1)
                hb_count += 1
            return WorkerHeartbeatResult(assignments[idx], epoch=idx + 1, settling=False, workers=1)

        def worker_leave(self, _pool: str, _worker: str) -> None:
            return None

    with sync_open_push_subscription(
        adapter,
        flow_type="orders",
        worker="w1",
        partition_key="ANY",
        initial_credits=1,
        worker_pool=WorkerPoolConfig("orders", ["p0", "p1", "p2", "p3"], ttl_ms=1_000),
        _heartbeat_client=_FakeHbClient(),
        _max_draining=1,
    ) as sub:
        # Fill the single draining slot (sub 1) and give active sub 2 a credit so next switch waits.
        assert sub.resubscribe(prefer_partitions=["p1"]) is True
        sub.grant_credits(1, no_reply=False)
        assert list(sub._draining) == [1]

        # Wait for periodic heartbeats #2 ("p2") and #3 ("p3") to fire while draining slot is full:
        # proves the heartbeat thread NEVER stalls waiting on draining slots, and coalesces updates!
        assert _wait_until(lambda: hb_count >= 3, timeout=3.0)
        assert sub._claim_payload is not None
        assert sub._claim_payload.get("prefer_partitions") == ["p1"]

        # Free draining slot (sub 1) -> coalesced switch applies latest ("p3",)!
        sync_dispatch_push_batch(adapter, (1, "jobs", [["j1", "p0", b"t1", 1]]))
        assert _wait_until(
            lambda: (
                sub._claim_payload is not None
                and sub._claim_payload.get("prefer_partitions") == ["p3"]
            ),
            timeout=2.0,
        )


# ---------------------------------------------------------------------------
# Finding 1: Async Push Resubscribe State Machine
# ---------------------------------------------------------------------------


def test_async_resubscribe_immediate_unsub_and_off_reader_dispatch() -> None:
    async def _run() -> None:
        in_dispatch = False
        sync_violations: list[int] = []

        async def _hook(adapter: _AsyncFakePushAdapter, opcode: int, body: bytes) -> Any:
            if in_dispatch:
                sync_violations.append(opcode)
            return None

        adapter = _AsyncFakePushAdapter(request_hook=_hook)
        sub = await async_open_push_subscription(
            adapter,
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            prefer_partitions=["p0"],
            initial_credits=1,
        )
        assert adapter.subscribes == [(1, 1)]

        # Drain sub 1 to 0 credits BEFORE switching -> immediate unsubscribe, not in draining.
        async_dispatch_push_batch(adapter, (1, "jobs", [["j1", "p0", b"t1", 1]]))
        assert await sub.recv(timeout=0.5) == [["j1", "p0", b"t1", 1]]

        assert await sub.resubscribe(prefer_partitions=["p1"]) is True
        assert adapter.subscribes == [(1, 1), (2, 0)]
        assert adapter.unsubscribes == [1]
        assert sub._draining == {}

        await sub.grant_credits(1, no_reply=False)
        assert adapter.credits == [(2, 1, False)]

        assert await sub.resubscribe(prefer_partitions=["p2"]) is True
        assert adapter.subscribes == [(1, 1), (2, 0), (3, 0)]
        assert list(sub._draining) == [2]

        in_dispatch = True
        async_dispatch_push_batch(adapter, (2, "jobs", [["j2", "p1", b"t2", 1]]))
        in_dispatch = False
        assert sync_violations == []

        assert await _async_wait_until(lambda: 2 in adapter.unsubscribes)
        assert sync_violations == []
        assert sub._draining == {}
        assert await sub.recv(timeout=0.5) == [["j2", "p1", b"t2", 1]]

        await sub.close()
        assert 3 in adapter.unsubscribes

    asyncio.run(_run())


def test_async_early_server_close_of_draining_sub_transfers_credits() -> None:
    async def _run() -> None:
        adapter = _AsyncFakePushAdapter()
        sub = await async_open_push_subscription(
            adapter,
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            prefer_partitions=["p0"],
            initial_credits=3,
        )
        async_dispatch_push_batch(adapter, (1, "jobs", [["j1", "p0", b"t1", 1]]))
        assert await sub.resubscribe(prefer_partitions=["p1"]) is True
        assert list(sub._draining) == [1]

        async_dispatch_push_batch(adapter, (1, "terminated", FerricStoreError("REROUTE draining")))
        assert await _async_wait_until(lambda: (2, 2, False) in adapter.credits)
        assert sub.closed is False
        assert sub._draining == {}
        assert sub._active.credits == 2

        async_dispatch_push_batch(adapter, (2, "jobs", [["j2", "p1", b"t2", 1]]))
        assert await sub.recv(timeout=0.5) == [["j1", "p0", b"t1", 1]]
        assert await sub.recv(timeout=0.5) == [["j2", "p1", b"t2", 1]]
        await sub.close()

    asyncio.run(_run())


def test_async_inflight_grant_races_negative_credits_and_closed_old_sub_recovery() -> None:
    async def _run() -> None:
        # Case 1: Delivery arrives before GRANT OK -> negative credits -> CLOSED -> GRANT OK ->
        # transfers exact remainder (2 - 1 = 1) to active sub 2!
        grant_entered = asyncio.Event()
        allow_grant_ok = asyncio.Event()

        async def _hook_case1(adapter: _AsyncFakePushAdapter, opcode: int, body: bytes) -> Any:
            if opcode == _OP_FLOW_PUSH_CREDIT:
                sub_id, amount = _decode_credit_request(body)
                adapter.credits.append((sub_id, amount, False))
                if sub_id == 1:
                    grant_entered.set()
                    await allow_grant_ok.wait()
                return b"OK"
            return None

        adapter1 = _AsyncFakePushAdapter(request_hook=_hook_case1)
        sub1 = await async_open_push_subscription(
            adapter1,
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            prefer_partitions=["p0"],
            initial_credits=0,
        )
        grant_task = asyncio.create_task(sub1.grant_credits(2, no_reply=False))
        await asyncio.wait_for(grant_entered.wait(), timeout=2.0)

        assert await sub1.resubscribe(prefer_partitions=["p1"]) is True
        assert list(sub1._draining) == [1]

        async_dispatch_push_batch(adapter1, (1, "jobs", [["j-pre", "p0", b"t", 1]]))
        async_dispatch_push_batch(adapter1, (1, "terminated", FerricStoreError("closed")))
        assert adapter1.credits == [(1, 2, False)]

        allow_grant_ok.set()
        await asyncio.wait_for(grant_task, timeout=2.0)
        assert await _async_wait_until(lambda: (2, 1, False) in adapter1.credits)
        assert sub1._active.credits == 1
        await sub1.close()

        # Case 2: In-flight GRANT(old_id, 3) fails with unknown subscription -> retries on active!
        grant2_entered = asyncio.Event()
        allow_grant2_fail = asyncio.Event()

        async def _hook_case2(adapter: _AsyncFakePushAdapter, opcode: int, body: bytes) -> Any:
            if opcode == _OP_FLOW_PUSH_CREDIT:
                sub_id, amount = _decode_credit_request(body)
                adapter.credits.append((sub_id, amount, False))
                if sub_id == 1:
                    grant2_entered.set()
                    await allow_grant2_fail.wait()
                    raise FerricStoreError("ERR unknown flow push subscription_id")
                return b"OK"
            return None

        adapter2 = _AsyncFakePushAdapter(request_hook=_hook_case2)
        sub2 = await async_open_push_subscription(
            adapter2,
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            prefer_partitions=["p0"],
            initial_credits=0,
        )
        grant2_task = asyncio.create_task(sub2.grant_credits(3, no_reply=False))
        await asyncio.wait_for(grant2_entered.wait(), timeout=2.0)

        assert await sub2.resubscribe(prefer_partitions=["p1"]) is True
        async_dispatch_push_batch(adapter2, (1, "terminated", FerricStoreError("closed")))
        allow_grant2_fail.set()
        await asyncio.wait_for(grant2_task, timeout=2.0)
        assert adapter2.credits == [(1, 3, False), (2, 3, False)]
        assert sub2._active.credits == 3
        await sub2.close()

    asyncio.run(_run())


def test_async_draining_cap_and_non_stalling_pool_heartbeat() -> None:
    async def _run() -> None:
        adapter = _AsyncFakePushAdapter()
        hb_count = 0
        assignments = [("p0",), ("p2",), ("p3",)]

        class _AsyncFakeHbClient:
            async def worker_heartbeat(
                self, _pool: str, _worker: str, _parts: Any, *, ttl_ms: Any
            ) -> Any:
                nonlocal hb_count
                idx = min(hb_count, len(assignments) - 1)
                hb_count += 1
                return WorkerHeartbeatResult(
                    assignments[idx], epoch=idx + 1, settling=False, workers=1
                )

            async def worker_leave(self, _pool: str, _worker: str) -> None:
                return None

        sub = await async_open_push_subscription(
            adapter,
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            initial_credits=1,
            worker_pool=WorkerPoolConfig("orders", ["p0", "p1", "p2", "p3"], ttl_ms=1_000),
            _heartbeat_client=_AsyncFakeHbClient(),
            _max_draining=1,
            _draining_wait_timeout_s=0.1,
        )
        try:
            assert await sub.resubscribe(prefer_partitions=["p1"]) is True
            await sub.grant_credits(1, no_reply=False)
            assert list(sub._draining) == [1]

            # Direct resubscribe times out when draining cap is full and active has credits.
            with pytest.raises(FerricStoreError, match="draining push subscriptions"):
                await sub.resubscribe(prefer_partitions=["p2"])

            # Wait for periodic heartbeats #2 ("p2") and #3 ("p3") to fire while draining slot is
            # full: proves the async heartbeat task NEVER stalls, and coalesces to ("p3",)!
            assert await _async_wait_until(lambda: hb_count >= 3, timeout=3.0)
            assert sub._claim_payload is not None
            assert sub._claim_payload.get("prefer_partitions") == ["p1"]

            # Free draining slot via early server close -> coalesced switch applies ("p3",)!
            async_dispatch_push_batch(adapter, (1, "terminated", FerricStoreError("closed")))
            assert await _async_wait_until(
                lambda: (
                    sub._claim_payload is not None
                    and sub._claim_payload.get("prefer_partitions") == ["p3"]
                ),
                timeout=2.0,
            )
            # The 1 credit from closed sub 1 was also transferred without loss (total credits == 2).
            assert await _async_wait_until(
                lambda: sum(s.credits for s in sub._subs_by_id.values()) == 2,
                timeout=2.0,
            )
        finally:
            await sub.close()
        assert adapter._push_subscriptions == {}

    asyncio.run(_run())


def test_transport_disconnect_enqueues_single_terminal_event_with_draining_subs() -> None:
    # Sync
    sync_adapter = _SyncFakePushAdapter()
    sync_sub = sync_open_push_subscription(
        sync_adapter,
        flow_type="orders",
        worker="w1",
        partition_key="ANY",
        prefer_partitions=["p0"],
        initial_credits=1,
    )
    assert sync_sub.resubscribe(prefer_partitions=["p1"]) is True
    assert len(sync_adapter._push_subscriptions) == 2
    sync_fail_push_subscriptions(sync_adapter, FerricStoreError("protocol connection closed"))
    with pytest.raises(FerricStoreError, match="protocol connection closed"):
        sync_sub.recv(timeout=0.5)
    assert sync_sub._inbox.empty()
    sync_sub.close()

    # Async
    async def _run_async() -> None:
        async_adapter = _AsyncFakePushAdapter()
        async_sub = await async_open_push_subscription(
            async_adapter,
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            prefer_partitions=["p0"],
            initial_credits=1,
        )
        assert await async_sub.resubscribe(prefer_partitions=["p1"]) is True
        assert len(async_adapter._push_subscriptions) == 2
        async_fail_push_subscriptions(async_adapter, FerricStoreError("protocol connection closed"))
        with pytest.raises(FerricStoreError, match="protocol connection closed"):
            await async_sub.recv(timeout=0.5)
        assert async_sub._inbox.empty()
        await async_sub.close()

    asyncio.run(_run_async())


def test_heartbeat_loops_log_unexpected_exceptions_without_dying_silently(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class _BrokenEvent:
        def wait(self, _timeout: float) -> bool:
            raise RuntimeError("unexpected sync wait failure")

    sync_keeper = SyncWorkerPoolKeeper(
        object(), WorkerPoolConfig("render", ["p0"], ttl_ms=1_000), default_worker="w"
    )
    sync_keeper._stop_event = _BrokenEvent()  # type: ignore[assignment]
    with caplog.at_level(logging.ERROR, logger="ferricstore.worker_pool_runtime"):
        sync_keeper._run()
    assert any("crashed unexpectedly" in rec.message for rec in caplog.records)

    async def _run_async() -> None:
        class _BrokenAsyncEvent:
            def is_set(self) -> bool:
                raise RuntimeError("unexpected async event failure")

        async_keeper = AsyncWorkerPoolKeeper(
            object(), WorkerPoolConfig("render", ["p0"], ttl_ms=1_000), default_worker="w"
        )
        async_keeper._stop_event = _BrokenAsyncEvent()  # type: ignore[assignment]
        await async_keeper._run()

    caplog.clear()
    with caplog.at_level(logging.ERROR, logger="ferricstore.worker_pool_runtime"):
        asyncio.run(_run_async())
    assert any("crashed unexpectedly" in rec.message for rec in caplog.records)


def _run_capture(fn: Any, errors: list[Exception]) -> None:
    try:
        fn()
    except Exception as exc:
        errors.append(exc)


# ---------------------------------------------------------------------------
# Round 2 Finding 3: Refused & draining-timeout pool switches retry per heartbeat
# and log ONCE per continuous failure streak (sync & async)
# ---------------------------------------------------------------------------


def test_sync_refused_pool_switch_retries_per_heartbeat_logs_once_and_recovers(
    caplog: pytest.LogCaptureFixture,
) -> None:
    refuse_subscribes = True
    attempt_ids: list[int] = []

    def _hook(adapter: _SyncFakePushAdapter, opcode: int, body: bytes) -> Any:
        if opcode == _OP_FLOW_PUSH_SUBSCRIBE:
            sub_id, credits = _decode_sub_request(body)
            with adapter.lock:
                adapter.subscribes.append((sub_id, credits))
            if sub_id > 1:
                attempt_ids.append(sub_id)
                if refuse_subscribes:
                    raise FerricStoreError("ERR too many active push subscriptions")
            return b"OK"
        return None

    assigned_ref: list[tuple[str, ...]] = [("p0", "p1", "p2", "p3")]

    class _ManualHbClient:
        def worker_heartbeat(self, _pool: str, _worker: str, _parts: Any, *, ttl_ms: Any) -> Any:
            return WorkerHeartbeatResult(assigned_ref[0], epoch=1, settling=False, workers=2)

        def worker_leave(self, _pool: str, _worker: str) -> None:
            return None

    adapter = _SyncFakePushAdapter(request_hook=_hook)
    with (
        caplog.at_level(logging.WARNING, logger="ferricstore.protocol_push"),
        sync_open_push_subscription(
            adapter,
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            initial_credits=1,
            # Large TTL so only manual heartbeat_once() drives heartbeats deterministically.
            worker_pool=WorkerPoolConfig("orders", ["p0", "p1", "p2", "p3"], ttl_ms=60_000),
            _heartbeat_client=_ManualHbClient(),
        ) as sub,
    ):
        assert sub._pool_keeper is not None
        initial_id = sub.subscription_id

        # Rebalance to ("p1", "p3") while connection is full -> 4 heartbeats => exact 4 tries,
        # exact 1 warning log, active subscription untouched, NO tight loop!
        assigned_ref[0] = ("p1", "p3")
        for expected_tries in range(1, 5):
            sub._pool_keeper.heartbeat_once()
            assert _wait_until(lambda n=expected_tries: len(attempt_ids) == n)
            # Confirm no background spin creates extra tries after the single heartbeat attempt.
            time.sleep(0.03)
            assert len(attempt_ids) == expected_tries

        assert sub.subscription_id == initial_id
        assert sub._claim_payload is not None
        assert sub._claim_payload.get("prefer_partitions") == ["p0", "p1", "p2", "p3"]
        refusal_warnings = [
            r for r in caplog.records if "pool resubscribe failed" in r.getMessage()
        ]
        assert len(refusal_warnings) == 1
        # Subscription IDs were strictly monotonic and never reused on refusal.
        assert attempt_ids == [2, 3, 4, 5]
        # Definitive server refusal must NOT send UNSUBSCRIBE for failed IDs.
        assert adapter.unsubscribes == []

        # Free room -> next heartbeat with the SAME ("p1", "p3") switches!
        refuse_subscribes = False
        sub._pool_keeper.heartbeat_once()
        assert _wait_until(lambda: sub.subscription_id == 6)
        assert sub._claim_payload.get("prefer_partitions") == ["p1", "p3"]

        # Subsequent heartbeats with already-applied ("p1", "p3") are no-ops (0 extra tries).
        sub._pool_keeper.heartbeat_once()
        sub._pool_keeper.heartbeat_once()
        time.sleep(0.03)
        assert len(attempt_ids) == 5

        # Warning flag was reset on success -> a later new failure logs ONCE again (total 2).
        refuse_subscribes = True
        assigned_ref[0] = ("p0", "p2")
        sub._pool_keeper.heartbeat_once()
        assert _wait_until(lambda: len(attempt_ids) == 6)
        sub._pool_keeper.heartbeat_once()
        assert _wait_until(lambda: len(attempt_ids) == 7)
        refusal_warnings = [
            r for r in caplog.records if "pool resubscribe failed" in r.getMessage()
        ]
        assert len(refusal_warnings) == 2

        # Adopting already-applied partitions ("p1", "p3") clears warning flag with 0 tries.
        assigned_ref[0] = ("p1", "p3")
        sub._pool_keeper.heartbeat_once()
        time.sleep(0.03)
        assert len(attempt_ids) == 7
        assigned_ref[0] = ("p0", "p2")
        sub._pool_keeper.heartbeat_once()
        assert _wait_until(lambda: len(attempt_ids) == 8)
        refusal_warnings = [
            r for r in caplog.records if "pool resubscribe failed" in r.getMessage()
        ]
        assert len(refusal_warnings) == 3


def test_async_refused_pool_switch_retries_per_heartbeat_logs_once_and_recovers(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def _run() -> None:
        refuse_subscribes = True
        attempt_ids: list[int] = []

        async def _hook(adapter: _AsyncFakePushAdapter, opcode: int, body: bytes) -> Any:
            if opcode == _OP_FLOW_PUSH_SUBSCRIBE:
                sub_id, credits = _decode_sub_request(body)
                adapter.subscribes.append((sub_id, credits))
                if sub_id > 1:
                    attempt_ids.append(sub_id)
                    if refuse_subscribes:
                        raise FerricStoreError("ERR too many active push subscriptions")
                return b"OK"
            return None

        assigned_ref: list[tuple[str, ...]] = [("p0", "p1", "p2", "p3")]

        class _ManualAsyncHbClient:
            async def worker_heartbeat(
                self, _pool: str, _worker: str, _parts: Any, *, ttl_ms: Any
            ) -> Any:
                return WorkerHeartbeatResult(assigned_ref[0], epoch=1, settling=False, workers=2)

            async def worker_leave(self, _pool: str, _worker: str) -> None:
                return None

        adapter = _AsyncFakePushAdapter(request_hook=_hook)
        async with await async_open_push_subscription(
            adapter,
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            initial_credits=1,
            worker_pool=WorkerPoolConfig("orders", ["p0", "p1", "p2", "p3"], ttl_ms=60_000),
            _heartbeat_client=_ManualAsyncHbClient(),
        ) as sub:
            assert sub._pool_keeper is not None
            initial_id = sub.subscription_id

            assigned_ref[0] = ("p1", "p3")
            for expected_tries in range(1, 5):
                await sub._pool_keeper.heartbeat_once()
                assert await _async_wait_until(lambda n=expected_tries: len(attempt_ids) == n)
                await asyncio.sleep(0.03)
                assert len(attempt_ids) == expected_tries

            assert sub.subscription_id == initial_id
            assert sub._claim_payload is not None
            assert sub._claim_payload.get("prefer_partitions") == ["p0", "p1", "p2", "p3"]
            refusal_warnings = [
                r for r in caplog.records if "pool resubscribe failed" in r.getMessage()
            ]
            assert len(refusal_warnings) == 1
            assert attempt_ids == [2, 3, 4, 5]
            assert adapter.unsubscribes == []

            refuse_subscribes = False
            await sub._pool_keeper.heartbeat_once()
            assert await _async_wait_until(lambda: sub.subscription_id == 6)
            assert sub._claim_payload.get("prefer_partitions") == ["p1", "p3"]

            # Already-applied heartbeats are no-ops.
            await sub._pool_keeper.heartbeat_once()
            await sub._pool_keeper.heartbeat_once()
            await asyncio.sleep(0.03)
            assert len(attempt_ids) == 5

            # Flag reset on success -> new failure logs once again (total 2).
            refuse_subscribes = True
            assigned_ref[0] = ("p0", "p2")
            await sub._pool_keeper.heartbeat_once()
            assert await _async_wait_until(lambda: len(attempt_ids) == 6)
            await sub._pool_keeper.heartbeat_once()
            assert await _async_wait_until(lambda: len(attempt_ids) == 7)
            refusal_warnings = [
                r for r in caplog.records if "pool resubscribe failed" in r.getMessage()
            ]
            assert len(refusal_warnings) == 2

            # Adopting already-applied partitions clears flag with 0 tries.
            assigned_ref[0] = ("p1", "p3")
            await sub._pool_keeper.heartbeat_once()
            await asyncio.sleep(0.03)
            assert len(attempt_ids) == 7
            assigned_ref[0] = ("p0", "p2")
            await sub._pool_keeper.heartbeat_once()
            assert await _async_wait_until(lambda: len(attempt_ids) == 8)
            refusal_warnings = [
                r for r in caplog.records if "pool resubscribe failed" in r.getMessage()
            ]
            assert len(refusal_warnings) == 3

    with caplog.at_level(logging.WARNING, logger="ferricstore.protocol_push_async"):
        asyncio.run(_run())


def test_sync_and_async_pool_switch_applies_newer_assignment_after_inflight_success() -> None:
    # Sync: while switch to ("p1",) is in flight and succeeds, a newer ("p2",) arrives -> applied!
    switch_entered = threading.Event()
    allow_switch_finish = threading.Event()

    def _sync_hook(adapter: _SyncFakePushAdapter, opcode: int, body: bytes) -> Any:
        if opcode == _OP_FLOW_PUSH_SUBSCRIBE:
            sub_id, credits = _decode_sub_request(body)
            with adapter.lock:
                adapter.subscribes.append((sub_id, credits))
            if sub_id == 2:
                switch_entered.set()
                allow_switch_finish.wait(timeout=2.0)
            return b"OK"
        return None

    assigned_sync: list[tuple[str, ...]] = [("p0",)]

    class _SyncHb:
        def worker_heartbeat(self, _pool: str, _worker: str, _parts: Any, *, ttl_ms: Any) -> Any:
            return WorkerHeartbeatResult(assigned_sync[0], epoch=1, settling=False, workers=1)

        def worker_leave(self, _pool: str, _worker: str) -> None:
            return None

    with sync_open_push_subscription(
        _SyncFakePushAdapter(request_hook=_sync_hook),
        flow_type="orders",
        worker="w1",
        partition_key="ANY",
        initial_credits=0,
        worker_pool=WorkerPoolConfig("orders", ["p0", "p1", "p2"], ttl_ms=60_000),
        _heartbeat_client=_SyncHb(),
    ) as sub:
        assert sub._pool_keeper is not None
        assigned_sync[0] = ("p1",)
        sub._pool_keeper.heartbeat_once()
        assert switch_entered.wait(timeout=2.0)

        assigned_sync[0] = ("p2",)
        sub._pool_keeper.heartbeat_once()
        allow_switch_finish.set()
        assert _wait_until(
            lambda: (
                sub._claim_payload is not None
                and sub._claim_payload.get("prefer_partitions") == ["p2"]
            ),
            timeout=2.0,
        )

    # Async: same invariant.
    async def _run_async() -> None:
        a_entered = asyncio.Event()
        a_allow = asyncio.Event()

        async def _async_hook(adapter: _AsyncFakePushAdapter, opcode: int, body: bytes) -> Any:
            if opcode == _OP_FLOW_PUSH_SUBSCRIBE:
                sub_id, credits = _decode_sub_request(body)
                adapter.subscribes.append((sub_id, credits))
                if sub_id == 2:
                    a_entered.set()
                    await a_allow.wait()
                return b"OK"
            return None

        assigned_async: list[tuple[str, ...]] = [("p0",)]

        class _AsyncHb:
            async def worker_heartbeat(
                self, _pool: str, _worker: str, _parts: Any, *, ttl_ms: Any
            ) -> Any:
                return WorkerHeartbeatResult(assigned_async[0], epoch=1, settling=False, workers=1)

            async def worker_leave(self, _pool: str, _worker: str) -> None:
                return None

        async with await async_open_push_subscription(
            _AsyncFakePushAdapter(request_hook=_async_hook),
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            initial_credits=0,
            worker_pool=WorkerPoolConfig("orders", ["p0", "p1", "p2"], ttl_ms=60_000),
            _heartbeat_client=_AsyncHb(),
        ) as asub:
            assert asub._pool_keeper is not None
            assigned_async[0] = ("p1",)
            await asub._pool_keeper.heartbeat_once()
            await asyncio.wait_for(a_entered.wait(), timeout=2.0)

            assigned_async[0] = ("p2",)
            await asub._pool_keeper.heartbeat_once()
            a_allow.set()
            assert await _async_wait_until(
                lambda: (
                    asub._claim_payload is not None
                    and asub._claim_payload.get("prefer_partitions") == ["p2"]
                ),
                timeout=2.0,
            )

    asyncio.run(_run_async())


def test_sync_and_async_draining_slot_timeout_logs_once_and_retries_on_next_heartbeat(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Sync
    sync_assigned: list[tuple[str, ...]] = [("p0",)]

    class _SyncManualHb:
        def worker_heartbeat(self, _pool: str, _worker: str, _parts: Any, *, ttl_ms: Any) -> Any:
            return WorkerHeartbeatResult(sync_assigned[0], epoch=1, settling=False, workers=1)

        def worker_leave(self, _pool: str, _worker: str) -> None:
            return None

    sync_adapter = _SyncFakePushAdapter()
    with (
        caplog.at_level(logging.WARNING, logger="ferricstore.protocol_push"),
        sync_open_push_subscription(
            sync_adapter,
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            initial_credits=1,
            worker_pool=WorkerPoolConfig("orders", ["p0", "p1", "p2"], ttl_ms=60_000),
            _heartbeat_client=_SyncManualHb(),
            _max_draining=1,
            _draining_wait_timeout_s=0.04,
        ) as sub,
    ):
        assert sub._pool_keeper is not None
        assert sub.resubscribe(prefer_partitions=["p1"]) is True
        sub.grant_credits(1, no_reply=False)
        assert list(sub._draining) == [1]

        # Heartbeat #1 while draining slot is full -> times out -> logs exact 1 warning!
        sync_assigned[0] = ("p2",)
        sub._pool_keeper.heartbeat_once()
        assert _wait_until(
            lambda: any("pool resubscribe failed" in r.getMessage() for r in caplog.records)
        )
        assert _wait_until(lambda: sub._pool_switch_thread is None)
        assert sub.subscription_id == 2

        # Heartbeat #2 while still full -> times out again -> still exact 1 warning (suppressed)!
        sub._pool_keeper.heartbeat_once()
        time.sleep(0.08)
        assert _wait_until(lambda: sub._pool_switch_thread is None)
        sync_warnings = [r for r in caplog.records if "pool resubscribe failed" in r.getMessage()]
        assert len(sync_warnings) == 1

        # Free draining slot 1 -> next heartbeat switches cleanly to ("p2",)!
        sync_dispatch_push_batch(sync_adapter, (1, "jobs", [["j1", "p0", b"t1", 1]]))
        assert _wait_until(lambda: sub._draining == {})
        sub._pool_keeper.heartbeat_once()
        assert _wait_until(lambda: sub.subscription_id == 3)
        assert sub._claim_payload is not None
        assert sub._claim_payload.get("prefer_partitions") == ["p2"]
        assert sub._pool_switch_warning_logged is False

    # Async
    caplog.clear()

    async def _run_async() -> None:
        async_assigned: list[tuple[str, ...]] = [("p0",)]

        class _AsyncManualHb:
            async def worker_heartbeat(
                self, _pool: str, _worker: str, _parts: Any, *, ttl_ms: Any
            ) -> Any:
                return WorkerHeartbeatResult(async_assigned[0], epoch=1, settling=False, workers=1)

            async def worker_leave(self, _pool: str, _worker: str) -> None:
                return None

        async_adapter = _AsyncFakePushAdapter()
        async with await async_open_push_subscription(
            async_adapter,
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            initial_credits=1,
            worker_pool=WorkerPoolConfig("orders", ["p0", "p1", "p2"], ttl_ms=60_000),
            _heartbeat_client=_AsyncManualHb(),
            _max_draining=1,
            _draining_wait_timeout_s=0.04,
        ) as asub:
            assert asub._pool_keeper is not None
            assert await asub.resubscribe(prefer_partitions=["p1"]) is True
            await asub.grant_credits(1, no_reply=False)
            assert list(asub._draining) == [1]

            async_assigned[0] = ("p2",)
            await asub._pool_keeper.heartbeat_once()
            assert await _async_wait_until(
                lambda: any("pool resubscribe failed" in r.getMessage() for r in caplog.records)
            )
            assert await _async_wait_until(lambda: asub._pool_switch_task is None)
            assert asub.subscription_id == 2

            await asub._pool_keeper.heartbeat_once()
            await asyncio.sleep(0.08)
            assert await _async_wait_until(lambda: asub._pool_switch_task is None)
            async_warnings = [
                r for r in caplog.records if "pool resubscribe failed" in r.getMessage()
            ]
            assert len(async_warnings) == 1

            async_dispatch_push_batch(async_adapter, (1, "jobs", [["j1", "p0", b"t1", 1]]))
            assert await _async_wait_until(lambda: asub._draining == {})
            await asub._pool_keeper.heartbeat_once()
            assert await _async_wait_until(lambda: asub.subscription_id == 3)
            assert asub._claim_payload is not None
            assert asub._claim_payload.get("prefer_partitions") == ["p2"]
            assert asub._pool_switch_warning_logged is False

    with caplog.at_level(logging.WARNING, logger="ferricstore.protocol_push_async"):
        asyncio.run(_run_async())


# ---------------------------------------------------------------------------
# Round 2 Finding 4: Unknown-outcome / timed-out replacement SUBSCRIBE must
# never reuse subscription IDs and must send best-effort UNSUBSCRIBE(new_sub_id)
# ---------------------------------------------------------------------------


def test_sync_replacement_subscribe_unknown_outcome_unsubscribes_and_never_reuses_id() -> None:
    mode = "ok"

    def _hook(adapter: _SyncFakePushAdapter, opcode: int, body: bytes) -> Any:
        if opcode == _OP_FLOW_PUSH_SUBSCRIBE:
            sub_id, credits = _decode_sub_request(body)
            with adapter.lock:
                adapter.subscribes.append((sub_id, credits))
            if mode == "timeout":
                raise RequestOutcomeUnknownError(
                    "protocol request timed out; mutation outcome is unknown",
                    raw=TimeoutError(),
                )
            if mode == "bare_timeout":
                raise TimeoutError("socket timed out")
            if mode == "refusal":
                raise FerricStoreError("ERR too many active push subscriptions")
            if mode == "broken_transport":
                raise RequestOutcomeUnknownError(
                    "protocol connection closed; mutation outcome is unknown",
                    raw=FerricStoreError("protocol connection closed"),
                )
            if mode == "write_failed":
                raise RequestOutcomeUnknownError(
                    "protocol write failed; mutation outcome is unknown",
                    raw=BrokenPipeError("broken pipe"),
                )
            return b"OK"
        if opcode == _OP_FLOW_PUSH_UNSUBSCRIBE:
            sub_id = _decode_unsub_request(body)
            with adapter.lock:
                adapter.unsubscribes.append(sub_id)
            if sub_id == 3:
                # Server may report unknown subscription if timed-out SUBSCRIBE never landed.
                raise FerricStoreError("ERR unknown flow push subscription_id")
            return b"OK"
        return None

    adapter = _SyncFakePushAdapter(request_hook=_hook)
    with sync_open_push_subscription(
        adapter,
        flow_type="orders",
        worker="w1",
        partition_key="ANY",
        prefer_partitions=["p0"],
        initial_credits=0,
    ) as sub:
        assert sub.subscription_id == 1

        # 1. RequestOutcomeUnknownError (timeout) -> allocates ID 2, sends best-effort UNSUB(2)!
        mode = "timeout"
        with pytest.raises(RequestOutcomeUnknownError):
            sub.resubscribe(prefer_partitions=["p1"])
        assert sub.subscription_id == 1
        assert _wait_until(lambda: 2 in adapter.unsubscribes)

        # 2. Bare TimeoutError -> allocates ID 3 (never reuses 2), sends UNSUB(3) ignoring unknown!
        mode = "bare_timeout"
        with pytest.raises(TimeoutError):
            sub.resubscribe(prefer_partitions=["p1"])
        assert sub.subscription_id == 1
        assert _wait_until(lambda: 3 in adapter.unsubscribes)

        # 3. Definitive server refusal -> allocates ID 4, does NOT send UNSUB(4)!
        mode = "refusal"
        with pytest.raises(FerricStoreError, match="too many"):
            sub.resubscribe(prefer_partitions=["p1"])
        time.sleep(0.03)
        assert 4 not in adapter.unsubscribes

        # 4. Broken/closed TCP transport -> allocates ID 5 & 6, does NOT send UNSUB(5/6)!
        mode = "broken_transport"
        with pytest.raises(RequestOutcomeUnknownError, match="connection closed"):
            sub.resubscribe(prefer_partitions=["p1"])
        mode = "write_failed"
        with pytest.raises(RequestOutcomeUnknownError, match="write failed"):
            sub.resubscribe(prefer_partitions=["p1"])
        time.sleep(0.03)
        assert 5 not in adapter.unsubscribes
        assert 6 not in adapter.unsubscribes

        # 5. Next healthy switch uses monotonic ID 7 and succeeds cleanly!
        mode = "ok"
        assert sub.resubscribe(prefer_partitions=["p1"]) is True
        assert sub.subscription_id == 7
        assert [sid for sid, _ in adapter.subscribes] == [1, 2, 3, 4, 5, 6, 7]
        assert adapter.unsubscribes == [2, 3, 1]


def test_async_replacement_subscribe_unknown_outcome_unsubscribes_and_never_reuses_id() -> None:
    async def _run() -> None:
        mode = "ok"
        hang_started = asyncio.Event()

        async def _hook(adapter: _AsyncFakePushAdapter, opcode: int, body: bytes) -> Any:
            if opcode == _OP_FLOW_PUSH_SUBSCRIBE:
                sub_id, credits = _decode_sub_request(body)
                adapter.subscribes.append((sub_id, credits))
                if mode == "timeout":
                    raise RequestOutcomeUnknownError(
                        "protocol request timed out; mutation outcome is unknown",
                        raw=asyncio.TimeoutError(),
                    )
                if mode == "asyncio_timeout":
                    raise asyncio.TimeoutError()
                if mode == "hang":
                    hang_started.set()
                    await asyncio.sleep(10.0)
                if mode == "refusal":
                    raise FerricStoreError("ERR too many active push subscriptions")
                if mode == "broken_transport":
                    raise RequestOutcomeUnknownError(
                        "protocol connection closed; mutation outcome is unknown",
                        raw=FerricStoreError("protocol connection closed"),
                    )
                if mode == "write_failed":
                    raise RequestOutcomeUnknownError(
                        "protocol write failed; mutation outcome is unknown",
                        raw=ConnectionResetError("reset by peer"),
                    )
                return b"OK"
            if opcode == _OP_FLOW_PUSH_UNSUBSCRIBE:
                sub_id = _decode_unsub_request(body)
                adapter.unsubscribes.append(sub_id)
                if sub_id == 3:
                    raise FerricStoreError("ERR unknown flow push subscription_id")
                return b"OK"
            return None

        adapter = _AsyncFakePushAdapter(request_hook=_hook)
        async with await async_open_push_subscription(
            adapter,
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            prefer_partitions=["p0"],
            initial_credits=0,
        ) as sub:
            assert sub.subscription_id == 1

            # 1. RequestOutcomeUnknownError (timeout) -> ID 2, best-effort UNSUB(2).
            mode = "timeout"
            with pytest.raises(RequestOutcomeUnknownError):
                await sub.resubscribe(prefer_partitions=["p1"])
            assert sub.subscription_id == 1
            assert await _async_wait_until(lambda: 2 in adapter.unsubscribes)

            # 2. asyncio.TimeoutError -> ID 3, best-effort UNSUB(3) ignoring unknown error.
            mode = "asyncio_timeout"
            with pytest.raises(asyncio.TimeoutError):
                await sub.resubscribe(prefer_partitions=["p1"])
            assert await _async_wait_until(lambda: 3 in adapter.unsubscribes)

            # 3. Cancelled replacement SUBSCRIBE (e.g. asyncio.wait_for) -> ID 4, UNSUB(4)!
            mode = "hang"
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(sub.resubscribe(prefer_partitions=["p1"]), timeout=0.05)
            assert hang_started.is_set()
            assert await _async_wait_until(lambda: 4 in adapter.unsubscribes)

            # 4. Definitive server refusal -> ID 5, NO UNSUB(5).
            mode = "refusal"
            with pytest.raises(FerricStoreError, match="too many"):
                await sub.resubscribe(prefer_partitions=["p1"])
            await asyncio.sleep(0.03)
            assert 5 not in adapter.unsubscribes

            # 5. Closed/broken TCP transport -> ID 6 & 7, NO UNSUB(6/7).
            mode = "broken_transport"
            with pytest.raises(RequestOutcomeUnknownError, match="connection closed"):
                await sub.resubscribe(prefer_partitions=["p1"])
            mode = "write_failed"
            with pytest.raises(RequestOutcomeUnknownError, match="write failed"):
                await sub.resubscribe(prefer_partitions=["p1"])
            await asyncio.sleep(0.03)
            assert 6 not in adapter.unsubscribes
            assert 7 not in adapter.unsubscribes

            # 6. Next healthy switch uses monotonic ID 8 and succeeds!
            mode = "ok"
            assert await sub.resubscribe(prefer_partitions=["p1"]) is True
            assert sub.subscription_id == 8
            assert [sid for sid, _ in adapter.subscribes] == [1, 2, 3, 4, 5, 6, 7, 8]
            assert adapter.unsubscribes == [2, 3, 4, 1]

    asyncio.run(_run())


def test_sync_initial_subscribe_unknown_outcome_sends_best_effort_unsubscribe() -> None:
    mode = "timeout"

    def _hook(adapter: _SyncFakePushAdapter, opcode: int, body: bytes) -> Any:
        if opcode == _OP_FLOW_PUSH_SUBSCRIBE:
            sub_id, credits = _decode_sub_request(body)
            with adapter.lock:
                adapter.subscribes.append((sub_id, credits))
            if mode == "timeout":
                raise RequestOutcomeUnknownError(
                    "protocol read timed out; outcome is unknown",
                    raw=TimeoutError("timed out"),
                )
            if mode == "timeout_error":
                raise TimeoutError("timed out")
            if mode == "refusal":
                raise FerricStoreError("ERR too many active push subscriptions")
            if mode == "broken_transport":
                raise RequestOutcomeUnknownError(
                    "protocol connection closed while waiting for response",
                    raw=ConnectionResetError("connection closed"),
                )
            return b"OK"
        if opcode == _OP_FLOW_PUSH_UNSUBSCRIBE:
            sub_id = _decode_unsub_request(body)
            with adapter.lock:
                adapter.unsubscribes.append(sub_id)
            if sub_id == 2:
                raise FerricStoreError("ERR unknown flow push subscription_id")
            return b"OK"
        return None

    adapter = _SyncFakePushAdapter(request_hook=_hook)

    # 1. RequestOutcomeUnknownError (timeout) -> ID 1, best-effort UNSUB(1).
    mode = "timeout"
    with pytest.raises(RequestOutcomeUnknownError):
        sync_open_push_subscription(
            adapter,
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            initial_credits=10,
            max_batch=1,
        )
    assert _wait_until(lambda: 1 in adapter.unsubscribes)
    assert 1 not in adapter._push_subscriptions

    # 2. TimeoutError -> ID 2, best-effort UNSUB(2) ignoring unknown-sub error.
    mode = "timeout_error"
    with pytest.raises(TimeoutError):
        sync_open_push_subscription(
            adapter,
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            initial_credits=10,
            max_batch=1,
        )
    assert _wait_until(lambda: 2 in adapter.unsubscribes)
    assert 2 not in adapter._push_subscriptions

    # 3. Definitive server refusal -> ID 3, NO UNSUB(3).
    mode = "refusal"
    with pytest.raises(FerricStoreError, match="too many"):
        sync_open_push_subscription(
            adapter,
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            initial_credits=10,
            max_batch=1,
        )
    time.sleep(0.05)
    assert 3 not in adapter.unsubscribes

    # 4. Broken/closed TCP transport -> ID 4, NO UNSUB(4).
    mode = "broken_transport"
    with pytest.raises(RequestOutcomeUnknownError, match="connection closed"):
        sync_open_push_subscription(
            adapter,
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            initial_credits=10,
            max_batch=1,
        )
    time.sleep(0.05)
    assert 4 not in adapter.unsubscribes

    # 5. Next open uses monotonic ID 5 and succeeds.
    mode = "ok"
    with sync_open_push_subscription(
        adapter,
        flow_type="orders",
        worker="w1",
        partition_key="ANY",
        initial_credits=1,
        max_batch=1,
    ) as sub:
        assert sub.subscription_id == 5
        assert [sid for sid, _ in adapter.subscribes] == [1, 2, 3, 4, 5]
        assert adapter.unsubscribes == [1, 2]


def test_async_initial_subscribe_unknown_outcome_and_cancel_send_best_effort_unsubscribe() -> None:
    async def _run() -> None:
        mode = "timeout"
        hang_started = asyncio.Event()

        async def _hook(adapter: _AsyncFakePushAdapter, opcode: int, body: bytes) -> Any:
            if opcode == _OP_FLOW_PUSH_SUBSCRIBE:
                sub_id, credits = _decode_sub_request(body)
                adapter.subscribes.append((sub_id, credits))
                if mode == "timeout":
                    raise RequestOutcomeUnknownError(
                        "protocol read timed out; outcome is unknown",
                        raw=TimeoutError("timed out"),
                    )
                if mode == "asyncio_timeout":
                    raise asyncio.TimeoutError
                if mode == "hang":
                    hang_started.set()
                    await asyncio.Future()
                if mode == "refusal":
                    raise FerricStoreError("ERR too many active push subscriptions")
                if mode == "broken_transport":
                    raise RequestOutcomeUnknownError(
                        "protocol connection closed while waiting for response",
                        raw=ConnectionResetError("connection closed"),
                    )
                return b"OK"
            if opcode == _OP_FLOW_PUSH_UNSUBSCRIBE:
                sub_id = _decode_unsub_request(body)
                adapter.unsubscribes.append(sub_id)
                if sub_id == 2:
                    raise FerricStoreError("ERR unknown flow push subscription_id")
                return b"OK"
            return None

        adapter = _AsyncFakePushAdapter(request_hook=_hook)

        # 1. RequestOutcomeUnknownError (timeout) -> ID 1, best-effort UNSUB(1).
        mode = "timeout"
        with pytest.raises(RequestOutcomeUnknownError):
            await async_open_push_subscription(
                adapter,
                flow_type="orders",
                worker="w1",
                partition_key="ANY",
                initial_credits=10,
                max_batch=1,
            )
        assert await _async_wait_until(lambda: 1 in adapter.unsubscribes)
        assert 1 not in adapter._push_subscriptions

        # 2. asyncio.TimeoutError -> ID 2, best-effort UNSUB(2) ignoring unknown-sub error.
        mode = "asyncio_timeout"
        with pytest.raises(asyncio.TimeoutError):
            await async_open_push_subscription(
                adapter,
                flow_type="orders",
                worker="w1",
                partition_key="ANY",
                initial_credits=10,
                max_batch=1,
            )
        assert await _async_wait_until(lambda: 2 in adapter.unsubscribes)
        assert 2 not in adapter._push_subscriptions

        # 3. Cancelled await (asyncio.wait_for / task.cancel) -> ID 3, best-effort UNSUB(3)!
        mode = "hang"
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(
                async_open_push_subscription(
                    adapter,
                    flow_type="orders",
                    worker="w1",
                    partition_key="ANY",
                    initial_credits=10,
                    max_batch=1,
                ),
                timeout=0.05,
            )
        assert hang_started.is_set()
        assert await _async_wait_until(lambda: 3 in adapter.unsubscribes)
        assert 3 not in adapter._push_subscriptions

        # 4. Definitive server refusal -> ID 4, NO UNSUB(4).
        mode = "refusal"
        with pytest.raises(FerricStoreError, match="too many"):
            await async_open_push_subscription(
                adapter,
                flow_type="orders",
                worker="w1",
                partition_key="ANY",
                initial_credits=10,
                max_batch=1,
            )
        await asyncio.sleep(0.03)
        assert 4 not in adapter.unsubscribes

        # 5. Broken/closed TCP transport -> ID 5, NO UNSUB(5).
        mode = "broken_transport"
        with pytest.raises(RequestOutcomeUnknownError, match="connection closed"):
            await async_open_push_subscription(
                adapter,
                flow_type="orders",
                worker="w1",
                partition_key="ANY",
                initial_credits=10,
                max_batch=1,
            )
        await asyncio.sleep(0.03)
        assert 5 not in adapter.unsubscribes

        # 6. Next open uses monotonic ID 6 and succeeds.
        mode = "ok"
        async with await async_open_push_subscription(
            adapter,
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            initial_credits=1,
            max_batch=1,
        ) as sub:
            assert sub.subscription_id == 6
            assert [sid for sid, _ in adapter.subscribes] == [1, 2, 3, 4, 5, 6]
            assert adapter.unsubscribes == [1, 2, 3]

    asyncio.run(_run())
