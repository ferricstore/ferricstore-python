"""Commands that wait at the server: how long the client waits, and who else has to."""

from __future__ import annotations

import asyncio
import math
from concurrent.futures import Future
from typing import Any

import pytest

from ferricstore import AsyncProtocolAdapter, ProtocolAdapter
from ferricstore import protocol_waiting_lanes as lanes_module
from ferricstore.command_waits import request_timeout, server_wait_s, timeout_with_wait
from ferricstore.protocol_constants import _USE_ADAPTER_TIMEOUT, ProtocolResponse
from ferricstore.protocol_waiting_lanes import FIRST_WAITING_LANE, WaitingLanes


class Clock:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.now = 100.0
        monkeypatch.setattr(lanes_module.time, "monotonic", lambda: self.now)


@pytest.mark.parametrize(
    ("name", "args", "expected"),
    [
        ("BLPOP", ("a", "b", 2.5), 2.5),
        ("BLPOP", ("a", b"3"), 3.0),
        ("BLPOP", ("a", 0), math.inf),
        ("BLPOP", ("a", "soon"), 0.0),
        ("BLPOP", ("a", -1), 0.0),
        ("BLPOP", ("a", 5, "REQUEST_CONTEXT", {"subject": "ann"}), 5.0),
        ("BLPOP", (), 0.0),
        ("BLMPOP", (4, 1, "a", "LEFT"), 4.0),
        ("WAIT", (1, 1500), 1.5),
        ("XREAD", ("COUNT", 1, "BLOCK", 250, "STREAMS", "s", "$"), 0.25),
        ("XREAD", ("COUNT", 1, "STREAMS", "s", "$"), 0.0),
        ("FLOW.CLAIM_DUE", ("BLOCK", "WORKER", "BLOCK", "BLOCK", 700), 0.7),
        ("FLOW.CLAIM_DUE", ("mail", "WORKER", "w1", "BLOCK", 0), math.inf),
        ("FLOW.CLAIM_DUE", ("mail", "WORKER", "w1"), 0.0),
        ("FLOW.SCHEDULE.FIRE_DUE", ("BLOCK", 900), 0.9),
        ("FLOW.SCHEDULE.FIRE_DUE", ("BLOCK", 0), math.inf),
        ("GET", ("a",), 0.0),
    ],
)
def test_how_long_the_server_may_wait(name: str, args: tuple[Any, ...], expected: float) -> None:
    assert server_wait_s(name, args) == pytest.approx(expected)


def test_the_timeout_counts_from_the_end_of_the_wait() -> None:
    assert timeout_with_wait(10.0, 0.0) == 10.0
    assert timeout_with_wait(10.0, 45.0) == 55.0
    assert timeout_with_wait(10.0, math.inf) is None
    assert timeout_with_wait(None, 5.0) is None


def test_a_timeout_of_the_caller_stays_as_it_is() -> None:
    class Adapter:
        timeout = 10.0

    assert request_timeout(Adapter(), 2.0, 45.0) == 2.0
    assert request_timeout(Adapter(), None, 45.0) is None
    assert request_timeout(Adapter(), _USE_ADAPTER_TIMEOUT, 45.0) == 55.0


def test_each_waiting_command_has_a_lane_of_its_own() -> None:
    lanes = WaitingLanes()

    first, _ = lanes.take(5.0, otherwise=1)
    second, _ = lanes.take(5.0, otherwise=1)

    assert (first, second) == (FIRST_WAITING_LANE, FIRST_WAITING_LANE + 1)


def test_an_answered_lane_is_used_again() -> None:
    lanes = WaitingLanes()
    first, answered = lanes.take(math.inf, otherwise=1)
    assert answered is not None

    answered()

    assert lanes.take(math.inf, otherwise=1)[0] == first
    assert lanes.take(math.inf, otherwise=1)[0] != first


def test_an_answer_that_comes_late_frees_no_lane_of_another(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = Clock(monkeypatch)
    lanes = WaitingLanes()
    first, answered = lanes.take(5.0, otherwise=1)
    assert answered is not None
    clock.now += 5
    assert lanes.take(5.0, otherwise=1)[0] == first

    answered()

    assert lanes.take(5.0, otherwise=1)[0] != first


def test_a_lane_that_was_given_up_is_free_when_the_server_is_done(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = Clock(monkeypatch)
    lanes = WaitingLanes()
    first, _ = lanes.take(5.0, otherwise=1)

    clock.now += 4.9
    second, _ = lanes.take(60.0, otherwise=1)
    clock.now += 0.2
    third, _ = lanes.take(5.0, otherwise=1)

    assert (second, third) == (first + 1, first)


def test_without_a_free_lane_the_command_goes_with_the_others(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(lanes_module, "MAX_WAITING_LANES", 2)
    lanes = WaitingLanes()
    lanes.take(5.0, otherwise=1)
    lanes.take(5.0, otherwise=1)

    assert lanes.take(5.0, otherwise=7) == (7, None)


CLAIM = ("FLOW.CLAIM_DUE", "mail", "WORKER", "w1", "BLOCK", 5_000)
POP = ("BLPOP", "jobs", 0)


def sync_adapter(monkeypatch: pytest.MonkeyPatch, **options: Any) -> tuple[Any, list[int]]:
    monkeypatch.setattr(ProtocolAdapter, "_connect", lambda _self: None)
    adapter = ProtocolAdapter(heartbeat_interval=None, **options)
    adapter._ensure_connected = lambda: None
    sent: list[int] = []
    adapter._send = lambda _opcode, lane_id, *_rest: sent.append(lane_id)
    return adapter, sent


def test_waiting_commands_hold_up_no_other_lane(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter, sent = sync_adapter(monkeypatch)

    futures = [adapter.submit_command(*command) for command in (CLAIM, POP, ("PING",))]
    futures.append(adapter.submit_command_on_lane(CLAIM, 7))
    futures.append(adapter.submit_command_on_lane(("PING",), 7))

    assert sent[:2] == [FIRST_WAITING_LANE, FIRST_WAITING_LANE + 1]
    assert sent[2] <= adapter.lanes
    assert sent[3:] == [FIRST_WAITING_LANE + 2, 7]
    assert not any(future.done() for future in futures)


def test_an_answer_gives_the_lane_back(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter, sent = sync_adapter(monkeypatch)
    adapter.submit_command(*POP)
    [(request_id, wire)] = adapter._pending.items()
    adapter._take_pending_response(request_id, None)
    assert isinstance(wire, Future)
    wire.set_result(ProtocolResponse(sent[0], 0x0100, request_id, 0, 0, None))

    adapter.submit_command(*POP)

    assert sent == [FIRST_WAITING_LANE, FIRST_WAITING_LANE]


def test_commands_of_a_session_stay_on_its_lane(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter, sent = sync_adapter(monkeypatch, _fixed_lane_id=9)

    adapter.submit_command(*POP)
    adapter.submit_command("GET", "a")

    assert sent == [9, 9]


def test_async_waiting_commands_hold_up_no_other_lane() -> None:
    async def run() -> None:
        adapter = AsyncProtocolAdapter(heartbeat_interval=None)
        sent: list[tuple[int, int]] = []

        async def connected() -> None:
            return None

        async def send(_opcode: int, lane_id: int, request_id: int, *_rest: Any) -> None:
            sent.append((lane_id, request_id))

        adapter._ensure_connected = connected
        adapter._send = send
        waiting = [asyncio.create_task(adapter.execute_command(*POP)) for _ in range(2)]
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert [lane for lane, _ in sent] == [FIRST_WAITING_LANE, FIRST_WAITING_LANE + 1]

        lane_id, request_id = sent[0]
        adapter._pending[request_id].set_result(
            ProtocolResponse(lane_id, 0x0100, request_id, 0, 0, None)
        )
        assert await waiting[0] is None
        waiting.append(asyncio.create_task(adapter.execute_command(*POP)))
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert sent[2][0] == lane_id

        for task in waiting:
            task.cancel()
        await asyncio.gather(*waiting, return_exceptions=True)

    asyncio.run(run())


def test_waiting_lanes_heap_stays_bounded_over_many_cycles() -> None:
    lanes = WaitingLanes()
    for _ in range(2_000):
        lane, give_back = lanes.take(30.0, otherwise=1)
        assert lane == FIRST_WAITING_LANE
        assert give_back is not None
        assert len(lanes._free) <= lanes_module.MAX_WAITING_LANES
        give_back()
    for _ in range(2_000):
        lane, give_back = lanes.take(math.inf, otherwise=1)
        assert lane == FIRST_WAITING_LANE
        assert give_back is not None
        assert len(lanes._free) <= lanes_module.MAX_WAITING_LANES
        give_back()


def test_sync_submit_timeout_does_not_prematurely_reuse_waiting_lane(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = Clock(monkeypatch)
    adapter, sent = sync_adapter(monkeypatch)
    future = adapter.submit_command(*CLAIM)
    [(request_id, _wire)] = list(adapter._pending.items())

    # Client-side expiration fails the future while the server is still blocked for 5s.
    adapter._expire_pending_request(request_id)
    assert future.done() and future.exception() is not None

    # Lane must NOT be reused immediately before the 5s server wait elapses.
    adapter.submit_command(*CLAIM)
    assert sent == [FIRST_WAITING_LANE, FIRST_WAITING_LANE + 1]

    # Once the 5s server wait elapses, the timed-out lane becomes reusable again.
    clock.now += 5.1
    adapter.submit_command(*CLAIM)
    assert sent[2] == FIRST_WAITING_LANE


def test_waiting_lanes_reset_on_sync_and_async_reconnect(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter, sent = sync_adapter(monkeypatch)
    adapter.submit_command(*POP)
    adapter.submit_command(*POP)
    assert sent == [FIRST_WAITING_LANE, FIRST_WAITING_LANE + 1]

    # Simulate disconnect/reconnect transport reset.
    adapter._close_transport(mark_closed=False)
    adapter.submit_command(*POP)
    assert sent[2] == FIRST_WAITING_LANE

    async def run() -> None:
        async_adapter = AsyncProtocolAdapter(heartbeat_interval=None)
        lane_first, stale_give_back = async_adapter._waiting_lanes.take(math.inf, otherwise=1)
        assert lane_first == FIRST_WAITING_LANE
        assert stale_give_back is not None

        await async_adapter._close_transport(mark_closed=False)

        # Reconnect gets lane 0 again, and a stale callback from the old connection is ignored.
        lane_after, _ = async_adapter._waiting_lanes.take(math.inf, otherwise=1)
        assert lane_after == FIRST_WAITING_LANE
        stale_give_back()
        lane_next, _ = async_adapter._waiting_lanes.take(math.inf, otherwise=1)
        assert lane_next == FIRST_WAITING_LANE + 1
        await async_adapter.close()

    asyncio.run(run())
