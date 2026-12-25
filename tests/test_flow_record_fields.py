"""What a Flow read from the server says about itself."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from ferricstore.async_client_core import AsyncFlowClient
from ferricstore.client_core import FlowClient
from ferricstore.codecs import JsonCodec
from ferricstore.types import ClaimedFlow, FlowRecord

FAILED = {
    b"id": b"order-1",
    b"type": b"order",
    b"state": b"failed",
    b"attempts": 3,
    b"created_at_ms": 1_000,
    b"updated_at_ms": 2_000,
    b"next_run_at_ms": None,
    b"payload_ref": b"ref-payload",
    b"result_ref": None,
    b"error_ref": b"ref-error",
}


class _Executor:
    def __init__(self, answer: Any) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.answer = answer

    def execute_command(self, *args: Any) -> Any:
        self.calls.append(args)
        return self.answer


class _AsyncExecutor(_Executor):
    async def execute_command(self, *args: Any) -> Any:
        return super().execute_command(*args)


def _read(answer: Any, **options: Any) -> tuple[list[FlowRecord], list[tuple[Any, ...]]]:
    executor, async_executor = _Executor(answer), _AsyncExecutor(answer)
    record = FlowClient(executor, codec=JsonCodec()).get("order-1", **options)

    async def read() -> Any:
        return await AsyncFlowClient(async_executor, codec=JsonCodec()).get("order-1", **options)

    async_record = asyncio.run(read())
    assert record is not None
    assert async_record is not None
    return [record, async_record], [*executor.calls, *async_executor.calls]


def test_what_the_server_sends_has_a_name_of_its_own() -> None:
    records, calls = _read(FAILED)

    assert calls == [("FLOW.GET", "order-1")] * 2
    for record in records:
        assert (record.attempts, record.created_at_ms, record.updated_at_ms) == (3, 1_000, 2_000)
        assert record.next_run_at_ms is None
        assert (record.payload_ref, record.result_ref) == ("ref-payload", None)
        assert record.error_ref == "ref-error"


def test_payload_result_and_error_come_when_asked_for() -> None:
    answer = {**FAILED, b"payload": b'{"books":3}', b"result": b'"sent"', b"error": b'"no stock"'}
    records, calls = _read(answer, payload=True)

    assert calls == [("FLOW.GET", "order-1", "PAYLOAD", True)] * 2
    for record in records:
        assert record.payload == {"books": 3}
        assert record.result == "sent"
        assert record.error == "no stock"
        assert record.failure_reason is None


def test_an_error_of_the_server_itself_keeps_its_reason() -> None:
    answer = {**FAILED, b"error": {b"reason": b"max_active_ms", b"max_active_ms": 100}}
    records, _calls = _read(answer, payload=True)

    for record in records:
        assert record.failure_reason == "max_active_ms"
        assert record.error["max_active_ms"] == 100


def test_what_was_too_large_says_so() -> None:
    answer = {
        **FAILED,
        b"payload_omitted": True,
        b"payload_size": 70,
        b"error_omitted": True,
        b"error_size": 62,
    }
    records, calls = _read(answer, payload=True, payload_max_bytes=10)

    assert calls == [("FLOW.GET", "order-1", "PAYLOAD", True, "PAYLOAD_MAX_BYTES", 10)] * 2
    for record in records:
        assert (record.payload_omitted, record.payload_size) == (True, 70)
        assert (record.error_omitted, record.error_size) == (True, 62)
        assert (record.result_omitted, record.result_size) == (False, None)


def test_a_limit_without_a_payload_is_refused() -> None:
    with pytest.raises(ValueError, match="payload=True"):
        FlowClient(_Executor(FAILED)).get("order-1", payload_max_bytes=10)


ROW = [b"mail-1", b"shop", b"lease-1", 1]


def test_a_claimed_flow_knows_the_type_it_was_claimed_as() -> None:
    client = FlowClient(_Executor([ROW]))

    async def claim() -> list[ClaimedFlow]:
        async_client = AsyncFlowClient(_AsyncExecutor([ROW]))
        return [
            *await async_client.claim_flows("mail", worker="w1"),
            *await async_client.reclaim("mail", worker="w1", include_record=False),
        ]

    jobs = [
        *client.claim_flows("mail", worker="w1"),
        *client.reclaim("mail", worker="w1", include_record=False),
        *asyncio.run(claim()),
    ]
    assert [(job.id, job.type) for job in jobs] == [("mail-1", "mail")] * 4


@pytest.mark.parametrize("scope", [None, "card-payments"])
def test_an_effect_names_the_scope_it_was_reserved_under(scope: str | None) -> None:
    answer = {b"status": b"reserved", b"effect_key": b"charge"}
    guard = {
        "operation_digest": "d1",
        "idempotency_key": "charge-1",
        "governance_scope": scope,
        "lease_token": b"lease-1",
        "fencing_token": 1,
    }
    client = FlowClient(_Executor(answer))

    async def reserve() -> Any:
        async_client = AsyncFlowClient(_AsyncExecutor(answer))
        return await async_client.effect_reserve("order-1", "charge", "payment", **guard)

    assert client.effect_reserve("order-1", "charge", "payment", **guard).scope == scope
    assert asyncio.run(reserve()).scope == scope
