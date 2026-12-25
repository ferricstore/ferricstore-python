"""The errors a caller cannot understand from the server's own words."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from ferricstore import AsyncFlowClient, FerricStoreError, FlowClient, InvalidCommandError
from ferricstore.protocol_codec import encode_value


class _LateExecutor:
    def execute_command(self, *_args: Any) -> Any:
        raise FerricStoreError(":timeout", raw=b":timeout")


class _AsyncLateExecutor:
    async def execute_command(self, *_args: Any) -> Any:
        raise FerricStoreError(":timeout", raw=b":timeout")


@pytest.mark.parametrize("number", [float("inf"), float("-inf"), float("nan")])
def test_a_number_the_protocol_cannot_carry_is_named_before_it_is_sent(number: float) -> None:
    with pytest.raises(InvalidCommandError, match=r"cannot be sent: .*infinity and NaN"):
        encode_value({"amount": number})


def test_a_fetch_or_compute_waiter_that_waited_too_long_reads_why() -> None:
    client = FlowClient(_LateExecutor())  # type: ignore[arg-type]

    with pytest.raises(FerricStoreError, match="did not hand in a value in time") as caught:
        client.fetch_or_compute("weather:oslo", ttl_ms=100)

    assert caught.value.raw == b":timeout"
    assert caught.value.retryable is True


def test_an_async_fetch_or_compute_waiter_reads_the_same() -> None:
    client = AsyncFlowClient(_AsyncLateExecutor())  # type: ignore[arg-type]

    with pytest.raises(FerricStoreError, match="did not hand in a value in time"):
        asyncio.run(client.fetch_or_compute("weather:oslo", ttl_ms=100))
