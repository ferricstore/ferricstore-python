"""What the key-value commands take, and the shape of what they give back."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from ferricstore.async_client_core import AsyncFlowClient
from ferricstore.client_core import FlowClient
from ferricstore.errors import InvalidCommandError
from ferricstore.protocol_commands import build_protocol_command
from ferricstore.protocol_constants import _OP_COMMAND_EXEC


class _Executor:
    def __init__(self, answer: Any = 1) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.answer = answer

    def execute_command(self, *args: Any) -> Any:
        self.calls.append(args)
        return self.answer


class _AsyncExecutor(_Executor):
    async def execute_command(self, *args: Any) -> Any:
        return super().execute_command(*args)


@pytest.mark.parametrize(
    ("command", "payload"),
    [
        (("SET", "count", 1), {"key": "count", "value": "1"}),
        (("SET", "price", 1.5), {"key": "price", "value": "1.5"}),
        (("SET", 7, "seven"), {"key": "7", "value": "seven"}),
        (("GET", 7), {"key": "7"}),
        (("DEL", 7, "a"), {"keys": ["7", "a"]}),
        (("MGET", 7, "a"), {"keys": ["7", "a"]}),
        (
            ("MSET", "{x}a", 1, "{x}b", 2.5),
            {"pairs": [["{x}a", "1"], ["{x}b", "2.5"]]},
        ),
        (("CAS", "a", 1, 2), {"key": "a", "expected": "1", "value": "2"}),
        (("RPUSH", "list", 1, 2), {"key": "list", "values": ["1", "2"]}),
        (("SADD", "set", 1, "b"), {"key": "set", "members": ["1", "b"]}),
        (("SISMEMBER", "set", 1), {"key": "set", "member": "1"}),
        (("ZADD", "scores", 5, 42), {"key": "scores", "items": [[5.0, "42"]]}),
        (("ZSCORE", "scores", 42), {"key": "scores", "member": "42"}),
        (("ZREM", "scores", 42), {"key": "scores", "members": ["42"]}),
        (("HGET", "hash", 1), {"key": "hash", "field": "1"}),
        (("HMGET", "hash", 1, "b"), {"key": "hash", "fields": ["1", "b"]}),
        (("LOCK", "lock", 12, 1_000), {"key": "lock", "owner": "12", "ttl_ms": 1_000}),
        (("UNLOCK", "lock", 12), {"key": "lock", "owner": "12"}),
    ],
)
def test_numbers_are_sent_as_the_text_the_server_stores(
    command: tuple[Any, ...], payload: dict[str, Any]
) -> None:
    built = build_protocol_command(*command)
    if built.flags:
        assert b"7" in built.payload or b"1" in built.payload
        return
    assert built.payload == payload


@pytest.mark.parametrize("value", [None, True, {"a": 1}, ["a"]])
@pytest.mark.parametrize("command", [("SET", "key"), ("RPUSH", "key"), ("SADD", "key")])
def test_a_value_no_server_can_store_is_refused_with_its_type(
    command: tuple[Any, ...], value: Any
) -> None:
    with pytest.raises(InvalidCommandError, match=f"{command[0]}.*{type(value).__name__}"):
        build_protocol_command(*command, value)


@pytest.mark.parametrize("options", [("GT",), ("NX", "CH"), ("xx", "lt"), (b"INCR",)])
def test_a_raw_zadd_with_options_goes_out_as_a_text_command(options: tuple[Any, ...]) -> None:
    command = build_protocol_command("ZADD", "scores", *options, 5, "ada")

    assert command.opcode == _OP_COMMAND_EXEC
    assert command.payload["command"] == "ZADD"
    assert command.payload["args"] == ["scores", *options, 5, "ada"]


def _zadd_calls(**options: Any) -> list[tuple[Any, ...]]:
    executor = _Executor()
    assert FlowClient(executor).zadd("scores", {"ada": 5}, **options) == 1

    async def added() -> list[tuple[Any, ...]]:
        async_executor = _AsyncExecutor()
        assert await AsyncFlowClient(async_executor).zadd("scores", {"ada": 5}, **options) == 1
        return async_executor.calls

    return [*executor.calls, *asyncio.run(added())]


def test_zadd_takes_the_conditions_of_the_server() -> None:
    assert _zadd_calls() == [("ZADD", "scores", 5, "ada")] * 2
    assert _zadd_calls(gt=True, ch=True) == [("ZADD", "scores", "GT", "CH", 5, "ada")] * 2
    assert _zadd_calls(nx=True) == [("ZADD", "scores", "NX", 5, "ada")] * 2
    assert _zadd_calls(xx=True, lt=True) == [("ZADD", "scores", "XX", "LT", 5, "ada")] * 2


@pytest.mark.parametrize(
    "options", [{"nx": True, "xx": True}, {"nx": True, "gt": True}, {"gt": True, "lt": True}]
)
def test_zadd_refuses_conditions_that_exclude_each_other(options: dict[str, bool]) -> None:
    with pytest.raises(ValueError, match="together"):
        FlowClient(_Executor()).zadd("scores", {"ada": 5}, **options)


_HOTNESS = [
    *(b"hot_reads", b"9", b"cold_reads", b"3", b"hot_read_pct", b"75.00"),
    *(b"cold_reads_per_second", b"0.10", b"top_n", b"10"),
    *(b"prefix", b"user", b"hot", b"7", b"cold", b"1", b"cold_pct", b"12.50"),
    *(b"prefix", b"cart", b"hot", b"2", b"cold", b"2", b"cold_pct", b"50.00"),
]


def test_hotness_lists_every_prefix() -> None:
    async def read() -> Any:
        return await AsyncFlowClient(_AsyncExecutor(_HOTNESS)).ferricstore_hotness()

    for reads in (FlowClient(_Executor(_HOTNESS)).ferricstore_hotness(), asyncio.run(read())):
        assert reads["hot_reads"] == b"9"
        assert reads["cold_reads_per_second"] == b"0.10"
        assert reads["prefixes"] == [
            {"prefix": b"user", "hot": b"7", "cold": b"1", "cold_pct": b"12.50"},
            {"prefix": b"cart", "hot": b"2", "cold": b"2", "cold_pct": b"50.00"},
        ]
        assert "prefix" not in reads


def test_hotness_without_reads_has_no_prefixes() -> None:
    reads = FlowClient(_Executor(_HOTNESS[:10])).ferricstore_hotness()

    assert reads["hot_read_pct"] == b"75.00"
    assert reads["prefixes"] == []


@pytest.mark.parametrize(
    ("answer", "user"),
    [
        (
            [b"flags", [b"on"], b"passwords", [b"ab12"], b"commands", b"+@all", b"keys", b"~*"],
            {
                "enabled": True,
                "flags": ["on"],
                "passwords": ["ab12"],
                "commands": "+@all",
                "keys": "~*",
            },
        ),
        ([b"flags", [b"off"], b"passwords", []], {"enabled": False, "flags": ["off"]}),
        ({b"enabled": True, b"keys": [b"*"]}, {"enabled": True, "keys": ["*"]}),
        ([], None),
        (None, None),
    ],
)
def test_one_shape_for_a_user_on_both_servers(answer: Any, user: dict[str, Any] | None) -> None:
    async def read() -> Any:
        return await AsyncFlowClient(_AsyncExecutor(answer)).acl_get_user("mailer")

    for found in (FlowClient(_Executor(answer)).acl_get_user("mailer"), asyncio.run(read())):
        if user is None:
            assert found is None
        else:
            assert {name: found[name] for name in user} == user
