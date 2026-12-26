"""Transactions: methods that only hear ``QUEUED``, reads before ``MULTI``, and aborts."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from ferricstore import AsyncFlowClient, FlowClient, TransactionAbortedError


class Session:
    """One connection of a server that knows MULTI, WATCH, GET, INCR, SET and HSET."""

    def __init__(self, *, changed: bool = False) -> None:
        self.calls: list[str] = []
        self.queueing = False
        self.queued = 0
        self.changed = changed
        self.invalidated = False

    def answer(self, *args: Any) -> Any:
        name = args[1] if args[0] == "COMMAND_EXEC" else args[0]
        self.calls.append(name)
        if name == "MULTI":
            self.queueing = True
        elif name == "EXEC":
            self.queueing = False
            return None if self.changed else list(range(self.queued))
        elif name in {"DISCARD", "UNWATCH"}:
            self.queueing = False
        elif self.queueing:
            self.queued += 1
            return b"QUEUED"
        elif name == "GET":
            return b"3"
        return b"OK"

    def close(self) -> None:
        self.calls.append("closed")

    def invalidate(self) -> None:
        self.invalidated = True


class SyncSession(Session):
    def execute_command(self, *args: Any) -> Any:
        return self.answer(*args)


class AsyncSession(Session):
    async def execute_command(self, *args: Any) -> Any:
        return self.answer(*args)


class Pool:
    def __init__(self, session: Any) -> None:
        self.session = session

    def execute_command(self, *_args: Any) -> Any:
        raise AssertionError("the transaction has a connection of its own")

    def acquire_session(self) -> Any:
        return self.session


class AsyncPool(Pool):
    async def execute_command(self, *_args: Any) -> Any:
        raise AssertionError("the transaction has a connection of its own")

    async def acquire_session(self) -> Any:
        return self.session


def test_every_method_answers_queued_inside_the_block() -> None:
    session = SyncSession()
    transaction = FlowClient(Pool(session)).transaction()

    with transaction as tx:
        answers = [tx.incr("a"), tx.hset("h", {"f": "1"}), tx.kv_get("a"), tx.command("INCR", "a")]

    assert answers == [b"QUEUED"] * 4
    assert transaction.results == [0, 1, 2, 3]
    assert session.calls == ["MULTI", "INCR", "HSET", "GET", "INCR", "EXEC", "closed"]


def test_async_methods_answer_queued_inside_the_block() -> None:
    async def run() -> None:
        session = AsyncSession()
        transaction = AsyncFlowClient(AsyncPool(session)).transaction()

        async with transaction as tx:
            answers = [await tx.incr("a"), await tx.kv_get("a")]

        assert answers == [b"QUEUED"] * 2
        assert transaction.results == [0, 1]

    asyncio.run(run())


def test_watched_keys_can_be_read_before_multi() -> None:
    session = SyncSession()
    transaction = FlowClient(Pool(session)).transaction(watch=["stock"], multi=False)

    with transaction as tx:
        left = int(tx.kv_get("stock"))
        tx.multi()
        tx.kv_set("stock", str(left - 1))

    assert left == 3
    assert session.calls == ["WATCH", "GET", "MULTI", "SET", "EXEC", "closed"]


def test_async_watched_keys_can_be_read_before_multi() -> None:
    async def run() -> None:
        session = AsyncSession()
        client = AsyncFlowClient(AsyncPool(session))

        async with client.transaction(watch=["stock"], multi=False) as tx:
            left = int(await tx.kv_get("stock"))
            await tx.multi()
            await tx.kv_set("stock", str(left - 1))

        assert session.calls == ["WATCH", "GET", "MULTI", "SET", "EXEC", "closed"]

    asyncio.run(run())


def test_a_block_that_never_starts_to_write_ends_without_a_word() -> None:
    session = SyncSession()

    with FlowClient(Pool(session)).transaction(watch=["stock"], multi=False) as tx:
        tx.kv_get("stock")

    assert session.calls == ["WATCH", "GET", "UNWATCH", "closed"]
    assert not session.invalidated


def test_the_block_raises_when_a_watched_key_changed() -> None:
    session = SyncSession(changed=True)
    transaction = FlowClient(Pool(session)).transaction(watch=["stock"])

    with pytest.raises(TransactionAbortedError, match="nothing was done"), transaction as tx:
        tx.kv_set("stock", "1")

    assert transaction.results is None
    assert session.calls[-1] == "closed"


def test_async_block_raises_when_a_watched_key_changed() -> None:
    async def run() -> None:
        client = AsyncFlowClient(AsyncPool(AsyncSession(changed=True)))
        with pytest.raises(TransactionAbortedError):
            async with client.transaction(watch=["stock"]) as tx:
                await tx.kv_set("stock", "1")

    asyncio.run(run())


def test_execute_says_so_itself() -> None:
    session = SyncSession(changed=True)
    transaction = FlowClient(Pool(session)).transaction(watch=["stock"])

    with transaction as tx:
        tx.kv_set("stock", "1")
        assert transaction.execute() is None


def test_execute_needs_multi() -> None:
    transaction = FlowClient(Pool(SyncSession())).transaction(watch=["stock"], multi=False)

    with transaction, pytest.raises(RuntimeError, match=r"multi\(\)"):
        transaction.execute()


def test_a_stored_text_queued_is_no_answer_of_the_server() -> None:
    class Stored(SyncSession):
        def answer(self, *args: Any) -> Any:
            answer = super().answer(*args)
            return b"QUEUED" if args[0] == "GET" else answer

    session = Stored()
    with FlowClient(Pool(session)).transaction(watch=["a"], multi=False) as tx:
        assert tx.kv_get("a", decode=True) == b"QUEUED"


def test_a_session_works_once_and_closes_its_connection() -> None:
    session = SyncSession()
    transaction = FlowClient(Pool(session)).transaction()

    with transaction:
        pass

    with pytest.raises(RuntimeError, match="cannot be reused"):
        transaction.__enter__()
    assert session.calls.count("closed") == 1


def test_an_async_session_works_once_and_closes_its_connection() -> None:
    async def run() -> None:
        session = AsyncSession()
        transaction = AsyncFlowClient(AsyncPool(session)).transaction()

        async with transaction:
            pass

        with pytest.raises(RuntimeError, match="cannot be reused"):
            await transaction.__aenter__()
        assert session.calls.count("closed") == 1

    asyncio.run(run())


def test_multi_false_normal_exit_reraises_discard_cleanup_failure() -> None:
    class FailingUnwatch(SyncSession):
        def answer(self, *args: Any) -> Any:
            if args[0] == "UNWATCH":
                raise ConnectionError("connection lost during unwatch")
            return super().answer(*args)

    session = FailingUnwatch()
    with (
        pytest.raises(ConnectionError, match="connection lost during unwatch"),
        FlowClient(Pool(session)).transaction(watch=["stock"], multi=False),
    ):
        pass


def test_async_multi_false_normal_exit_reraises_discard_cleanup_failure() -> None:
    class FailingUnwatch(AsyncSession):
        def answer(self, *args: Any) -> Any:
            if args[0] == "UNWATCH":
                raise ConnectionError("connection lost during unwatch")
            return super().answer(*args)

    async def run() -> None:
        session = FailingUnwatch()
        with pytest.raises(ConnectionError, match="connection lost during unwatch"):
            async with AsyncFlowClient(AsyncPool(session)).transaction(
                watch=["stock"], multi=False
            ):
                pass

    asyncio.run(run())
