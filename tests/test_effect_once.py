"""``ctx.effect`` makes a call at most once, however it is used and however often a handler runs."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from types import SimpleNamespace
from typing import Any

import pytest

from ferricstore import WorkflowEffect
from ferricstore.async_workflow_context import AsyncWorkflowEffect
from ferricstore.errors import EffectAlreadyReservedError, FerricStoreError
from ferricstore.types import EffectResult


class Notes:
    """The server's side: one note for each effect, which is final once it has an outcome."""

    def __init__(self) -> None:
        self.status: str | None = None
        self.external_id: str | None = None
        self.asked: list[str] = []

    def effect_reserve(self, *_args: object, **_kwargs: object) -> EffectResult:
        self.asked.append("reserve")
        if self.status is not None:
            return EffectResult(
                status=self.status, decision="already_reserved", external_id=self.external_id
            )
        self.status = "reserved"
        return EffectResult(status="reserved", decision="reserved")

    def effect_confirm(self, *_args: object, **kwargs: Any) -> EffectResult:
        self.external_id = kwargs["external_id"]
        return self._settle("confirmed")

    def effect_fail(self, *_args: object, **_kwargs: object) -> EffectResult:
        return self._settle("failed")

    def _settle(self, status: str) -> EffectResult:
        self.asked.append(status)
        if self.status not in ("reserved", status):
            raise FerricStoreError("Effect is already terminal")
        self.status = status
        return EffectResult(status=status, external_id=self.external_id)


class AsyncNotes:
    """The same for ``async`` handlers. Each answer takes a moment."""

    def __init__(self, notes: Notes) -> None:
        self._notes = notes

    def __getattr__(self, name: str) -> Callable[..., Awaitable[EffectResult]]:
        async def answer(*args: object, **kwargs: object) -> EffectResult:
            await asyncio.sleep(0)
            result: EffectResult = getattr(self._notes, name)(*args, **kwargs)
            return result

        return answer


def effect_of(kind: Any, client: object, **options: Any) -> Any:
    """What ``ctx.effect("charge", "payment", ...)`` gives in one run of a handler."""
    ctx = SimpleNamespace(
        client=client, id="order-1", partition_key=None, lease_token=b"lease", fencing_token=1
    )
    return kind(ctx, "charge", "payment", idempotency_key="order-1:charge", **options)


def sync_effect(notes: Notes, **options: Any) -> WorkflowEffect:
    effect: WorkflowEffect = effect_of(WorkflowEffect, notes, **options)
    return effect


def async_effect(notes: Notes, **options: Any) -> AsyncWorkflowEffect:
    effect: AsyncWorkflowEffect = effect_of(AsyncWorkflowEffect, AsyncNotes(notes), **options)
    return effect


def paid(notes: Notes) -> None:
    sync_effect(notes).confirm(external_id="pay-1")


def refused(notes: Notes) -> None:
    sync_effect(notes).fail(error="no answer")


def died(notes: Notes) -> None:
    sync_effect(notes).reserve()


EARLIER_RUNS = pytest.mark.parametrize(
    ("earlier_run", "status"), [(paid, "confirmed"), (refused, "failed"), (died, "reserved")]
)


@EARLIER_RUNS
def test_a_block_does_not_run_again(earlier_run: Callable[[Notes], None], status: str) -> None:
    notes = Notes()
    earlier_run(notes)
    notes.asked.clear()
    payments: list[str] = []

    with pytest.raises(EffectAlreadyReservedError) as raised, sync_effect(notes):
        payments.append("paid again")

    assert payments == []
    assert raised.value.reservation.status == status
    # The note stays as the earlier run left it.
    assert (notes.asked, notes.status) == (["reserve"], status)


@EARLIER_RUNS
def test_an_async_block_does_not_run_again(
    earlier_run: Callable[[Notes], None], status: str
) -> None:
    notes = Notes()
    earlier_run(notes)
    notes.asked.clear()
    payments: list[str] = []

    async def run() -> None:
        async with async_effect(notes):
            payments.append("paid again")

    with pytest.raises(EffectAlreadyReservedError) as raised:
        asyncio.run(run())

    assert payments == []
    assert raised.value.reservation.status == status
    assert (notes.asked, notes.status) == (["reserve"], status)


def test_a_block_runs_after_you_reserved_it_yourself() -> None:
    notes = Notes()
    effect = sync_effect(notes)
    assert effect.reserve().decision == "reserved"
    with effect:
        effect.confirm(external_id="pay-1")
    assert (notes.asked, notes.external_id) == (["reserve", "confirmed"], "pay-1")


def test_an_async_block_runs_after_you_reserved_it_yourself() -> None:
    notes = Notes()

    async def run() -> None:
        effect = async_effect(notes)
        assert (await effect.reserve()).decision == "reserved"
        async with effect:
            await effect.confirm(external_id="pay-1")

    asyncio.run(run())
    assert (notes.asked, notes.external_id) == (["reserve", "confirmed"], "pay-1")


class Bank:
    """Takes the money each time. Its first answer gets lost."""

    def __init__(self) -> None:
        self.payments = 0

    def pay(self) -> str:
        self.payments += 1
        if self.payments == 1:
            raise TimeoutError("no answer from the bank")
        return f"pay-{self.payments}"


def test_trying_again_in_the_same_run_does_not_pay_twice() -> None:
    notes, bank = Notes(), Bank()
    charge = sync_effect(notes)(bank.pay)

    with pytest.raises(TimeoutError):
        charge()
    with pytest.raises(EffectAlreadyReservedError) as raised:
        charge()

    assert bank.payments == 1
    assert raised.value.reservation.status == "failed"


def test_trying_again_in_the_same_async_run_does_not_pay_twice() -> None:
    notes, bank = Notes(), Bank()

    async def run() -> None:
        charge = async_effect(notes)(bank.pay)
        with pytest.raises(TimeoutError):
            await charge()
        with pytest.raises(EffectAlreadyReservedError) as raised:
            await charge()
        assert raised.value.reservation.status == "failed"

    asyncio.run(run())
    assert bank.payments == 1


def test_replay_answers_the_second_call_of_the_same_run() -> None:
    notes = Notes()
    calls: list[str] = []

    def pay() -> str:
        calls.append("paid")
        return "pay-1"

    effect = sync_effect(notes, external_id=str, replay=lambda note: f"again {note.external_id}")
    assert [effect.call(pay), effect.call(pay)] == ["pay-1", "again pay-1"]
    assert calls == ["paid"]


def test_a_call_after_you_settled_it_yourself_is_not_made() -> None:
    notes = Notes()
    calls: list[str] = []
    effect = sync_effect(notes)
    effect.confirm(external_id="pay-1")

    with pytest.raises(EffectAlreadyReservedError):
        effect.call(lambda: calls.append("paid again"))
    assert calls == []


def test_a_block_that_is_used_twice_runs_once() -> None:
    notes = Notes()
    runs: list[int] = []
    effect = sync_effect(notes)
    with effect:
        runs.append(1)
    with pytest.raises(EffectAlreadyReservedError), effect:
        runs.append(2)
    assert (runs, notes.status) == ([1], "confirmed")


def test_two_async_calls_at_the_same_time_are_one_call() -> None:
    notes = Notes()
    calls: list[str] = []

    async def pay() -> str:
        calls.append("paid")
        await asyncio.sleep(0.01)
        return "pay-1"

    async def run() -> list[Any]:
        charge = async_effect(notes)(pay)
        return await asyncio.gather(charge(), charge(), return_exceptions=True)

    answers = asyncio.run(run())
    assert calls == ["paid"]
    assert sorted(type(answer).__name__ for answer in answers) == [
        "EffectAlreadyReservedError",
        "str",
    ]
    assert notes.status == "confirmed"


def test_a_call_is_made_after_the_server_could_not_be_asked() -> None:
    """Nothing was noted and nothing was called, so trying again is safe."""

    class Down(Notes):
        def effect_reserve(self, *args: object, **kwargs: object) -> EffectResult:
            if not self.asked:
                self.asked.append("down")
                raise ConnectionError("server is away")
            return super().effect_reserve(*args, **kwargs)

    notes = Down()
    effect = sync_effect(notes)
    with pytest.raises(ConnectionError):
        effect.call(lambda: "pay-1")
    assert effect.call(lambda: "pay-1") == "pay-1"

    notes = Down()

    async def run() -> Any:
        effect = async_effect(notes)
        with pytest.raises(ConnectionError):
            await effect.call(lambda: "pay-1")
        return await effect.call(lambda: "pay-1")

    assert asyncio.run(run()) == "pay-1"


def test_the_error_says_what_the_note_says() -> None:
    """It is what an operator reads on a Flow that failed. The first error is gone by then."""
    note = EffectResult(effect_key="charge", status="failed", decision="already_reserved")
    text = str(EffectAlreadyReservedError(note))
    assert '"charge"' in text
    assert '"failed"' in text
    # The class can be made with any object, as before.
    assert "already reserved" in str(EffectAlreadyReservedError(object()))


def test_a_call_in_its_own_block_is_the_first_one() -> None:
    notes = Notes()
    calls: list[str] = []

    def pay() -> str:
        calls.append("paid")
        return "pay-1"

    with sync_effect(notes) as effect:
        assert effect.call(pay) == "pay-1"
        with pytest.raises(EffectAlreadyReservedError):
            effect.call(pay)
    assert (calls, notes.status, notes.external_id) == (["paid"], "confirmed", "pay-1")

    notes = Notes()

    async def run() -> None:
        async with async_effect(notes) as effect:
            assert await effect.call(pay) == "pay-1"
            with pytest.raises(EffectAlreadyReservedError):
                await effect.call(pay)

    asyncio.run(run())
    assert (calls, notes.status, notes.external_id) == (["paid"] * 2, "confirmed", "pay-1")


def test_a_block_is_not_run_again_when_its_outcome_could_not_be_noted() -> None:
    class Away(Notes):
        def effect_confirm(self, *_args: object, **_kwargs: Any) -> EffectResult:
            raise ConnectionError("server is away")

    runs: list[int] = []
    effect = sync_effect(Away())
    with pytest.raises(ConnectionError), effect:
        runs.append(1)
    with pytest.raises(EffectAlreadyReservedError), effect:
        runs.append(2)
    assert runs == [1]

    async def run() -> None:
        effect = async_effect(Away())
        with pytest.raises(ConnectionError):
            async with effect:
                runs.append(3)
        with pytest.raises(EffectAlreadyReservedError):
            async with effect:
                runs.append(4)

    asyncio.run(run())
    assert runs == [1, 3]
