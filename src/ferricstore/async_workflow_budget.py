"""A share of a budget that a workflow handler sets aside while it works."""

from __future__ import annotations

import asyncio
from typing import Any, cast

from ferricstore.errors import FerricStoreError
from ferricstore.governance_validation import validate_workflow_budget_options
from ferricstore.lifecycle_core import await_cancellation_safe, raise_primary_with_cleanup
from ferricstore.types import BudgetResult
from ferricstore.workflow_types import AsyncWorkflowBudgetContext


class AsyncWorkflowBudget:
    """An amount set aside from a budget for as long as a handler works.

    Made by ``ctx.budget(...)`` and used with ``~with``: it is reserved on the way in.
    Say what was really used with ``commit``. Leaving the block without ``commit`` spends
    the whole amount, and leaving it with an exception gives it all back. The Flow keeps
    a note of it in attributes that begin with ``governance_budget``.

    Attributes:
        ctx: The context of the handler it belongs to.
        scope: The budget's name.
        amount: How much was asked for.
        limit: How much there is in one window.
        window_ms: How long a window is, in milliseconds.
        usage_key: The name under which the amount is noted with the commit.
        attribute_prefix: How the names of the Flow's attributes begin.
        reservation: The server's answer to the reservation, a :class:`BudgetResult`.
            ``None`` before the block is entered.

    Example:
        Set 1,000 tokens aside for a model call and pay for the 700 it used:

        >>> from ferricstore import AsyncWorkflowClient
        >>> flows = AsyncWorkflowClient(client)
        >>> answers = flows.workflow(type="answer", initial_state="ask")
        >>> @answers.state("ask")
        ... async def ask(ctx):
        ...     async with ctx.budget(
        ...         "tokens", 1_000, limit=50_000, window_ms=86_400_000
        ...     ) as budget:
        ...         text, tokens = "42", 700
        ...         await budget.commit(tokens)
        ...     return text
        >>> await answers.start_flow("answer-1", payload="6 times 7?")
        b'OK'
        >>> (await answers.run_once()).applied
        1
        >>> (await client.budget_get("tokens")).used
        700
    """

    def __init__(
        self,
        ctx: AsyncWorkflowBudgetContext,
        *,
        scope: str,
        amount: int,
        limit: int | None = None,
        window_ms: int | None = None,
        usage_key: str = "amount",
        attribute_prefix: str = "governance_budget",
    ) -> None:
        """Prepare a reservation. ``ctx.budget(...)`` does this for you.

        Args:
            ctx: The context of the handler it belongs to.
            scope: The budget's name.
            amount: How much to set aside.
            limit: How much there is in one window. Needed the first time a budget is used.
            window_ms: How long a window is, in milliseconds. Needed the first time.
            usage_key: The name under which the amount is noted with the commit.
            attribute_prefix: How the names of the Flow's attributes begin.
        """
        validate_workflow_budget_options(
            scope,
            amount,
            limit=limit,
            window_ms=window_ms,
            usage_key=usage_key,
            attribute_prefix=attribute_prefix,
        )
        self.ctx = ctx
        self.scope = scope
        self.amount = amount
        self.limit = limit
        self.window_ms = window_ms
        self.usage_key = usage_key
        self.attribute_prefix = attribute_prefix
        self.reservation: BudgetResult | None = None
        self._closed = False
        self._entered = False
        self._result: BudgetResult | None = None
        self._settlement_task: asyncio.Task[BudgetResult] | None = None
        self._settlement_kind: str | None = None

    @property
    def reservation_id(self) -> str:
        """The reservation's id at the server. ``FerricStoreError`` before the block is entered."""
        if self.reservation is None or self.reservation.reservation_id is None:
            raise FerricStoreError("budget reservation has not been opened")
        return self.reservation.reservation_id

    @property
    def is_open(self) -> bool:
        """``True`` from entering the block until the amount is committed or given back."""
        return (
            not self._closed
            and self.reservation is not None
            and self.reservation.reservation_id is not None
        )

    async def __aenter__(self) -> AsyncWorkflowBudget:
        """Reserve the amount.

        Raises:
            FerricStoreError: There is not enough left in this window, or the block was
                entered before.
        """
        if self._entered:
            raise FerricStoreError("budget reservation helper cannot be entered more than once")
        self._entered = True
        self.reservation = await self.ctx.client.budget_reserve(
            self.scope,
            self.amount,
            limit=self.limit,
            window_ms=self.window_ms,
        )
        _ = self.reservation_id
        self.ctx._record_budget_result(self.attribute_prefix, self.reservation)
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Spend the whole amount if nothing was committed, or give it back after an exception."""
        if self._closed:
            return
        if exc_type is None:
            try:
                await self.commit(self.amount)
            except BaseException as primary:
                cleanup_error: BaseException | None = None
                if self.is_open:
                    try:
                        await self.release()
                    except BaseException as cleanup:
                        cleanup_error = cleanup
                raise_primary_with_cleanup(primary, primary.__traceback__, cleanup_error)
        else:
            try:
                await self.release()
            except BaseException as cleanup:
                if exc is not None:
                    raise_primary_with_cleanup(exc, tb, cleanup)
                raise

    async def commit(
        self, actual_amount: int | None = None, *, usage: dict[str, Any] | None = None
    ) -> BudgetResult:
        """Say how much was really used. The rest goes back into the budget.

        A second call changes nothing and returns the first answer.

        Args:
            actual_amount: What was used. The whole amount when left out. More than was set
                aside is allowed, and may take the budget over its limit.
            usage: Details to keep with it, such as ``{"prompt": 500, "answer": 200}``. The
                amount under ``usage_key`` when left out.

        Returns:
            The budget afterwards, a :class:`BudgetResult`.

        Example:
            >>> from ferricstore import AsyncWorkflowClient
            >>> flows = AsyncWorkflowClient(client)
            >>> answers = flows.workflow(type="answer", initial_state="ask")
            >>> @answers.state("ask")
            ... async def ask(ctx):
            ...     async with ctx.budget(
            ...         "tokens", 1_000, limit=50_000, window_ms=86_400_000
            ...     ) as budget:
            ...         left = (
            ...             await budget.commit(700, usage={"prompt": 500, "answer": 200})
            ...         ).remaining
            ...     print("tokens left today:", left)
            >>> await answers.start_flow("answer-1")
            b'OK'
            >>> (await answers.run_once()).applied
            tokens left today: 49300
            1
        """
        if self._closed:
            if self._result is None:
                raise FerricStoreError("budget reservation is already closed")
            return self._result
        actual = self.amount if actual_amount is None else actual_amount

        async def commit_and_record() -> BudgetResult:
            result = await self.ctx.client.budget_commit(
                self.scope,
                self.reservation_id,
                actual,
                usage=usage if usage is not None else {self.usage_key: actual},
            )
            self._closed = True
            self._result = result
            self.ctx._record_budget_result(self.attribute_prefix, result)
            return result

        task = self._settlement_task
        if task is None:
            task = asyncio.create_task(commit_and_record())
            self._settlement_task = task
            self._settlement_kind = "commit"
        try:
            return cast(BudgetResult, await await_cancellation_safe(task))
        except asyncio.CancelledError:
            task_failed = task.done() and (task.cancelled() or task.exception() is not None)
            if task_failed and self._settlement_task is task:
                self._settlement_task = None
                self._settlement_kind = None
            raise
        except BaseException:
            if self._settlement_task is task:
                self._settlement_task = None
                self._settlement_kind = None
            raise

    async def release(self) -> BudgetResult:
        """Give the whole amount back, because nothing was used.

        A second call changes nothing and returns the first answer.

        Returns:
            The budget afterwards, a :class:`BudgetResult`.

        Example:
            The answer was in the cache:

            >>> from ferricstore import AsyncWorkflowClient
            >>> flows = AsyncWorkflowClient(client)
            >>> answers = flows.workflow(type="answer", initial_state="ask")
            >>> @answers.state("ask")
            ... async def ask(ctx):
            ...     async with ctx.budget(
            ...         "tokens", 1_000, limit=50_000, window_ms=86_400_000
            ...     ) as budget:
            ...         await budget.release()
            ...     return "42, as before"
            >>> await answers.start_flow("answer-1")
            b'OK'
            >>> (await answers.run_once()).applied
            1
            >>> (await client.budget_get("tokens")).used
            0
        """
        if self._closed:
            if self._result is None:
                raise FerricStoreError("budget reservation is already closed")
            return self._result

        async def release_and_record() -> BudgetResult:
            result = await self.ctx.client.budget_release(self.scope, self.reservation_id)
            self._closed = True
            self._result = result
            self.ctx._record_budget_result(self.attribute_prefix, result)
            return result

        while True:
            task = self._settlement_task
            kind = self._settlement_kind
            if task is None:
                task = asyncio.create_task(release_and_record())
                self._settlement_task = task
                self._settlement_kind = "release"
                kind = "release"
            try:
                return cast(BudgetResult, await await_cancellation_safe(task))
            except asyncio.CancelledError:
                if kind == "commit" and task.cancelled():
                    if self._settlement_task is task:
                        release_task = asyncio.create_task(release_and_record())
                        self._settlement_task = release_task
                        self._settlement_kind = "release"
                    continue
                if kind == "release" and task.cancelled() and self._settlement_task is task:
                    self._settlement_task = None
                    self._settlement_kind = None
                raise
            except BaseException:
                if kind != "commit":
                    if self._settlement_task is task:
                        self._settlement_task = None
                        self._settlement_kind = None
                    raise
                if self._settlement_task is task:
                    release_task = asyncio.create_task(release_and_record())
                    self._settlement_task = release_task
                    self._settlement_kind = "release"
                continue


__all__ = ["AsyncWorkflowBudget"]
