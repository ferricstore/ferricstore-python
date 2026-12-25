"""Claims of a state whose policy says how many Flows may run at once.

The server gives a claim all it asks for or nothing, so a worker asks for what there is
room for.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from concurrent.futures import Future
from typing import TypeVar

from ferricstore.errors import GovernanceError, refusal_field

_Job = TypeVar("_Job")


def _smaller_claims(error: GovernanceError, asked: int) -> list[int]:
    """How many Flows to ask for next. Raises the error when it was not the limit.

    The refusal does not say how much room there is, so this tries the whole limit and then
    a single Flow.
    """
    if error.reason != "limit_exhausted":
        raise error
    limit = refusal_field(error.raw, "limit")
    return [
        size for size in ([limit, 1] if type(limit) is int and limit > 1 else [1]) if size < asked
    ]


def claim_within_limit(
    claim: Callable[[int], list[_Job]],
    asked: int,
    *,
    ahead: Future[list[_Job]] | None = None,
) -> list[_Job]:
    """Claim up to ``asked`` Flows, or as many as may run. Empty when no more may.

    ``ahead`` is that claim when it was sent before.
    """
    try:
        return claim(asked) if ahead is None else ahead.result()
    except GovernanceError as error:
        sizes = _smaller_claims(error, asked)
    for size in sizes:
        try:
            return claim(size)
        except GovernanceError as error:
            _smaller_claims(error, size)
    return []


async def async_claim_within_limit(
    claim: Callable[[int], Awaitable[list[_Job]]], asked: int
) -> list[_Job]:
    """Do the same for an async worker."""
    try:
        return await claim(asked)
    except GovernanceError as error:
        sizes = _smaller_claims(error, asked)
    for size in sizes:
        try:
            return await claim(size)
        except GovernanceError as error:
            _smaller_claims(error, size)
    return []


def limit_is_full(error: Exception) -> bool:
    """Whether a claim was refused because as many Flows run as may."""
    return isinstance(error, GovernanceError) and error.reason == "limit_exhausted"


__all__ = ["async_claim_within_limit", "claim_within_limit", "limit_is_full"]
