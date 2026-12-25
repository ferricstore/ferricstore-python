"""The counts an async workflow worker returns."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class AsyncWorkflowWorkerResult:
    """What a workflow worker did, in numbers.

    Attributes:
        claimed: How many Flows it took.
        applied: How many handler answers the server stored: moved on, completed, to be
            tried again or failed.
        claim_calls: How many times it asked for work.
        empty_claims: How many of those found nothing.
        released: How many Flows it gave back unworked, for example in ``drain``.
        lost: How many it no longer held when their handler was done, so the server kept
            nothing of the answer. The lease ran out, or someone cancelled the Flow.

    Example:
        >>> from ferricstore import AsyncWorkflowClient
        >>> flows = AsyncWorkflowClient(client)
        >>> notify = flows.workflow(type="notify", initial_state="send")
        >>> @notify.state("send")
        ... async def send(ctx):
        ...     return "sent"
        >>> await notify.start_flow("notify-1", payload="ann@example.com")
        b'OK'
        >>> result = await notify.run_once()
        >>> result.claimed, result.applied
        (1, 1)
    """

    claimed: int = 0
    applied: int = 0
    claim_calls: int = 0
    empty_claims: int = 0
    released: int = 0
    lost: int = 0


AsyncWorkflowWorkerResult.__module__ = "ferricstore.async_worker"


__all__ = ["AsyncWorkflowWorkerResult"]
