"""What one run of a queue worker did."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class QueueFlowWorkerResult:
    """What a queue worker did.

    Attributes:
        claimed: How many Flows it took.
        completed: How many it finished.
        retried: How many it gave back to be tried again.
        failed: How many it ended as failed.
        claim_calls: How often it asked for work. Much more than ``claimed`` means it
            asks in vain: use ``block_ms`` or a longer ``idle_sleep_s``.
        released: How many it handed back unworked.
        lost: How many it no longer held when their handler was done, so the server kept
            nothing of the answer. The lease ran out, or someone cancelled the Flow.

    Example:
        ::

            done = worker.run_once(send)
            if done.claimed == 0:
                print("nothing to do")
    """

    claimed: int = 0
    completed: int = 0
    retried: int = 0
    failed: int = 0
    claim_calls: int = 0
    released: int = 0
    lost: int = 0


QueueFlowWorkerResult.__module__ = "ferricstore.worker"


__all__ = ["QueueFlowWorkerResult"]
