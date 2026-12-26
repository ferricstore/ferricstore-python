"""Which state's handler goes on with a claimed Flow.

A claim for one state also brings Flows whose lease ran out in any other state: their worker
died, and the server cannot know who works on what. The state that a Flow is in decides. A
Flow that cannot go on here is put back into its state, for a worker that has the handler.
"""

from __future__ import annotations

import contextlib
import inspect
import logging
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any, NamedTuple

from ferricstore.errors import FerricStoreError
from ferricstore.flow_release import released_count
from ferricstore.types import ClaimedFlow, FlowRecord
from ferricstore.worker_drain import HeldJobs, release_held, release_held_async
from ferricstore.workflow_types import FLOW_MANY_BATCH_LIMIT, StateConfig

ClaimedJob = FlowRecord | ClaimedFlow

logger = logging.getLogger("ferricstore")

_RESERVED_STATES = frozenset({"running", "completed", "failed", "canceled", "cancelled"})


class RoutedJobs(NamedTuple):
    """Claimed jobs by the state they are in."""

    here: dict[str, list[Any]]
    elsewhere: dict[str | None, list[Any]]


def own_state(job: ClaimedJob, asked: str | None) -> str | None:
    """The state the job is in, or the ``asked`` one when the server did not say it."""
    if not job.run_state or asked == "running":
        return asked
    return job.run_state


def route_jobs(
    jobs: Sequence[ClaimedJob], asked: str | None, served: Callable[[str], bool]
) -> RoutedJobs:
    """Tell the jobs that go on here from those that go back.

    ``asked`` is the state of the claim, or ``None`` when it named several.
    """
    routed = RoutedJobs({}, {})
    for job in jobs:
        state = own_state(job, asked)
        if state is None:
            routed.elsewhere.setdefault(None, []).append(job)
        elif state == asked or served(state):
            routed.here.setdefault(state, []).append(job)
        elif state in _RESERVED_STATES:
            routed.elsewhere.setdefault(None, []).append(job)
        else:
            routed.elsewhere.setdefault(state, []).append(job)
    return routed


def stamp_jobs(jobs: Sequence[ClaimedJob], type: str, asked: str | None) -> None:
    """Fill in what a compact claim leaves out."""
    for job in jobs:
        object.__setattr__(job, "type", type)
        object.__setattr__(job, "state", "running")
        object.__setattr__(job, "run_state", own_state(job, asked))


def claims_same(left: StateConfig, right: StateConfig) -> bool:
    """Whether a claim for one of the states brings what the other's handler needs."""
    return (
        left.claim_record == right.claim_record
        and left.claim_payload == right.claim_payload
        and left.claim_values == right.claim_values
        and left.value_max_bytes == right.value_max_bytes
        and left.lease_ms == right.lease_ms
    )


def _batches(
    elsewhere: Mapping[str | None, Sequence[Any]],
) -> Iterator[tuple[str | None, Sequence[Any]]]:
    for state, jobs in elsewhere.items():
        for start in range(0, len(jobs), FLOW_MANY_BATCH_LIMIT):
            yield state, jobs[start : start + FLOW_MANY_BATCH_LIMIT]


def _move_back(client: Any, state: str, jobs: Sequence[Any]) -> Any:
    # Not a release: servers before ferricstore2 0.2.11 have none.
    return client.transition_many(
        None, from_state="running", to_state=state, items=jobs, independent=True
    )


def _release_unknown(client: Any, jobs: Sequence[Any]) -> int:
    release_many = getattr(client, "release_many", None)
    if not callable(release_many):
        logger.warning(
            "claimed %d Flow(s) without a routable state; letting lease expire",
            len(jobs),
        )
        return 0
    try:
        response = release_many(None, jobs, independent=True)
    except FerricStoreError as error:
        logger.warning(
            "could not release %d Flow(s) without a routable state: %s",
            len(jobs),
            error,
        )
        return 0
    return released_count(response, len(jobs))


async def _release_unknown_async(client: Any, jobs: Sequence[Any]) -> int:
    release_many = getattr(client, "release_many", None)
    if not callable(release_many):
        logger.warning(
            "claimed %d Flow(s) without a routable state; letting lease expire",
            len(jobs),
        )
        return 0
    try:
        response = release_many(None, jobs, independent=True)
        if inspect.isawaitable(response):
            response = await response
    except FerricStoreError as error:
        logger.warning(
            "could not release %d Flow(s) without a routable state: %s",
            len(jobs),
            error,
        )
        return 0
    return released_count(response, len(jobs))


def put_back(client: Any, elsewhere: Mapping[str | None, Sequence[Any]]) -> int:
    """Put Flows back into their states, and count those that were still ours."""
    count = 0
    for state, jobs in _batches(elsewhere):
        if state is None:
            count += _release_unknown(client, jobs)
            continue
        response = _move_back(client, state, jobs)
        count += released_count(response, len(jobs), operation="FLOW.TRANSITION_MANY")
    return count


async def put_back_async(client: Any, elsewhere: Mapping[str | None, Sequence[Any]]) -> int:
    """Async counterpart to :func:`put_back`."""
    count = 0
    for state, jobs in _batches(elsewhere):
        if state is None:
            count += await _release_unknown_async(client, jobs)
            continue
        response = _move_back(client, state, jobs)
        if inspect.isawaitable(response):
            response = await response
        count += released_count(response, len(jobs), operation="FLOW.TRANSITION_MANY")
    return count


def release_unhandled(client: Any, batches: Sequence[HeldJobs]) -> None:
    """Settle and best-effort hand back held batches when ``put_back`` failed before running."""
    for held in batches:
        settled = held.settle()
        if settled is None or held.taken:
            continue
        unfinished = held.unfinished()
        if not unfinished:
            continue
        with contextlib.suppress(Exception):
            if callable(getattr(client, "release_many", None)):
                release_held(client, unfinished)
            else:
                put_back(client, {held.state_name: [job for job, _release in unfinished]})


async def release_unhandled_async(client: Any, batches: Sequence[HeldJobs]) -> None:
    """Async counterpart to :func:`release_unhandled`."""
    for held in batches:
        settled = held.settle()
        if settled is None or held.taken:
            continue
        unfinished = held.unfinished()
        if not unfinished:
            continue
        with contextlib.suppress(Exception):
            if callable(getattr(client, "release_many", None)):
                await release_held_async(client, unfinished)
            else:
                await put_back_async(
                    client, {held.state_name: [job for job, _release in unfinished]}
                )


__all__ = [
    "RoutedJobs",
    "claims_same",
    "own_state",
    "put_back",
    "put_back_async",
    "release_unhandled",
    "release_unhandled_async",
    "route_jobs",
    "stamp_jobs",
]
