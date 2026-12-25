"""Typed results of the schedule commands."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, cast

from ferricstore.model_core import _MappingResult, _raw_map


@dataclass(frozen=True, slots=True)
class ScheduleRecord(_MappingResult):
    """A schedule as the server keeps it. Returned by ``schedule_create`` and
    ``schedule_get``.

    It reads like an object (``schedule.state``) and like the dict the server sent
    (``schedule["state"]``).

    Attributes:
        id: The schedule's name.
        flow_id: The Flow in which the server keeps the schedule. Leave it alone.
        kind: ``"cron"``, ``"interval"``, ``"delay"`` or ``"one_shot"``.
        state: ``"active"``, ``"paused"``, ``"running"`` (making a Flow just now),
            ``"completed"``, ``"failed"`` or ``"cancelled"``.
        target: The Flow it makes, as it was given.
        created_at_ms: When it was created, in milliseconds since 1970.
        every_ms: Milliseconds between two runs, for an interval.
        timezone: The zone of ``cron``.
        cron: The five fields that say when it runs.
        catchup_policy: What it does after the server was down.
        coalesced_count: How many missed times were made up for by one Flow.
        last_catchup_at_ms: When it last made up for missed times.
        last_coalesced_count: How many times that one Flow stood for.
        overlap_policy: What it does when the last Flow has not ended yet.
        overlap_retry_ms: How long it waits before looking at the last Flow again.
        next_run_at_ms: When it is next due. ``None`` once it ended.
        last_fire_at_ms: When it last made a Flow.
        fire_count: How many Flows it made.
        max_fires: The number of Flows after which it ends.
        end_at_ms: The time at which it ends.
        attempts: How many times making the current Flow was tried again.
        last_target_id: The last Flow it made.
        last_overlap_at_ms: The last time the Flow before was in the way.
        last_overlap_target_id: The Flow that was in the way then.
        last_overlap_reason: What it did about it.
        last_skipped_at_ms: When it last left a time out.
        skipped_count: How many times it left out because of ``overlap_policy``.
        overlap_queued_due_at_ms: The due time that waits for the last Flow to end.
        end_reason: Why it ended: ``"one_shot_fired"``, ``"max_fires"``,
            ``"end_at_ms"`` or ``"timestamp_limit"``.
        last_planning_error: Why the next time could not be found.
        raw: The server's whole answer.

    Example:
        Show an operator what is wrong with a schedule::

            schedule = client.schedule_get("daily-report")
            if schedule and schedule.state == "failed":
                print(schedule.last_overlap_reason or schedule.last_planning_error)
    """

    id: str = ""
    flow_id: str = ""
    kind: str = ""
    state: str = ""
    target: dict[str, Any] | None = None
    created_at_ms: int = 0
    every_ms: int | None = None
    timezone: str | None = None
    cron: str | None = None
    catchup_policy: str | None = None
    coalesced_count: int = 0
    last_catchup_at_ms: int | None = None
    last_coalesced_count: int = 0
    overlap_policy: str | None = None
    overlap_retry_ms: int | None = None
    next_run_at_ms: int | None = None
    last_fire_at_ms: int | None = None
    fire_count: int = 0
    max_fires: int | None = None
    end_at_ms: int | None = None
    attempts: int = 0
    last_target_id: str | None = None
    last_overlap_at_ms: int | None = None
    last_overlap_target_id: str | None = None
    last_overlap_reason: str | None = None
    last_skipped_at_ms: int | None = None
    skipped_count: int = 0
    overlap_queued_due_at_ms: int | None = None
    end_reason: str | None = None
    last_planning_error: str | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_resp(cls, value: dict[Any, Any]) -> ScheduleRecord:
        """Build a record from the server's answer. The client does this; only tests need it.

        Args:
            value: The answer.

        Raises:
            TypeError: A field has the wrong type.
            ValueError: A field is missing or makes no sense.

        Example:
            >>> from ferricstore import ScheduleRecord
            >>> made = client.schedule_create(
            ...     "nightly", cron="0 2 * * *", target={"type": "report"}
            ... )
            >>> ScheduleRecord.from_resp(made.raw).id
            'nightly'
        """
        from ferricstore.schedule_response_record import parse_schedule_record

        return cast(ScheduleRecord, parse_schedule_record(cls, _raw_map(value)))


@dataclass(frozen=True, slots=True)
class ScheduleFireResult(_MappingResult):
    """What one ``schedule_fire`` did.

    Attributes:
        fired: 1 when it made a Flow, else 0.
        skipped: 1 when ``overlap_policy`` left it out, else 0.
        target_id: The Flow it made.
        reason: Why it was left out.
        schedule: The schedule afterwards.
        raw: The server's whole answer.

    Example:
        Answer a "run now" button::

            result = client.schedule_fire("daily-report")
            message = f"started {result.target_id}" if result.fired else result.reason
    """

    fired: int = 0
    skipped: int = 0
    target_id: str | None = None
    reason: str | None = None
    schedule: ScheduleRecord | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_resp(cls, value: dict[Any, Any]) -> ScheduleFireResult:
        """Build a result from the server's answer. The client does this; only tests need it.

        Args:
            value: The answer.

        Raises:
            TypeError: A field has the wrong type.
            ValueError: A field is missing or makes no sense.

        Example:
            >>> from ferricstore import ScheduleFireResult
            >>> made = client.schedule_create(
            ...     "nightly", cron="0 2 * * *", target={"type": "report"}
            ... )
            >>> fired = client.schedule_fire("nightly")
            >>> ScheduleFireResult.from_resp(fired.raw).fired
            1
        """
        from ferricstore.schedule_response_outcomes import parse_schedule_fire

        return cast(
            ScheduleFireResult,
            parse_schedule_fire(cls, ScheduleRecord, _raw_map(value)),
        )


@dataclass(frozen=True, slots=True)
class ScheduleFireDueResult(_MappingResult):
    """What one ``schedule_fire_due`` did, over all schedules it looked at.

    Attributes:
        claimed: How many schedules were due.
        fired: How many Flows were made.
        skipped: How many times were left out because of ``overlap_policy``.
        coalesced: How many missed times were made up for by one Flow.
        errors: ``(schedule id, reason)`` for each schedule that could not make its
            Flow.
        claim_error: Why the server could not look for due schedules at all.
        last_target_id: The last Flow it made.
        last_skip_reason: Why it last left a time out.
        raw: The server's whole answer.

    Example:
        Fail a test when a schedule could not run::

            result = client.schedule_fire_due(now_ms=noon)
            assert not result.errors, result.errors
    """

    claimed: int = 0
    fired: int = 0
    skipped: int = 0
    coalesced: int = 0
    errors: list[tuple[str, str]] | None = None
    claim_error: str | None = None
    last_target_id: str | None = None
    last_skip_reason: str | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_resp(cls, value: dict[Any, Any]) -> ScheduleFireDueResult:
        """Build a result from the server's answer. The client does this; only tests need it.

        Args:
            value: The answer.

        Raises:
            TypeError: A field has the wrong type.
            ValueError: A field is missing or makes no sense.

        Example:
            >>> from ferricstore import ScheduleFireDueResult
            >>> done = client.schedule_fire_due()
            >>> ScheduleFireDueResult.from_resp(done.raw).claimed
            0
        """
        from ferricstore.schedule_response_outcomes import parse_schedule_fire_due

        return cast(ScheduleFireDueResult, parse_schedule_fire_due(cls, _raw_map(value)))


for result_type in (ScheduleRecord, ScheduleFireResult, ScheduleFireDueResult):
    result_type.__module__ = "ferricstore.types"


__all__ = ["ScheduleFireDueResult", "ScheduleFireResult", "ScheduleRecord"]
