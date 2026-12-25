"""Schedules that create Flows later or again and again, for the ``async`` client."""

from __future__ import annotations

import builtins
from typing import Any, cast

from ferricstore.async_client_state import _AsyncClientMixinBase
from ferricstore.client_helpers import (
    _append,
    _append_bool,
    _append_extra_options,
    _normalize_admin_response,
    _ok_response,
)
from ferricstore.governance_validation import (
    validate_schedule_create,
    validate_schedule_fire_due,
    validate_schedule_list,
    validate_schedule_operation,
)
from ferricstore.types import ScheduleFireDueResult, ScheduleFireResult, ScheduleRecord


class _AsyncClientSchedulesMixin(_AsyncClientMixinBase):
    """Methods of :class:`AsyncFlowClient` for schedules: Flows that start by themselves."""

    async def schedule_create(
        self,
        id: str,
        *,
        target: dict[str, Any],
        kind: str | None = None,
        at_ms: int | None = None,
        delay_ms: int | None = None,
        start_at_ms: int | None = None,
        every_ms: int | None = None,
        cron: str | None = None,
        timezone: str | None = None,
        catchup_policy: str | None = None,
        overlap_policy: str | None = None,
        overlap_retry_ms: int | None = None,
        max_fires: int | None = None,
        end_at_ms: int | None = None,
        overwrite: bool | None = None,
        now_ms: int | None = None,
        extra_options: dict[str, Any] | None = None,
    ) -> ScheduleRecord:
        """Create a schedule: the server then makes Flows by itself.

        Every minute, every weekday at nine, or once next Tuesday. The server keeps the
        schedule like any Flow, so it goes on after a restart. Use it in place of cron
        on some machine that nobody remembers. For one piece of work at a later time you
        need no schedule: give the Flow a ``run_at_ms``.

        Args:
            id: The schedule's name.
            target: The Flow to make each time. ``type`` is required. ``state``,
                ``partition_key``, ``priority``, ``payload``, ``payload_ref``, ``values``,
                ``value_refs`` and ``correlation_id`` work as in ``create``. ``id_prefix``
                starts the ids of the Flows (the schedule's id when left out); ``id``
                names the Flow and is only for schedules that run once. The payload goes
                as it is, not through the client's codec, and with ``values`` it may come
                to 8 KiB.
            kind: ``"cron"``, ``"interval"``, ``"delay"`` or ``"one_shot"``. Worked out
                from the fields below when left out.
            at_ms: Run once, at this time, in milliseconds since 1970.
            delay_ms: Run once, this many milliseconds from now.
            start_at_ms: Not before this time.
            every_ms: Run again and again, with this many milliseconds between.
            cron: Run at the times of five fields: minute, hour, day of month, month, day
                of week. ``"0 9 * * MON-FRI"`` is nine o'clock on weekdays.
            timezone: For ``cron``: the zone its hours are in, such as
                ``"Europe/Rome"``. It follows summer time. UTC when left out.
            catchup_policy: For ``every_ms``, only ``"fire_once"``: after the server was
                down it makes one Flow for all the times that were missed.
            overlap_policy: What to do when the last Flow has not ended yet.
                ``"allow"`` makes the next one all the same and is the default.
                ``"skip"`` leaves this time out. ``"queue_after_previous"`` waits for the
                last one to end. ``"fail_schedule"`` stops the schedule for a person to
                look at.
            overlap_retry_ms: With ``"queue_after_previous"``: how long to wait before
                looking again.
            max_fires: End after this many Flows. No limit when left out.
            end_at_ms: End at this time.
            overwrite: ``True`` replaces a schedule of this id, so a deploy can send its
                schedules every time.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            extra_options: More server options by name, for ones this SDK does not know,
                such as ``{"expected_version": 3}`` with ``overwrite``.

        Returns:
            The schedule. ``next_run_at_ms`` is when it is next due.

        Raises:
            FlowAlreadyExistsError: The id is taken and ``overwrite`` is not set.
            ValueError: The options do not fit together, such as ``timezone`` without
                ``cron``.

        Example:
            A report on weekdays at nine, Rome time:

            >>> schedule = await client.schedule_create(
            ...     "daily-report",
            ...     cron="0 9 * * MON-FRI",
            ...     timezone="Europe/Rome",
            ...     target={"type": "report", "payload": "sales"},
            ... )
            >>> schedule.state, schedule.kind
            ('active', 'cron')
        """
        validate_schedule_create(
            id,
            target=target,
            kind=kind,
            at_ms=at_ms,
            delay_ms=delay_ms,
            start_at_ms=start_at_ms,
            every_ms=every_ms,
            cron=cron,
            timezone=timezone,
            catchup_policy=catchup_policy,
            overlap_policy=overlap_policy,
            overlap_retry_ms=overlap_retry_ms,
            max_fires=max_fires,
            end_at_ms=end_at_ms,
            overwrite=overwrite,
            now_ms=now_ms,
        )
        args: builtins.list[Any] = ["FLOW.SCHEDULE.CREATE", id]
        _append(args, "KIND", kind)
        _append(args, "AT_MS", at_ms)
        _append(args, "DELAY_MS", delay_ms)
        _append(args, "START_AT_MS", start_at_ms)
        _append(args, "EVERY_MS", every_ms)
        _append(args, "CRON", cron)
        _append(args, "TIMEZONE", timezone)
        _append(args, "TARGET", target)
        _append(args, "CATCHUP_POLICY", catchup_policy)
        _append(args, "OVERLAP_POLICY", overlap_policy)
        _append(args, "OVERLAP_RETRY_MS", overlap_retry_ms)
        _append(args, "MAX_FIRES", max_fires)
        _append(args, "END_AT_MS", end_at_ms)
        _append_bool(args, "OVERWRITE", overwrite)
        _append(args, "NOW", now_ms)
        _append_extra_options(args, extra_options)
        return ScheduleRecord.from_resp(
            cast(
                dict[str, Any],
                _normalize_admin_response(await self.executor.execute_command(*args)),
            )
        )

    async def schedule_get(self, id: str) -> ScheduleRecord | None:
        """Read one schedule: when it is next due and what it did so far.

        Args:
            id: The schedule's name.

        Returns:
            The schedule, or ``None`` when there is none. One that has ended can still be
            read for a while.

        Example:
            >>> made = await client.schedule_create(
            ...     "mailbox", every_ms=60_000, overlap_policy="skip", target={"type": "check_mail"}
            ... )
            >>> schedule = await client.schedule_get("mailbox")
            >>> schedule.every_ms, schedule.overlap_policy
            (60000, 'skip')
        """
        validate_schedule_operation(id, now_ms=None)
        args: builtins.list[Any] = ["FLOW.SCHEDULE.GET", id]
        response = cast(
            dict[str, Any] | None,
            _normalize_admin_response(await self.executor.execute_command(*args)),
        )
        return ScheduleRecord.from_resp(response) if response is not None else None

    async def schedule_fire(
        self,
        id: str,
        *,
        fire_at_ms: int | None = None,
        now_ms: int | None = None,
    ) -> ScheduleFireResult:
        """Make a schedule's Flow now, without waiting for its time.

        Use it to try a new schedule, or for a "run now" button. The times it runs by
        itself do not move.

        Args:
            id: The schedule's name.
            fire_at_ms: Make it as if it were this time, in milliseconds since 1970.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            What happened. ``target_id`` is the Flow it made.

        Raises:
            FlowNotFoundError: There is no such schedule.
            FerricStoreError: The schedule is paused or has ended.

        Example:
            >>> made = await client.schedule_create(
            ...     "nightly-backup", cron="0 2 * * *", target={"type": "backup"}
            ... )
            >>> result = await client.schedule_fire("nightly-backup")
            >>> [job] = await client.claim_flows("backup", worker="w1")
            >>> job.id == result.target_id
            True
        """
        validate_schedule_operation(id, fire_at_ms=fire_at_ms, now_ms=now_ms)
        args: builtins.list[Any] = ["FLOW.SCHEDULE.FIRE", id]
        _append(args, "FIRE_AT_MS", fire_at_ms)
        _append(args, "NOW", now_ms)
        return ScheduleFireResult.from_resp(
            cast(
                dict[str, Any],
                _normalize_admin_response(await self.executor.execute_command(*args)),
            )
        )

    async def schedule_pause(self, id: str, *, now_ms: int | None = None) -> ScheduleRecord:
        """Stop a schedule until ``schedule_resume``.

        Use it while the system it calls is down. Flows it already made go on.

        Args:
            id: The schedule's name.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The schedule, in the state ``paused``.

        Raises:
            FlowNotFoundError: There is no such schedule.

        Example:
            >>> made = await client.schedule_create(
            ...     "sync-crm", every_ms=60_000, target={"type": "sync"}
            ... )
            >>> (await client.schedule_pause("sync-crm")).state
            'paused'
        """
        validate_schedule_operation(id, now_ms=now_ms)
        args: builtins.list[Any] = ["FLOW.SCHEDULE.PAUSE", id]
        _append(args, "NOW", now_ms)
        return ScheduleRecord.from_resp(
            cast(
                dict[str, Any],
                _normalize_admin_response(await self.executor.execute_command(*args)),
            )
        )

    async def schedule_resume(self, id: str, *, now_ms: int | None = None) -> ScheduleRecord:
        """Let a paused schedule go on, from the next time it is due.

        Args:
            id: The schedule's name.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The schedule, in the state ``active``.

        Raises:
            FlowNotFoundError: There is no such schedule.

        Example:
            >>> made = await client.schedule_create(
            ...     "sync-erp", every_ms=60_000, target={"type": "sync"}
            ... )
            >>> paused = await client.schedule_pause("sync-erp")
            >>> (await client.schedule_resume("sync-erp")).state
            'active'
        """
        validate_schedule_operation(id, now_ms=now_ms)
        args: builtins.list[Any] = ["FLOW.SCHEDULE.RESUME", id]
        _append(args, "NOW", now_ms)
        return ScheduleRecord.from_resp(
            cast(
                dict[str, Any],
                _normalize_admin_response(await self.executor.execute_command(*args)),
            )
        )

    async def schedule_delete(self, id: str, *, now_ms: int | None = None) -> None:
        """End a schedule. The Flows it made stay.

        It can still be read for a while, in the state ``cancelled``.

        Args:
            id: The schedule's name.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Raises:
            FlowNotFoundError: There is no such schedule.

        Example:
            >>> made = await client.schedule_create(
            ...     "old-report", every_ms=60_000, target={"type": "r"}
            ... )
            >>> await client.schedule_delete("old-report")
            >>> (await client.schedule_get("old-report")).state
            'cancelled'
        """
        validate_schedule_operation(id, now_ms=now_ms)
        args: builtins.list[Any] = ["FLOW.SCHEDULE.DELETE", id]
        _append(args, "NOW", now_ms)
        response = _normalize_admin_response(await self.executor.execute_command(*args))
        if _ok_response(response):
            return None
        raise TypeError("FLOW.SCHEDULE.DELETE response must be OK")

    async def schedule_fire_due(
        self,
        *,
        now_ms: int | None = None,
        worker: str | None = None,
        lease_ms: int | None = None,
        block_ms: int | None = None,
        limit: int | None = None,
    ) -> ScheduleFireDueResult:
        """Make the Flows of every schedule that is due now.

        The server does this by itself all the time. Use it in tests, where you want the
        Flow at once and not a moment later. When the server was quicker, ``fired`` is 0
        and the Flow is there all the same.

        Args:
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            worker: Your name, for the record. The server's own when left out.
            lease_ms: How long one schedule may take to make its Flow, in milliseconds;
                the server uses 30,000.
            block_ms: When nothing is due, wait up to this many milliseconds. ferricstore2
                does not wait.
            limit: At most this many schedules. 100 when left out.

        Returns:
            How many schedules were due and how many Flows were made, left out, or made
            up for.

        Example:
            >>> import time
            >>> made = await client.schedule_create(
            ...     "welcome-ann", delay_ms=1, target={"type": "welcome"}
            ... )
            >>> time.sleep(0.1)
            >>> round = await client.schedule_fire_due()
            >>> round.errors
            []
            >>> len(await client.claim_flows("welcome", worker="mailer", partition_key="ANY"))
            1
        """
        validate_schedule_fire_due(
            now_ms=now_ms,
            worker=worker,
            lease_ms=lease_ms,
            block_ms=block_ms,
            limit=limit,
        )
        args: builtins.list[Any] = ["FLOW.SCHEDULE.FIRE_DUE"]
        _append(args, "NOW", now_ms)
        _append(args, "WORKER", worker)
        _append(args, "LEASE_MS", lease_ms)
        _append(args, "BLOCK", block_ms)
        _append(args, "LIMIT", limit)
        return ScheduleFireDueResult.from_resp(
            cast(
                dict[str, Any],
                _normalize_admin_response(await self.executor.execute_command(*args)),
            )
        )

    async def schedule_list(
        self,
        *,
        kind: str | None = None,
        state: str | None = None,
        timezone: str | None = None,
        target_type: str | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        count: int | None = None,
        rev: bool | None = None,
    ) -> builtins.list[ScheduleRecord]:
        """List schedules, the soonest due first.

        Args:
            kind: Only ``"cron"``, ``"interval"``, ``"delay"`` or ``"one_shot"``.
            state: Only ``"active"``, ``"paused"``, ``"running"``, ``"completed"``,
                ``"failed"`` or ``"cancelled"``, or ``"all"``. ``"active"`` when left out.
            timezone: Only schedules of this zone.
            target_type: Only schedules that make Flows of this type.
            from_ms: Only those next due at or after this time, in milliseconds since
                1970.
            to_ms: Only those next due at or before this time.
            count: At most this many, up to 1,000. 100 when left out.
            rev: ``True`` puts the latest due first.

        Returns:
            A list of schedules, empty when none match.

        Example:
            >>> made = await client.schedule_create(
            ...     "weekly-report", cron="0 8 * * MON", target={"type": "report"}
            ... )
            >>> [schedule.id for schedule in await client.schedule_list(target_type="report")]
            ['weekly-report']
        """
        validate_schedule_list(
            kind=kind,
            state=state,
            timezone=timezone,
            target_type=target_type,
            from_ms=from_ms,
            to_ms=to_ms,
            count=count,
            rev=rev,
        )
        args: builtins.list[Any] = ["FLOW.SCHEDULE.LIST"]
        _append(args, "KIND", kind)
        _append(args, "STATE", state)
        _append(args, "TIMEZONE", timezone)
        _append(args, "TARGET_TYPE", target_type)
        _append(args, "FROM_MS", from_ms)
        _append(args, "TO_MS", to_ms)
        _append(args, "COUNT", count)
        _append_bool(args, "REV", rev)
        response = cast(
            builtins.list[dict[str, Any]],
            _normalize_admin_response(await self.executor.execute_command(*args)),
        )
        return [ScheduleRecord.from_resp(item) for item in response]
