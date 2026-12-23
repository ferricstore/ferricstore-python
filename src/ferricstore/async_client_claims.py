from __future__ import annotations

import builtins
from collections.abc import Sequence
from typing import Any, cast

from ferricstore.async_client_state import _AsyncClientMixinBase
from ferricstore.client_claim_options import (
    _claim_due_command_args,
    _claim_return_compat_args,
    _claim_return_mode_unsupported,
    _reclaim_command_args,
    _resolve_include_record,
)
from ferricstore.client_helpers import (
    _append,
    _now_ms,
)
from ferricstore.errors import FerricStoreError
from ferricstore.omitted_payloads import fill_omitted_payloads, omitted_payload_read
from ferricstore.protocol_push_async import AsyncFlowPushSubscription
from ferricstore.types import (
    ClaimedFlow,
    FlowRecord,
)


class _AsyncClientClaimsMixin(_AsyncClientMixinBase):
    async def open_push_subscription(
        self,
        type: str,
        *,
        worker: str,
        initial_credits: int,
        max_batch: int = 32,
        state: str | None = None,
        lease_ms: int = 30_000,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        reclaim_expired: bool = False,
        reclaim_ratio: int = 25,
        prefer_partitions: Sequence[str | bytes] | None = None,
        prefer_window_ms: int | None = None,
        priority: int | None = None,
        include_state: bool = False,
        include_attributes: bool = False,
    ) -> AsyncFlowPushSubscription:
        """Open an async credit-based push delivery subscription (ADR-037)."""
        opener = getattr(self.executor, "open_flow_push_subscription", None)
        if opener is None:
            raise FerricStoreError("transport executor does not support flow push delivery")
        if include_state and include_attributes:
            return_mode = "JOBS_COMPACT_STATE_ATTRS"
        elif include_state:
            return_mode = "JOBS_COMPACT_STATE"
        elif include_attributes:
            return_mode = "JOBS_COMPACT_ATTRS"
        else:
            return_mode = "JOBS_COMPACT"
        return cast(
            AsyncFlowPushSubscription,
            await opener(
                flow_type=type,
                worker=worker,
                initial_credits=initial_credits,
                max_batch=max_batch,
                state=state,
                lease_ms=lease_ms,
                partition_key=partition_key,
                partition_keys=list(partition_keys) if partition_keys is not None else None,
                return_mode=return_mode,
                reclaim_expired=reclaim_expired,
                reclaim_ratio=reclaim_ratio,
                prefer_partitions=prefer_partitions,
                prefer_window_ms=prefer_window_ms,
                priority=priority,
                decoder=ClaimedFlow.from_compact_rows,
            ),
        )

    async def claim_due(
        self,
        type: str,
        *,
        state: str | None = None,
        states: builtins.list[str] | None = None,
        worker: str,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        lease_ms: int = 30_000,
        limit: int = 1,
        priority: int | None = None,
        now_ms: int | None = None,
        block_ms: int | None = None,
        reclaim_expired: bool | None = None,
        reclaim_ratio: int | None = None,
        prefer_partitions: Sequence[str | bytes] | None = None,
        prefer_window_ms: int | None = None,
        include_record: bool | None = None,
        job_only: bool | None = None,
        payload: bool | None = None,
        payload_max_bytes: int | None = None,
        values: builtins.list[str] | None = None,
        value_max_bytes: int | None = None,
        include_state: bool = False,
        include_attributes: bool = True,
        fork: tuple[str, str] | None = None,
    ) -> builtins.list[FlowRecord] | builtins.list[ClaimedFlow]:
        include_record = _resolve_include_record(include_record, job_only)
        args = _claim_due_command_args(
            type,
            state=state,
            states=states,
            worker=worker,
            partition_key=partition_key,
            partition_keys=partition_keys,
            lease_ms=lease_ms,
            limit=limit,
            priority=priority,
            now_ms=now_ms,
            block_ms=block_ms,
            reclaim_expired=reclaim_expired,
            reclaim_ratio=reclaim_ratio,
            prefer_partitions=prefer_partitions,
            prefer_window_ms=prefer_window_ms,
            include_record=include_record,
            payload=payload,
            payload_max_bytes=payload_max_bytes,
            values=values,
            value_max_bytes=value_max_bytes,
            include_state=include_state,
            include_attributes=include_attributes,
            fork=fork,
        )
        response = await self._execute_claim_command(args)
        if include_record:
            return await self._fill_omitted_payloads(
                self._records(response), payload=payload, payload_max_bytes=payload_max_bytes
            )
        return ClaimedFlow.from_compact_rows(response)

    async def _fill_omitted_payloads(
        self,
        records: builtins.list[FlowRecord],
        *,
        payload: bool | None,
        payload_max_bytes: int | None,
    ) -> builtins.list[FlowRecord]:
        read = omitted_payload_read(records, payload=payload, payload_max_bytes=payload_max_bytes)
        if read is None:
            return records
        indexes, args = read
        response = await self.executor.execute_command(*args)
        return fill_omitted_payloads(records, indexes, response, self.codec)

    async def _execute_claim_command(self, args: builtins.list[Any]) -> Any:
        try:
            return await self.executor.execute_command(*args)
        except FerricStoreError as exc:
            compat_args = _claim_return_compat_args(args)
            if compat_args is not None and _claim_return_mode_unsupported(exc):
                return await self.executor.execute_command(*compat_args)
            raise

    async def claim_flows(
        self,
        type: str,
        *,
        state: str | None = None,
        states: builtins.list[str] | None = None,
        worker: str,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        lease_ms: int = 30_000,
        limit: int = 100,
        priority: int | None = 0,
        now_ms: int | None = None,
        block_ms: int | None = None,
        reclaim_expired: bool | None = None,
        reclaim_ratio: int | None = None,
        prefer_partitions: Sequence[str | bytes] | None = None,
        prefer_window_ms: int | None = None,
        include_state: bool = False,
        include_attributes: bool = True,
        fork: tuple[str, str] | None = None,
    ) -> builtins.list[ClaimedFlow]:
        return cast(
            builtins.list[ClaimedFlow],
            await self.claim_due(
                type,
                state=state,
                states=states,
                worker=worker,
                partition_key=partition_key,
                partition_keys=partition_keys,
                lease_ms=lease_ms,
                limit=limit,
                priority=priority,
                now_ms=now_ms,
                block_ms=block_ms,
                reclaim_expired=reclaim_expired,
                reclaim_ratio=reclaim_ratio,
                prefer_partitions=prefer_partitions,
                prefer_window_ms=prefer_window_ms,
                include_record=False,
                include_state=include_state,
                include_attributes=include_attributes,
                fork=fork,
            ),
        )

    async def claim_jobs(self, *args: Any, **kwargs: Any) -> builtins.list[ClaimedFlow]:
        """Compatibility alias for claim_flows()."""
        return await self.claim_flows(*args, **kwargs)

    async def reclaim(
        self,
        type: str,
        *,
        state: str | None = None,
        worker: str,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        lease_ms: int = 30_000,
        limit: int = 1,
        priority: int | None = None,
        now_ms: int | None = None,
        include_record: bool | None = None,
        job_only: bool | None = None,
        payload: bool | None = None,
        payload_max_bytes: int | None = None,
        values: builtins.list[str] | None = None,
        value_max_bytes: int | None = None,
        include_attributes: bool = True,
        prefer_partitions: Sequence[str | bytes] | None = None,
        prefer_window_ms: int | None = None,
    ) -> builtins.list[FlowRecord] | builtins.list[ClaimedFlow]:
        include_record = _resolve_include_record(include_record, job_only)
        if state not in (None, "running"):
            raise ValueError("FLOW.RECLAIM only supports running state")

        args = _reclaim_command_args(
            type,
            worker=worker,
            partition_key=partition_key,
            partition_keys=partition_keys,
            lease_ms=lease_ms,
            limit=limit,
            priority=priority,
            now_ms=now_ms,
            include_record=include_record,
            payload=payload,
            payload_max_bytes=payload_max_bytes,
            values=values,
            value_max_bytes=value_max_bytes,
            include_attributes=include_attributes,
            prefer_partitions=prefer_partitions,
            prefer_window_ms=prefer_window_ms,
        )
        response = await self._execute_claim_command(args)
        if include_record:
            return await self._fill_omitted_payloads(
                self._records(response), payload=payload, payload_max_bytes=payload_max_bytes
            )
        return ClaimedFlow.from_compact_rows(response)

    async def extend_lease(
        self,
        id: str,
        lease_token: bytes,
        *,
        fencing_token: int,
        lease_ms: int,
        partition_key: str | bytes | None = None,
        now_ms: int | None = None,
    ) -> FlowRecord:
        args: builtins.list[Any] = [
            "FLOW.EXTEND_LEASE",
            id,
            lease_token,
            "FENCING",
            fencing_token,
            "LEASE_MS",
            lease_ms,
            "NOW",
            now_ms if now_ms is not None else _now_ms(),
        ]
        _append(args, "PARTITION", partition_key)
        response = await self.executor.execute_command(*args)
        return await self._record_or_get(response, id, partition_key)
