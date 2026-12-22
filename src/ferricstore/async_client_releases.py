from __future__ import annotations

import builtins
from typing import Any

from ferricstore.async_client_state import _AsyncClientMixinBase
from ferricstore.client_helpers import _flow_return
from ferricstore.flow_release import release_command_args, release_many_args
from ferricstore.types import ClaimedFlow, FlowRecord


class _AsyncClientReleasesMixin(_AsyncClientMixinBase):
    async def release(
        self,
        id: str,
        *,
        lease_token: bytes,
        fencing_token: int,
        partition_key: str | bytes | None = None,
        run_at_ms: int | None = None,
        reason: str | None = None,
        now_ms: int | None = None,
        return_record: bool = False,
    ) -> FlowRecord | bytes:
        """Hand a claimed Flow back without spending an attempt (ferricstore2 0.2.11+)."""
        args = release_command_args(
            id,
            lease_token=lease_token,
            fencing_token=fencing_token,
            partition_key=partition_key,
            run_at_ms=run_at_ms,
            reason=reason,
            now_ms=now_ms,
        )
        response = await self.executor.execute_command(*args)
        if not return_record:
            return _flow_return(response)
        return await self._record_or_get(response, id, partition_key)

    async def release_many(
        self,
        partition_key: str | bytes | None,
        items: builtins.list[ClaimedFlow],
        *,
        run_at_ms: int | None = None,
        reason: str | None = None,
        now_ms: int | None = None,
        independent: bool | None = None,
    ) -> builtins.list[FlowRecord] | Any:
        """Hand claimed Flows back in one request (ferricstore2 0.2.11+)."""
        if not items:
            return []
        args = release_many_args(
            partition_key,
            items,
            run_at_ms=run_at_ms,
            reason=reason,
            now_ms=now_ms,
            independent=independent,
        )
        return self._records_or_response(await self.executor.execute_command(*args))
