from __future__ import annotations

import builtins
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from ferricstore.client_helpers import _flow_return
from ferricstore.client_state import _ClientMixinBase
from ferricstore.flow_release import release_command_args, release_many_args
from ferricstore.types import ClaimedFlow, FlowRecord


class _ClientReleasesMixin(_ClientMixinBase):
    if TYPE_CHECKING:
        _record_or_get: Callable[..., FlowRecord]
        _records_or_response: Callable[[Any], builtins.list[FlowRecord] | Any]

    def release(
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
        response = self.executor.execute_command(*args)
        if not return_record:
            return _flow_return(response)
        return self._record_or_get(response, id, partition_key)

    def release_many(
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
        return self._records_or_response(self.executor.execute_command(*args))
