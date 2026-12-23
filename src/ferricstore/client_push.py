from __future__ import annotations

from typing import Any, cast

from ferricstore.client_state import _ClientMixinBase
from ferricstore.errors import FerricStoreError
from ferricstore.protocol_push import SyncFlowPushSubscription, push_return_mode
from ferricstore.types import ClaimedFlow


class _ClientPushMixin(_ClientMixinBase):
    def open_push_subscription(
        self,
        type: str,
        *,
        worker: str,
        initial_credits: int,
        max_batch: int = 32,
        include_state: bool = False,
        include_attributes: bool = False,
        **options: Any,
    ) -> SyncFlowPushSubscription:
        """Open a credit-based push delivery subscription (ADR-037)."""
        opener = getattr(self.executor, "open_flow_push_subscription", None)
        if opener is None:
            raise FerricStoreError("transport executor does not support flow push delivery")
        return_mode = push_return_mode(
            include_state=include_state, include_attributes=include_attributes
        )
        return cast(
            SyncFlowPushSubscription,
            opener(
                flow_type=type,
                worker=worker,
                initial_credits=initial_credits,
                max_batch=max_batch,
                return_mode=return_mode,
                decoder=ClaimedFlow.from_compact_rows,
                **options,
            ),
        )


__all__ = ["_ClientPushMixin"]
