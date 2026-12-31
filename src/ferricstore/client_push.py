"""The push subscription of :class:`FlowClient`."""

from __future__ import annotations

from functools import partial
from typing import Any, cast

from ferricstore.client_state import _ClientMixinBase
from ferricstore.errors import FerricStoreError
from ferricstore.protocol_push import SyncFlowPushSubscription, push_return_mode
from ferricstore.temporary_login import LoginExpiringCallback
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
        on_login_expiring: LoginExpiringCallback | None = None,
        **options: Any,
    ) -> SyncFlowPushSubscription:
        """Let the server send due Flows to you as soon as there are any.

        Use it when a job must start within milliseconds, such as a request a user waits for.
        A claim with ``block_ms`` waits on the server too, but every batch needs a new request;
        here the server sends the next Flow while you still work on the last one. You are the
        worker: finish each Flow with ``complete``, ``retry`` or ``fail`` as after a claim.

        Args:
            type: The type of Flow to work on.
            worker: Your name, up to 256 bytes. It shows as the Flow's ``lease_owner``.
            initial_credits: How many Flows the server may send before you ask for more. One
                credit is one Flow.
            max_batch: At most this many Flows in one ``recv``.
            include_state: ``True`` fills ``run_state``, the state each Flow was claimed
                from.
            include_attributes: ``True`` asks for the attributes too. ferricstore2 up to
                0.2.13 sends them empty: read them with ``get``.
            on_login_expiring: Optional callback invoked with a :class:`LoginExpiringEvent`
                when a self-renewing temporary login reaches its ``max_seconds`` lifetime cap
                or is revoked/expired and the subscription closes.
            **options: ``state`` (every state when left out; Flows whose lease ran out come
                from any state all the same), ``lease_ms`` (30,000),
                ``partition_key`` or ``partition_keys`` (only Flows created without a
                partition when left out, ``"ANY"`` for all), ``priority``,
                ``reclaim_expired`` (``False``: Flows whose lease ran out are not sent),
                ``reclaim_ratio`` (25), ``prefer_partitions`` and ``prefer_window_ms``
                (ferricstore2 0.2.12 or newer), and ``prefer_states`` and ``worker_pool``
                (ferricstore2 0.2.18 or newer).

        Returns:
            The subscription. The Flows it sends have no payload: read it with ``get`` and
            ``value_mget``, as in the example.

        Raises:
            FerricStoreError: The server or the transport cannot push. HTTP cannot.

        Example:
            >>> client.create("resize-1", type="resize", payload="cat.png")
            b'OK'
            >>> with client.open_push_subscription(
            ...     "resize", worker="w1", initial_credits=4
            ... ) as jobs:
            ...     for job in jobs.recv(timeout=5):
            ...         [picture] = client.value_mget([client.get(job.id).payload_ref])
            ...         done = client.complete(
            ...             job.id,
            ...             lease_token=job.lease_token,
            ...             fencing_token=job.fencing_token,
            ...             partition_key=job.partition_key,
            ...         )
            ...         jobs.grant_credits(1)
            >>> picture
            b'cat.png'
        """
        opener = getattr(self.executor, "open_flow_push_subscription", None)
        if opener is None:
            raise FerricStoreError("transport executor does not support flow push delivery")
        return_mode = push_return_mode(
            include_state=include_state, include_attributes=include_attributes
        )
        if options.get("worker_pool") is not None:
            options.setdefault("_heartbeat_client", self)
        return cast(
            SyncFlowPushSubscription,
            opener(
                flow_type=type,
                worker=worker,
                initial_credits=initial_credits,
                max_batch=max_batch,
                return_mode=return_mode,
                decoder=partial(ClaimedFlow.from_compact_rows, type=type),
                on_login_expiring=on_login_expiring,
                **options,
            ),
        )


__all__ = ["_ClientPushMixin"]
