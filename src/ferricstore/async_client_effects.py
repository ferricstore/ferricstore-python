"""Outside effects that must happen once, for the ``async`` client."""

from __future__ import annotations

import builtins
from dataclasses import replace
from typing import Any, cast

from ferricstore.async_client_state import _AsyncClientMixinBase
from ferricstore.client_helpers import _append, _normalize_admin_response
from ferricstore.governance_validation import (
    validate_effect_get,
    validate_effect_reserve,
    validate_effect_status,
)
from ferricstore.types import EffectResult


class _AsyncClientEffectsMixin(_AsyncClientMixinBase):
    """Methods of :class:`AsyncFlowClient` that record outside effects, so none runs twice."""

    async def effect_reserve(
        self,
        id: str,
        effect_key: str,
        effect_type: str,
        *,
        partition_key: str | bytes | None = None,
        lease_token: bytes | None = None,
        fencing_token: int | None = None,
        operation_digest: str,
        idempotency_key: str | None = None,
        governance_scope: str | None = None,
        now_ms: int | None = None,
    ) -> EffectResult:
        """Write down that a Flow is about to do something outside, such as a payment.

        A worker can crash between charging a card and saying so. Reserve the effect,
        do it with the same idempotency key, then ``effect_confirm`` or ``effect_fail``
        it. When ``decision`` is ``"already_reserved"``, an earlier try got this far:
        ask the outside system whether it happened before you do it again.

        Args:
            id: The Flow's id. You must hold it.
            effect_key: The effect's name in this Flow, such as ``"charge"``.
            effect_type: What kind it is, such as ``"payment"``.
            lease_token: The token the claim gave you. Required, as ``bytes``.
            fencing_token: The fencing token the claim gave you. Required.
            partition_key: The Flow's partition: ``job.partition_key`` from the claim.
            operation_digest: A hash of what will be done: the amount, the address. The
                same key with another digest is refused, so a retry cannot charge another
                amount.
            idempotency_key: The key you give the outside system. The server requires it.
            governance_scope: The scope to record the effect under.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The effect. Look at ``decision``: ``"reserved"`` means you are the first.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FlowAlreadyExistsError: The key was reserved with another digest.
            ValueError: A token is missing.

        Example:
            >>> await client.create("order-1", type="order")
            b'OK'
            >>> [job] = await client.claim_flows("order", worker="w1")
            >>> lease = {
            ...     "lease_token": job.lease_token,
            ...     "fencing_token": job.fencing_token,
            ...     "partition_key": job.partition_key,
            ... }
            >>> effect = await client.effect_reserve(
            ...     job.id,
            ...     "charge",
            ...     "payment",
            ...     operation_digest="sha256-of-40-EUR",
            ...     idempotency_key="order-1-charge",
            ...     **lease,
            ... )
            >>> effect.decision  # charge the card now, with the key "order-1-charge"
            'reserved'
            >>> (await client.effect_confirm(job.id, "charge", external_id="ch_9", **lease)).status
            'confirmed'
        """
        validate_effect_reserve(
            id,
            effect_key,
            effect_type,
            lease_token=lease_token,
            fencing_token=fencing_token,
            operation_digest=operation_digest,
            now_ms=now_ms,
        )
        args: builtins.list[Any] = ["FLOW.EFFECT.RESERVE", id]
        _append(args, "EFFECT_KEY", effect_key)
        _append(args, "EFFECT_TYPE", effect_type)
        _append(args, "PARTITION", partition_key)
        _append(args, "LEASE_TOKEN", lease_token)
        _append(args, "FENCING", fencing_token)
        _append(args, "OPERATION_DIGEST", operation_digest)
        _append(args, "IDEMPOTENCY_KEY", idempotency_key)
        _append(args, "GOVERNANCE_SCOPE", governance_scope)
        _append(args, "NOW", now_ms)
        reserved = EffectResult.from_resp(
            cast(
                dict[str, Any],
                _normalize_admin_response(await self.executor.execute_command(*args)),
            )
        )
        return reserved if reserved.scope else replace(reserved, scope=governance_scope)

    async def effect_confirm(
        self,
        id: str,
        effect_key: str,
        *,
        partition_key: str | bytes | None = None,
        lease_token: bytes | None = None,
        fencing_token: int | None = None,
        external_id: str | None = None,
        latency_ms: int | None = None,
        now_ms: int | None = None,
    ) -> EffectResult:
        """Say that a reserved effect was done.

        Args:
            id: The Flow's id.
            effect_key: The name it was reserved with.
            lease_token: The token the claim gave you. Required, as ``bytes``.
            fencing_token: The fencing token the claim gave you. Required.
            partition_key: The Flow's partition: ``job.partition_key`` from the claim.
            external_id: What the outside system calls it, such as the charge's id.
            latency_ms: How long it took, in milliseconds.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The effect, with ``status`` ``"confirmed"``. Said twice, ``decision`` is
            ``"already_applied"``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FlowNotFoundError: No such effect was reserved.
            FerricStoreError: The effect has already failed or was undone.

        Example:
            >>> await client.create("order-1", type="order")
            b'OK'
            >>> [job] = await client.claim_flows("order", worker="w1")
            >>> lease = {
            ...     "lease_token": job.lease_token,
            ...     "fencing_token": job.fencing_token,
            ...     "partition_key": job.partition_key,
            ... }
            >>> reserved = await client.effect_reserve(
            ...     job.id,
            ...     "ship",
            ...     "parcel",
            ...     operation_digest="sha256-of-address",
            ...     idempotency_key="order-1-ship",
            ...     **lease,
            ... )
            >>> effect = await client.effect_confirm(
            ...     job.id, "ship", external_id="track-9Z", **lease
            ... )
            >>> effect.status, effect.external_id
            ('confirmed', 'track-9Z')
        """
        return await self._effect_status(
            "FLOW.EFFECT.CONFIRM",
            id,
            effect_key,
            partition_key=partition_key,
            lease_token=lease_token,
            fencing_token=fencing_token,
            external_id=external_id,
            latency_ms=latency_ms,
            now_ms=now_ms,
        )

    async def effect_fail(
        self,
        id: str,
        effect_key: str,
        *,
        partition_key: str | bytes | None = None,
        lease_token: bytes | None = None,
        fencing_token: int | None = None,
        error: str | None = None,
        reason: str | None = None,
        latency_ms: int | None = None,
        now_ms: int | None = None,
    ) -> EffectResult:
        """Say that a reserved effect was tried and did not happen.

        A failed effect is final. To try again reserve it under a new ``effect_key``,
        such as ``"receipt-2"``.

        Args:
            id: The Flow's id.
            effect_key: The name it was reserved with.
            lease_token: The token the claim gave you. Required, as ``bytes``.
            fencing_token: The fencing token the claim gave you. Required.
            partition_key: The Flow's partition: ``job.partition_key`` from the claim.
            error: What went wrong.
            reason: Why, in words of your own.
            latency_ms: How long it took, in milliseconds.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The effect, with ``status`` ``"failed"``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FlowNotFoundError: No such effect was reserved.
            FerricStoreError: The effect was already confirmed or undone.

        Example:
            >>> await client.create("order-1", type="order")
            b'OK'
            >>> [job] = await client.claim_flows("order", worker="w1")
            >>> lease = {
            ...     "lease_token": job.lease_token,
            ...     "fencing_token": job.fencing_token,
            ...     "partition_key": job.partition_key,
            ... }
            >>> reserved = await client.effect_reserve(
            ...     job.id,
            ...     "receipt",
            ...     "mail",
            ...     operation_digest="sha256-of-mail",
            ...     idempotency_key="order-1-receipt",
            ...     **lease,
            ... )
            >>> (
            ...     await client.effect_fail(job.id, "receipt", error="address bounced", **lease)
            ... ).status
            'failed'
        """
        return await self._effect_status(
            "FLOW.EFFECT.FAIL",
            id,
            effect_key,
            partition_key=partition_key,
            lease_token=lease_token,
            fencing_token=fencing_token,
            error=error,
            reason=reason,
            latency_ms=latency_ms,
            now_ms=now_ms,
        )

    async def effect_compensate(
        self,
        id: str,
        effect_key: str,
        *,
        partition_key: str | bytes | None = None,
        lease_token: bytes | None = None,
        fencing_token: int | None = None,
        external_id: str | None = None,
        reason: str | None = None,
        now_ms: int | None = None,
    ) -> EffectResult:
        """Say that a reserved effect was undone, such as a room that was held and let go.

        It is for an effect that is still ``reserved``. One that was confirmed is final:
        reserve a new effect, such as ``"refund"``, for undoing it.

        Args:
            id: The Flow's id.
            effect_key: The name it was reserved with.
            lease_token: The token the claim gave you. Required, as ``bytes``.
            fencing_token: The fencing token the claim gave you. Required.
            partition_key: The Flow's partition: ``job.partition_key`` from the claim.
            external_id: What the outside system calls it.
            reason: Why it was undone.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The effect, with ``status`` ``"compensated"``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FlowNotFoundError: No such effect was reserved.
            FerricStoreError: The effect was already confirmed or failed.

        Example:
            >>> await client.create("order-1", type="order")
            b'OK'
            >>> [job] = await client.claim_flows("order", worker="w1")
            >>> lease = {
            ...     "lease_token": job.lease_token,
            ...     "fencing_token": job.fencing_token,
            ...     "partition_key": job.partition_key,
            ... }
            >>> reserved = await client.effect_reserve(
            ...     job.id,
            ...     "hold-room",
            ...     "booking",
            ...     operation_digest="sha256-of-room-12",
            ...     idempotency_key="order-1-room",
            ...     **lease,
            ... )
            >>> undone = await client.effect_compensate(
            ...     job.id, "hold-room", reason="customer cancelled", **lease
            ... )
            >>> undone.status
            'compensated'
        """
        return await self._effect_status(
            "FLOW.EFFECT.COMPENSATE",
            id,
            effect_key,
            partition_key=partition_key,
            lease_token=lease_token,
            fencing_token=fencing_token,
            external_id=external_id,
            reason=reason,
            now_ms=now_ms,
        )

    async def effect_get(
        self,
        id: str,
        effect_key: str,
        *,
        partition_key: str | bytes | None = None,
    ) -> EffectResult | None:
        """Read one effect of a Flow. It needs no lease.

        Args:
            id: The Flow's id.
            effect_key: The name it was reserved with.
            partition_key: The partition it was created with. Leave it out for a Flow
                created without one.

        Returns:
            The effect, or ``None`` when it was never reserved.

        Example:
            Before charging by hand, look whether the worker already did:

            >>> await client.create("order-2", type="order")
            b'OK'
            >>> await client.effect_get("order-2", "charge") is None
            True
        """
        validate_effect_get(id, effect_key)
        args: builtins.list[Any] = ["FLOW.EFFECT.GET", id]
        _append(args, "EFFECT_KEY", effect_key)
        _append(args, "PARTITION", partition_key)
        response = cast(
            dict[str, Any] | None,
            _normalize_admin_response(await self.executor.execute_command(*args)),
        )
        return EffectResult.from_resp(response) if response is not None else None

    async def _effect_status(
        self,
        command: str,
        id: str,
        effect_key: str,
        *,
        partition_key: str | bytes | None = None,
        lease_token: bytes | None = None,
        fencing_token: int | None = None,
        external_id: str | None = None,
        error: str | None = None,
        reason: str | None = None,
        latency_ms: int | None = None,
        now_ms: int | None = None,
    ) -> EffectResult:
        validate_effect_status(
            id,
            effect_key,
            lease_token=lease_token,
            fencing_token=fencing_token,
            latency_ms=latency_ms,
            now_ms=now_ms,
        )
        args: builtins.list[Any] = [command, id]
        _append(args, "EFFECT_KEY", effect_key)
        _append(args, "PARTITION", partition_key)
        _append(args, "LEASE_TOKEN", lease_token)
        _append(args, "FENCING", fencing_token)
        _append(args, "EXTERNAL_ID", external_id)
        _append(args, "ERROR", error)
        _append(args, "REASON", reason)
        _append(args, "LATENCY_MS", latency_ms)
        _append(args, "NOW", now_ms)
        return EffectResult.from_resp(
            cast(
                dict[str, Any],
                _normalize_admin_response(await self.executor.execute_command(*args)),
            )
        )
