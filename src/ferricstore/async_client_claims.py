"""Claiming Flows, for the ``async`` client."""

from __future__ import annotations

import builtins
from collections.abc import Sequence
from functools import partial
from typing import Any, cast

from ferricstore.async_client_state import _AsyncClientMixinBase
from ferricstore.client_claim_options import (
    _claim_due_command_args,
    _claim_return_compat_args,
    _claim_return_mode_unsupported,
    _reclaim_command_args,
    _resolve_include_record,
    _translate_prefer_states_refusal,
)
from ferricstore.client_helpers import (
    _extend_lease_command_args,
)
from ferricstore.errors import FerricStoreError
from ferricstore.omitted_payloads import fill_omitted_payloads, omitted_payload_read
from ferricstore.protocol_push_async import AsyncFlowPushSubscription
from ferricstore.temporary_login import LoginExpiringCallback
from ferricstore.types import (
    ClaimedFlow,
    FlowRecord,
)
from ferricstore.worker_heartbeat import WorkerPoolConfig


class _AsyncClientClaimsMixin(_AsyncClientMixinBase):
    """Methods of :class:`AsyncFlowClient` that claim work and hold it."""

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
        prefer_states: Sequence[str] | None = None,
        prefer_window_ms: int | None = None,
        worker_pool: WorkerPoolConfig | None = None,
        priority: int | None = None,
        include_state: bool = False,
        include_attributes: bool = False,
        on_login_expiring: LoginExpiringCallback | None = None,
    ) -> AsyncFlowPushSubscription:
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
            state: Only Flows that wait in this state. Every state when left out. With
                ``reclaim_expired=True`` those whose lease ran out come from any state all
                the same.
            lease_ms: How long you hold each Flow, in milliseconds.
            partition_key: Only this partition, or ``"ANY"`` for all of them. When left out,
                only Flows created without a partition.
            partition_keys: Only these partitions. Give this or ``partition_key``.
            reclaim_expired: ``True`` also sends Flows whose lease ran out. Without it, let
                some worker claim them.
            reclaim_ratio: How much of a batch goes to those first, in percent.
            prefer_partitions: Partitions to send from first, best first. Needs ferricstore2
                0.2.12 or newer.
            prefer_states: States to send from first, best first, up to 16. Needs
                ferricstore2 0.2.18 or newer.
            prefer_window_ms: How long a Flow may be passed over for a preferred one, in
                milliseconds.
            worker_pool: Opt-in :class:`WorkerPoolConfig` for automatic partition
                rendezvous and transparent resubscription when assigned partitions change.
                Cannot be combined with ``prefer_partitions``. Needs ferricstore2 0.2.18
                or newer.
            priority: Only Flows of this priority: 0, 1 or 2. All, highest first, when
                left out.
            on_login_expiring: Optional callback invoked with a :class:`LoginExpiringEvent`
                when a self-renewing temporary login reaches its ``max_seconds`` lifetime cap
                or is revoked/expired and the subscription closes.

        Returns:
            The subscription. The Flows it sends have no payload: read it with ``get`` and
            ``value_mget``, as in the example.

        Raises:
            FerricStoreError: The server or the transport cannot push. HTTP cannot.

        Example:
            >>> await client.create("resize-1", type="resize", payload="cat.png")
            b'OK'
            >>> async with await client.open_push_subscription(
            ...     "resize", worker="w1", initial_credits=4
            ... ) as jobs:
            ...     for job in await jobs.recv(timeout=5):
            ...         flow = await client.get(job.id)
            ...         [picture] = await client.value_mget([flow.payload_ref])
            ...         done = await client.complete(
            ...             job.id,
            ...             lease_token=job.lease_token,
            ...             fencing_token=job.fencing_token,
            ...             partition_key=job.partition_key,
            ...         )
            ...         await jobs.grant_credits(1)
            >>> picture
            b'cat.png'
        """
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
        extra_options: dict[str, Any] = {}
        if worker_pool is not None:
            extra_options["worker_pool"] = worker_pool
            extra_options["_heartbeat_client"] = self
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
                prefer_states=prefer_states,
                prefer_window_ms=prefer_window_ms,
                priority=priority,
                decoder=partial(ClaimedFlow.from_compact_rows, type=type),
                on_login_expiring=on_login_expiring,
                **extra_options,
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
        prefer_states: Sequence[str] | None = None,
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
        """Take work that is due: claim Flows of a type, with their payloads.

        A claim is a *lease*: for ``lease_ms`` no other worker gets the Flow. Finish it
        in that time with ``complete``, ``retry``, ``release``, ``fail`` or
        ``transition``, or hold it longer with ``extend_lease``. When you do none of
        these, for example because the process died, the Flow is due again and the next
        claim takes it. Work can therefore run twice: make its effects safe to repeat.

        Flows of the highest priority come first, and the longest due first within a
        priority. For small rows without payloads use ``claim_flows``. Most programs let
        ``QueueClient`` or ``Workflow`` run this loop for them.

        Args:
            type: The type of Flow to work on.
            state: Only Flows that wait in this state. Every state when left out. Flows whose
                lease ran out come from any state all the same: look at ``run_state`` before
                you work on one, or pass ``reclaim_expired=False``.
            states: Only Flows that wait in one of these states, with the same exception.
                Give this or ``state``.
            worker: Your name, up to 256 bytes. It shows as the Flow's ``lease_owner``.
            partition_key: Only this partition, or ``"ANY"`` for all of them. When left
                out, only Flows created without a partition.
            partition_keys: Only these partitions. Give this or ``partition_key``.
            lease_ms: How long you hold them, in milliseconds. Choose longer than the work
                usually takes, or call ``extend_lease`` while you work.
            limit: At most this many Flows, up to 10,000.
            priority: Only Flows of this priority: 0, 1 or 2. All, highest first, when
                left out.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            block_ms: When nothing is due, wait up to this many milliseconds for something
                and return as soon as there is. ``0`` waits without end. When left out,
                return at once.
            reclaim_expired: Whether to take Flows whose lease ran out as well. The server
                does unless you say ``False``.
            reclaim_ratio: How much of ``limit`` goes to those first, in percent; the
                server uses 25.
            prefer_partitions: Partitions to take from first, best first, up to 16. The
                others follow when these have nothing. For example the model a GPU has
                already loaded. Needs ferricstore2 0.2.12 or newer.
            prefer_states: States to take from first, best first, up to 16. With both
                lists, partitions count first and their lengths multiplied may be at most 64.
                Needs ferricstore2 0.2.18 or newer.
            prefer_window_ms: How long a Flow may be passed over for a preferred one, in
                milliseconds; the server uses 60,000.
            include_record: ``False`` returns the small :class:`ClaimedFlow` rows of
                ``claim_flows`` in place of whole records.
            job_only: The older, opposite name of ``include_record``.
            payload: ``False`` leaves the payloads out, to save bytes.
            payload_max_bytes: Leave out a payload larger than this many bytes. Up to
                64 KiB comes with the claim; the client fetches a larger one with a second
                request.
            values: Names of the named values to return with each Flow. ferricstore2 up to
                0.2.13 leaves out those the Flow only points at (``value_refs``): read these
                with ``get``.
            value_max_bytes: Leave out a named value larger than this many bytes;
                ``value_omitted`` names it and ``value_sizes`` has its size.
                ferricstore2 up to 0.2.13 sends every value whole.
            include_state: ``True`` fills ``run_state``, the state each Flow was claimed
                from. ``advance`` and ``step`` need it.
            include_attributes: ``False`` leaves the attributes out, to save bytes.
            fork: ``(group, arm)`` takes only the copies of one arm of a ``fork``.

        Returns:
            A list of :class:`FlowRecord`, empty when nothing is due.

        Raises:
            ValueError: Both ``state`` and ``states``, or both ``partition_key`` and
                ``partition_keys``, were given.
            FerricStoreError: As many Flows of the type run as its policy allows. Its
                message says that the governance credits are exhausted: wait and ask
                again.

        Example:
            A worker's turn: claim, do the work, say it is done:

            >>> await client.create("mail-1", type="email", payload="to ann@example.com")
            b'OK'
            >>> [flow] = await client.claim_due("email", worker="mailer-1", lease_ms=30_000)
            >>> flow.payload
            b'to ann@example.com'
            >>> await client.complete(
            ...     flow.id,
            ...     lease_token=flow.lease_token,
            ...     fencing_token=flow.fencing_token,
            ...     partition_key=flow.partition_key,
            ... )
            b'OK'
            >>> await client.claim_due("email", worker="mailer-1", block_ms=50)
            []
        """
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
            prefer_states=prefer_states,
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
        return ClaimedFlow.from_compact_rows(response, type=type)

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
                try:
                    return await self.executor.execute_command(*compat_args)
                except FerricStoreError as compat_exc:
                    translated = _translate_prefer_states_refusal(compat_exc, compat_args)
                    if translated is not compat_exc:
                        raise translated from compat_exc
                    raise
            translated = _translate_prefer_states_refusal(exc, args)
            if translated is not exc:
                raise translated from exc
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
        priority: int | None = None,
        now_ms: int | None = None,
        block_ms: int | None = None,
        reclaim_expired: bool | None = None,
        reclaim_ratio: int | None = None,
        prefer_partitions: Sequence[str | bytes] | None = None,
        prefer_states: Sequence[str] | None = None,
        prefer_window_ms: int | None = None,
        include_state: bool = False,
        include_attributes: bool = True,
        fork: tuple[str, str] | None = None,
    ) -> builtins.list[ClaimedFlow]:
        """Claim Flows as small rows: the id and the tokens, without the payload.

        It does what ``claim_due`` does with an answer of a few bytes for each Flow. Use
        it when the id says what to do, or when a worker takes many Flows at once.

        Args:
            type: The type of Flow to work on.
            state: Only Flows that wait in this state. Every state when left out. Flows whose
                lease ran out come from any state all the same: look at ``run_state`` before
                you work on one, or pass ``reclaim_expired=False``.
            states: Only Flows that wait in one of these states, with the same exception.
                Give this or ``state``.
            worker: Your name, up to 256 bytes. It shows as the Flow's ``lease_owner``.
            partition_key: Only this partition, or ``"ANY"`` for all of them. When left
                out, only Flows created without a partition.
            partition_keys: Only these partitions. Give this or ``partition_key``.
            lease_ms: How long you hold them, in milliseconds. Choose longer than the work
                usually takes, or call ``extend_lease`` while you work.
            limit: At most this many Flows, up to 10,000.
            priority: Only Flows of this priority: 0, 1 or 2. All, highest first, when
                left out.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            block_ms: When nothing is due, wait up to this many milliseconds for something
                and return as soon as there is. ``0`` waits without end. When left out,
                return at once.
            reclaim_expired: Whether to take Flows whose lease ran out as well. The server
                does unless you say ``False``.
            reclaim_ratio: How much of ``limit`` goes to those first, in percent; the
                server uses 25.
            prefer_partitions: Partitions to take from first, best first, up to 16. The
                others follow when these have nothing. For example the model a GPU has
                already loaded. Needs ferricstore2 0.2.12 or newer.
            prefer_states: States to take from first, best first, up to 16. With both
                lists, partitions count first and their lengths multiplied may be at most 64.
                Needs ferricstore2 0.2.18 or newer.
            prefer_window_ms: How long a Flow may be passed over for a preferred one, in
                milliseconds; the server uses 60,000.
            include_state: ``True`` fills ``run_state``, the state each Flow was claimed
                from. ``advance`` and ``step`` need it.
            include_attributes: ``False`` leaves the attributes out, to save bytes.
            fork: ``(group, arm)`` takes only the copies of one arm of a ``fork``.

        Returns:
            A list of :class:`ClaimedFlow`, empty when nothing is due.

        Raises:
            ValueError: Both ``state`` and ``states``, or both ``partition_key`` and
                ``partition_keys``, were given.
            FerricStoreError: As many Flows of the type run as its policy allows.

        Example:
            A GPU worker that has model B loaded, and takes other work when there is
            none for B. Unlike a claim without a partition, ``"ANY"`` looks in all:

            >>> await client.create("r-1", type="infer", partition_key="model-a")
            b'OK'
            >>> await client.create("r-2", type="infer", partition_key="model-b")
            b'OK'
            >>> [job] = await client.claim_flows(
            ...     "infer",
            ...     worker="gpu-1",
            ...     partition_key="ANY",
            ...     prefer_partitions=["model-b"],
            ...     limit=1,
            ... )
            >>> job.id, job.partition_key
            ('r-2', 'model-b')
        """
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
                prefer_states=prefer_states,
                prefer_window_ms=prefer_window_ms,
                include_record=False,
                include_state=include_state,
                include_attributes=include_attributes,
                fork=fork,
            ),
        )

    async def claim_jobs(self, *args: Any, **kwargs: Any) -> builtins.list[ClaimedFlow]:
        """Do what ``claim_flows`` does, under its older name. New code should call
        ``claim_flows``.

        Args:
            *args: The type, as for ``claim_flows``.
            **kwargs: The options of ``claim_flows``.

        Returns:
            A list of :class:`ClaimedFlow`, empty when nothing is due.

        Example:
            >>> await client.enqueue("mail-3", type="email")
            b'OK'
            >>> [job.id for job in await client.claim_jobs("email", worker="mailer-1")]
            ['mail-3']
        """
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
        """Claim only Flows whose lease ran out, never fresh work.

        ``claim_due`` already takes those too, so most systems never need this. Use it
        for a worker of its own that looks after what crashed workers left, for example
        to log each one.

        Args:
            type: The type of Flow to look for.
            state: ``None`` or ``"running"``; the server knows no other choice here.
            worker: Your name. It shows as the Flow's ``lease_owner``.
            partition_key: Only this partition, or ``"ANY"`` for all of them. When left
                out, only Flows created without a partition.
            partition_keys: Only these partitions. Give this or ``partition_key``.
            lease_ms: How long you hold them, in milliseconds.
            limit: At most this many Flows, up to 10,000.
            priority: Only Flows of this priority: 0, 1 or 2. All, highest first, when
                left out.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            include_record: ``False`` returns small :class:`ClaimedFlow` rows in place of
                whole records.
            job_only: The older, opposite name of ``include_record``.
            payload: ``False`` leaves the payloads out, to save bytes.
            payload_max_bytes: Leave out a payload larger than this many bytes. Up to
                64 KiB comes with the claim; the client fetches a larger one with a second
                request.
            values: Names of the named values to return with each Flow. ferricstore2 up to
                0.2.13 leaves out those the Flow only points at (``value_refs``): read these
                with ``get``.
            value_max_bytes: Leave out a named value larger than this many bytes;
                ``value_omitted`` names it and ``value_sizes`` has its size.
                ferricstore2 up to 0.2.13 sends every value whole.
            include_attributes: ``False`` leaves the attributes out, to save bytes.
            prefer_partitions: Partitions to take from first, best first, up to 16.
                Needs ferricstore2 0.2.12 or newer.
            prefer_window_ms: How long a Flow may be passed over for a preferred one, in
                milliseconds; the server uses 60,000.

        Returns:
            A list of :class:`FlowRecord`, empty when no lease ran out.

        Raises:
            ValueError: ``state`` is something else than ``"running"``.

        Example:
            ``w1`` took a page and crashed. The other page is fresh, so it is not here:

            >>> import time
            >>> await client.create("page-1", type="crawl", priority=1)
            b'OK'
            >>> await client.create("page-2", type="crawl")
            b'OK'
            >>> lost = await client.claim_flows("crawl", worker="w1", priority=1, lease_ms=9)
            >>> time.sleep(0.2)
            >>> [flow.id for flow in await client.reclaim("crawl", worker="janitor", limit=10)]
            ['page-1']
        """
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
        return ClaimedFlow.from_compact_rows(response, type=type)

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
        """Hold a claimed Flow for longer.

        Call it now and then during long work, such as every 10 seconds with a lease of
        30. A short lease then finds a crash quickly, and long work still finishes. The
        SDK's workers do this by themselves; call it for Flows that you claimed yourself.

        Args:
            id: The Flow's id.
            lease_token: The token the claim gave you.
            fencing_token: The fencing token the claim gave you.
            lease_ms: Hold it for this many milliseconds from now.
            partition_key: The Flow's partition: ``job.partition_key`` from the claim.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The Flow as it now is. The tokens stay the same.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            Encoding a film takes minutes, so ask for one more:

            >>> await client.create("film-1", type="encode")
            b'OK'
            >>> [job] = await client.claim_flows("encode", worker="gpu-1", lease_ms=30_000)
            >>> held = await client.extend_lease(
            ...     job.id,
            ...     job.lease_token,
            ...     fencing_token=job.fencing_token,
            ...     lease_ms=60_000,
            ...     partition_key=job.partition_key,
            ... )
            >>> held.lease_token == job.lease_token
            True
        """
        args = _extend_lease_command_args(
            id,
            lease_token,
            fencing_token=fencing_token,
            lease_ms=lease_ms,
            partition_key=partition_key,
            now_ms=now_ms,
        )
        response = await self.executor.execute_command(*args)
        return await self._record_or_get(response, id, partition_key)
