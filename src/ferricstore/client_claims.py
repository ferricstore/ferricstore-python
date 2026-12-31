"""Claiming Flows."""

from __future__ import annotations

import builtins
import inspect
import warnings
from collections.abc import Callable, Sequence
from concurrent.futures import Future
from typing import TYPE_CHECKING, Any, cast

from ferricstore.batch_core import (
    refused_batch_results,
    require_batch_items,
)
from ferricstore.client_claim_options import (
    _claim_due_command_args,
    _claim_return_compat_args,
    _claim_return_mode_unsupported,
    _reclaim_command_args,
    _resolve_include_record,
    _translate_prefer_states_refusal,
)
from ferricstore.client_helpers import (
    _complete_jobs_command_args,
    _complete_many_args,
    _extend_lease_command_args,
    _flow_return,
    _step_continue_args,
    _transition_command_args,
)
from ferricstore.client_sessions import CommandPipeline
from ferricstore.client_state import _ClientMixinBase
from ferricstore.command_grammar import flow_value_mget_args
from ferricstore.durable_step import (
    ClaimedJob,
    claimed_from_record,
    decode_committed_result,
    durable_mutation_outcome_is_unknown,
    durable_step_value_name,
    encode_step_result,
    refreshed_claim,
    step_outcome_unknown,
    validate_claimed_job,
    validate_step_preflight,
    value_ref,
)
from ferricstore.errors import (
    FerricStoreError,
    RequestOutcomeUnknownError,
    map_exception,
)
from ferricstore.lifecycle_core import (
    try_set_future_exception,
    try_set_future_result,
)
from ferricstore.omitted_payloads import fill_omitted_from, settle_claim_future
from ferricstore.types import (
    ClaimedFlow,
    FencedItem,
    FlowRecord,
)
from ferricstore.worker_core import claims_after_completion, validate_many_result


class _ClientClaimsMixin(_ClientMixinBase):
    """Methods of :class:`FlowClient` that claim work, move it on and finish it."""

    if TYPE_CHECKING:
        _record_or_get: Callable[..., FlowRecord]
        _records: Callable[[Any], builtins.list[FlowRecord]]
        _records_or_response: Callable[[Any], builtins.list[FlowRecord] | Any]
        value_mget: Callable[..., builtins.list[Any]]
        pipeline: Callable[[], CommandPipeline]

    def claim_due(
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

            >>> client.create("mail-1", type="email", payload="to ann@example.com")
            b'OK'
            >>> [flow] = client.claim_due("email", worker="mailer-1", lease_ms=30_000)
            >>> flow.payload
            b'to ann@example.com'
            >>> client.complete(
            ...     flow.id,
            ...     lease_token=flow.lease_token,
            ...     fencing_token=flow.fencing_token,
            ...     partition_key=flow.partition_key,
            ... )
            b'OK'
            >>> client.claim_due("email", worker="mailer-1", block_ms=50)
            []
        """
        include_record = _resolve_include_record(include_record, job_only)
        args = self._claim_due_args(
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
        records = self._decode_claim_due_response(
            self._execute_claim_command(args), include_record, type
        )
        return fill_omitted_from(
            self.executor.execute_command,
            records,
            self.codec,
            payload=payload,
            payload_max_bytes=payload_max_bytes,
        )

    def claim_due_future(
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
    ) -> Future[builtins.list[FlowRecord] | builtins.list[ClaimedFlow]]:
        """Send a ``claim_due`` and return at once, with a future for its answer.

        Use it to ask for the next batch while you still work on this one.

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

        Returns:
            A future with the list ``claim_due`` returns, or its error. Cancelling the
            future does not take the request back: Flows it claimed stay leased to you
            until the lease runs out.

        Raises:
            RuntimeError: The client's transport cannot send ahead, such as HTTP.

        Example:
            >>> client.create("mail-2", type="email", payload="to bob@example.com")
            b'OK'
            >>> upcoming = client.claim_due_future("email", worker="mailer-1", block_ms=1_000)
            >>> [flow.id for flow in upcoming.result(timeout=5)]
            ['mail-2']
        """
        include_record = _resolve_include_record(include_record, job_only)
        submit_command = getattr(self.executor, "submit_command", None)
        if not callable(submit_command):
            raise RuntimeError("claim_due_future requires protocol executor submit support")
        args = self._claim_due_args(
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
        )
        source = submit_command(*args)
        future: Future[builtins.list[FlowRecord] | builtins.list[ClaimedFlow]] = Future()
        # The wire request can already grant leases, so cancellation after this
        # point must not discard its eventual ownership-bearing response.
        future.set_running_or_notify_cancel()
        compat_args = _claim_return_compat_args(args)

        def complete(done: Future[Any], *, allow_compat: bool = True) -> None:
            if future.cancelled():
                return
            try:
                value = self._decode_claim_due_response(done.result(), include_record, type)
            except Exception as exc:
                mapped = map_exception(exc)
                error = mapped if mapped is not exc else exc
                if (
                    allow_compat
                    and not future.cancelled()
                    and compat_args is not None
                    and isinstance(error, FerricStoreError)
                    and _claim_return_mode_unsupported(error)
                ):
                    try:
                        compat_source = submit_command(*compat_args)
                    except Exception as submit_exc:
                        try_set_future_exception(future, submit_exc)
                    else:
                        compat_source.add_done_callback(
                            lambda compat_done: complete(compat_done, allow_compat=False)
                        )
                    return
                try_set_future_exception(
                    future,
                    _translate_prefer_states_refusal(error, args)
                    if isinstance(error, FerricStoreError)
                    else error,
                )
            else:
                settle_claim_future(
                    future,
                    value,
                    submit_command,
                    self.codec,
                    payload=payload,
                    payload_max_bytes=payload_max_bytes,
                )

        source.add_done_callback(complete)
        return future

    def _claim_due_args(self, type: str, **options: Any) -> builtins.list[Any]:
        return _claim_due_command_args(type, **options)

    def _execute_claim_command(self, args: builtins.list[Any]) -> Any:
        try:
            return self.executor.execute_command(*args)
        except FerricStoreError as exc:
            compat_args = _claim_return_compat_args(args)
            if compat_args is not None and _claim_return_mode_unsupported(exc):
                try:
                    return self.executor.execute_command(*compat_args)
                except FerricStoreError as compat_exc:
                    translated = _translate_prefer_states_refusal(compat_exc, compat_args)
                    if translated is not compat_exc:
                        raise translated from compat_exc
                    raise
            translated = _translate_prefer_states_refusal(exc, args)
            if translated is not exc:
                raise translated from exc
            raise

    def _decode_claim_due_response(
        self,
        response: Any,
        include_record: bool,
        type: str,
    ) -> builtins.list[FlowRecord] | builtins.list[ClaimedFlow]:
        if include_record:
            return self._records(response)
        return ClaimedFlow.from_compact_rows(response, type=type)

    def claim_flows(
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

            >>> client.create("r-1", type="infer", partition_key="model-a")
            b'OK'
            >>> client.create("r-2", type="infer", partition_key="model-b")
            b'OK'
            >>> [job] = client.claim_flows(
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
            self.claim_due(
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

    def claim_jobs(self, *args: Any, **kwargs: Any) -> builtins.list[ClaimedFlow]:
        """Do what ``claim_flows`` does, under its older name. New code should call
        ``claim_flows``.

        Args:
            *args: The type, as for ``claim_flows``.
            **kwargs: The options of ``claim_flows``.

        Returns:
            A list of :class:`ClaimedFlow`, empty when nothing is due.

        Example:
            >>> client.enqueue("mail-3", type="email")
            b'OK'
            >>> [job.id for job in client.claim_jobs("email", worker="mailer-1")]
            ['mail-3']
        """
        return self.claim_flows(*args, **kwargs)

    def claim_flows_future(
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
    ) -> Future[builtins.list[ClaimedFlow]]:
        """Send a ``claim_flows`` and return at once, with a future for its answer.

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

        Returns:
            A future with a list of :class:`ClaimedFlow`, or the error of the claim.
            Cancelling the future does not take the request back.

        Raises:
            RuntimeError: The client's transport cannot send ahead, such as HTTP.

        Example:
            >>> upcoming = client.claim_flows_future("email", worker="mailer-1", block_ms=2_000)
            >>> client.enqueue("mail-4", type="email")
            b'OK'
            >>> [job.id for job in upcoming.result(timeout=5)]
            ['mail-4']
        """
        return cast(
            Future[builtins.list[ClaimedFlow]],
            self.claim_due_future(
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
            ),
        )

    def claim_jobs_future(self, *args: Any, **kwargs: Any) -> Future[builtins.list[ClaimedFlow]]:
        """Do what ``claim_flows_future`` does, under its older name. New code should call
        ``claim_flows_future``.

        Args:
            *args: The type, as for ``claim_flows_future``.
            **kwargs: The options of ``claim_flows_future``.

        Returns:
            A future with a list of :class:`ClaimedFlow`.

        Example:
            >>> client.enqueue("mail-5", type="email")
            b'OK'
            >>> len(client.claim_jobs_future("email", worker="mailer-1").result(timeout=5))
            1
        """
        return self.claim_flows_future(*args, **kwargs)

    def reclaim(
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
            >>> client.create("page-1", type="crawl", priority=1)
            b'OK'
            >>> client.create("page-2", type="crawl")
            b'OK'
            >>> lost = client.claim_flows("crawl", worker="w1", priority=1, lease_ms=9)
            >>> time.sleep(0.2)
            >>> [flow.id for flow in client.reclaim("crawl", worker="janitor", limit=10)]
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
        response = self._execute_claim_command(args)
        records = self._decode_claim_due_response(response, include_record, type)
        return fill_omitted_from(
            self.executor.execute_command,
            records,
            self.codec,
            payload=payload,
            payload_max_bytes=payload_max_bytes,
        )

    def extend_lease(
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

            >>> client.create("film-1", type="encode")
            b'OK'
            >>> [job] = client.claim_flows("encode", worker="gpu-1", lease_ms=30_000)
            >>> held = client.extend_lease(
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
        response = self.executor.execute_command(*args)
        return self._record_or_get(response, id, partition_key)

    def transition(
        self,
        id: str,
        *,
        from_state: str,
        to_state: str,
        lease_token: bytes,
        fencing_token: int,
        partition_key: str | bytes | None = None,
        payload: Any = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        drop_values: builtins.list[str] | None = None,
        override_values: builtins.list[str] | None = None,
        attributes_merge: dict[str, Any] | None = None,
        attributes_delete: builtins.list[str] | None = None,
        state_meta: dict[str, Any] | None = None,
        run_at_ms: int | None = None,
        now_ms: int | None = None,
        priority: int | None = None,
        return_record: bool = False,
    ) -> FlowRecord | bytes:
        """Move a claimed Flow to its next state and let go of it.

        This is how work goes through steps: an order from ``paid`` to ``packed`` to
        ``shipped``, each state worked by whoever claims it. To keep hold of the Flow
        through the next step use ``advance`` or ``step``. To move a Flow that waits and
        that nobody holds use ``signal``.

        Args:
            id: The Flow's id.
            from_state: The state it must be in now. For a Flow you claimed that is
                ``"running"``, not the state you claimed it from.
            to_state: The state it goes to. Not ``"running"``, and not an end: for those
                use ``complete``, ``fail`` or ``cancel``.
            lease_token: The token the claim gave you.
            fencing_token: The fencing token the claim gave you.
            partition_key: The Flow's partition: ``job.partition_key`` from the claim.
            payload: A new payload for the next step, run through the client's codec. The
                payload stays as it is when left out.
            values: Named values to store with the Flow in the same write, run through the
                client's codec.
            value_refs: Named values to add by reference (name to ``ref``), for values you
                stored with ``value_put``.
            drop_values: Names of values to take away.
            override_values: Names in ``values`` that may replace a value that is already
                there. Without it a name keeps its value and the call is refused.
            attributes_merge: Attributes to set. The others stay as they are.
            attributes_delete: Names of attributes to take away.
            state_meta: Facts about the state it goes to.
            run_at_ms: Not to be claimed in the new state before this time, in
                milliseconds since 1970.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            priority: A new priority, 0, 1 or 2.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.

        Raises:
            FlowWrongStateError: The Flow is not in ``from_state``.
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            Pack an order and leave it for whoever ships:

            >>> client.create("order-3", type="shop", state="paid")
            b'OK'
            >>> [job] = client.claim_flows("shop", state="paid", worker="packer-1")
            >>> client.transition(
            ...     job.id,
            ...     from_state="running",
            ...     to_state="packed",
            ...     lease_token=job.lease_token,
            ...     fencing_token=job.fencing_token,
            ...     partition_key=job.partition_key,
            ...     payload="box 12",
            ... )
            b'OK'
            >>> [flow] = client.claim_due("shop", state="packed", worker="shipper-1")
            >>> flow.payload
            b'box 12'
        """
        args = _transition_command_args(
            self.codec,
            id,
            from_state=from_state,
            to_state=to_state,
            lease_token=lease_token,
            fencing_token=fencing_token,
            partition_key=partition_key,
            payload=payload,
            values=values,
            value_refs=value_refs,
            drop_values=drop_values,
            override_values=override_values,
            attributes_merge=attributes_merge,
            attributes_delete=attributes_delete,
            state_meta=state_meta,
            run_at_ms=run_at_ms,
            now_ms=now_ms,
            priority=priority,
        )
        response = self.executor.execute_command(*args)
        if not return_record:
            return _flow_return(response)
        return self._record_or_get(response, id, partition_key)

    def step_continue(
        self,
        id: str,
        *,
        lease_token: bytes,
        from_state: str,
        to_state: str,
        fencing_token: int,
        lease_ms: int = 30_000,
        partition_key: str | bytes | None = None,
        payload: Any = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        drop_values: builtins.list[str] | None = None,
        override_values: builtins.list[str] | None = None,
        attributes_merge: dict[str, Any] | None = None,
        attributes_delete: builtins.list[str] | None = None,
        state_meta: dict[str, Any] | None = None,
        now_ms: int | None = None,
        worker: str | None = None,
        return_job: bool = False,
    ) -> FlowRecord | ClaimedFlow:
        """Move a Flow you hold to its next step and keep holding it. Deprecated.

        Use ``advance`` to move on, or ``step`` to run one piece of work, save its
        result and move on in one write. This older form needs every token by hand and
        warns with a ``DeprecationWarning``.

        Args:
            id: The Flow's id.
            lease_token: The token from the claim, or from the last step.
            from_state: The step it is at: the Flow's ``run_state``.
            to_state: The next step. After a crash the Flow waits there, so some worker
                must know how to go on from it.
            fencing_token: The fencing token from the claim, or from the last step.
            lease_ms: Hold it for this many milliseconds from now.
            partition_key: The Flow's partition: ``job.partition_key`` from the claim.
            payload: A new payload, run through the client's codec.
            values: Named values to store with the Flow in the same write, run through the
                client's codec.
            value_refs: Named values to add by reference (name to ``ref``), for values you
                stored with ``value_put``.
            drop_values: Names of values to take away.
            override_values: Names in ``values`` that may replace a value that is already
                there. Without it a name keeps its value and the call is refused.
            attributes_merge: Attributes to set. The others stay as they are.
            attributes_delete: Names of attributes to take away.
            state_meta: Facts about the step it goes to.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            worker: A new owner's name.
            return_job: ``True`` returns a small :class:`ClaimedFlow`, without
                ``run_state``, in place of the whole record.

        Returns:
            The Flow with **new tokens**. Use those from here on.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> import warnings
            >>> warnings.simplefilter("ignore", DeprecationWarning)
            >>> client.create("report-1", type="report", state="collect")
            b'OK'
            >>> [job] = client.claim_flows("report", worker="w1", include_state=True)
            >>> flow = client.step_continue(
            ...     job.id,
            ...     lease_token=job.lease_token,
            ...     fencing_token=job.fencing_token,
            ...     partition_key=job.partition_key,
            ...     from_state="collect",
            ...     to_state="render",
            ... )
            >>> flow.run_state
            'render'
        """
        warnings.warn(
            "step_continue() is deprecated; use advance(job, to_state=...) or "
            "step(job, name=..., run=..., to_state=...)",
            DeprecationWarning,
            stacklevel=2,
        )
        args = _step_continue_args(
            self.codec,
            id,
            lease_token=lease_token,
            from_state=from_state,
            to_state=to_state,
            fencing_token=fencing_token,
            lease_ms=lease_ms,
            partition_key=partition_key,
            payload=payload,
            values=values,
            value_refs=value_refs,
            drop_values=drop_values,
            override_values=override_values,
            attributes_merge=attributes_merge,
            attributes_delete=attributes_delete,
            state_meta=state_meta,
            now_ms=now_ms,
            worker=worker,
            return_job=return_job,
        )
        response = self.executor.execute_command(*args)
        if return_job:
            return ClaimedFlow.from_resp(response)
        return self._record_or_get(response, id, partition_key)

    def advance(
        self,
        job: ClaimedJob,
        *,
        to_state: str,
        lease_ms: int = 30_000,
        now_ms: int | None = None,
    ) -> ClaimedFlow:
        """Record that a claimed Flow reached its next step, and keep holding it.

        Use it for work of several steps that one worker does in a row. When the worker
        dies, the next one starts at the step that was reached, not at the beginning. To
        save what a step produced as well, use ``step``. To let any worker take the next
        step, use ``transition``.

        Args:
            job: The claim, with its ``run_state``: claim with ``include_state=True``, or
                with ``claim_due``. Afterwards use the claim this returns, not this one.
            to_state: The next step. After a crash the Flow waits there, so some worker
                must know how to go on from it.
            lease_ms: Hold it for this many milliseconds from now.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The claim with new tokens and the new ``run_state``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            RequestOutcomeUnknownError: The connection broke before the answer came, so
                the step may or may not be recorded. Drop the job: when its lease runs
                out, a new claim shows the step that was reached.

        Example:
            >>> client.create("report-2", type="report", state="collect")
            b'OK'
            >>> [job] = client.claim_flows("report", worker="w1", include_state=True)
            >>> job = client.advance(job, to_state="render")
            >>> job.run_state
            'render'
            >>> client.complete_jobs([job], result="report.pdf")
            [b'OK']
        """

        validate_claimed_job(job, to_state=to_state)
        from_state = cast(str, job.run_state)
        args = _step_continue_args(
            self.codec,
            job.id,
            lease_token=job.lease_token,
            from_state=from_state,
            to_state=to_state,
            fencing_token=job.fencing_token,
            lease_ms=lease_ms,
            partition_key=job.partition_key,
            payload=None,
            values=None,
            value_refs=None,
            drop_values=None,
            override_values=None,
            attributes_merge=None,
            attributes_delete=None,
            state_meta=None,
            now_ms=now_ms,
            worker=None,
            return_job=True,
        )
        try:
            response = self.executor.execute_command(*args)
        except RequestOutcomeUnknownError as exc:
            raise step_outcome_unknown(exc) from exc
        except FerricStoreError as exc:
            if durable_mutation_outcome_is_unknown(exc):
                raise step_outcome_unknown(exc) from exc
            raise
        except (TypeError, ValueError, OverflowError):
            raise
        except Exception as exc:
            raise step_outcome_unknown(exc) from exc
        try:
            return refreshed_claim(job, response, to_state=to_state)
        except Exception as exc:
            raise step_outcome_unknown(exc) from exc

    def step(
        self,
        job: ClaimedJob,
        *,
        name: str,
        run: Callable[[], Any],
        to_state: str,
        lease_ms: int = 30_000,
        now_ms: int | None = None,
    ) -> tuple[ClaimedFlow, Any]:
        """Run one step, save its result and move on, so that a restart does not repeat it.

        The result and the move are one write. When the worker dies after it, the next
        worker's ``step`` with the same name returns the saved result without calling
        ``run``. When it dies before, ``run`` is called again: give outside systems a
        stable provider idempotency key, such as the Flow's id and the step's name.

        Args:
            job: The claim, with its ``run_state``: claim with ``include_state=True``, or
                with ``claim_due``. Afterwards use the claim this returns.
            name: The step's name, unique in the Flow. It must remain stable across
                retries and releases of your program.
            run: Does the work and returns its result, which the client's codec must be
                able to encode.
            to_state: The step to go to with the result. After a crash the Flow waits
                there, so some worker must know how to go on from it.
            lease_ms: Hold the Flow for this many milliseconds, from the start of the
                step and again from its end. Choose longer than ``run`` takes.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            ``(job, result)``: the claim with new tokens, and the result after a round
            trip through the client's codec, the same on the first run and after a
            restart. The default codec returns ``bytes``.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            RequestOutcomeUnknownError: The connection broke before the answer came, so
                the step may or may not be saved. Drop the job and let a new claim
                continue it.

        Example:
            Charge a card once. The payment provider gets a key made from the order:

            >>> def charge():
            ...     return "charge-for-order-9"  # call the provider with key "order-9:charge"
            >>> client.create("order-9", type="checkout", state="new")
            b'OK'
            >>> [job] = client.claim_flows("checkout", worker="w1", include_state=True)
            >>> job, charge_id = client.step(
            ...     job, name="charge", run=charge, to_state="charged"
            ... )
            >>> job.run_state, charge_id
            ('charged', b'charge-for-order-9')
        """

        validate_claimed_job(job, to_state=to_state)
        from_state = cast(str, job.run_state)
        value_name = durable_step_value_name(name)
        if not callable(run):
            raise TypeError("run must be callable")

        current = self.extend_lease(
            job.id,
            job.lease_token,
            fencing_token=job.fencing_token,
            lease_ms=lease_ms,
            partition_key=job.partition_key,
            now_ms=now_ms,
        )
        validate_step_preflight(job, current)
        committed_ref = value_ref(current, value_name)
        if committed_ref is not None:
            if current.run_state != to_state:
                raise FerricStoreError("committed durable step did not reach its target state")
            response = self.executor.execute_command(*flow_value_mget_args([committed_ref]))
            stored = require_batch_items(
                response,
                1,
                operation="FLOW.VALUE.MGET durable step result",
            )
            return claimed_from_record(current, job), decode_committed_result(self.codec, stored[0])

        result = run()
        if inspect.isawaitable(result):
            close = getattr(result, "close", None)
            if callable(close):
                close()
            raise TypeError("sync step() run closure must not return an awaitable")
        encoded_result, stored_result = encode_step_result(self.codec, result)

        args = _step_continue_args(
            self.codec,
            job.id,
            lease_token=job.lease_token,
            from_state=from_state,
            to_state=to_state,
            fencing_token=job.fencing_token,
            lease_ms=lease_ms,
            partition_key=job.partition_key,
            payload=None,
            values=None,
            value_refs=None,
            drop_values=None,
            override_values=None,
            attributes_merge=None,
            attributes_delete=None,
            state_meta=None,
            now_ms=now_ms,
            worker=None,
            return_job=True,
        )
        args.extend(["VALUE", value_name, encoded_result])
        try:
            response = self.executor.execute_command(*args)
        except RequestOutcomeUnknownError as exc:
            raise step_outcome_unknown(exc) from exc
        except FerricStoreError as exc:
            if durable_mutation_outcome_is_unknown(exc):
                raise step_outcome_unknown(exc) from exc
            raise
        except (TypeError, ValueError, OverflowError):
            raise
        except Exception as exc:
            raise step_outcome_unknown(exc) from exc
        try:
            refreshed = refreshed_claim(job, response, to_state=to_state)
        except Exception as exc:
            raise step_outcome_unknown(exc) from exc
        return refreshed, stored_result

    def complete_many(
        self,
        partition_key: str | bytes | None,
        items: Sequence[ClaimedFlow | FencedItem],
        *,
        result: Any = None,
        payload: Any = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        drop_values: builtins.list[str] | None = None,
        override_values: builtins.list[str] | None = None,
        attributes_merge: dict[str, Any] | None = None,
        attributes_delete: builtins.list[str] | None = None,
        state_meta: dict[str, Any] | None = None,
        ttl_ms: int | None = None,
        now_ms: int | None = None,
        independent: bool | None = None,
        return_ok_on_success: bool = False,
    ) -> builtins.list[FlowRecord] | Any:
        """Say that many claimed Flows are done, in one request, with the same result.

        ``complete_jobs`` does the same and works out the partition itself. For a
        different result for each Flow use ``complete_job_results``.

        Args:
            partition_key: The partition all of them are in, or ``None`` to use each
                item's own.
            items: The claims. With ``None`` as partition each one needs its
                ``partition_key``, which claims have.
            result: What came out, the same for all, run through the client's codec.
            payload: A new payload for all of them.
            values: Named values to store with the Flow in the same write, run through the
                client's codec.
            value_refs: Named values to add by reference (name to ``ref``), for values you
                stored with ``value_put``.
            drop_values: Names of values to take away.
            override_values: Names in ``values`` that may replace a value that is already
                there. Without it a name keeps its value and the call is refused.
            attributes_merge: Attributes to set. The others stay as they are.
            attributes_delete: Names of attributes to take away.
            state_meta: Facts about the state they end in.
            ttl_ms: Keep them for this many milliseconds from now, in place of their
                retention.
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.
            independent: ``True`` decides each Flow on its own, so one refusal does not
                stop the others.
            return_ok_on_success: With ``independent=True``, return ``b"OK"`` in place of
                a list when all of them worked.

        Returns:
            ``b"OK"`` when the whole batch was accepted. With ``independent=True`` a list in
            the order of ``items``: ``b"OK"``, or ``[b"error", reason]`` for a
            refused one.
            ``[]`` when ``items`` is empty.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            ValueError: An item's partition is not ``partition_key``, or is missing.

        Example:
            >>> from ferricstore import CreateItem
            >>> batch = [CreateItem("sms-1"), CreateItem("sms-2")]
            >>> client.create_many("acme", batch, type="sms")
            b'OK'
            >>> jobs = client.claim_flows("sms", worker="w1", partition_key="acme", limit=2)
            >>> client.complete_many("acme", jobs, result="sent")
            b'OK'
        """
        if not items:
            return []

        args = _complete_many_args(
            self.codec,
            partition_key,
            items,
            result=result,
            payload=payload,
            values=values,
            value_refs=value_refs,
            drop_values=drop_values,
            override_values=override_values,
            attributes_merge=attributes_merge,
            attributes_delete=attributes_delete,
            state_meta=state_meta,
            ttl_ms=ttl_ms,
            now_ms=now_ms,
            independent=independent,
            return_ok_on_success=return_ok_on_success,
        )
        return self._records_or_response(self.executor.execute_command(*args))

    def complete_jobs(
        self,
        jobs: builtins.list[ClaimedFlow],
        *,
        result: Any = None,
        payload: Any = None,
        ttl_ms: int | None = None,
        now_ms: int | None = None,
        independent: bool | None = True,
        return_ok_on_success: bool = False,
    ) -> builtins.list[FlowRecord] | Any:
        """Say that a batch of claimed Flows is done, each decided on its own.

        This is the usual way for a worker that claims in batches to finish one.

        Args:
            jobs: The claims, from one or from many partitions.
            result: What came out, the same for all, run through the client's codec.
            payload: A new payload for all of them.
            ttl_ms: Keep them for this many milliseconds from now, in place of their
                retention.
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.
            independent: ``False`` refuses all Flows that share a partition with a refused
                one.
            return_ok_on_success: Return ``b"OK"`` in place of a list when all of them
                worked.

        Returns:
            A list in the order of ``jobs``: ``b"OK"``, or ``[b"error",
            reason]`` for one that was refused, for example because its lease ran out. A
            refused one does not raise. ``[]`` when ``jobs`` is empty.

        Example:
            >>> from ferricstore import CreateItem
            >>> client.enqueue_many([CreateItem("sms-3"), CreateItem("sms-4")], type="sms")
            [b'OK', b'OK']
            >>> jobs = client.claim_flows("sms", worker="w1", limit=2)
            >>> client.complete_jobs(jobs, result="sent", return_ok_on_success=True)
            b'OK'
        """
        if not jobs:
            return []

        first_partition = jobs[0].partition_key
        partition_key = (
            first_partition
            if first_partition is not None
            and all(job.partition_key == first_partition for job in jobs)
            else None
        )
        return self.complete_many(
            partition_key,
            jobs,
            result=result,
            payload=payload,
            ttl_ms=ttl_ms,
            now_ms=now_ms,
            independent=independent,
            return_ok_on_success=return_ok_on_success,
        )

    def _complete_jobs_args(
        self,
        jobs: builtins.list[ClaimedFlow],
        *,
        result: Any = None,
        payload: Any = None,
        ttl_ms: int | None = None,
        now_ms: int | None = None,
        independent: bool | None = True,
    ) -> builtins.list[Any]:
        return _complete_jobs_command_args(
            self.codec,
            jobs,
            result=result,
            payload=payload,
            ttl_ms=ttl_ms,
            now_ms=now_ms,
            independent=independent,
        )

    def complete_flows_and_claim_flows(
        self,
        jobs: builtins.list[ClaimedFlow],
        *,
        result: Any = None,
        payload: Any = None,
        ttl_ms: int | None = None,
        now_ms: int | None = None,
        independent: bool | None = True,
        type: str,
        state: str | None = None,
        states: builtins.list[str] | None = None,
        worker: str,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        lease_ms: int = 30_000,
        limit: int = 100,
        priority: int | None = None,
        claim_now_ms: int | None = None,
        block_ms: int | None = None,
        reclaim_expired: bool | None = None,
        reclaim_ratio: int | None = None,
        prefer_partitions: Sequence[str | bytes] | None = None,
        prefer_states: Sequence[str] | None = None,
        prefer_window_ms: int | None = None,
        include_state: bool = False,
        include_attributes: bool = True,
    ) -> builtins.list[ClaimedFlow]:
        """Finish the last batch and claim the next one in one turn.

        A busy worker saves a round trip for every batch. When one Flow cannot be
        completed the claim still runs.

        Args:
            jobs: The claims to complete. When empty, this only claims.
            result: What came out, the same for all, run through the client's codec.
            payload: A new payload for all of them.
            ttl_ms: Keep the finished Flows for this many milliseconds from now, in
                place of their retention.
            now_ms: The time to use as "now" for completing, in milliseconds since 1970.
                Set it in tests only.
            independent: ``False`` refuses all Flows that share a partition with a refused
                one.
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
            claim_now_ms: The time to use as "now" for claiming. Set it in tests only.
            block_ms: When nothing is due, wait up to this many milliseconds for
                something. ``0`` waits without end.
            reclaim_expired: Whether to take Flows whose lease ran out as well.
            reclaim_ratio: How much of ``limit`` goes to those first, in percent.
            prefer_partitions: Partitions to take from first, best first, up to 16.
                Needs ferricstore2 0.2.12 or newer.
            prefer_states: States to take from first, best first, up to 16. With both
                lists, partitions count first and their lengths multiplied may be at most 64.
                Needs ferricstore2 0.2.18 or newer.
            prefer_window_ms: How long a Flow may be passed over for a preferred one.
            include_state: ``True`` fills ``run_state``, the state each Flow was claimed
                from. ``advance`` and ``step`` need it.
            include_attributes: ``False`` leaves the attributes out, to save bytes.

        Returns:
            The new claims, empty when nothing is due.

        Raises:
            FerricStoreError: A Flow could not be completed. Its ``results`` say what became
                of each, and its ``claimed`` has the new claims: do not lose them.

        Example:
            >>> from ferricstore import CreateItem
            >>> client.enqueue_many([CreateItem("sms-5"), CreateItem("sms-6")], type="sms")
            [b'OK', b'OK']
            >>> jobs = client.claim_flows("sms", worker="w1", limit=1)
            >>> jobs = client.complete_flows_and_claim_flows(
            ...     jobs, type="sms", worker="w1", limit=1
            ... )
            >>> len(jobs)
            1
        """
        if not jobs:
            return self.claim_flows(
                type,
                state=state,
                states=states,
                worker=worker,
                partition_key=partition_key,
                partition_keys=partition_keys,
                lease_ms=lease_ms,
                limit=limit,
                priority=priority,
                now_ms=claim_now_ms,
                block_ms=block_ms,
                reclaim_expired=reclaim_expired,
                reclaim_ratio=reclaim_ratio,
                prefer_partitions=prefer_partitions,
                prefer_states=prefer_states,
                prefer_window_ms=prefer_window_ms,
                include_state=include_state,
                include_attributes=include_attributes,
            )

        complete_args = self._complete_jobs_args(
            jobs,
            result=result,
            payload=payload,
            ttl_ms=ttl_ms,
            now_ms=now_ms,
            independent=independent,
        )
        claim_args = self._claim_due_args(
            type,
            state=state,
            states=states,
            worker=worker,
            partition_key=partition_key,
            partition_keys=partition_keys,
            lease_ms=lease_ms,
            limit=limit,
            priority=priority,
            now_ms=claim_now_ms,
            block_ms=block_ms,
            reclaim_expired=reclaim_expired,
            reclaim_ratio=reclaim_ratio,
            prefer_partitions=prefer_partitions,
            prefer_states=prefer_states,
            prefer_window_ms=prefer_window_ms,
            include_record=False,
            include_state=include_state,
            include_attributes=include_attributes,
        )
        try:
            answers = self._execute_command_batch([tuple(complete_args), tuple(claim_args)])
        except FerricStoreError as error:
            translated = _translate_prefer_states_refusal(error, claim_args)
            if translated is not error:
                raise translated from error
            answers = refused_batch_results(error, 2)
        if len(answers) == 2 and isinstance(answers[1], FerricStoreError):
            translated = _translate_prefer_states_refusal(answers[1], claim_args)
            if translated is not answers[1]:
                answers = [answers[0], translated]
        return claims_after_completion(
            answers,
            len(jobs),
            lambda claim: cast(
                builtins.list[ClaimedFlow],
                self._decode_claim_due_response(claim, False, type),
            ),
        )

    def complete_jobs_and_claim_jobs(self, *args: Any, **kwargs: Any) -> builtins.list[ClaimedFlow]:
        """Do what ``complete_flows_and_claim_flows`` does, under its older name. New code
        should call that one.

        Args:
            *args: The claims to complete, as for ``complete_flows_and_claim_flows``.
            **kwargs: The options of ``complete_flows_and_claim_flows``.

        Returns:
            The new claims, empty when nothing is due.

        Example:
            >>> client.enqueue("sms-7", type="sms")
            b'OK'
            >>> jobs = client.complete_jobs_and_claim_jobs([], type="sms", worker="w1")
            >>> [job.id for job in jobs]
            ['sms-7']
        """
        return self.complete_flows_and_claim_flows(*args, **kwargs)

    def submit_complete_flows_and_claim_flows(
        self,
        jobs: builtins.list[ClaimedFlow],
        *,
        result: Any = None,
        payload: Any = None,
        ttl_ms: int | None = None,
        now_ms: int | None = None,
        independent: bool | None = True,
        type: str,
        state: str | None = None,
        states: builtins.list[str] | None = None,
        worker: str,
        partition_key: str | bytes | None = None,
        partition_keys: Sequence[str | bytes] | None = None,
        lease_ms: int = 30_000,
        limit: int = 100,
        priority: int | None = None,
        claim_now_ms: int | None = None,
        block_ms: int | None = None,
        reclaim_expired: bool | None = None,
        reclaim_ratio: int | None = None,
        prefer_partitions: Sequence[str | bytes] | None = None,
        prefer_states: Sequence[str] | None = None,
        prefer_window_ms: int | None = None,
        include_state: bool = False,
        include_attributes: bool = True,
    ) -> tuple[Future[int], Future[builtins.list[ClaimedFlow]]] | None:
        """Send the end of this batch and the claim of the next, and return at once.

        It is ``complete_flows_and_claim_flows`` with futures, for a worker that starts
        the next batch while the answer is on its way.

        Args:
            jobs: The claims to complete.
            result: What came out, the same for all, run through the client's codec.
            payload: A new payload for all of them.
            ttl_ms: Keep the finished Flows for this many milliseconds from now, in
                place of their retention.
            now_ms: The time to use as "now" for completing. Set it in tests only.
            independent: ``False`` refuses all Flows that share a partition with a refused
                one.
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
            claim_now_ms: The time to use as "now" for claiming. Set it in tests only.
            block_ms: When nothing is due, wait up to this many milliseconds for
                something. ``0`` waits without end.
            reclaim_expired: Whether to take Flows whose lease ran out as well.
            reclaim_ratio: How much of ``limit`` goes to those first, in percent.
            prefer_partitions: Partitions to take from first, best first, up to 16.
                Needs ferricstore2 0.2.12 or newer.
            prefer_states: States to take from first, best first, up to 16. With both
                lists, partitions count first and their lengths multiplied may be at most 64.
                Needs ferricstore2 0.2.18 or newer.
            prefer_window_ms: How long a Flow may be passed over for a preferred one.
            include_state: ``True`` fills ``run_state``, the state each Flow was claimed
                from. ``advance`` and ``step`` need it.
            include_attributes: ``False`` leaves the attributes out, to save bytes.

        Returns:
            Two futures: how many Flows were sent to be completed, and the new claims.
            ``None`` when ``jobs`` is empty or the transport cannot send ahead: call
            ``complete_flows_and_claim_flows`` then.

        Example:
            >>> client.enqueue("sms-8", type="sms")
            b'OK'
            >>> jobs = client.claim_flows("sms", worker="w1")
            >>> completed, upcoming = client.submit_complete_flows_and_claim_flows(
            ...     jobs, type="sms", worker="w1"
            ... )
            >>> completed.result(timeout=5), upcoming.result(timeout=5)
            (1, [])
        """
        submit_commands = getattr(self.executor, "submit_commands", None)
        if not callable(submit_commands) or not jobs:
            return None

        complete_args = self._complete_jobs_args(
            jobs,
            result=result,
            payload=payload,
            ttl_ms=ttl_ms,
            now_ms=now_ms,
            independent=independent,
        )
        claim_args = self._claim_due_args(
            type,
            state=state,
            states=states,
            worker=worker,
            partition_key=partition_key,
            partition_keys=partition_keys,
            lease_ms=lease_ms,
            limit=limit,
            priority=priority,
            now_ms=claim_now_ms,
            block_ms=block_ms,
            reclaim_expired=reclaim_expired,
            reclaim_ratio=reclaim_ratio,
            prefer_partitions=prefer_partitions,
            prefer_states=prefer_states,
            prefer_window_ms=prefer_window_ms,
            include_record=False,
            include_state=include_state,
            include_attributes=include_attributes,
        )
        source_complete, source_claim = submit_commands([tuple(complete_args), tuple(claim_args)])
        complete_future: Future[int] = Future()
        claim_future: Future[builtins.list[ClaimedFlow]] = Future()
        complete_future.set_running_or_notify_cancel()
        claim_future.set_running_or_notify_cancel()

        def complete_done(source: Future[Any]) -> None:
            if complete_future.cancelled():
                return
            try:
                validate_many_result(
                    source.result(),
                    len(jobs),
                    operation="FLOW.COMPLETE_MANY",
                )
                value = len(jobs)
            except Exception as exc:
                mapped = map_exception(exc)
                try_set_future_exception(
                    complete_future,
                    mapped if mapped is not exc else exc,
                )
            else:
                try_set_future_result(complete_future, value)

        def claim_done(source: Future[Any]) -> None:
            if claim_future.cancelled():
                return
            try:
                value = cast(
                    builtins.list[ClaimedFlow],
                    self._decode_claim_due_response(source.result(), False, type),
                )
            except Exception as exc:
                mapped = map_exception(exc)
                error = mapped if mapped is not exc else exc
                if isinstance(error, FerricStoreError):
                    error = _translate_prefer_states_refusal(error, claim_args)
                try_set_future_exception(claim_future, error)
            else:
                try_set_future_result(claim_future, value)

        source_complete.add_done_callback(complete_done)
        source_claim.add_done_callback(claim_done)
        return complete_future, claim_future

    def submit_complete_jobs_and_claim_jobs(
        self, *args: Any, **kwargs: Any
    ) -> tuple[Future[int], Future[builtins.list[ClaimedFlow]]] | None:
        """Do what ``submit_complete_flows_and_claim_flows`` does, under its older name.
        New code should call that one.

        Args:
            *args: The claims to complete.
            **kwargs: The options of ``submit_complete_flows_and_claim_flows``.

        Returns:
            Two futures, or ``None`` when nothing can be sent ahead.

        Example:
            >>> client.submit_complete_jobs_and_claim_jobs([], type="sms", worker="w1") is None
            True
        """
        return self.submit_complete_flows_and_claim_flows(*args, **kwargs)

    def _execute_command_batch(
        self, commands: builtins.list[tuple[Any, ...]]
    ) -> builtins.list[Any]:
        execute_batch = getattr(self.executor, "execute_batch", None)
        if callable(execute_batch):
            try:
                return require_batch_items(
                    execute_batch(commands),
                    len(commands),
                    operation="executor batch",
                )
            except Exception as exc:
                mapped = map_exception(exc)
                if mapped is exc:
                    raise
                raise mapped from exc

        with self.pipeline() as pipe:
            for command in commands:
                pipe.command(*command)
            return pipe.execute()
