"""Giving claimed Flows back."""

from __future__ import annotations

import builtins
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any

from ferricstore.client_helpers import _flow_return
from ferricstore.client_state import _ClientMixinBase
from ferricstore.flow_release import release_command_args, release_many_args
from ferricstore.types import ClaimedFlow, FencedItem, FlowRecord


class _ClientReleasesMixin(_ClientMixinBase):
    """Methods of :class:`FlowClient` that hand claimed Flows back."""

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
        """Hand a claimed Flow back without spending an attempt.

        Use it when nothing went wrong with the work and *this worker* cannot do it now:
        it is shutting down, or the account it needs is at its rate limit. The Flow goes
        back to the state it was claimed from. After 100 releases (``max_releases`` of
        the type's policy) a further one counts as a retry, so that a Flow nobody can do
        does not go round for ever. Needs ferricstore2 0.2.11 or newer.

        Args:
            id: The Flow's id.
            lease_token: The token the claim gave you.
            fencing_token: The fencing token the claim gave you.
            partition_key: The Flow's partition: ``job.partition_key`` from the claim.
            run_at_ms: Not to be claimed before this time, in milliseconds since 1970.
                At once when left out.
            reason: Why, in 1 to 64 bytes of text. Kept in the history.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.
            return_record: ``True`` returns the Flow as it now is, at the cost of one more
                read on most servers.

        Returns:
            ``b"OK"``, or the :class:`FlowRecord` with ``return_record=True``.
            A second release with the same tokens answers the same, so a worker that is
            stopping can send it twice.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FerricStoreError: The server does not know this command.

        Example:
            >>> client.create("video-1", type="render")
            b'OK'
            >>> [job] = client.claim_flows("render", worker="gpu-1")
            >>> client.release(
            ...     job.id,
            ...     lease_token=job.lease_token,
            ...     fencing_token=job.fencing_token,
            ...     partition_key=job.partition_key,
            ...     reason="shutting down",
            ... )
            b'OK'
            >>> flow = client.get("video-1")
            >>> flow.state, flow.releases
            ('queued', 1)
        """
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
        items: Sequence[ClaimedFlow | FencedItem],
        *,
        run_at_ms: int | None = None,
        reason: str | None = None,
        now_ms: int | None = None,
        independent: bool | None = None,
    ) -> builtins.list[FlowRecord] | Any:
        """Hand many claimed Flows back in one request, without spending attempts.

        This is what a worker does with the rest of its batch when it is told to stop.
        Needs ferricstore2 0.2.11 or newer.

        Args:
            partition_key: The partition all of them are in, or ``None`` to use each
                item's own.
            items: The claims.
            run_at_ms: Not to be claimed before this time, in milliseconds since 1970.
            reason: Why, in 1 to 64 bytes of text, the same for all.
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.
            independent: ``True`` decides each Flow on its own, so one refusal does not
                stop the others.

        Returns:
            ``b"OK"`` when the whole batch was accepted. With ``independent=True`` a list in
            the order of ``items``: ``b"OK"``, or ``[b"error", reason]`` for a
            refused one.
            ``[]`` when ``items`` is empty.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.

        Example:
            >>> from ferricstore import CreateItem
            >>> client.enqueue_many([CreateItem("video-2"), CreateItem("video-3")], type="render")
            [b'OK', b'OK']
            >>> jobs = client.claim_flows("render", worker="gpu-1", limit=2)
            >>> client.release_many(None, jobs, reason="shutting down")
            b'OK'
        """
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
