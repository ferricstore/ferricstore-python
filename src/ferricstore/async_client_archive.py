"""S3 Flow archive methods for :class:`AsyncFlowClient` (ferricstore2 ADR-068)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

from ferricstore.archive_types import (
    DEFAULT_ARCHIVE_ERASE_TIMEOUT_S,
    ArchivedFlow,
    ArchivedFlowSummary,
    ArchiveEraseResult,
    ArchiveListPage,
    ArchiveStatus,
    archive_erase_args,
    archive_get_args,
    archive_list_args,
    archive_restore_args,
    archive_status_args,
    translate_archive_error,
    validate_archive_timeout,
)
from ferricstore.async_client_state import _AsyncClientMixinBase
from ferricstore.command_waits import command_timeout_override
from ferricstore.errors import FerricStoreError
from ferricstore.types import PartitionKey


class _AsyncClientArchiveMixin(_AsyncClientMixinBase):
    """Methods of :class:`AsyncFlowClient` for S3 Flow archive operations."""

    async def _execute_archive_command(
        self,
        args: list[Any],
        *,
        timeout: float | None = None,
        classify_restore: bool = False,
    ) -> Any:
        validated_timeout = validate_archive_timeout(timeout)
        try:
            if validated_timeout is not None:
                with command_timeout_override(validated_timeout):
                    return await self.executor.execute_command(*args)
            return await self.executor.execute_command(*args)
        except FerricStoreError as exc:
            translated = translate_archive_error(exc, classify_restore=classify_restore)
            if translated is not exc:
                raise translated from exc
            raise

    async def archive_status(self, *, objects: bool = False) -> ArchiveStatus:
        """Inspect S3 Flow archive configuration, per-class counts, backlog and last error.

        Requires ferricstore2 0.2.18 or newer. Routes to the cluster leader.

        Args:
            objects: ``True`` to include readable bucket object names (two per pack) for
                operator verification after backups or restores.

        Returns:
            An :class:`ArchiveStatus`.

        Raises:
            FerricStoreError: The server is older than ferricstore2 0.2.18 or refused the
                command.

        Example:
            >>> status = await client.archive_status()
            >>> isinstance(status.configured, bool)
            True
        """
        args = archive_status_args(objects=objects)
        return ArchiveStatus.from_resp(await self._execute_archive_command(args))

    async def archive_get(
        self,
        flow_id: str,
        *,
        partition_key: PartitionKey | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        history: int = 0,
        max_bytes: int | None = None,
        timeout: float | None = None,
    ) -> ArchivedFlow | None:
        """Read one finished Flow from the S3 archive.

        ``get`` never falls back to the archive; call ``archive_get`` explicitly when a
        Flow may have aged past retention. Errors from the bucket or server are always
        raised and never turned into ``None``.

        Requires ferricstore2 0.2.18 or newer.

        Args:
            flow_id: The Flow id to read.
            partition_key: The partition key the Flow was created with, or ``None`` for a
                Flow created without one.
            from_ms: Only consider runs that finished at or after this timestamp (ms).
            to_ms: Only consider runs that finished at or before this timestamp (ms).
            history: Number of most recent history events to include (0..10,000).
            max_bytes: Omit payload, result, error or named values larger than this many
                bytes (their sizes remain reported on ``record``).
            timeout: Optional per-request timeout override in seconds.

        Returns:
            An :class:`ArchivedFlow` decoded with the client's codec, or ``None`` when no
            pack contains the Flow.

        Raises:
            ValueError: An argument is invalid or ``from_ms > to_ms``.
            FerricStoreError: The server is older than ferricstore2 0.2.18, the bucket
                failed, or a candidate pack is unreadable.

        Example:
            ::

                archived = await client.archive_get(
                    "invoice-7", partition_key="acme", history=10
                )
                if archived is not None:
                    print(archived.state, archived.payload, archived.archive.pack)
        """
        args = archive_get_args(
            flow_id,
            partition_key=partition_key,
            from_ms=from_ms,
            to_ms=to_ms,
            history=history,
            max_bytes=max_bytes,
        )
        raw = await self._execute_archive_command(args, timeout=timeout)
        if raw is None:
            return None
        return ArchivedFlow.from_resp(raw, codec=self.codec)

    async def archive_list(
        self,
        flow_type: str,
        *,
        partition_key: PartitionKey | None = None,
        state: str | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> ArchiveListPage:
        """List one page of archived Flows of a type, newest pack first.

        Keep calling with ``cursor=page.cursor`` until ``page.cursor is None`` — even when
        ``page.flows`` is empty — because each call scans at most 64 packs. Or use
        :meth:`aiter_archive_list` to page and deduplicate automatically.

        Requires ferricstore2 0.2.18 or newer.

        Args:
            flow_type: The Flow type to list.
            partition_key: Optional partition key filter.
            state: Optional terminal state filter (such as ``"completed"`` or ``"failed"``).
            from_ms: Only Flows that finished at or after this timestamp (ms).
            to_ms: Only Flows that finished at or before this timestamp (ms).
            limit: Maximum summaries per page (1..1,000; server default is 100).
            cursor: Opaque cursor from a previous :class:`ArchiveListPage`.

        Returns:
            An :class:`ArchiveListPage`.

        Raises:
            ValueError: An argument is invalid or ``from_ms > to_ms``.
            FerricStoreError: The server is older than ferricstore2 0.2.18 or refused the
                command.

        Example:
            ::

                page = await client.archive_list("invoice", partition_key="acme", limit=50)
                for summary in page.flows:
                    print(summary.id, summary.state, summary.pack)
        """
        args = archive_list_args(
            flow_type,
            partition_key=partition_key,
            state=state,
            from_ms=from_ms,
            to_ms=to_ms,
            limit=limit,
            cursor=cursor,
        )
        return ArchiveListPage.from_resp(await self._execute_archive_command(args))

    async def aiter_archive_list(
        self,
        flow_type: str,
        *,
        partition_key: PartitionKey | None = None,
        state: str | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> AsyncIterator[ArchivedFlowSummary]:
        """Async iterate across all archived Flows of a type, paging and deduplicating.

        Continues paging until ``cursor is None`` (including across empty intermediate
        pages) and skips duplicate ``(partition_key, id, version)`` entries.

        Requires ferricstore2 0.2.18 or newer.

        Args:
            flow_type: The Flow type to list.
            partition_key: Optional partition key filter.
            state: Optional terminal state filter.
            from_ms: Only Flows that finished at or after this timestamp (ms).
            to_ms: Only Flows that finished at or before this timestamp (ms).
            limit: Optional page size per server request (1..1,000).
            cursor: Optional starting cursor.

        Yields:
            Unique :class:`ArchivedFlowSummary` entries in archive order.

        Raises:
            ValueError: An argument is invalid or ``from_ms > to_ms``.
            FerricStoreError: The server is older than ferricstore2 0.2.18 or a page read
                failed.

        Example:
            ::

                async for flow in client.aiter_archive_list("invoice", partition_key="acme"):
                    print(flow.id, flow.finished_at_ms)
        """
        archive_list_args(
            flow_type,
            partition_key=partition_key,
            state=state,
            from_ms=from_ms,
            to_ms=to_ms,
            limit=limit,
            cursor=cursor,
        )
        seen: set[tuple[PartitionKey | None, str, int]] = set()
        next_cursor = cursor
        while True:
            page = await self.archive_list(
                flow_type,
                partition_key=partition_key,
                state=state,
                from_ms=from_ms,
                to_ms=to_ms,
                limit=limit,
                cursor=next_cursor,
            )
            for item in page.flows:
                key = (item.partition_key, item.id, item.version)
                if key in seen:
                    continue
                seen.add(key)
                yield item
            if page.cursor is None:
                return
            next_cursor = page.cursor

    async def archive_restore(
        self,
        flow_id: str,
        *,
        partition_key: PartitionKey | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        retention_ttl_ms: int | None = None,
        timeout: float | None = None,
    ) -> ArchivedFlow:
        """Restore one archived Flow back onto the live node for querying or rewinding.

        The Flow stays in the archive too. Requires ferricstore2 0.2.18 or newer and routes
        to the leader of the Flow's shard.

        Args:
            flow_id: The Flow id to restore.
            partition_key: The partition key the Flow was created with, or ``None``.
            from_ms: Only consider runs that finished at or after this timestamp (ms).
            to_ms: Only consider runs that finished at or before this timestamp (ms).
            retention_ttl_ms: How long the restored Flow stays on the node, in ms.
            timeout: Optional per-request timeout override in seconds.

        Returns:
            The restored :class:`ArchivedFlow` (decoded record plus archive location).

        Raises:
            FlowAlreadyExistsError: The node already holds a Flow with this id.
            FlowNotFoundError: No archived pack contains a matching Flow.
            OverloadedError: The node is short of memory or disk (``retryable=True``).
            FerricStoreError: A later run is in an unreadable or deleted pack, a shared
                value reference conflicts, the Flow exceeds single-change size limits, or
                the server is older than ferricstore2 0.2.18.

        Example:
            ::

                restored = await client.archive_restore(
                    "invoice-7", partition_key="acme", retention_ttl_ms=86_400_000
                )
                live = await client.get(restored.id, partition_key="acme")
        """
        args = archive_restore_args(
            flow_id,
            partition_key=partition_key,
            from_ms=from_ms,
            to_ms=to_ms,
            retention_ttl_ms=retention_ttl_ms,
        )
        raw = await self._execute_archive_command(args, timeout=timeout, classify_restore=True)
        return ArchivedFlow.from_resp(raw, codec=self.codec)

    async def archive_erase(
        self,
        flow_id: str,
        *,
        partition_key: PartitionKey | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        timeout: float | None = DEFAULT_ARCHIVE_ERASE_TIMEOUT_S,
    ) -> ArchiveEraseResult:
        """Permanently erase a Flow from every archive pack (irreversible).

        Pack rewriting takes longer than ordinary commands, so ``timeout`` defaults to
        60 seconds. Never silently retries: an error or timeout means some packs may still
        contain the Flow, so call ``archive_erase`` again once the cause is resolved.

        Requires ferricstore2 0.2.18 or newer and routes to the leader of the Flow's shard.

        Args:
            flow_id: The Flow id to erase permanently.
            partition_key: The partition key the Flow was created with, or ``None``.
            from_ms: Only erase runs that finished at or after this timestamp (ms).
            to_ms: Only erase runs that finished at or before this timestamp (ms).
            timeout: Per-request timeout in seconds. Defaults to ``60.0``.

        Returns:
            An :class:`ArchiveEraseResult` reporting erased ``flows``, rewritten ``packs``,
            and whether the live node still holds a ``"finished"`` or ``"running"`` copy.

        Raises:
            ValueError: An argument is invalid or ``from_ms > to_ms``.
            FerricStoreError: Some packs could not be rewritten or scanned, the server is
                busy, or the server is older than ferricstore2 0.2.18.

        Example:
            ::

                erased = await client.archive_erase("invoice-7", partition_key="acme")
                print(erased.flows, erased.packs, erased.node)
        """
        args = archive_erase_args(
            flow_id,
            partition_key=partition_key,
            from_ms=from_ms,
            to_ms=to_ms,
        )
        raw = await self._execute_archive_command(args, timeout=timeout)
        return ArchiveEraseResult.from_resp(raw)


__all__ = ["_AsyncClientArchiveMixin"]
