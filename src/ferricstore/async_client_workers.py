"""Worker pool heartbeat, leave and membership commands for :class:`AsyncFlowClient`."""

from __future__ import annotations

from collections.abc import Sequence

from ferricstore.async_client_state import _AsyncClientMixinBase
from ferricstore.errors import FerricStoreError
from ferricstore.types import PartitionKey
from ferricstore.worker_heartbeat import (
    WorkerHeartbeatResult,
    WorkerPoolList,
    list_workers_args,
    translate_worker_heartbeat_error,
    worker_heartbeat_args,
    worker_leave_args,
)


class _AsyncClientWorkersMixin(_AsyncClientMixinBase):
    """Methods of :class:`AsyncFlowClient` for worker pool heartbeats and membership (ADR-067)."""

    async def worker_heartbeat(
        self,
        pool: str,
        worker: str,
        partition_keys: Sequence[PartitionKey],
        *,
        ttl_ms: int | None = None,
    ) -> WorkerHeartbeatResult:
        """Report that a worker is alive and learn which partitions to prefer.

        Workers of the same ``pool`` share ``partition_keys`` by rendezvous hashing on the
        server. Repeat every ``ttl_ms / 3``; when a worker leaves or expires, its
        partitions move to the remaining workers. Needs ferricstore2 0.2.18 or newer.

        Args:
            pool: Name of the worker pool (1..256 UTF-8 bytes), typically the Flow type.
            worker: Unique worker name within the pool (1..256 UTF-8 bytes).
            partition_keys: Non-empty sequence of 1..1,024 partition keys (1..256 bytes
                each) that this worker can serve.
            ttl_ms: How long this worker counts as live without another heartbeat, in
                milliseconds (1,000..600,000). Defaults to 30,000 on the server.

        Returns:
            A :class:`WorkerHeartbeatResult` with ``assigned_partitions``, ``epoch``,
            ``settling``, and ``workers``.

        Raises:
            ValueError: An argument is empty, oversized, or out of range.
            FerricStoreError: The server does not support worker heartbeats (older than
                ferricstore2 0.2.18) or refused the command.

        Example:
            >>> result = await client.worker_heartbeat(
            ...     "render", "gpu-1", ["anime", "photo", "comic"], ttl_ms=30_000
            ... )
            >>> result.workers, len(result.assigned_partitions)
            (1, 3)
            >>> await client.worker_leave("render", "gpu-1")
        """
        args = worker_heartbeat_args(pool, worker, partition_keys, ttl_ms=ttl_ms)
        try:
            response = await self.executor.execute_command(*args)
        except FerricStoreError as exc:
            translated = translate_worker_heartbeat_error(exc)
            if translated is not exc:
                raise translated from exc
            raise
        return WorkerHeartbeatResult.from_resp(response)

    async def worker_leave(self, pool: str, worker: str) -> None:
        """Announce that a worker is stopping cleanly so its partitions move at once.

        Send this on clean shutdown after finishing or releasing held Flows. Idempotent:
        leaving an unknown worker succeeds without error. Needs ferricstore2 0.2.18 or
        newer.

        Args:
            pool: Name of the worker pool (1..256 UTF-8 bytes).
            worker: Worker name to remove from the pool (1..256 UTF-8 bytes).

        Raises:
            ValueError: ``pool`` or ``worker`` is empty or exceeds 256 UTF-8 bytes.
            FerricStoreError: The server does not support worker heartbeats (older than
                ferricstore2 0.2.18) or refused the command.

        Example:
            >>> hb = await client.worker_heartbeat("render", "gpu-1", ["anime"])
            >>> await client.worker_leave("render", "gpu-1")
            >>> (await client.list_workers("render")).count
            0
        """
        args = worker_leave_args(pool, worker)
        try:
            await self.executor.execute_command(*args)
        except FerricStoreError as exc:
            translated = translate_worker_heartbeat_error(exc)
            if translated is not exc:
                raise translated from exc
            raise

    async def list_workers(self, pool: str, *, limit: int | None = None) -> WorkerPoolList:
        """List the workers currently live in a pool.

        Needs ferricstore2 0.2.18 or newer and ``FLOW.INFO`` permission.

        Args:
            pool: Name of the worker pool (1..256 UTF-8 bytes).
            limit: Maximum number of workers to return (1..1,000). Defaults to 100 on
                the server.

        Returns:
            A :class:`WorkerPoolList` with total ``count``, ``epoch``, ``settling``, and
            each live worker's :class:`PoolWorkerInfo`.

        Raises:
            ValueError: ``pool`` is empty or oversized, or ``limit`` is outside 1..1,000.
            FerricStoreError: The server does not support worker heartbeats (older than
                ferricstore2 0.2.18) or refused the command.

        Example:
            >>> hb = await client.worker_heartbeat("render", "gpu-1", ["anime", "photo"])
            >>> listed = await client.list_workers("render", limit=10)
            >>> listed.count, listed.workers[0].worker
            (1, 'gpu-1')
            >>> await client.worker_leave("render", "gpu-1")
        """
        args = list_workers_args(pool, limit=limit)
        try:
            response = await self.executor.execute_command(*args)
        except FerricStoreError as exc:
            translated = translate_worker_heartbeat_error(exc)
            if translated is not exc:
                raise translated from exc
            raise
        return WorkerPoolList.from_resp(response)


__all__ = ["_AsyncClientWorkersMixin"]
