"""``MSET`` and ``MGET`` whose keys live on several servers."""

from __future__ import annotations

from collections.abc import Sequence
from concurrent.futures import Future
from typing import TYPE_CHECKING, Any, cast

from ferricstore.protocol_mset import _parse_compact_mset_payload


class SyncTopologyMsetMixin:
    """Route optimized MSET submissions without treating their payload as opaque."""

    if TYPE_CHECKING:

        def _leased_batch_target_for_keys(self, keys: Sequence[Any]) -> tuple[Any, Any]: ...

        def _release_adapter_lease(self, lease: Any) -> None: ...

    def submit_mset_same_value(self, keys: Sequence[Any], value: Any) -> Future[Any]:
        """Write the same value to many keys without waiting for the answer.

        Legacy command, kept for compatibility: ferricstore2 does not support it. The value is
        sent once, whatever the number of keys. Use it to reset many counters.

        Args:
            keys: The keys. They must be on one shard: give them the same part in braces, such
                as ``"{shop}:a"``.
            value: The value, as text or ``bytes``.

        Returns:
            A ``concurrent.futures.Future`` of ``b"OK"``.

        Raises:
            InvalidCommandError: The keys are on different shards.

        Example:
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> counters = ["{shop}:visits", "{shop}:orders"]
            >>> adapter.submit_mset_same_value(counters, "0").result(timeout=5)
            b'OK'
            >>> adapter.execute_command("MGET", *counters)
            [b'0', b'0']
            >>> adapter.close()
        """
        target, lease = self._leased_batch_target_for_keys(keys)
        try:
            submit_on_lane = getattr(target.adapter, "submit_command_on_lane", None)
            if target.lane_id is not None and callable(submit_on_lane):
                args: list[Any] = ["MSET"]
                for key in keys:
                    args.extend([key, value])
                return cast(Future[Any], submit_on_lane(tuple(args), target.lane_id))
            return cast(Future[Any], target.adapter.submit_mset_same_value(keys, value))
        finally:
            if lease is not None:
                self._release_adapter_lease(lease)

    def submit_mset_payload(self, payload: bytes) -> Future[Any]:
        """Send the bytes of an ``MSET`` that was built before, without waiting.

        Legacy command, kept for compatibility: ferricstore2 does not support it. For programs
        that send the same bytes often, such as a benchmark.

        Args:
            payload: The body of the command, from ``build_protocol_command``.

        Returns:
            A ``concurrent.futures.Future`` of ``b"OK"``.

        Raises:
            InvalidCommandError: The payload is not that of an ``MSET``, or its keys are on
                different shards.

        Example:
            >>> from ferricstore import TopologyProtocolAdapterPool
            >>> adapter = TopologyProtocolAdapterPool(["ferric://127.0.0.1:6388"])
            >>> from ferricstore.protocol import build_protocol_command
            >>> payload = build_protocol_command(
            ...     "MSET", "{shop}:open", "9", "{shop}:close", "18"
            ... ).payload
            >>> adapter.submit_mset_payload(payload).result(timeout=5)
            b'OK'
            >>> adapter.close()
        """
        keys = _parse_compact_mset_payload(payload)
        target, lease = self._leased_batch_target_for_keys(keys)
        try:
            submit_validated_on_lane = getattr(
                target.adapter,
                "_submit_validated_mset_payload_on_lane",
                None,
            )
            if callable(submit_validated_on_lane):
                return cast(
                    Future[Any],
                    submit_validated_on_lane(payload, target.lane_id),
                )
            submit_on_lane = getattr(target.adapter, "submit_mset_payload_on_lane", None)
            if callable(submit_on_lane):
                return cast(Future[Any], submit_on_lane(payload, target.lane_id))
            return cast(Future[Any], target.adapter.submit_mset_payload(payload))
        finally:
            if lease is not None:
                self._release_adapter_lease(lease)


__all__ = ["SyncTopologyMsetMixin"]
