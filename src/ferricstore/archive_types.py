"""Typed S3 Flow archive models, validators and command builders (ferricstore2 ADR-068)."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Literal

from ferricstore.client_helpers import _flow_record
from ferricstore.codecs import Codec, RawCodec
from ferricstore.config_validation import (
    validate_bool,
    validate_bounded_nonnegative_int,
    validate_bounded_positive_int,
    validate_optional_nonnegative_int,
    validate_optional_positive_int,
)
from ferricstore.errors import (
    FerricStoreError,
    FlowAlreadyExistsError,
    FlowNotFoundError,
    OverloadedError,
)
from ferricstore.governance_validation import validate_nonempty_string
from ferricstore.model_core import (
    _bool,
    _get,
    _int,
    _optional_int,
    _optional_str,
    _optional_str_or_bytes,
    _raw_map,
    _str,
)
from ferricstore.types import FlowRecord, PartitionKey

#: Maximum number of history events ``archive_get`` may return in one call.
MAX_ARCHIVE_HISTORY_EVENTS = 10_000
#: Maximum number of Flows ``archive_list`` may return in one page.
MAX_ARCHIVE_LIST_LIMIT = 1_000
#: Default request timeout in seconds for ``archive_erase``.
DEFAULT_ARCHIVE_ERASE_TIMEOUT_S = 60.0

#: Status of a Flow on the live node after an ``archive_erase`` call.
ArchiveEraseNodeState = Literal["finished", "running"] | None


def validate_optional_archive_partition_key(value: object | None) -> PartitionKey | None:
    """Validate an optional partition key for archive commands.

    Args:
        value: Partition key (non-empty ``str`` or ``bytes``), or ``None``.

    Returns:
        The validated partition key, or ``None``.

    Raises:
        ValueError: ``value`` is empty or not ``str``/``bytes``.

    Example:
        >>> from ferricstore.archive_types import validate_optional_archive_partition_key
        >>> validate_optional_archive_partition_key("acme")
        'acme'
    """
    if value is None:
        return None
    if isinstance(value, str):
        if not value:
            raise ValueError("partition_key must be non-empty")
        return value
    if isinstance(value, bytes):
        if not value:
            raise ValueError("partition_key must be non-empty")
        return value
    raise ValueError("partition_key must be a str or bytes")


def validate_archive_time_range(
    from_ms: object | None,
    to_ms: object | None,
) -> tuple[int | None, int | None]:
    """Validate optional ``from_ms`` and ``to_ms`` bounds (both non-negative, ``from <= to``).

    Args:
        from_ms: Lower bound in milliseconds since 1970, or ``None``.
        to_ms: Upper bound in milliseconds since 1970, or ``None``.

    Returns:
        Tuple ``(from_ms, to_ms)`` of validated integers or ``None``.

    Raises:
        ValueError: Either bound is negative or ``from_ms > to_ms``.

    Example:
        >>> from ferricstore.archive_types import validate_archive_time_range
        >>> validate_archive_time_range(1_000, 2_000)
        (1000, 2000)
    """
    validated_from = validate_optional_nonnegative_int(from_ms, name="from_ms")
    validated_to = validate_optional_nonnegative_int(to_ms, name="to_ms")
    if validated_from is not None and validated_to is not None and validated_from > validated_to:
        raise ValueError("from_ms must be <= to_ms")
    return validated_from, validated_to


def validate_archive_timeout(timeout: object | None) -> float | None:
    """Validate an optional per-call timeout in seconds (must be finite and > 0).

    Args:
        timeout: Timeout in seconds, or ``None`` to use the client's default timeout.

    Returns:
        The validated positive float, or ``None``.

    Raises:
        ValueError: ``timeout`` is not a finite positive number.

    Example:
        >>> from ferricstore.archive_types import validate_archive_timeout
        >>> validate_archive_timeout(60.0)
        60.0
    """
    if timeout is None:
        return None
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
        raise ValueError("timeout must be a positive number")
    value = float(timeout)
    if not math.isfinite(value) or value <= 0:
        raise ValueError("timeout must be a positive finite number")
    return value


def archive_status_args(*, objects: bool = False) -> list[Any]:
    """Build command arguments for ``FLOW.ARCHIVE.STATUS``.

    Args:
        objects: ``True`` to include the list of readable bucket object names.

    Returns:
        Command argument list starting with ``"FLOW.ARCHIVE.STATUS"``.

    Example:
        >>> from ferricstore.archive_types import archive_status_args
        >>> archive_status_args(objects=True)
        ['FLOW.ARCHIVE.STATUS', 'OBJECTS', 'true']
    """
    include_objects = validate_bool(objects, name="objects")
    args: list[Any] = ["FLOW.ARCHIVE.STATUS"]
    if include_objects:
        args.extend(["OBJECTS", "true"])
    return args


def archive_get_args(
    flow_id: str,
    *,
    partition_key: PartitionKey | None = None,
    from_ms: int | None = None,
    to_ms: int | None = None,
    history: int = 0,
    max_bytes: int | None = None,
) -> list[Any]:
    """Validate and build command arguments for ``FLOW.ARCHIVE.GET``.

    Args:
        flow_id: The Flow id to read.
        partition_key: Optional partition key the Flow was created with.
        from_ms: Optional inclusive lower finish timestamp in milliseconds.
        to_ms: Optional inclusive upper finish timestamp in milliseconds.
        history: Number of most recent history events to include (0..10,000).
        max_bytes: Optional maximum byte size for payload, result, error and values.

    Returns:
        Command argument list starting with ``"FLOW.ARCHIVE.GET"``.

    Example:
        >>> from ferricstore.archive_types import archive_get_args
        >>> archive_get_args("inv-1", partition_key="acme", history=10)
        ['FLOW.ARCHIVE.GET', 'inv-1', 'PARTITION', 'acme', 'HISTORY', 10]
    """
    validate_nonempty_string(flow_id, name="flow_id")
    validated_partition = validate_optional_archive_partition_key(partition_key)
    validated_from, validated_to = validate_archive_time_range(from_ms, to_ms)
    validated_history = validate_bounded_nonnegative_int(
        history, name="history", maximum=MAX_ARCHIVE_HISTORY_EVENTS
    )
    validated_max_bytes = validate_optional_nonnegative_int(max_bytes, name="max_bytes")
    args: list[Any] = ["FLOW.ARCHIVE.GET", flow_id]
    if validated_partition is not None:
        args.extend(["PARTITION", validated_partition])
    if validated_from is not None:
        args.extend(["FROM", validated_from])
    if validated_to is not None:
        args.extend(["TO", validated_to])
    if validated_history > 0:
        args.extend(["HISTORY", validated_history])
    if validated_max_bytes is not None:
        args.extend(["MAXBYTES", validated_max_bytes])
    return args


def archive_list_args(
    flow_type: str,
    *,
    partition_key: PartitionKey | None = None,
    state: str | None = None,
    from_ms: int | None = None,
    to_ms: int | None = None,
    limit: int | None = None,
    cursor: str | None = None,
) -> list[Any]:
    """Validate and build command arguments for ``FLOW.ARCHIVE.LIST``.

    Args:
        flow_type: Flow type to list.
        partition_key: Optional partition key filter.
        state: Optional terminal state filter.
        from_ms: Optional inclusive lower finish timestamp in milliseconds.
        to_ms: Optional inclusive upper finish timestamp in milliseconds.
        limit: Optional page size (1..1,000; server default is 100).
        cursor: Optional opaque cursor returned by a previous page.

    Returns:
        Command argument list starting with ``"FLOW.ARCHIVE.LIST"``.

    Example:
        >>> from ferricstore.archive_types import archive_list_args
        >>> archive_list_args("invoice", partition_key="acme", limit=50)
        ['FLOW.ARCHIVE.LIST', 'invoice', 'PARTITION', 'acme', 'LIMIT', 50]
    """
    validate_nonempty_string(flow_type, name="flow_type")
    validated_partition = validate_optional_archive_partition_key(partition_key)
    if state is not None:
        validate_nonempty_string(state, name="state")
    validated_from, validated_to = validate_archive_time_range(from_ms, to_ms)
    validated_limit = (
        validate_bounded_positive_int(limit, name="limit", maximum=MAX_ARCHIVE_LIST_LIMIT)
        if limit is not None
        else None
    )
    if cursor is not None:
        validate_nonempty_string(cursor, name="cursor")
    args: list[Any] = ["FLOW.ARCHIVE.LIST", flow_type]
    if validated_partition is not None:
        args.extend(["PARTITION", validated_partition])
    if state is not None:
        args.extend(["STATE", state])
    if validated_from is not None:
        args.extend(["FROM", validated_from])
    if validated_to is not None:
        args.extend(["TO", validated_to])
    if validated_limit is not None:
        args.extend(["LIMIT", validated_limit])
    if cursor is not None:
        args.extend(["CURSOR", cursor])
    return args


def archive_restore_args(
    flow_id: str,
    *,
    partition_key: PartitionKey | None = None,
    from_ms: int | None = None,
    to_ms: int | None = None,
    retention_ttl_ms: int | None = None,
) -> list[Any]:
    """Validate and build command arguments for ``FLOW.ARCHIVE.RESTORE``.

    Args:
        flow_id: Flow id to restore back to the node.
        partition_key: Optional partition key the Flow was created with.
        from_ms: Optional inclusive lower finish timestamp in milliseconds.
        to_ms: Optional inclusive upper finish timestamp in milliseconds.
        retention_ttl_ms: Optional retention duration on the node after restore, in ms.

    Returns:
        Command argument list starting with ``"FLOW.ARCHIVE.RESTORE"``.

    Example:
        >>> from ferricstore.archive_types import archive_restore_args
        >>> archive_restore_args("inv-1", partition_key="acme", retention_ttl_ms=86_400_000)
        ['FLOW.ARCHIVE.RESTORE', 'inv-1', 'PARTITION', 'acme', 'RETENTION_TTL_MS', 86400000]
    """
    validate_nonempty_string(flow_id, name="flow_id")
    validated_partition = validate_optional_archive_partition_key(partition_key)
    validated_from, validated_to = validate_archive_time_range(from_ms, to_ms)
    validated_ttl = validate_optional_positive_int(retention_ttl_ms, name="retention_ttl_ms")
    args: list[Any] = ["FLOW.ARCHIVE.RESTORE", flow_id]
    if validated_partition is not None:
        args.extend(["PARTITION", validated_partition])
    if validated_from is not None:
        args.extend(["FROM", validated_from])
    if validated_to is not None:
        args.extend(["TO", validated_to])
    if validated_ttl is not None:
        args.extend(["RETENTION_TTL_MS", validated_ttl])
    return args


def archive_erase_args(
    flow_id: str,
    *,
    partition_key: PartitionKey | None = None,
    from_ms: int | None = None,
    to_ms: int | None = None,
) -> list[Any]:
    """Validate and build command arguments for ``FLOW.ARCHIVE.ERASE``.

    Args:
        flow_id: Flow id to erase permanently from the archive.
        partition_key: Optional partition key the Flow was created with.
        from_ms: Optional inclusive lower finish timestamp in milliseconds.
        to_ms: Optional inclusive upper finish timestamp in milliseconds.

    Returns:
        Command argument list starting with ``"FLOW.ARCHIVE.ERASE"``.

    Example:
        >>> from ferricstore.archive_types import archive_erase_args
        >>> archive_erase_args("inv-1", partition_key="acme")
        ['FLOW.ARCHIVE.ERASE', 'inv-1', 'PARTITION', 'acme']
    """
    validate_nonempty_string(flow_id, name="flow_id")
    validated_partition = validate_optional_archive_partition_key(partition_key)
    validated_from, validated_to = validate_archive_time_range(from_ms, to_ms)
    args: list[Any] = ["FLOW.ARCHIVE.ERASE", flow_id]
    if validated_partition is not None:
        args.extend(["PARTITION", validated_partition])
    if validated_from is not None:
        args.extend(["FROM", validated_from])
    if validated_to is not None:
        args.extend(["TO", validated_to])
    return args


def translate_archive_error(
    exc: FerricStoreError,
    *,
    classify_restore: bool = False,
) -> FerricStoreError:
    """Translate archive errors including older-server refusals and restore errors.

    Args:
        exc: Error raised by the transport or server.
        classify_restore: When ``True``, classify ``FLOW.ARCHIVE.RESTORE`` errors into
            :class:`FlowAlreadyExistsError`, :class:`FlowNotFoundError`, retryable
            :class:`OverloadedError`, or non-retryable :class:`FerricStoreError`.

    Returns:
        A classified :class:`FerricStoreError`, or ``exc`` unchanged.

    Example:
        >>> from ferricstore.errors import FerricStoreError
        >>> from ferricstore.archive_types import translate_archive_error
        >>> str(translate_archive_error(FerricStoreError("ERR unknown command")))
        'this server does not support flow archive; it needs ferricstore2 0.2.18 or newer'
    """
    if "0.2.18" in exc.message:
        return exc
    lower = f"{exc.message} {exc.raw or ''}".lower()
    if any(
        token in lower for token in ("unknown command", "unsupported command", "unsupported opcode")
    ):
        return FerricStoreError(
            "this server does not support flow archive; it needs ferricstore2 0.2.18 or newer",
            raw=exc.raw,
            retryable=False,
            safe_to_retry=False,
        )
    if classify_restore:
        if "flow already exists" in lower:
            if isinstance(exc, FlowAlreadyExistsError):
                return exc
            return FlowAlreadyExistsError(
                exc.message,
                raw=exc.raw,
                retryable=False,
                safe_to_retry=False,
            )
        if "flow not found" in lower:
            if isinstance(exc, FlowNotFoundError):
                return exc
            return FlowNotFoundError(
                exc.message,
                raw=exc.raw,
                retryable=False,
                safe_to_retry=False,
            )
        if isinstance(exc, OverloadedError) or "busy" in lower:
            return OverloadedError(
                exc.message,
                raw=exc.raw,
                retryable=True,
                safe_to_retry=True,
                retry_after_ms=exc.retry_after_ms,
            )
        if any(
            marker in lower
            for marker in ("later flow of the id", "the flow refers to", "flow is too large")
        ):
            return FerricStoreError(
                exc.message,
                raw=exc.raw,
                retryable=False,
                safe_to_retry=False,
            )
    return exc


@dataclass(frozen=True, slots=True)
class UnreadablePack:
    """A pack in the archive that could not be read during an archive lookup or listing.

    Attributes:
        pack: Pack identifier (UUID) or object name.
        why: Human-readable reason the pack could not be read.

    Example:
        >>> from ferricstore import UnreadablePack
        >>> entry = UnreadablePack.from_resp({"pack": "01a2c9ff", "why": "corrupt block"})
        >>> entry.pack, entry.why
        ('01a2c9ff', 'corrupt block')
    """

    pack: str
    why: str

    @classmethod
    def from_resp(cls, value: Any) -> UnreadablePack:
        """Build an unreadable-pack record from the server's response item.

        Args:
            value: Map with ``pack`` and ``why`` fields (or 2-item sequence).

        Returns:
            An :class:`UnreadablePack`.

        Raises:
            FerricStoreError: ``value`` is malformed.

        Example:
            >>> from ferricstore import UnreadablePack
            >>> UnreadablePack.from_resp({"pack": "p-1", "why": "checksum mismatch"}).pack
            'p-1'
        """
        if isinstance(value, dict):
            raw = _raw_map(value)
            pack = _str(raw.get("pack") or raw.get("object") or raw.get("name"))
            why = _str(raw.get("why") or raw.get("error") or raw.get("reason"))
            return cls(pack=pack, why=why)
        if isinstance(value, (list, tuple)) and len(value) == 2:
            return cls(pack=_str(value[0]), why=_str(value[1]))
        raise FerricStoreError("archive returned an invalid unreadable pack entry", raw=value)


def _parse_unreadable(raw_items: Any, *, raw: Any) -> tuple[UnreadablePack, ...]:
    if raw_items is None:
        return ()
    if not isinstance(raw_items, (list, tuple)):
        raise FerricStoreError("archive returned an invalid unreadable list", raw=raw)
    return tuple(UnreadablePack.from_resp(item) for item in raw_items)


@dataclass(frozen=True, slots=True)
class ArchiveLocation:
    """Where an archived Flow lives in the S3 archive.

    Attributes:
        archive_class: Name of the archive class holding the Flow.
        pack: Pack identifier (UUID) containing the Flow.
        unreadable: Packs that could not be read and may have held a later run of the id.

    Example:
        >>> from ferricstore import ArchiveLocation
        >>> loc = ArchiveLocation.from_resp(
        ...     {"class": "audit", "pack": "01a2c9ff", "unreadable": []}
        ... )
        >>> loc.archive_class, loc.pack
        ('audit', '01a2c9ff')
    """

    archive_class: str
    pack: str
    unreadable: tuple[UnreadablePack, ...] = ()

    @classmethod
    def from_resp(cls, value: Any) -> ArchiveLocation:
        """Build an :class:`ArchiveLocation` from the ``archive`` sub-map of a response.

        Args:
            value: The ``archive`` dict returned by ``FLOW.ARCHIVE.GET`` or
                ``FLOW.ARCHIVE.RESTORE``.

        Returns:
            An :class:`ArchiveLocation`.

        Raises:
            FerricStoreError: ``value`` is not a valid archive location map.

        Example:
            >>> from ferricstore import ArchiveLocation
            >>> ArchiveLocation.from_resp({"class": "audit", "pack": "p-1"}).archive_class
            'audit'
        """
        if not isinstance(value, dict):
            raise FerricStoreError("archive response is missing a valid archive map", raw=value)
        raw = _raw_map(value)
        archive_class = _str(raw.get("class") if "class" in raw else raw.get("archive_class"))
        pack = _str(raw.get("pack"))
        unreadable = _parse_unreadable(raw.get("unreadable"), raw=value)
        return cls(archive_class=archive_class, pack=pack, unreadable=unreadable)


@dataclass(frozen=True, slots=True)
class ArchiveClassStatus:
    """Per-class accounting returned inside :class:`ArchiveStatus`.

    Attributes:
        archive_class: Name of the archive class.
        packs: Number of committed packs in this class.
        flows: Total Flows stored across the packs of this class.
        bytes: Compressed size of stored packs in the bucket, in bytes.
        raw_bytes: Uncompressed size of stored Flows before packing, in bytes.
        finished_from_ms: Earliest Flow finish timestamp in stored packs, or ``None``.
        finished_to_ms: Latest Flow finish timestamp in stored packs, or ``None``.
        begun: Packs currently being written or left unfinished.
        waiting: Finished Flows waiting on the node to be packed into this class.
        waiting_bytes: On-disk bytes occupied by Flows waiting for this class.
        waiting_since_ms: When the earliest waiting Flow's retention ended, or ``None``.
        unreadable: Waiting Flows that could not be read and remain on the node.

    Example:
        >>> from ferricstore import ArchiveClassStatus
        >>> cls_status = ArchiveClassStatus.from_resp(
        ...     {
        ...         "class": "audit",
        ...         "packs": 2,
        ...         "flows": 50,
        ...         "bytes": 4096,
        ...         "raw_bytes": 16384,
        ...     }
        ... )
        >>> cls_status.archive_class, cls_status.packs
        ('audit', 2)
    """

    archive_class: str
    packs: int
    flows: int
    bytes: int
    raw_bytes: int
    finished_from_ms: int | None = None
    finished_to_ms: int | None = None
    begun: int = 0
    waiting: int = 0
    waiting_bytes: int = 0
    waiting_since_ms: int | None = None
    unreadable: int = 0

    @classmethod
    def from_resp(cls, value: Any) -> ArchiveClassStatus:
        """Build per-class status from one element of ``FLOW.ARCHIVE.STATUS`` ``classes``.

        Args:
            value: A class status map.

        Returns:
            An :class:`ArchiveClassStatus`.

        Raises:
            FerricStoreError: ``value`` is not a map.

        Example:
            >>> from ferricstore import ArchiveClassStatus
            >>> ArchiveClassStatus.from_resp(
            ...     {"class": "audit", "packs": 1, "flows": 3, "bytes": 120, "raw_bytes": 400}
            ... ).flows
            3
        """
        if not isinstance(value, dict):
            raise FerricStoreError("FLOW.ARCHIVE.STATUS returned an invalid class entry", raw=value)
        raw = _raw_map(value)
        archive_class = _str(raw.get("class") if "class" in raw else raw.get("archive_class"))
        return cls(
            archive_class=archive_class,
            packs=_int(raw.get("packs")),
            flows=_int(raw.get("flows")),
            bytes=_int(raw.get("bytes")),
            raw_bytes=_int(raw.get("raw_bytes")),
            finished_from_ms=_optional_int(raw.get("finished_from_ms")),
            finished_to_ms=_optional_int(raw.get("finished_to_ms")),
            begun=_int(raw.get("begun")),
            waiting=_int(raw.get("waiting")),
            waiting_bytes=_int(raw.get("waiting_bytes")),
            waiting_since_ms=_optional_int(raw.get("waiting_since_ms")),
            unreadable=_int(raw.get("unreadable")),
        )


@dataclass(frozen=True, slots=True)
class ArchiveStatus:
    """Overall archive status returned by ``archive_status``.

    Attributes:
        configured: ``True`` when the node is started with an S3 archive store.
        last_error: Most recent archive upload/store error, or ``None`` after success.
        last_error_at_ms: Timestamp of ``last_error`` in milliseconds since 1970, or ``None``.
        classes: Status entries for each configured or populated archive class.
        objects: Readable bucket object names when ``objects=True`` was requested, else ``None``.
        raw: Full normalized response dictionary from the server.

    Example:
        >>> from ferricstore import ArchiveStatus
        >>> status = ArchiveStatus.from_resp(
        ...     {"configured": False, "last_error": None, "last_error_at_ms": None, "classes": []}
        ... )
        >>> status.configured
        False
    """

    configured: bool
    last_error: str | None = None
    last_error_at_ms: int | None = None
    classes: tuple[ArchiveClassStatus, ...] = ()
    objects: tuple[str, ...] | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_resp(cls, value: Any) -> ArchiveStatus:
        """Build an :class:`ArchiveStatus` from the server's answer.

        Args:
            value: The map returned by ``FLOW.ARCHIVE.STATUS``.

        Returns:
            An :class:`ArchiveStatus`.

        Raises:
            FerricStoreError: ``value`` is malformed.

        Example:
            >>> from ferricstore import ArchiveStatus
            >>> ArchiveStatus.from_resp({"configured": True, "classes": []}).configured
            True
        """
        if not isinstance(value, dict):
            raise FerricStoreError("FLOW.ARCHIVE.STATUS returned an invalid response", raw=value)
        raw = _raw_map(value)
        raw_classes = raw.get("classes")
        if raw_classes is None:
            classes: tuple[ArchiveClassStatus, ...] = ()
        elif isinstance(raw_classes, (list, tuple)):
            classes = tuple(ArchiveClassStatus.from_resp(item) for item in raw_classes)
        else:
            raise FerricStoreError("FLOW.ARCHIVE.STATUS returned invalid classes", raw=value)
        raw_objects = raw.get("objects")
        if raw_objects is None:
            objects: tuple[str, ...] | None = None
        elif isinstance(raw_objects, (list, tuple)):
            objects = tuple(_str(item) for item in raw_objects)
        else:
            raise FerricStoreError("FLOW.ARCHIVE.STATUS returned invalid objects", raw=value)
        return cls(
            configured=_bool(raw.get("configured")),
            last_error=_optional_str(raw.get("last_error")),
            last_error_at_ms=_optional_int(raw.get("last_error_at_ms")),
            classes=classes,
            objects=objects,
            raw=raw,
        )


@dataclass(frozen=True, slots=True)
class ArchivedFlow:
    """An archived Flow returned by ``archive_get`` or ``archive_restore``.

    Attributes:
        record: Decoded :class:`FlowRecord` (payload, result, error and named values
            decoded using the client's codec, just like ``get``).
        archive: :class:`ArchiveLocation` identifying the class, pack and any unreadable packs.
        history: Most recent history events when requested with ``history > 0``, else ``None``.
        raw: Full response dictionary returned by the server.

    Example:
        >>> from ferricstore import ArchivedFlow
        >>> flow = ArchivedFlow.from_resp(
        ...     {
        ...         b"id": b"inv-1",
        ...         b"type": b"invoice",
        ...         b"state": b"completed",
        ...         b"payload": b"3 books",
        ...         b"archive": {b"class": b"audit", b"pack": b"p-1", b"unreadable": []},
        ...     }
        ... )
        >>> flow.id, flow.archive.archive_class, flow.payload
        ('inv-1', 'audit', b'3 books')
    """

    record: FlowRecord
    archive: ArchiveLocation
    history: list[Any] | None = None
    raw: dict[str, Any] | None = None

    @property
    def id(self) -> str:
        """The Flow id."""
        return self.record.id

    @property
    def type(self) -> str:
        """The Flow type."""
        return self.record.type

    @property
    def state(self) -> str:
        """The Flow's terminal state."""
        return self.record.state

    @property
    def partition_key(self) -> PartitionKey | None:
        """The Flow's partition key, if any."""
        return self.record.partition_key

    @property
    def version(self) -> int:
        """The Flow's final version."""
        return self.record.version

    @property
    def payload(self) -> Any:
        """The decoded Flow payload."""
        return self.record.payload

    @property
    def result(self) -> Any:
        """The decoded Flow result."""
        return self.record.result

    @property
    def error(self) -> Any:
        """The decoded Flow error, if any."""
        return self.record.error

    @property
    def values(self) -> dict[str, Any] | None:
        """The Flow's decoded named values."""
        return self.record.values

    @property
    def attributes(self) -> dict[str, Any] | None:
        """The Flow's attributes."""
        return self.record.attributes

    @classmethod
    def from_resp(cls, value: Any, *, codec: Codec | None = None) -> ArchivedFlow:
        """Build an :class:`ArchivedFlow` from the response of ``GET`` or ``RESTORE``.

        Args:
            value: The map returned by ``FLOW.ARCHIVE.GET`` or ``FLOW.ARCHIVE.RESTORE``.
            codec: Codec used to decode payload, result, error and named values. Defaults
                to :class:`RawCodec`.

        Returns:
            An :class:`ArchivedFlow`.

        Raises:
            FerricStoreError: ``value`` is malformed or missing its ``archive`` map.

        Example:
            >>> from ferricstore import ArchivedFlow
            >>> ArchivedFlow.from_resp(
            ...     {
            ...         "id": "inv-1",
            ...         "type": "invoice",
            ...         "state": "completed",
            ...         "archive": {"class": "audit", "pack": "p-1"},
            ...     }
            ... ).state
            'completed'
        """
        if not isinstance(value, dict):
            raise FerricStoreError("FLOW.ARCHIVE returned an invalid Flow response", raw=value)
        record = _flow_record(codec if codec is not None else RawCodec(), value)
        archive_raw = _get(value, "archive")
        location = ArchiveLocation.from_resp(archive_raw)
        history_raw = _get(value, "history")
        history: list[Any] | None = None
        if history_raw is not None:
            if not isinstance(history_raw, (list, tuple)):
                raise FerricStoreError("FLOW.ARCHIVE.GET returned invalid history", raw=value)
            history = list(history_raw)
        return cls(
            record=record,
            archive=location,
            history=history,
            raw=_raw_map(value),
        )


@dataclass(frozen=True, slots=True)
class ArchivedFlowSummary:
    """One Flow index entry returned by ``archive_list`` or ``iter_archive_list``.

    Attributes:
        id: The Flow id.
        partition_key: Partition key the Flow belonged to, or ``None``.
        type: The Flow type.
        state: Terminal state the Flow finished in.
        created_at_ms: Creation timestamp in milliseconds since 1970.
        finished_at_ms: Finish timestamp in milliseconds since 1970.
        version: Final version of the Flow.
        archive_class: Archive class containing the pack.
        pack: Pack identifier (UUID) containing this Flow.

    Example:
        >>> from ferricstore import ArchivedFlowSummary
        >>> item = ArchivedFlowSummary.from_resp(
        ...     {
        ...         "id": "inv-1",
        ...         "partition_key": "acme",
        ...         "type": "invoice",
        ...         "state": "completed",
        ...         "created_at_ms": 1000,
        ...         "finished_at_ms": 2000,
        ...         "version": 3,
        ...         "class": "audit",
        ...         "pack": "p-1",
        ...     }
        ... )
        >>> item.id, item.archive_class
        ('inv-1', 'audit')
    """

    id: str
    partition_key: PartitionKey | None
    type: str
    state: str
    created_at_ms: int
    finished_at_ms: int
    version: int
    archive_class: str
    pack: str

    @classmethod
    def from_resp(cls, value: Any) -> ArchivedFlowSummary:
        """Build a summary entry from one item of ``FLOW.ARCHIVE.LIST`` ``flows``.

        Args:
            value: One flow summary dict.

        Returns:
            An :class:`ArchivedFlowSummary`.

        Raises:
            FerricStoreError: ``value`` is not a map.

        Example:
            >>> from ferricstore import ArchivedFlowSummary
            >>> ArchivedFlowSummary.from_resp(
            ...     {
            ...         "id": "inv-1",
            ...         "type": "invoice",
            ...         "state": "completed",
            ...         "created_at_ms": 1,
            ...         "finished_at_ms": 2,
            ...         "version": 1,
            ...         "class": "audit",
            ...         "pack": "p-1",
            ...     }
            ... ).version
            1
        """
        if not isinstance(value, dict):
            raise FerricStoreError("FLOW.ARCHIVE.LIST returned an invalid flow entry", raw=value)
        raw = _raw_map(value)
        archive_class = _str(raw.get("class") if "class" in raw else raw.get("archive_class"))
        return cls(
            id=_str(raw.get("id")),
            partition_key=_optional_str_or_bytes(raw.get("partition_key")),
            type=_str(raw.get("type")),
            state=_str(raw.get("state")),
            created_at_ms=_int(raw.get("created_at_ms")),
            finished_at_ms=_int(raw.get("finished_at_ms")),
            version=_int(raw.get("version")),
            archive_class=archive_class,
            pack=_str(raw.get("pack")),
        )


@dataclass(frozen=True, slots=True)
class ArchiveListPage:
    """One page of archived Flow summaries returned by ``archive_list``.

    Continue paging until ``cursor`` is ``None`` — even when ``flows`` is empty — because
    the server scans at most 64 packs per call.

    Attributes:
        flows: Summaries on this page, newest pack first.
        cursor: Opaque cursor for the next page, or ``None`` when no packs remain.
        unreadable: Packs whose indexes could not be read during this page.
        raw: Full normalized response dictionary from the server.

    Example:
        >>> from ferricstore import ArchiveListPage
        >>> page = ArchiveListPage.from_resp({"flows": [], "cursor": None, "unreadable": []})
        >>> page.flows, page.cursor
        ((), None)
    """

    flows: tuple[ArchivedFlowSummary, ...]
    cursor: str | None = None
    unreadable: tuple[UnreadablePack, ...] = ()
    raw: dict[str, Any] | None = None

    @classmethod
    def from_resp(cls, value: Any) -> ArchiveListPage:
        """Build an :class:`ArchiveListPage` from the server's answer.

        Args:
            value: The map returned by ``FLOW.ARCHIVE.LIST``.

        Returns:
            An :class:`ArchiveListPage`.

        Raises:
            FerricStoreError: ``value`` is malformed.

        Example:
            >>> from ferricstore import ArchiveListPage
            >>> ArchiveListPage.from_resp({"flows": [], "cursor": "p-1:0"}).cursor
            'p-1:0'
        """
        if not isinstance(value, dict):
            raise FerricStoreError("FLOW.ARCHIVE.LIST returned an invalid response", raw=value)
        raw = _raw_map(value)
        raw_flows = raw.get("flows")
        if not isinstance(raw_flows, (list, tuple)):
            raise FerricStoreError("FLOW.ARCHIVE.LIST returned invalid flows list", raw=value)
        return cls(
            flows=tuple(ArchivedFlowSummary.from_resp(item) for item in raw_flows),
            cursor=_optional_str(raw.get("cursor")),
            unreadable=_parse_unreadable(raw.get("unreadable"), raw=value),
            raw=raw,
        )


@dataclass(frozen=True, slots=True)
class ArchiveEraseResult:
    """Outcome of ``archive_erase``.

    Attributes:
        flows: Number of archived Flow runs removed.
        packs: Number of packs rewritten without the Flow.
        node: What the live node still holds for this id: ``None`` (nothing),
            ``"finished"`` (still in live retention and marked not to archive), or
            ``"running"`` (still active; erase again after it finishes).
        raw: Full normalized response dictionary from the server.

    Example:
        >>> from ferricstore import ArchiveEraseResult
        >>> res = ArchiveEraseResult.from_resp({"flows": 1, "packs": 1, "node": "finished"})
        >>> res.flows, res.packs, res.node
        (1, 1, 'finished')
    """

    flows: int
    packs: int
    node: ArchiveEraseNodeState = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_resp(cls, value: Any) -> ArchiveEraseResult:
        """Build an :class:`ArchiveEraseResult` from the server's answer.

        Args:
            value: The map returned by ``FLOW.ARCHIVE.ERASE``.

        Returns:
            An :class:`ArchiveEraseResult`.

        Raises:
            FerricStoreError: ``value`` is malformed or has an unknown ``node`` state.

        Example:
            >>> from ferricstore import ArchiveEraseResult
            >>> ArchiveEraseResult.from_resp({"flows": 0, "packs": 0, "node": None}).node is None
            True
        """
        if not isinstance(value, dict):
            raise FerricStoreError("FLOW.ARCHIVE.ERASE returned an invalid response", raw=value)
        raw = _raw_map(value)
        raw_node = _optional_str(raw.get("node"))
        node: ArchiveEraseNodeState
        if raw_node is None:
            node = None
        elif raw_node == "finished":
            node = "finished"
        elif raw_node == "running":
            node = "running"
        else:
            raise FerricStoreError(
                f"FLOW.ARCHIVE.ERASE returned an invalid node state: {raw_node!r}",
                raw=value,
            )
        return cls(
            flows=_int(raw.get("flows")),
            packs=_int(raw.get("packs")),
            node=node,
            raw=raw,
        )


__all__ = [
    "DEFAULT_ARCHIVE_ERASE_TIMEOUT_S",
    "MAX_ARCHIVE_HISTORY_EVENTS",
    "MAX_ARCHIVE_LIST_LIMIT",
    "ArchiveClassStatus",
    "ArchiveEraseNodeState",
    "ArchiveEraseResult",
    "ArchiveListPage",
    "ArchiveLocation",
    "ArchiveStatus",
    "ArchivedFlow",
    "ArchivedFlowSummary",
    "UnreadablePack",
    "archive_erase_args",
    "archive_get_args",
    "archive_list_args",
    "archive_restore_args",
    "archive_status_args",
    "translate_archive_error",
    "validate_archive_time_range",
    "validate_archive_timeout",
    "validate_optional_archive_partition_key",
]
