"""What a Flow query, its plan, and the list of indexes return."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import Any

from ferricstore.errors import FerricStoreError


@dataclass(frozen=True, slots=True)
class FlowQueryPage:
    """Whether there is more, and how to get it. ``result.page`` of a page of records.

    Attributes:
        has_more: Whether more records match.
        cursor: What to give to ``cursor(...)`` for the next page; ``None`` on the last one.
            It lasts 5 minutes.

    Example:
        Read page after page:

        >>> from ferricstore import FlowFields, FlowQuery
        >>> for number in (1, 2, 3):
        ...     status = client.create(f"order-{number}", type="order", partition_key="shop")
        >>> orders = (
        ...     FlowQuery.runs()
        ...     .where(FlowFields.partition_key.eq("shop"))
        ...     .order_by(FlowFields.updated_at_ms.desc())
        ...     .limit(2)
        ...     .return_records(FlowFields.run_id)
        ... )
        >>> first = client.query(orders)
        >>> first.page.has_more
        True
        >>> second = client.query(orders.cursor(first.page.cursor))
        >>> len(second.records)
        1
    """

    has_more: bool
    cursor: str | None


@dataclass(frozen=True, slots=True)
class FlowQueryQuality:
    """How far the answer of a query can be relied on. ``result.quality``.

    Attributes:
        exactness: ``"authoritative"`` when the answer was read from the Flows themselves.
        freshness: ``"current"`` when it includes everything that was stored before.
        coverage: ``"complete"`` when nothing was left out.
        pagination: How the next page is found. ``"live_seek"`` reads on from the last
            record, so a Flow that changes meanwhile may show up twice or not at all.

    Example:
        >>> client.create("order-1", type="order", partition_key="shop")
        b'OK'
        >>> answer = client.query(
        ...     "FROM runs WHERE partition_key = @shop AND run_id = @id RETURN RECORD (state)",
        ...     {"shop": "shop", "id": "order-1"},
        ... )
        >>> answer.quality.coverage
        'complete'
    """

    exactness: str
    freshness: str
    coverage: str
    pagination: str


@dataclass(frozen=True, slots=True)
class FlowQueryUsage:
    """What a query cost the server. ``result.usage``.

    Look at ``scanned_entries`` when a query is slow: far more than ``result_records``
    means that its conditions do not narrow down what is read. Add ``type`` and ``state``.

    Attributes:
        range_seeks: How many places in the index it started reading at.
        range_pages: How many blocks it read.
        scanned_entries: How many entries it looked at.
        scanned_bytes: How many bytes these were.
        hydrated_records: How many whole records it had to fetch.
        residual_checks: How many records it checked against conditions the index does not
            cover.
        duplicate_entries: How many entries it met twice and left out.
        result_records: How many records it returned.
        response_bytes: How large the answer is, in bytes.
        memory_high_water_bytes: The most memory it used, in bytes.
        wall_time_us: How long it took, in microseconds.

    Example:
        >>> client.create("order-1", type="order", partition_key="shop")
        b'OK'
        >>> answer = client.query(
        ...     "FROM runs WHERE partition_key = @shop AND run_id = @id RETURN RECORD (state)",
        ...     {"shop": "shop", "id": "order-1"},
        ... )
        >>> answer.usage.result_records
        1
    """

    range_seeks: int
    range_pages: int
    scanned_entries: int
    scanned_bytes: int
    hydrated_records: int
    residual_checks: int
    duplicate_entries: int
    result_records: int
    response_bytes: int
    memory_high_water_bytes: int
    wall_time_us: int


@dataclass(frozen=True, slots=True)
class FlowQueryResult:
    """The answer of ``client.query``.

    Attributes:
        version: The version of the answer's form.
        records: The records, each a dict whose keys and texts are ``bytes``. ``None`` for
            a count.
        page: Whether there is more. ``None`` for a count and for one record.
        count: How many match. ``None`` for records.
        quality: How far the answer can be relied on.
        usage: What the query cost.
        raw: The server's whole answer.

    Example:
        >>> client.create("order-1", type="order", partition_key="shop")
        b'OK'
        >>> answer = client.query(
        ...     "FROM runs WHERE partition_key = @shop AND run_id = @id "
        ...     "RETURN RECORD (run_id, state)",
        ...     {"shop": "shop", "id": "order-1"},
        ... )
        >>> answer.records
        ({b'id': b'order-1', b'state': b'queued'},)
    """

    version: str
    records: tuple[dict[Any, Any], ...] | None
    page: FlowQueryPage | None
    count: int | None
    quality: FlowQueryQuality
    usage: FlowQueryUsage
    raw: dict[Any, Any]


@dataclass(frozen=True, slots=True)
class FlowQueryErrorPosition:
    """Where in the query text the mistake is. All count from 1.

    Attributes:
        byte: Which byte.
        line: Which line.
        column: Which character in the line.

    Example:
        >>> from ferricstore import FlowQueryError
        >>> try:
        ...     client.query("FROM runs WHERE colour = 'red' LIMIT 5 RETURN RECORDS", {})
        ... except FlowQueryError as error:
        ...     print(error.position.line, error.position.column)
        1 17
    """

    byte: int
    line: int
    column: int


class FlowQueryError(FerricStoreError):
    """The server refused a query. It says what is wrong, where, and what to write instead.

    Print it: the text has all of that, and none of your query's values. Sending the same
    query again does not help, except with a new cursor.

    Attributes:
        code: What kind of mistake, such as ``"unsupported_field"``. Decide on this one: the
            texts may change.
        detail: What is wrong.
        hint: What to write instead.
        position: Where it is, a :class:`FlowQueryErrorPosition`, or ``None``.
        context: Limits and names a program can use, such as ``supported_fields``.

    Example:
        >>> from ferricstore import FlowQueryError
        >>> try:
        ...     client.query("FROM runs WHERE id = 'order-1' RETURN RECORD")
        ... except FlowQueryError as error:
        ...     print(error.code, error.position.column)
        unsupported_field 17
    """

    def __init__(
        self,
        *,
        code: str,
        message: str,
        detail: str | None,
        hint: str | None,
        retryable: bool,
        safe_to_retry: bool,
        retry_after_ms: int,
        position: FlowQueryErrorPosition | None,
        context: dict[Any, Any] | None,
        raw: Any,
    ) -> None:
        """Made by the client from the server's answer.

        Args:
            code: What kind of mistake.
            message: The first line.
            detail: What is wrong.
            hint: What to write instead.
            retryable: Whether trying again may help.
            safe_to_retry: Whether trying again can do no harm.
            retry_after_ms: How long to wait before that, in milliseconds.
            position: Where in the text it is.
            context: Limits and names for a program.
            raw: The server's whole answer.
        """
        super().__init__(
            message,
            raw=raw,
            retryable=retryable,
            safe_to_retry=safe_to_retry,
            retry_after_ms=retry_after_ms,
        )
        self.code = code
        self.detail = detail
        self.hint = hint
        self.position = position
        self.context = context

    def __str__(self) -> str:
        """The message with its code, the place in the query, and the hint."""
        header = f"{self.message} [{self.code}]"
        if self.position is not None:
            header = (
                f"{header} (at line {self.position.line}, "
                f"column {self.position.column}, byte {self.position.byte})"
            )
        parts = [header]
        if self.detail:
            parts.append(self.detail)
        if self.hint:
            parts.append(f"Hint: {self.hint}")
        return " — ".join(parts)


@dataclass(frozen=True, slots=True)
class FlowExplainCapabilities:
    """Which abilities a plan needs, and which the server has.

    Attributes:
        requested: What the plan asked for.
        available: What the server has.
        missing: What it lacks. Not empty means that the query cannot run there.
        raw: The server's whole answer.

    Example:
        Say why a query cannot run::

            needs = client.explain(query, params).capabilities
            if needs is not None and needs.missing:
                print("this server cannot:", ", ".join(needs.missing))
    """

    requested: tuple[str, ...]
    available: tuple[str, ...]
    missing: tuple[str, ...]
    raw: dict[Any, Any]


@dataclass(frozen=True, slots=True)
class FlowExplainResult:
    """How the server would run a query. The answer of ``explain`` and ``explain_analyze``.

    Attributes:
        version: The version of the answer's form.
        query_fingerprint: The same for queries that differ in their values only.
        status: Whether the query can run.
        plan: What is read, in which order, and which conditions are checked on each record.
        estimate: What the server expects it to cost.
        bounds: The most it may cost before the server stops it.
        stats: The statistics the server chose with, if any.
        quality: How far the answer could be relied on, if known.
        pressure: How busy the server was, if it counted.
        decision: Why this plan was chosen, if it says.
        alternatives: Other plans it looked at.
        capabilities: What the plan needs, if it says.
        actual: What it really cost. Only from ``explain_analyze``.
        diagnostic: What is wrong with the query, when it cannot run.
        raw: The server's whole answer.

    Example:
        Look at the plan before you put a query in your program:

        >>> plan = client.explain(
        ...     "FROM runs WHERE partition_key = @shop AND state = 'failed' "
        ...     "ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS",
        ...     {"shop": "shop"},
        ... )
        >>> plan.actual is None
        True
    """

    version: str
    query_fingerprint: str
    status: str
    plan: dict[Any, Any]
    estimate: dict[Any, Any]
    bounds: dict[Any, Any]
    stats: dict[Any, Any] | None
    quality: FlowQueryQuality | None
    pressure: dict[Any, Any] | None
    decision: dict[Any, Any] | None
    alternatives: tuple[dict[Any, Any], ...]
    capabilities: FlowExplainCapabilities | None
    actual: FlowQueryUsage | None
    diagnostic: FlowQueryError | None
    raw: dict[Any, Any]


@dataclass(frozen=True, slots=True)
class FlowQueryIndexRegistry:
    """Which version of the list of indexes this is.

    Attributes:
        epoch: Grows each time the list starts anew.
        catalog_version: Grows with each change of the list.

    Example:
        Needs the FerricStore (Elixir) server:

        >>> status = client.query_indexes()
        >>> status.registry.catalog_version > 0
        True
    """

    epoch: int
    catalog_version: int


@dataclass(frozen=True, slots=True)
class FlowQueryIndexServices(Mapping[str, Any]):
    """Whether the parts of the server that look after the indexes work.

    It reads like an object (``services.registry``) and like a dict
    (``services["registry"]``).

    Attributes:
        registry: The list of indexes.
        lifecycle_worker: What builds and removes them.
        statistics_store: Where their statistics are kept.
        statistics_worker: What collects these.
        raw: The server's whole answer.

    Example:
        Needs the FerricStore (Elixir) server:

        >>> status = client.query_indexes()
        >>> status.services["lifecycle_worker"]
        'ready'
    """

    registry: str
    lifecycle_worker: str
    statistics_store: str
    statistics_worker: str
    raw: dict[Any, Any]

    def __getitem__(self, key: str) -> Any:
        """Read one service's state by its name. An unknown name raises ``KeyError``."""
        if key in {"registry", "lifecycle_worker", "statistics_store", "statistics_worker"}:
            return getattr(self, key)
        if key in self.raw:
            return self.raw[key]
        encoded = key.encode()
        if encoded in self.raw:
            return self.raw[encoded]
        raise KeyError(key)

    def __iter__(self) -> Iterator[str]:
        """Go through the names of the services."""
        yield from self._keys()

    def __len__(self) -> int:
        """How many services the server told about."""
        return len(self._keys())

    def _keys(self) -> tuple[str, ...]:
        canonical = ["registry", "lifecycle_worker", "statistics_store", "statistics_worker"]
        seen = set(canonical)
        for raw_key in self.raw:
            if isinstance(raw_key, bytes):
                try:
                    key = raw_key.decode("utf-8")
                except UnicodeDecodeError:
                    continue
            elif isinstance(raw_key, str):
                key = raw_key
            else:
                continue
            if key not in seen:
                canonical.append(key)
                seen.add(key)
        return tuple(canonical)


@dataclass(frozen=True, slots=True)
class FlowQueryIndexField:
    """One field of an index.

    Attributes:
        name: The field.
        direction: Whether it goes up or down.
        encoding: How its values are written.
        raw: The server's whole answer.

    Example:
        Needs the FerricStore (Elixir) server:

        >>> index = client.query_indexes().indexes[0]
        >>> index.fields[0].name, index.fields[0].direction
        ('partition_key', 'asc')
    """

    name: str
    direction: str
    encoding: str
    raw: dict[Any, Any]


@dataclass(frozen=True, slots=True)
class FlowQueryIndexFormat:
    """Which versions of the storage formats an index uses.

    Attributes:
        query_row: The format of a record's row.
        key: The format of its keys.
        entry: The format of its entries.
        reverse: The format of the rows that lead from a record to its entries.
        counter: The format of its counters, or ``None`` when it has none.
        raw: The server's whole answer.

    Example:
        Needs the FerricStore (Elixir) server:

        >>> index = client.query_indexes().indexes[0]
        >>> index.format.key
        'ferric.flow.query.composite.key/v1'
    """

    query_row: str
    key: str
    entry: str
    reverse: str
    counter: str | None
    raw: dict[Any, Any]


@dataclass(frozen=True, slots=True)
class FlowQueryIndexCoverage:
    """How many shards have the whole index.

    Attributes:
        complete_shards: How many have it.
        total_shards: How many there are.
        validation: Whether it was checked against the records.
        raw: The server's whole answer.

    Example:
        Needs the FerricStore (Elixir) server:

        >>> index = client.query_indexes().indexes[0]
        >>> index.coverage.complete_shards == index.coverage.total_shards
        True
    """

    complete_shards: int
    total_shards: int
    validation: str
    raw: dict[Any, Any]


@dataclass(frozen=True, slots=True)
class FlowQueryIndexBuild:
    """How far the building of an index is.

    Attributes:
        scope: What it builds for.
        phase_counts: How many shards are in each phase.
        current_phases: The phases that shards are in now.
        completed_shards: How many are done.
        total_shards: How many there are.
        scanned_records: How many records were read.
        written_entries: How many entries were written.
        written_bytes: How many bytes these are.
        raw: The server's whole answer.

    Example:
        Needs the FerricStore (Elixir) server:

        >>> index = client.query_indexes().indexes[0]
        >>> index.build.completed_shards == index.build.total_shards
        True
    """

    scope: str
    phase_counts: dict[str, int]
    current_phases: tuple[str, ...]
    completed_shards: int
    total_shards: int
    scanned_records: int
    written_entries: int
    written_bytes: int
    raw: dict[Any, Any]


@dataclass(frozen=True, slots=True)
class FlowQueryIndexValidation:
    """How far the check of an index against the records is.

    Attributes:
        scope: What it checks.
        status: How it stands.
        phase_counts: How many shards are in each phase.
        current_phases: The phases that shards are in now.
        completed_shards: How many are done.
        total_shards: How many there are.
        checked_records: How many records were compared.
        checked_entries: How many entries were compared.
        mismatches: How many did not fit. Anything above 0 is a fault of the server.
        failure_reason: Why the check failed, or ``None``.
        validated_at_ms: When it was done, in milliseconds since 1970, or ``None``.
        raw: The server's whole answer.

    Example:
        Needs the FerricStore (Elixir) server:

        >>> index = client.query_indexes().indexes[0]
        >>> index.validation.status, index.validation.mismatches
        ('passed', 0)
    """

    scope: str
    status: str
    phase_counts: dict[str, int]
    current_phases: tuple[str, ...]
    completed_shards: int
    total_shards: int
    checked_records: int
    checked_entries: int
    mismatches: int
    failure_reason: str | None
    validated_at_ms: int | None
    raw: dict[Any, Any]


@dataclass(frozen=True, slots=True)
class FlowQueryIndexRetirement:
    """How far the removal of an index is. The numbers are ``None`` while nothing is removed.

    Attributes:
        status: How it stands.
        phase_counts: How many shards are in each phase.
        current_phases: The phases that shards are in now.
        completed_shards: How many are done.
        total_shards: How many there are.
        deleted_entries: How many entries were deleted.
        deleted_bytes: How many bytes these were.
        rewritten_reverse_rows: How many rows that lead from a record to its entries were
            written again.
        raw: The server's whole answer.

    Example:
        Needs the FerricStore (Elixir) server:

        >>> index = client.query_indexes().indexes[0]
        >>> index.retirement.status
        'not_applicable'
    """

    status: str
    phase_counts: dict[str, int] | None
    current_phases: tuple[str, ...] | None
    completed_shards: int | None
    total_shards: int | None
    deleted_entries: int | None
    deleted_bytes: int | None
    rewritten_reverse_rows: int | None
    raw: dict[Any, Any]


@dataclass(frozen=True, slots=True)
class FlowQueryIndexStatistics:
    """How fresh the numbers are with which the server chooses an index.

    Attributes:
        status: How they stand.
        samples: How many there are.
        fresh_samples: How many are fresh enough to use.
        stale_samples: How many are too old.
        future_samples: How many are from a clock that runs ahead.
        oldest_collected_at_ms: When the oldest was taken, in milliseconds since 1970.
        newest_collected_at_ms: When the newest was taken.
        oldest_age_ms: How old the oldest is, in milliseconds.
        newest_age_ms: How old the newest is.
        raw: The server's whole answer.

    Example:
        Needs the FerricStore (Elixir) server:

        >>> index = client.query_indexes().indexes[0]
        >>> index.statistics.fresh_samples <= index.statistics.samples
        True
    """

    status: str
    samples: int
    fresh_samples: int
    stale_samples: int
    future_samples: int
    oldest_collected_at_ms: int | None
    newest_collected_at_ms: int | None
    oldest_age_ms: int | None
    newest_age_ms: int | None
    raw: dict[Any, Any]


@dataclass(frozen=True, slots=True)
class FlowQueryIndex:
    """One index that Flow queries can use.

    Attributes:
        id: Its name.
        version: The version of its definition.
        build_id: Which build of it this is.
        source: What it is over: Flows or events.
        state: Where it is between being built and being removed.
        queryable: Whether queries use it now.
        fields: Its fields, in order.
        workloads: What kinds of queries it is for.
        count_prefixes: For how many of its first fields it keeps counts.
        covering_fields: Fields it can answer without reading the record.
        format: Which storage formats it uses.
        coverage: How many shards have it.
        build: How far its building is.
        validation: How far its check is.
        retirement: How far its removal is.
        statistics: How fresh its statistics are.
        raw: The server's whole answer.

    Example:
        Needs the FerricStore (Elixir) server:

        >>> index = client.query_indexes().indexes[0]
        >>> index.queryable, index.fields[0].name
        (True, 'partition_key')
    """

    id: str
    version: int
    build_id: str
    source: str
    state: str
    queryable: bool
    fields: tuple[FlowQueryIndexField, ...]
    workloads: tuple[str, ...]
    count_prefixes: tuple[int, ...]
    covering_fields: tuple[str, ...]
    format: FlowQueryIndexFormat
    coverage: FlowQueryIndexCoverage
    build: FlowQueryIndexBuild
    validation: FlowQueryIndexValidation
    retirement: FlowQueryIndexRetirement
    statistics: FlowQueryIndexStatistics
    raw: dict[Any, Any]


@dataclass(frozen=True, slots=True)
class FlowQueryIndexStatus:
    """The indexes that Flow queries can use. The answer of ``query_indexes``.

    Attributes:
        contract_version: The version of the answer's form.
        observed_at_ms: When the server looked, in milliseconds since 1970.
        statistics_max_age_ms: How old statistics may be before they count as stale.
        registry: Which version of the list this is.
        services: Whether the parts that look after the indexes work.
        indexes: The indexes.
        raw: The server's whole answer.

    Example:
        Is any index still being built? For a FerricStore server::

            status = client.query_indexes()
            waiting = [index.id for index in status.indexes if not index.queryable]
    """

    contract_version: str
    observed_at_ms: int
    statistics_max_age_ms: int
    registry: FlowQueryIndexRegistry
    services: FlowQueryIndexServices
    indexes: tuple[FlowQueryIndex, ...]
    raw: dict[Any, Any]


__all__ = [
    "FlowExplainCapabilities",
    "FlowExplainResult",
    "FlowQueryError",
    "FlowQueryErrorPosition",
    "FlowQueryIndex",
    "FlowQueryIndexBuild",
    "FlowQueryIndexCoverage",
    "FlowQueryIndexField",
    "FlowQueryIndexFormat",
    "FlowQueryIndexRegistry",
    "FlowQueryIndexRetirement",
    "FlowQueryIndexServices",
    "FlowQueryIndexStatistics",
    "FlowQueryIndexStatus",
    "FlowQueryIndexValidation",
    "FlowQueryPage",
    "FlowQueryQuality",
    "FlowQueryResult",
    "FlowQueryUsage",
]
