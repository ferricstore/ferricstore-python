"""Build a Flow query from Python calls instead of text."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from typing import Any, Literal, NoReturn

from ferricstore.flow_query_compile import compile_flow_query
from ferricstore.flow_query_dsl_types import (
    MAX_FLOW_QUERY_ORDER_FIELDS,
    MAX_FLOW_QUERY_PREDICATES,
    MAX_FLOW_QUERY_RESULTS,
    FlowEventField,
    FlowField,
    FlowOrder,
    FlowPredicate,
    FlowQueryParameter,
    FlowRunMapField,
    _FlowBoundValue,
    _FlowOperand,
    _operand,
)
from ferricstore.flow_query_limits import FLOW_QUERY_MAX_RETURN_FIELDS
from ferricstore.flow_query_request import (
    FLOW_QUERY_MAX_PARAMETERS,
    normalize_flow_query_params,
)

#: What a query reads: ``runs`` are Flows as they are now, ``events`` are their history.
FlowQuerySource = Literal["runs", "events"]
#: What a query gives back: one record, many records, or how many there are.
FlowQueryReturn = Literal["record", "records", "count"]


@dataclass(frozen=True, slots=True)
class FlowQuery:
    """A query for Flows or their events, built from Python calls and given to ``client.query``.

    It says the same as the query text, but a wrong field name or a missing part raises
    ``ValueError`` here instead of at the server, and values can never change the query.
    A query object does not change: each method returns a new one, so you can keep a common
    part and add to it.

    There are four kinds. All but the first and last need exactly one
    ``partition_key.eq(...)``:

    - one Flow: ``run_id.eq(...)`` and ``return_record()``
    - a page of Flows: ``order_by``, ``limit`` and ``return_records()``
    - a count: ``return_count()``
    - one Flow's events: ``events()``, ``run_id.eq(...)``, ``order_by(event_id...)``,
      ``limit`` and ``return_records()``

    Attributes:
        source: ``"runs"`` for Flows or ``"events"`` for the events of one Flow.
        predicates: The conditions so far. All of them must hold.
        orders: The order so far.

    Example:
        The orders of a shop that still wait, the oldest first:

        >>> from ferricstore import CreateItem, FlowFields, FlowQuery
        >>> client.create_many("shop", [CreateItem("order-1"), CreateItem("order-2")], type="order")
        b'OK'
        >>> waiting = (
        ...     FlowQuery.runs()
        ...     .where(FlowFields.partition_key.eq("shop"), FlowFields.state.eq("queued"))
        ...     .order_by(FlowFields.created_at_ms.asc())
        ...     .limit(25)
        ...     .return_records(FlowFields.run_id, FlowFields.state)
        ... )
        >>> [record[b"id"] for record in client.query(waiting).records]
        [b'order-1', b'order-2']
    """

    source: FlowQuerySource
    predicates: tuple[FlowPredicate, ...] = ()
    orders: tuple[FlowOrder, ...] = ()
    _result_limit: int | None = field(default=None, repr=False)
    _page_cursor: _FlowOperand | None = field(default=None, repr=False)
    _return_shape: FlowQueryReturn | None = field(default=None, repr=False)
    _projection: tuple[FlowField | FlowEventField | FlowRunMapField, ...] = field(
        default=(), repr=False
    )
    _bindings: tuple[tuple[str, Any], ...] = field(default=(), repr=False)

    def __post_init__(self) -> None:
        """Refuse values that could not work, before anything is sent."""
        if self.source not in {"runs", "events"}:
            raise ValueError("Flow query source must be 'runs' or 'events'")
        object.__setattr__(self, "predicates", tuple(self.predicates))
        object.__setattr__(self, "orders", tuple(self.orders))
        object.__setattr__(self, "_projection", tuple(self._projection))
        object.__setattr__(self, "_bindings", tuple(self._bindings))
        if not all(isinstance(predicate, FlowPredicate) for predicate in self.predicates):
            raise TypeError("FlowQuery predicates must contain only FlowPredicate values")
        if len(self.predicates) > MAX_FLOW_QUERY_PREDICATES:
            raise ValueError(f"FLOW.QUERY accepts at most {MAX_FLOW_QUERY_PREDICATES} predicates")
        if not all(isinstance(order, FlowOrder) for order in self.orders):
            raise TypeError("FlowQuery orders must contain only FlowOrder values")
        if len(self.orders) > MAX_FLOW_QUERY_ORDER_FIELDS:
            raise ValueError(
                f"FLOW.QUERY accepts at most {MAX_FLOW_QUERY_ORDER_FIELDS} order fields"
            )
        selectors = [order.field.selector for order in self.orders]
        if len(selectors) != len(set(selectors)):
            raise ValueError("FLOW.QUERY does not allow a duplicate order field")
        if self._result_limit is not None and (
            type(self._result_limit) is not int
            or not 1 <= self._result_limit <= MAX_FLOW_QUERY_RESULTS
        ):
            raise ValueError(f"FLOW.QUERY limit must be between 1 and {MAX_FLOW_QUERY_RESULTS}")
        if self._page_cursor is not None and not isinstance(
            self._page_cursor, (FlowQueryParameter, _FlowBoundValue)
        ):
            raise TypeError("FlowQuery cursor must be a Flow query value")
        if self._return_shape not in {None, "record", "records", "count"}:
            raise ValueError("Flow query return shape must be record, records, or count")
        _validate_projection(self.source, self._projection)
        if self._return_shape == "count" and self._projection:
            raise ValueError("RETURN COUNT does not accept projection fields")

    @classmethod
    def runs(cls) -> FlowQuery:
        """Begin a query for Flows.

        Returns:
            An empty query. Add ``where`` and a ``return_...`` next.

        Example:
            >>> from ferricstore import FlowFields, FlowQuery
            >>> in_shop = FlowQuery.runs().where(FlowFields.partition_key.eq("shop"))
            >>> client.query(in_shop.return_count()).count
            0
        """
        return cls("runs")

    @classmethod
    def events(cls) -> FlowQuery:
        """Begin a query for the events of one Flow.

        ``client.history`` reads them too, and up to 10,000 at once. Use this for chosen fields
        or for pages with a cursor.

        Returns:
            An empty query. Add ``where`` with the Flow's ``run_id`` next.

        Example:
            >>> from ferricstore import FlowFields, FlowQuery
            >>> client.create("order-1", type="order")
            b'OK'
            >>> events = (
            ...     FlowQuery.events()
            ...     .where(FlowFields.run_id.eq("order-1"))
            ...     .order_by(FlowFields.event_id.asc())
            ...     .limit(100)
            ...     .return_records(FlowFields.event_field("event"))
            ... )
            >>> client.query(events).records
            ({b'fields': {b'event': b'created'}},)
        """
        return cls("events")

    def where(self, *predicates: FlowPredicate) -> FlowQuery:
        """Add conditions. All of them must hold; there is no "or".

        For one of several values use ``in_``.

        Args:
            *predicates: What the methods of :class:`FlowField` return, such as
                ``FlowFields.state.eq("failed")``. At most 12 in one query.

        Returns:
            A new query with these conditions added.

        Raises:
            ValueError: None were given, or it would have more than 12.
            TypeError: Something else than a condition was given.

        Example:
            A common part, used twice:

            >>> from ferricstore import FlowFields, FlowQuery
            >>> client.create("order-1", type="order", partition_key="shop")
            b'OK'
            >>> in_shop = FlowQuery.runs().where(FlowFields.partition_key.eq("shop"))
            >>> client.query(in_shop.return_count()).count
            1
            >>> failed = in_shop.where(FlowFields.state.eq("failed"))
            >>> client.query(failed.return_count()).count
            0
        """
        if not predicates:
            raise ValueError("FlowQuery.where requires at least one predicate")
        if not all(isinstance(predicate, FlowPredicate) for predicate in predicates):
            raise TypeError("FlowQuery.where accepts only FlowPredicate values")
        combined = self.predicates + predicates
        if len(combined) > MAX_FLOW_QUERY_PREDICATES:
            raise ValueError(f"FLOW.QUERY accepts at most {MAX_FLOW_QUERY_PREDICATES} predicates")
        return replace(self, predicates=combined)

    def order_by(self, *orders: FlowOrder) -> FlowQuery:
        """Say what comes first.

        ``updated_at_ms`` alone is cheap: the server reads in that order and stops when the
        page is full. Any other order, or a second field, makes it read every Flow that
        matches.

        Args:
            *orders: ``field.asc()`` or ``field.desc()``, at most two in one query. A Flow query
                orders by numbers and times only, an event query by ``event_id``.

        Returns:
            A new query with this order added.

        Raises:
            ValueError: None were given, more than two, or the same field twice.
            TypeError: Something else than an order was given.

        Example:
            The most urgent first, and the oldest of those:

            >>> from ferricstore import FlowFields, FlowQuery
            >>> urgent = (
            ...     FlowQuery.runs()
            ...     .where(FlowFields.partition_key.eq("shop"))
            ...     .order_by(FlowFields.priority.desc(), FlowFields.created_at_ms.asc())
            ...     .limit(10)
            ...     .return_records()
            ... )
            >>> client.query(urgent).records
            ()
        """
        if not orders:
            raise ValueError("FlowQuery.order_by requires at least one order")
        if not all(isinstance(order, FlowOrder) for order in orders):
            raise TypeError("FlowQuery.order_by accepts only FlowOrder values")
        combined = self.orders + orders
        if len(combined) > MAX_FLOW_QUERY_ORDER_FIELDS:
            raise ValueError(
                f"FLOW.QUERY accepts at most {MAX_FLOW_QUERY_ORDER_FIELDS} order fields"
            )
        selectors = [order.field.selector for order in combined]
        if len(selectors) != len(set(selectors)):
            raise ValueError("FLOW.QUERY does not allow a duplicate order field")
        return replace(self, orders=combined)

    def limit(self, value: int) -> FlowQuery:
        """Say how many records one answer holds at most.

        Args:
            value: 1 to 100. For more, ask for the next page with ``cursor``.

        Returns:
            A new query with this limit.

        Raises:
            ValueError: It is not a whole number from 1 to 100.

        Example:
            >>> from ferricstore import FlowFields, FlowQuery
            >>> newest = (
            ...     FlowQuery.runs()
            ...     .where(FlowFields.partition_key.eq("shop"))
            ...     .order_by(FlowFields.updated_at_ms.desc())
            ...     .limit(1)
            ...     .return_records()
            ... )
            >>> client.query(newest).page.has_more
            False
        """
        if type(value) is not int or not 1 <= value <= MAX_FLOW_QUERY_RESULTS:
            raise ValueError(f"FLOW.QUERY limit must be between 1 and {MAX_FLOW_QUERY_RESULTS}")
        return replace(self, _result_limit=value)

    def cursor(self, value: Any) -> FlowQuery:
        """Ask for the page after the one you have.

        A cursor lasts 5 minutes and belongs to this query: the same conditions, values and
        order. The limit and the returned fields may change.

        Args:
            value: ``result.page.cursor`` of the last answer, or a :func:`flow_param`.

        Returns:
            A new query for the next page.

        Example:
            Go through all orders of a shop, two at a time:

            >>> from ferricstore import CreateItem, FlowFields, FlowQuery
            >>> orders = [CreateItem(f"order-{number}") for number in range(5)]
            >>> client.create_many("shop", orders, type="order")
            b'OK'
            >>> query = (
            ...     FlowQuery.runs()
            ...     .where(FlowFields.partition_key.eq("shop"))
            ...     .order_by(FlowFields.updated_at_ms.asc())
            ...     .limit(2)
            ...     .return_records(FlowFields.run_id)
            ... )
            >>> answer = client.query(query)
            >>> seen = len(answer.records)
            >>> while answer.page.has_more:
            ...     answer = client.query(query.cursor(answer.page.cursor))
            ...     seen += len(answer.records)
            >>> seen
            5
        """

        return replace(self, _page_cursor=_operand(value))

    def return_record(self, *projection: FlowField | FlowEventField | FlowRunMapField) -> FlowQuery:
        """Ask for one Flow, by its ``run_id``.

        Args:
            *projection: Only these fields, at most 32. The whole record without payload, result
                and error when none are given.

        Returns:
            A new query. Its answer has one record, or none when there is no such Flow.

        Raises:
            ValueError: Too many fields, the same one twice, or one that events have.

        Example:
            >>> from ferricstore import FlowFields, FlowQuery
            >>> client.create("order-1", type="order", partition_key="shop")
            b'OK'
            >>> order = FlowQuery.runs().where(
            ...     FlowFields.partition_key.eq("shop"), FlowFields.run_id.eq("order-1")
            ... )
            >>> client.query(order.return_record(FlowFields.state)).records
            ({b'state': b'queued'},)
        """
        _validate_projection(self.source, projection)
        return replace(self, _return_shape="record", _projection=projection)

    def return_records(
        self, *projection: FlowField | FlowEventField | FlowRunMapField
    ) -> FlowQuery:
        """Ask for a page of Flows or events. It needs ``order_by`` and ``limit``.

        Args:
            *projection: Only these fields, at most 32. Name what you need: it makes the answer
                smaller. The whole record without payload, result and error when none are given.

        Returns:
            A new query.

        Raises:
            ValueError: Too many fields, the same one twice, or one the source does not have.

        Example:
            >>> from ferricstore import FlowFields, FlowQuery
            >>> client.create(
            ...     "order-1", type="order", partition_key="shop", attributes={"plan": "pro"}
            ... )
            b'OK'
            >>> query = (
            ...     FlowQuery.runs()
            ...     .where(FlowFields.partition_key.eq("shop"))
            ...     .order_by(FlowFields.updated_at_ms.desc())
            ...     .limit(10)
            ...     .return_records(FlowFields.run_id, FlowFields.attribute("plan"))
            ... )
            >>> client.query(query).records
            ({b'id': b'order-1', b'attributes': {b'plan': b'pro'}},)
        """
        _validate_projection(self.source, projection)
        return replace(self, _return_shape="records", _projection=projection)

    def return_count(self) -> FlowQuery:
        """Ask only how many Flows match.

        The server still reads every Flow that matches ``type`` and ``state``.

        Returns:
            A new query. Its answer has ``count`` and no ``records``.

        Example:
            >>> from ferricstore import FlowFields, FlowQuery
            >>> busy = FlowQuery.runs().where(
            ...     FlowFields.partition_key.eq("shop"), FlowFields.state.in_("queued", "running")
            ... )
            >>> client.query(busy.return_count()).count
            0
        """
        return replace(self, _return_shape="count", _projection=())

    def bind(
        self,
        params: Mapping[str, Any] | None = None,
        /,
        **values: Any,
    ) -> FlowQuery:
        """Fill in the values that ``flow_param`` left open.

        Args:
            params: The values by name, for names that are no Python words.
            **values: The values by name.

        Returns:
            A new query with these values. You can fill in the rest later.

        Raises:
            ValueError: The query has no such name, or it has a value already.

        Example:
            One query for every shop:

            >>> from ferricstore import FlowFields, FlowQuery, flow_param
            >>> orders_of = (
            ...     FlowQuery.runs()
            ...     .where(FlowFields.partition_key.eq(flow_param("shop")))
            ...     .return_count()
            ... )
            >>> [client.query(orders_of.bind(shop=name)).count for name in ("north", "south")]
            [0, 0]
        """

        supplied: dict[str, Any] = {}
        if params is not None:
            if not isinstance(params, Mapping):
                raise TypeError("FlowQuery.bind params must be a mapping")
            supplied = normalize_flow_query_params(params)
        duplicates = supplied.keys() & values.keys()
        if duplicates:
            names = ", ".join(sorted(duplicates))
            raise ValueError(f"Flow query binding provided more than once: {names}")
        normalized_values = normalize_flow_query_params(values)
        if len(supplied) + len(normalized_values) > FLOW_QUERY_MAX_PARAMETERS:
            raise ValueError(f"FLOW.QUERY accepts at most {FLOW_QUERY_MAX_PARAMETERS} parameters")
        supplied.update(normalized_values)
        normalized = supplied

        required = self._parameter_names()
        unknown = normalized.keys() - required
        if unknown:
            names = ", ".join(sorted(unknown))
            raise ValueError(f"unknown Flow query binding: {names}")

        current = dict(self._bindings)
        rebound = normalized.keys() & current.keys()
        if rebound:
            names = ", ".join(sorted(rebound))
            raise ValueError(f"Flow query parameter is already bound: {names}")

        current.update(normalized)
        return replace(self, _bindings=tuple(sorted(current.items())))

    def compile(self) -> tuple[str, dict[str, Any]]:
        """Turn the query into its text and parameters, for a log or another client.

        ``client.query`` does this for you.

        Returns:
            The query text and a dict of its parameters.

        Raises:
            ValueError: A part is missing, or a ``flow_param`` has no value.

        Example:
            >>> from ferricstore import FlowFields, FlowQuery, flow_param
            >>> query = FlowQuery.runs().where(FlowFields.partition_key.eq(flow_param("shop")))
            >>> text, params = query.return_count().bind(shop="north").compile()
            >>> text
            'FROM runs WHERE partition_key = @shop RETURN COUNT'
            >>> params
            {'shop': 'north'}
        """

        self._validate_shape()
        required = self._parameter_names()
        bound = dict(self._bindings)
        missing = required - bound.keys()
        if missing:
            names = ", ".join(sorted(missing))
            raise ValueError(f"missing Flow query binding: {names}")
        unknown = bound.keys() - required
        if unknown:
            names = ", ".join(sorted(unknown))
            raise ValueError(f"unknown Flow query binding: {names}")

        return_shape = self._return_shape
        if return_shape is None:
            _shape_error("a return shape is required")
        return compile_flow_query(
            source=self.source,
            predicates=self.predicates,
            orders=self.orders,
            result_limit=self._result_limit,
            page_cursor=self._page_cursor,
            return_shape=return_shape,
            projection=self._projection,
            bindings=bound,
        )

    def _routing_hint(self) -> tuple[Literal["partition", "auto_id"], str | bytes] | None:
        """Return the validated routing scope after :meth:`compile` succeeds."""

        bindings = dict(self._bindings)
        for field_name in ("partition_key", "run_id"):
            kind: Literal["partition", "auto_id"] = (
                "partition" if field_name == "partition_key" else "auto_id"
            )
            for predicate in self.predicates:
                if predicate.operator != "eq" or predicate.field.name != field_name:
                    continue
                operand = predicate.operands[0]
                value = (
                    bindings.get(operand.name)
                    if isinstance(operand, FlowQueryParameter)
                    else operand.value
                )
                if isinstance(value, (str, bytes)):
                    return kind, value
        return None

    def _parameter_names(self) -> set[str]:
        names = {
            operand.name
            for predicate in self.predicates
            for operand in predicate.operands
            if isinstance(operand, FlowQueryParameter)
        }
        if isinstance(self._page_cursor, FlowQueryParameter):
            names.add(self._page_cursor.name)
        return names

    def _validate_shape(self) -> None:
        if not self.predicates or self._return_shape is None:
            _shape_error("WHERE predicates and a return shape are required")
        if len(self.predicates) > MAX_FLOW_QUERY_PREDICATES:
            _shape_error(f"at most {MAX_FLOW_QUERY_PREDICATES} predicates are supported")

        if self._return_shape == "record":
            self._validate_point_shape()
        elif self._return_shape == "count":
            self._validate_count_shape()
        else:
            self._validate_collection_shape()

    def _validate_point_shape(self) -> None:
        if (
            self.source != "runs"
            or self.orders
            or self._result_limit is not None
            or self._page_cursor is not None
        ):
            _shape_error("RETURN RECORD is only valid for an unpaginated run point read")
        fields = _equality_fields(self.predicates)
        if fields not in [("run_id",), ("partition_key", "run_id"), ("run_id", "partition_key")]:
            _shape_error("a point read requires run_id and optional partition_key equality")

    def _validate_count_shape(self) -> None:
        if (
            self.source != "runs"
            or self.orders
            or self._result_limit is not None
            or self._page_cursor is not None
        ):
            _shape_error("RETURN COUNT supports run predicates without ordering or pagination")
        _require_partition_scope(self.predicates)

    def _validate_collection_shape(self) -> None:
        if not self.orders or self._result_limit is None:
            _shape_error("RETURN RECORDS requires ORDER BY and LIMIT")
        if self.source == "events":
            fields = _equality_fields(self.predicates)
            if fields not in [
                ("run_id",),
                ("partition_key", "run_id"),
                ("run_id", "partition_key"),
            ]:
                _shape_error("event history requires run_id and optional partition_key equality")
            if len(self.orders) != 1 or self.orders[0].field.name != "event_id":
                _shape_error("event history must order by event_id")
            return

        fields = _equality_fields(self.predicates)
        if len(fields) == 2 and set(fields) == {"partition_key", "run_id"}:
            _shape_error("partition_key/run_id point queries must use RETURN RECORD")
        _require_partition_scope(self.predicates)
        if any(order.field.value_kind != "integer" for order in self.orders):
            _shape_error("run collections may order only by integer fields")


def _equality_fields(predicates: tuple[FlowPredicate, ...]) -> tuple[str, ...]:
    if any(predicate.operator != "eq" for predicate in predicates):
        return ()
    return tuple(predicate.field.name for predicate in predicates)


def _require_partition_scope(predicates: tuple[FlowPredicate, ...]) -> None:
    partition_predicates = [
        predicate for predicate in predicates if predicate.field.name == "partition_key"
    ]
    if len(partition_predicates) != 1 or partition_predicates[0].operator != "eq":
        _shape_error("run collections and counts require one partition_key equality")


def _validate_projection(
    source: FlowQuerySource,
    projection: tuple[FlowField | FlowEventField | FlowRunMapField, ...],
) -> None:
    if len(projection) > FLOW_QUERY_MAX_RETURN_FIELDS:
        raise ValueError(
            f"FLOW.QUERY accepts at most {FLOW_QUERY_MAX_RETURN_FIELDS} projection fields"
        )

    selectors: list[str] = []
    for query_field in projection:
        if not isinstance(query_field, (FlowField, FlowEventField, FlowRunMapField)):
            raise TypeError("Flow query projection fields must be Flow field selectors")

        if source == "runs":
            if isinstance(query_field, FlowEventField):
                raise ValueError("runs projection does not support an event field")
            if isinstance(query_field, FlowField) and query_field.name == "event_id":
                raise ValueError("runs projection does not support event_id")
        elif isinstance(query_field, FlowRunMapField):
            raise ValueError(f"events projection does not support {query_field.selector}")
        elif isinstance(query_field, FlowField) and query_field.name != "event_id":
            raise ValueError(f"events projection does not support {query_field.name}")

        selectors.append(query_field.selector)

    if len(selectors) != len(set(selectors)):
        raise ValueError("Flow query return projection contains a duplicate projection field")


def _shape_error(detail: str) -> NoReturn:
    raise ValueError(f"invalid Flow query shape: {detail}")


__all__ = ["FlowQuery", "FlowQueryReturn", "FlowQuerySource"]
