"""The fields, conditions and orders a :class:`FlowQuery` is made of."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, ClassVar

from ferricstore.flow_query_limits import (
    FLOW_QUERY_MAX_IN_VALUES as MAX_FLOW_QUERY_IN_VALUES,
)
from ferricstore.flow_query_limits import (
    FLOW_QUERY_MAX_METADATA_NAME_BYTES as MAX_FLOW_QUERY_METADATA_NAME_BYTES,
)
from ferricstore.flow_query_limits import (
    FLOW_QUERY_MAX_ORDER_FIELDS as MAX_FLOW_QUERY_ORDER_FIELDS,
)
from ferricstore.flow_query_limits import (
    FLOW_QUERY_MAX_PREDICATES as MAX_FLOW_QUERY_PREDICATES,
)
from ferricstore.flow_query_limits import (
    FLOW_QUERY_MAX_RESULTS as MAX_FLOW_QUERY_RESULTS,
)
from ferricstore.flow_query_request import (
    normalize_flow_query_parameter,
    validate_flow_query_parameter_name,
)
from ferricstore.flow_query_selectors import (
    flow_metadata_selector,
    normalize_flow_selector_segment,
)

_GENERATED_PARAMETER_PREFIX = "_fql_"

_INTEGER_FIELDS = frozenset(
    {
        "version",
        "priority",
        "created_at_ms",
        "updated_at_ms",
        "next_run_at_ms",
        "lease_deadline_ms",
        "attempts",
        "max_active_ms",
    }
)
_KEYWORD_FIELDS = frozenset(
    {
        "partition_key",
        "run_id",
        "event_id",
        "type",
        "state",
        "run_state",
        "parent_flow_id",
        "root_flow_id",
        "correlation_id",
    }
)
_BUILTIN_FIELDS = _INTEGER_FIELDS | _KEYWORD_FIELDS
_ORDERABLE_FIELDS = _INTEGER_FIELDS | {"event_id"}
_TIME_FIELDS = frozenset({"created_at_ms", "updated_at_ms", "next_run_at_ms", "lease_deadline_ms"})
_PREDICATE_ARITIES: dict[str, int | None] = {
    "eq": 1,
    "in": None,
    "between": 2,
    "from_to": 2,
    "null": 0,
    "missing": 0,
}


@dataclass(frozen=True, slots=True)
class FlowEventField:
    """What to return of an event: all its ``fields``, or one of them.

    Made by ``FlowFields.fields`` and ``FlowFields.event_field(name)``.

    Example:
        >>> from ferricstore import FlowFields
        >>> FlowFields.event_field("event").selector
        "fields['event']"
    """

    _metadata_name: str | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        """Refuse values that could not work, before anything is sent."""
        if self._metadata_name is not None:
            normalize_flow_selector_segment(
                self._metadata_name,
                "event field",
                maximum_bytes=MAX_FLOW_QUERY_METADATA_NAME_BYTES,
                reject_reserved=True,
            )

    @property
    def selector(self) -> str:
        """How the field is written in the query text."""
        if self._metadata_name is None:
            return "fields"
        return flow_metadata_selector("fields", self._metadata_name)


@dataclass(frozen=True, slots=True)
class FlowRunMapField:
    """What to return of a Flow: all its attributes, or all its state facts.

    Use ``FlowFields.attributes`` and ``FlowFields.state_metadata``.

    Attributes:
        selector: ``"attributes"`` or ``"state_meta"``.

    Raises:
        ValueError: ``selector`` is something else.

    Example:
        >>> from ferricstore import FlowFields
        >>> FlowFields.attributes.selector
        'attributes'
    """

    selector: str

    def __post_init__(self) -> None:
        """Refuse values that could not work, before anything is sent."""
        if not isinstance(self.selector, str):
            raise TypeError("Flow run map field must be text")
        if self.selector not in {"attributes", "state_meta"}:
            raise ValueError(f"unsupported Flow run map field {self.selector!r}")


@dataclass(frozen=True, slots=True)
class FlowQueryParameter:
    """A value in a query that you fill in later. Made by :func:`flow_param`.

    Attributes:
        name: The name to use with ``bind``.

    Raises:
        ValueError: The name is no name the query language allows, or begins with ``_fql_``.

    Example:
        >>> from ferricstore import flow_param
        >>> flow_param("shop").name
        'shop'
    """

    name: str

    def __post_init__(self) -> None:
        """Refuse values that could not work, before anything is sent."""
        if not isinstance(self.name, str):
            raise TypeError("Flow query parameter name must be text")
        validate_flow_query_parameter_name(self.name)
        if self.name.startswith(_GENERATED_PARAMETER_PREFIX):
            raise ValueError(
                f"Flow query parameter names beginning with {_GENERATED_PARAMETER_PREFIX!r} "
                "are reserved"
            )


def flow_param(name: str) -> FlowQueryParameter:
    """Leave a value of a query open, to fill in with ``FlowQuery.bind``.

    Args:
        name: The name to use with ``bind``. Letters, digits and ``_``.

    Returns:
        A :class:`FlowQueryParameter`. Use it in place of a value.

    Raises:
        ValueError: The name is not allowed.

    Example:
        >>> from ferricstore import FlowFields, FlowQuery, flow_param
        >>> count = FlowQuery.runs().where(FlowFields.partition_key.eq(flow_param("shop")))
        >>> client.query(count.return_count().bind(shop="north")).count
        0
    """

    return FlowQueryParameter(name)


@dataclass(frozen=True, slots=True)
class _FlowBoundValue:
    value: Any = field(repr=False)


_FlowOperand = FlowQueryParameter | _FlowBoundValue


@dataclass(frozen=True, slots=True)
class FlowPredicate:
    """One condition of a query. Made by the methods of :class:`FlowField`.

    Attributes:
        field: The field it looks at.
        operator: ``"eq"``, ``"in"``, ``"between"``, ``"from_to"``, ``"null"`` or
            ``"missing"``.
        operands: The values it compares with.

    Example:
        >>> from ferricstore import FlowFields
        >>> FlowFields.state.eq("failed").operator
        'eq'
    """

    field: FlowField
    operator: str
    operands: tuple[_FlowOperand, ...] = ()

    def __post_init__(self) -> None:
        """Refuse values that could not work, before anything is sent."""
        if not isinstance(self.field, FlowField):
            raise TypeError("FlowPredicate field must be a FlowField")
        object.__setattr__(self, "operands", tuple(self.operands))
        if not all(
            isinstance(operand, (FlowQueryParameter, _FlowBoundValue)) for operand in self.operands
        ):
            raise TypeError("FlowPredicate operands must be Flow query values")
        if self.operator not in _PREDICATE_ARITIES:
            raise ValueError(f"unsupported Flow query predicate {self.operator!r}")
        expected = _PREDICATE_ARITIES[self.operator]
        if expected is not None and len(self.operands) != expected:
            raise ValueError(f"Flow query predicate {self.operator!r} has an invalid arity")
        if self.operator == "in" and not 1 <= len(self.operands) <= MAX_FLOW_QUERY_IN_VALUES:
            raise ValueError(f"Flow query IN requires 1..{MAX_FLOW_QUERY_IN_VALUES} values")


@dataclass(frozen=True, slots=True)
class FlowOrder:
    """What a query sorts by. Made by ``field.asc()`` and ``field.desc()``.

    Attributes:
        field: The field.
        direction: ``"ASC"`` or ``"DESC"``.

    Raises:
        ValueError: The field cannot be sorted by.

    Example:
        >>> from ferricstore import FlowFields
        >>> FlowFields.updated_at_ms.desc().direction
        'DESC'
    """

    field: FlowField
    direction: str

    def __post_init__(self) -> None:
        """Refuse values that could not work, before anything is sent."""
        if not isinstance(self.field, FlowField):
            raise TypeError("FlowOrder field must be a FlowField")
        if self.direction not in {"ASC", "DESC"}:
            raise ValueError("Flow query order direction must be ASC or DESC")
        if not self.field.orderable:
            raise ValueError(f"Flow query field {self.field.selector!r} cannot be ordered")


@dataclass(frozen=True, slots=True)
class FlowField:
    """A field of a Flow, to filter, sort or return by.

    Take one from :class:`FlowFields`. Its methods make the conditions.

    Attributes:
        name: The field's name.

    Raises:
        ValueError: There is no such field.

    Example:
        >>> from ferricstore import FlowFields, FlowQuery
        >>> client.create("order-1", type="order", partition_key="shop", attributes={"plan": "pro"})
        b'OK'
        >>> pro = FlowQuery.runs().where(
        ...     FlowFields.partition_key.eq("shop"), FlowFields.attribute("plan").eq("pro")
        ... )
        >>> client.query(pro.return_count()).count
        1
    """

    name: str
    _state: str | None = field(default=None, repr=False)
    _metadata_name: str | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        """Refuse values that could not work, before anything is sent."""
        if not isinstance(self.name, str):
            raise TypeError("Flow query field name must be text")
        normalized = self.name.lower()
        if not self.name.isascii():
            raise ValueError(f"unsupported Flow query field {self.name!r}")
        if self._state is None and self._metadata_name is None:
            if normalized not in _BUILTIN_FIELDS:
                raise ValueError(f"unsupported Flow query field {self.name!r}")
            object.__setattr__(self, "name", normalized)
            return
        if normalized == "attribute" and self._state is None:
            normalize_flow_selector_segment(
                self._metadata_name,
                "attribute",
                maximum_bytes=MAX_FLOW_QUERY_METADATA_NAME_BYTES,
                reject_reserved=True,
            )
            object.__setattr__(self, "name", normalized)
            return
        if normalized == "state_meta" and self._state is not None:
            normalize_flow_selector_segment(
                self._state,
                "state_meta state",
                maximum_bytes=MAX_FLOW_QUERY_METADATA_NAME_BYTES,
                reject_reserved=False,
            )
            normalize_flow_selector_segment(
                self._metadata_name,
                "state_meta key",
                maximum_bytes=MAX_FLOW_QUERY_METADATA_NAME_BYTES,
                reject_reserved=True,
            )
            object.__setattr__(self, "name", normalized)
            return
        raise ValueError("invalid Flow query metadata field")

    @classmethod
    def attribute(cls, name: str) -> FlowField:
        """The field for one attribute. ``FlowFields.attribute`` is the same.

        Args:
            name: The attribute's name, up to 64 bytes.

        Returns:
            The field.

        Raises:
            ValueError: The name is empty, too long or reserved.

        Example:
            >>> from ferricstore import FlowField
            >>> FlowField.attribute("plan").eq("pro").operator
            'eq'
        """
        return cls("attribute", _metadata_name=name)

    @classmethod
    def state_meta(cls, state: str, name: str) -> FlowField:
        """The field for one state fact. ``FlowFields.state_meta`` is the same.

        Args:
            state: The state the fact is about.
            name: The fact's name, up to 64 bytes.

        Returns:
            The field.

        Raises:
            ValueError: A name is empty, too long or reserved.

        Example:
            >>> from ferricstore import FlowField
            >>> FlowField.state_meta("failed", "reason").eq("timeout").operator
            'eq'
        """
        return cls("state_meta", _state=state, _metadata_name=name)

    @property
    def selector(self) -> str:
        """How the field is written in the query text."""
        if self.name == "attribute":
            metadata_name = self._metadata_name
            if metadata_name is None:
                raise ValueError("invalid Flow query attribute field")
            return flow_metadata_selector("attribute", metadata_name)
        if self.name == "state_meta":
            state = self._state
            metadata_name = self._metadata_name
            if state is None or metadata_name is None:
                raise ValueError("invalid Flow query state_meta field")
            return flow_metadata_selector("state_meta", state, metadata_name)
        return self.name

    @property
    def value_kind(self) -> str:
        """What its values are: ``"integer"``, ``"keyword"`` for text, or ``"dynamic"`` for an
        attribute or state fact, which can be either.
        """
        if self.name in _INTEGER_FIELDS:
            return "integer"
        if self.name in _KEYWORD_FIELDS:
            return "keyword"
        return "dynamic"

    @property
    def orderable(self) -> bool:
        """Whether ``asc()`` and ``desc()`` work: for numbers, times and ``event_id``."""
        return self.name in _ORDERABLE_FIELDS and self._metadata_name is None

    @property
    def is_time(self) -> bool:
        """Whether it is a time, for which ``from_to`` works."""
        return self.name in _TIME_FIELDS and self._metadata_name is None

    @property
    def is_metadata(self) -> bool:
        """Whether it is an attribute or a state fact, not a field that every Flow has."""
        return self._metadata_name is not None

    def eq(self, value: Any) -> FlowPredicate:
        """The field is equal to this value.

        The kind counts: the text ``"5"`` is not equal to the number 5. An attribute that is a
        list matches when one of its items does.

        Args:
            value: The value, or a :func:`flow_param`.

        Returns:
            The condition, for ``where``.

        Example:
            >>> from ferricstore import FlowFields, FlowQuery
            >>> failed = FlowQuery.runs().where(
            ...     FlowFields.partition_key.eq("shop"), FlowFields.state.eq("failed")
            ... )
            >>> client.query(failed.return_count()).count
            0
        """
        return FlowPredicate(self, "eq", (_operand(value),))

    def in_(self, *values: Any) -> FlowPredicate:
        """The field is equal to one of these values.

        Args:
            *values: 1 to 20 different values.

        Returns:
            The condition, for ``where``.

        Raises:
            ValueError: There are no values or more than 20.

        Example:
            >>> from ferricstore import FlowFields, FlowQuery
            >>> open_orders = FlowQuery.runs().where(
            ...     FlowFields.partition_key.eq("shop"), FlowFields.state.in_("queued", "running")
            ... )
            >>> client.query(open_orders.return_count()).count
            0
        """
        if not values:
            raise ValueError("Flow query IN requires at least one value")
        if len(values) > MAX_FLOW_QUERY_IN_VALUES:
            raise ValueError(f"Flow query IN accepts at most {MAX_FLOW_QUERY_IN_VALUES} values")
        return FlowPredicate(self, "in", tuple(_operand(value) for value in values))

    def between(self, lower: Any, upper: Any) -> FlowPredicate:
        """The field is in this range, both ends included.

        There is no "greater than": give a far upper end instead.

        Args:
            lower: The smallest value.
            upper: The largest value.

        Returns:
            The condition, for ``where``.

        Example:
            Flows that were tried three times or more:

            >>> from ferricstore import FlowFields, FlowQuery
            >>> hard = FlowQuery.runs().where(
            ...     FlowFields.partition_key.eq("shop"), FlowFields.attempts.between(3, 1_000)
            ... )
            >>> client.query(hard.return_count()).count
            0
        """
        return FlowPredicate(self, "between", (_operand(lower), _operand(upper)))

    def from_to(self, lower: Any, upper: Any) -> FlowPredicate:
        """The time is in this range, the end left out.

        Use it for days and hours: the end of one is the start of the next.

        Args:
            lower: The first moment, in milliseconds since 1970.
            upper: The moment after the last one.

        Returns:
            The condition, for ``where``.

        Raises:
            ValueError: The field is no time. Use ``between``.

        Example:
            What was created in the last hour:

            >>> import time
            >>> from ferricstore import FlowFields, FlowQuery
            >>> client.create("order-1", type="order", partition_key="shop")
            b'OK'
            >>> now = int(time.time() * 1000) + 1_000
            >>> last_hour = FlowQuery.runs().where(
            ...     FlowFields.partition_key.eq("shop"),
            ...     FlowFields.created_at_ms.from_to(now - 3_600_000, now),
            ... )
            >>> client.query(last_hour.return_count()).count
            1
        """
        if not self.is_time:
            raise ValueError("Flow query FROM/TO requires a timestamp field")
        return FlowPredicate(self, "from_to", (_operand(lower), _operand(upper)))

    def is_null(self) -> FlowPredicate:
        """The field is not set, such as ``parent_flow_id`` of a Flow without a parent.

        For an attribute that was never given use ``is_missing``.

        Returns:
            The condition, for ``where``.

        Example:
            >>> from ferricstore import FlowFields, FlowQuery
            >>> client.create("order-1", type="order", partition_key="shop")
            b'OK'
            >>> without_parent = FlowQuery.runs().where(
            ...     FlowFields.partition_key.eq("shop"), FlowFields.parent_flow_id.is_null()
            ... )
            >>> client.query(without_parent.return_count()).count
            1
        """
        return FlowPredicate(self, "null")

    def is_missing(self) -> FlowPredicate:
        """The Flow does not have this attribute or state fact.

        Returns:
            The condition, for ``where``.

        Example:
            >>> from ferricstore import FlowFields, FlowQuery
            >>> client.create("order-1", type="order", partition_key="shop")
            b'OK'
            >>> without_plan = FlowQuery.runs().where(
            ...     FlowFields.partition_key.eq("shop"), FlowFields.attribute("plan").is_missing()
            ... )
            >>> client.query(without_plan.return_count()).count
            1
        """
        return FlowPredicate(self, "missing")

    def asc(self) -> FlowOrder:
        """Sort by this field, the smallest or oldest first. Flows without it come last.

        Returns:
            The order, for ``order_by``.

        Raises:
            ValueError: The field cannot be sorted by.

        Example:
            >>> from ferricstore import FlowFields
            >>> FlowFields.created_at_ms.asc().direction
            'ASC'
        """
        return FlowOrder(self, "ASC")

    def desc(self) -> FlowOrder:
        """Sort by this field, the largest or newest first. Flows without it come last.

        Returns:
            The order, for ``order_by``.

        Raises:
            ValueError: The field cannot be sorted by.

        Example:
            >>> from ferricstore import FlowFields
            >>> FlowFields.updated_at_ms.desc().direction
            'DESC'
        """
        return FlowOrder(self, "DESC")


class FlowFields:
    """All fields a query can use.

    Attributes:
        partition_key: The Flow's partition.
        run_id: The Flow's id. It comes back as ``id``.
        event_id: The event's id. Event queries only.
        type: The Flow's type.
        state: The state it is in; ``"running"`` while a worker holds it.
        version: A number that grows with each change.
        priority: 0, 1 or 2.
        created_at_ms: When it was created, in milliseconds since 1970.
        updated_at_ms: When it last changed.
        next_run_at_ms: When it may be claimed next.
        lease_deadline_ms: When the worker's lease runs out.
        attempts: How often work on it was started in its state.
        run_state: The state a running Flow was claimed from.
        max_active_ms: How long it may take before the server gives up on it.
        parent_flow_id: The Flow that started it as a child.
        root_flow_id: The Flow it all began with.
        correlation_id: Your own id for what belongs together.
        attributes: All attributes, to return only.
        state_metadata: All state facts, to return only.
        fields: All fields of an event, to return only.

    Example:
        >>> from ferricstore import FlowFields, FlowQuery
        >>> running = FlowQuery.runs().where(
        ...     FlowFields.partition_key.eq("shop"), FlowFields.state.eq("running")
        ... )
        >>> client.query(running.return_count()).count
        0
    """

    partition_key: ClassVar[FlowField] = FlowField("partition_key")
    run_id: ClassVar[FlowField] = FlowField("run_id")
    event_id: ClassVar[FlowField] = FlowField("event_id")
    type: ClassVar[FlowField] = FlowField("type")
    state: ClassVar[FlowField] = FlowField("state")
    version: ClassVar[FlowField] = FlowField("version")
    priority: ClassVar[FlowField] = FlowField("priority")
    created_at_ms: ClassVar[FlowField] = FlowField("created_at_ms")
    updated_at_ms: ClassVar[FlowField] = FlowField("updated_at_ms")
    next_run_at_ms: ClassVar[FlowField] = FlowField("next_run_at_ms")
    lease_deadline_ms: ClassVar[FlowField] = FlowField("lease_deadline_ms")
    attempts: ClassVar[FlowField] = FlowField("attempts")
    run_state: ClassVar[FlowField] = FlowField("run_state")
    max_active_ms: ClassVar[FlowField] = FlowField("max_active_ms")
    parent_flow_id: ClassVar[FlowField] = FlowField("parent_flow_id")
    root_flow_id: ClassVar[FlowField] = FlowField("root_flow_id")
    correlation_id: ClassVar[FlowField] = FlowField("correlation_id")
    attributes: ClassVar[FlowRunMapField] = FlowRunMapField("attributes")
    state_metadata: ClassVar[FlowRunMapField] = FlowRunMapField("state_meta")
    fields: ClassVar[FlowEventField] = FlowEventField()

    @staticmethod
    def attribute(name: str) -> FlowField:
        """The field for one attribute.

        Args:
            name: The attribute's name, up to 64 bytes.

        Returns:
            The field.

        Raises:
            ValueError: The name is empty, too long or reserved.

        Example:
            >>> from ferricstore import FlowFields, FlowQuery
            >>> client.create(
            ...     "order-1", type="order", partition_key="shop", attributes={"plan": "pro"}
            ... )
            b'OK'
            >>> pro = FlowQuery.runs().where(
            ...     FlowFields.partition_key.eq("shop"), FlowFields.attribute("plan").eq("pro")
            ... )
            >>> client.query(pro.return_count()).count
            1
        """
        return FlowField.attribute(name)

    @staticmethod
    def state_meta(state: str, name: str) -> FlowField:
        """The field for one state fact.

        Args:
            state: The state the fact is about.
            name: The fact's name, up to 64 bytes.

        Returns:
            The field.

        Raises:
            ValueError: A name is empty, too long or reserved.

        Example:
            >>> from ferricstore import FlowFields, FlowQuery
            >>> timeouts = FlowQuery.runs().where(
            ...     FlowFields.partition_key.eq("shop"),
            ...     FlowFields.state_meta("failed", "reason").eq("timeout"),
            ... )
            >>> client.query(timeouts.return_count()).count
            0
        """
        return FlowField.state_meta(state, name)

    @staticmethod
    def event_field(name: str) -> FlowEventField:
        """One field of an event, to return in an event query.

        Args:
            name: The field's name, such as ``"event"`` or ``"state"``.

        Returns:
            A :class:`FlowEventField`.

        Raises:
            ValueError: The name is empty, too long or reserved.

        Example:
            >>> from ferricstore import FlowFields
            >>> FlowFields.event_field("state").selector
            "fields['state']"
        """
        return FlowEventField(name)


def _operand(value: Any) -> _FlowOperand:
    if isinstance(value, FlowQueryParameter):
        return value
    return _FlowBoundValue(normalize_flow_query_parameter(value, name="generated"))


__all__ = [
    "MAX_FLOW_QUERY_IN_VALUES",
    "MAX_FLOW_QUERY_ORDER_FIELDS",
    "MAX_FLOW_QUERY_PREDICATES",
    "MAX_FLOW_QUERY_RESULTS",
    "FlowEventField",
    "FlowField",
    "FlowFields",
    "FlowOrder",
    "FlowPredicate",
    "FlowQueryParameter",
    "FlowRunMapField",
    "flow_param",
]
