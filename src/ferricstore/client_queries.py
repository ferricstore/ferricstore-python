"""Methods of :class:`FlowClient` that read, search and count Flows."""

from __future__ import annotations

import builtins
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, cast

from ferricstore.child_results import ChildGroupResults, child_group_get_args, read_child_group
from ferricstore.client_helpers import (
    _append,
    _append_attributes,
    _append_bool,
    _append_named_counts,
    _append_named_values,
    _append_payload_return,
    _append_value_return,
    _has_named_item_values,
    _merge_named_map,
    _normalize_admin_response,
    _parse_kv_response,
    _spawn_child_item_map,
    _spawn_targets,
)
from ferricstore.client_state import _ClientMixinBase
from ferricstore.config_validation import normalize_optional_max_active_ms
from ferricstore.errors import FerricStoreError
from ferricstore.flow_query_api import (
    FlowQueryInput,
    resolve_flow_explain_input,
    resolve_flow_query_input,
)
from ferricstore.flow_query_builder import (
    _lineage_query_options,
    build_flow_failure_query,
    build_flow_lineage_query,
    build_flow_list_query,
    build_flow_search_query,
    build_flow_stuck_query,
    build_flow_terminal_query,
)
from ferricstore.flow_query_request import (
    build_flow_query_args,
    has_explain_prefix,
    normalize_flow_query_deadline,
    validate_flow_query_index_id,
    validate_flow_query_text,
)
from ferricstore.flow_query_response import (
    decode_flow_explain_result,
    decode_flow_query_error,
    decode_flow_query_index_status,
    decode_flow_query_result,
)
from ferricstore.flow_query_retry import execute_flow_query_read_with_retry
from ferricstore.flow_query_types import (
    FlowExplainResult,
    FlowQueryIndexStatus,
    FlowQueryResult,
)
from ferricstore.flow_routing import flow_logical_partition_routing_key
from ferricstore.types import (
    ChildSpec,
    FlowRecord,
)


class _ClientQueriesMixin(_ClientMixinBase):
    if TYPE_CHECKING:
        _index_query: Callable[..., builtins.list[FlowRecord]]
        _record: Callable[[dict[Any, Any]], FlowRecord]
        value_mget: Callable[..., builtins.list[Any]]
        _records: Callable[[Any], builtins.list[FlowRecord]]

    def get(
        self,
        id: str,
        *,
        partition_key: str | bytes | None = None,
        values: builtins.list[str] | None = None,
        value_max_bytes: int | None = None,
        payload: bool = False,
        payload_max_bytes: int | None = None,
    ) -> FlowRecord | None:
        """Read one Flow by its id: its state, named values, attributes and family.

        Use it to answer "where is my order?". It takes no lease and changes nothing.

        Args:
            id: The Flow.
            partition_key: The partition it was created with. Leave it out for a Flow
                created without one.
            values: Names of the named values to return with it.
            value_max_bytes: Leave out a named value larger than this many bytes;
                ``value_omitted`` names it and ``value_sizes`` has its size.
                ferricstore2 up to 0.2.13 and FerricStore up to 0.12.26 send every value
                whole.
            payload: ``True`` adds the payload, the result and the error, run through the
                client's codec. Without it those three are ``None``.
            payload_max_bytes: Leave out a payload, result or error larger than this many
                bytes; ``flow.payload_omitted`` and its siblings say so. 64 KiB, the most,
                when left out.

        Returns:
            The Flow, or ``None`` when there is no such Flow in this partition.
            ``flow.raw`` has everything the server sent, also what has no field of its own.

        Example:
            >>> client.create("order-1", type="order", values={"address": "Oslo"})
            b'OK'
            >>> flow = client.get("order-1", values=["address"])
            >>> flow.state, flow.values, flow.attempts
            ('queued', {'address': b'Oslo'}, 0)

            Show the customer what went wrong::

                flow = client.get("order-1", payload=True)
                if flow.state == "failed":
                    print("We could not send it:", flow.error)
        """
        args: builtins.list[Any] = ["FLOW.GET", id]
        _append(args, "PARTITION", partition_key)
        _append_value_return(args, values=values, value_max_bytes=value_max_bytes)
        _append_payload_return(args, payload=payload, payload_max_bytes=payload_max_bytes)
        value = self.executor.execute_command(*args)
        if value is None:
            return None
        return self._record(value)

    def child_results(
        self,
        parent_id: str,
        *,
        partition_key: str | bytes | None = None,
        group_id: str = "default",
        max_bytes: int | None = None,
    ) -> ChildGroupResults | None:
        """Read how each child of a parent ended, with its result or error.

        Use it in the step that runs after ``spawn_children``, for example to add up what
        was packed. It sends two requests, however many children there are.

        Args:
            parent_id: The parent.
            partition_key: The parent's partition.
            group_id: The group's name, as given to ``spawn_children``.
            max_bytes: Leave out results larger than this many bytes.

        Returns:
            The group: ``summary`` counts the children by how they ended, and ``children``
            has each one, in the order of their ids. ``None`` when the parent or the group
            does not exist.

        Example:
            >>> from ferricstore import ChildSpec
            >>> client.create("order-1", type="order", partition_key="shop")
            b'OK'
            >>> client.spawn_children(
            ...     "order-1",
            ...     [ChildSpec("parcel-1", "parcel", "3 books")],
            ...     partition_key="shop",
            ...     fencing_token=0,
            ...     group_id="parcels",
            ...     from_state="queued",
            ...     wait_state="packing",
            ...     success="packed",
            ...     failure="needs_help",
            ... )
            b'OK'
            >>> [parcel] = client.claim_flows("parcel", worker="w1", partition_key="shop")
            >>> client.complete(
            ...     parcel.id,
            ...     lease_token=parcel.lease_token,
            ...     fencing_token=parcel.fencing_token,
            ...     partition_key="shop",
            ...     result="2.4 kg",
            ... )
            b'OK'
            >>> group = client.child_results("order-1", partition_key="shop", group_id="parcels")
            >>> [(child.id, child.status, child.result) for child in group.children]
            [('parcel-1', 'completed', b'2.4 kg')]
        """

        record = self.executor.execute_command(*child_group_get_args(parent_id, partition_key))
        read = read_child_group(record, group_id)
        if read is None:
            return None
        return read.with_values(self.value_mget(read.refs, max_bytes=max_bytes))

    def query(
        self,
        query: FlowQueryInput,
        params: Mapping[str, Any] | None = None,
        *,
        deadline_ms: int | None = None,
    ) -> FlowQueryResult:
        """Find Flows, or count them, with a query of your own.

        Use it when ``list``, ``search`` and their siblings do not ask what you want to
        know, and to read more than 100 Flows page by page. The language is called FQL1;
        the queries guide shows it. Build the query with :class:`FlowQuery` and it checks
        the shape for you, or write the text.

        Args:
            query: The text, or a :class:`FlowQuery`. Every value from outside belongs in
                a parameter (``@name``), not in the text.
            params: The parameters by name. For a :class:`FlowQuery` bind them there.
            deadline_ms: Give up at this time, in milliseconds since 1970. When left out
                the client's ``timeout`` applies.

        Returns:
            ``records`` (as the server sent them, with ``bytes`` keys) and ``page``, or
            ``count`` for ``RETURN COUNT``. ``usage`` says what it cost.

        Raises:
            FlowQueryError: The server refused the query. ``code`` names the reason and
                ``hint`` often says what to write instead.
            ValueError: The text starts with ``EXPLAIN`` (use ``explain``), or a parameter
                is missing.

        A search must name one partition (``partition_key = @p``), and ``LIMIT`` goes up to
        100.

        On the FerricStore server the index follows a write a moment later, so a Flow you
        created just now may be missing; ferricstore2 finds it at once.

        Example:
            >>> client.create("order-1", type="order", partition_key="shop", state="paid")
            b'OK'
            >>> answer = client.query(
            ...     "FROM runs WHERE partition_key = @shop AND state = @state RETURN COUNT",
            ...     {"shop": "shop", "state": "paid"},
            ... )
            >>> answer.count
            1
        """
        query_text, resolved_params, routing_key = resolve_flow_query_input(query, params)
        validate_flow_query_text(query_text)
        if has_explain_prefix(query_text):
            raise ValueError("query does not accept EXPLAIN; use explain or explain_analyze")
        return decode_flow_query_result(
            self._execute_flow_query(
                query_text,
                resolved_params,
                deadline_ms=deadline_ms,
                routing_key=routing_key,
            )
        )

    def explain(
        self,
        query: FlowQueryInput,
        params: Mapping[str, Any] | None = None,
        *,
        deadline_ms: int | None = None,
    ) -> FlowExplainResult:
        """Ask how the server would answer a query, without running it.

        Use it when a query is slow, or before you put a new one in front of users: it
        names the index and estimates how many entries will be read.

        Args:
            query: The text without ``EXPLAIN``, or a :class:`FlowQuery` without a cursor.
            params: The parameters by name.
            deadline_ms: Give up at this time, in milliseconds since 1970.

        Returns:
            The plan, its estimates and its limits.

        Raises:
            FlowQueryError: The server refused the query.

        Example:
            >>> plan = client.explain(
            ...     "FROM runs WHERE partition_key = @shop AND state = @state "
            ...     "ORDER BY updated_at_ms DESC LIMIT 20 RETURN RECORDS",
            ...     {"shop": "shop", "state": "paid"},
            ... )
            >>> plan.status, plan.actual
            ('planned', None)
        """
        return self._explain_query("EXPLAIN ", query, params, deadline_ms=deadline_ms)

    def explain_analyze(
        self,
        query: FlowQueryInput,
        params: Mapping[str, Any] | None = None,
        *,
        deadline_ms: int | None = None,
    ) -> FlowExplainResult:
        """Run a query and report how the server answered it and what that cost.

        Use it to compare the estimate of ``explain`` with what really happened. It does all
        the work of the query, but returns no Flows.

        Args:
            query: The text without ``EXPLAIN``, or a :class:`FlowQuery` without a cursor.
            params: The parameters by name.
            deadline_ms: Give up at this time, in milliseconds since 1970.

        Returns:
            The plan, with the real cost in ``actual``. ``scanned_entries`` is the number
            to watch: far above ``result_records`` means the index does not fit the query.

        Raises:
            FlowQueryError: The server refused the query.

        Example:
            >>> client.create("order-1", type="order", partition_key="shop", state="paid")
            b'OK'
            >>> plan = client.explain_analyze(
            ...     "FROM runs WHERE partition_key = @shop AND state = @state "
            ...     "ORDER BY updated_at_ms DESC LIMIT 20 RETURN RECORDS",
            ...     {"shop": "shop", "state": "paid"},
            ... )
            >>> plan.actual.result_records
            1
        """
        return self._explain_query("EXPLAIN ANALYZE ", query, params, deadline_ms=deadline_ms)

    def query_indexes(self, index_id: str | None = None) -> FlowQueryIndexStatus:
        """List the indexes the server answers queries from, and whether they are complete.

        Use it when a query is refused for want of an index, or after a server upgrade, when
        new indexes are still being built.

        Args:
            index_id: Only this index. All of them when left out.

        Returns:
            The indexes with their fields and state, and the health of the parts of the
            server that keep them.

        Raises:
            FlowQueryError: The server refused, for example because there is no index with
                this name.

        Example:
            >>> status = client.query_indexes()
            >>> all(index.queryable for index in status.indexes)
            True
        """
        args: list[Any] = ["FLOW.QUERY.INDEXES"]
        if index_id is not None:
            validate_flow_query_index_id(index_id)
            args.append(index_id)
        try:
            value = execute_flow_query_read_with_retry(
                lambda: self.executor.execute_command(*args),
                self.backpressure,
            )
        except FerricStoreError as exc:
            self._raise_flow_query_error(exc)
        return decode_flow_query_index_status(value, expected_id=index_id)

    def list(
        self,
        type: str,
        *,
        state: str | None = None,
        partition_key: str | bytes | None = None,
        count: int | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        rev: bool | None = None,
        attributes: dict[str, Any] | None = None,
        include_cold: bool | None = None,
        consistent_projection: bool | None = None,
    ) -> builtins.list[FlowRecord]:
        """List the Flows of a type that are in one state.

        Use it for "which orders are waiting?". ``search`` filters by facts, ``terminals``
        and ``failures`` list what has ended, and ``query`` does anything else.

        Args:
            type: The type of Flow.
            state: The state; ``"queued"`` when left out. ``"any"`` lists every state and
                needs ``attributes``.
            partition_key: The partition to look in. Required: ``ValueError`` without it.
            count: At most this many, 1 to 100. 100 when left out.
            from_ms: Only Flows changed at or after this time, in milliseconds since 1970.
            to_ms: Only Flows changed at or before this time.
            rev: ``True`` puts the newest change first. Oldest first when left out.
            attributes: Only Flows with these attributes.
            include_cold: Not supported here: ``True`` raises ``ValueError``.
            consistent_projection: Not supported here: ``True`` raises ``ValueError``.

        Returns:
            The Flows in the order of their last change, without payloads. An empty list
            when none match.

        On the FerricStore server the index follows a write a moment later, so a Flow you
        created just now may be missing; ferricstore2 finds it at once.

        Example:
            >>> client.create("email-1", type="email", partition_key="shop")
            b'OK'
            >>> [flow.state for flow in client.list("email", partition_key="shop")]
            ['queued']
        """
        query, params = build_flow_list_query(
            type,
            partition_key=partition_key,
            state=state,
            count=count,
            from_ms=from_ms,
            to_ms=to_ms,
            rev=rev,
            attributes=attributes,
            include_cold=include_cold,
            consistent_projection=consistent_projection,
        )
        return self._execute_flow_record_query(query, params)

    def search(
        self,
        type: str,
        *,
        state: str | None = None,
        partition_key: str | bytes | None = None,
        count: int | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        rev: bool | None = None,
        attributes: dict[str, Any] | None = None,
        state_meta: dict[str, Any] | None = None,
        terminal_only: bool | None = None,
        include_cold: bool | None = None,
        consistent_projection: bool | None = None,
    ) -> builtins.list[FlowRecord]:
        """Find the Flows of a type by their attributes or by facts about their state.

        Use it for "the orders of our gold customers in Europe". Give at least one attribute
        or one state fact; without them use ``list``.

        Args:
            type: The type of Flow.
            state: Only Flows in this state. Required with ``state_meta``. Every state when
                left out.
            partition_key: The partition to look in. Required: ``ValueError`` without it.
            count: At most this many, 1 to 100. 100 when left out.
            from_ms: Only Flows changed at or after this time, in milliseconds since 1970.
            to_ms: Only Flows changed at or before this time.
            rev: ``True`` puts the newest change first. Oldest first when left out.
            attributes: Only Flows with all of these attributes.
            state_meta: Only Flows with these facts about ``state``.
            terminal_only: ``True`` finds only Flows that have ended.
            include_cold: Not supported here: ``True`` raises ``ValueError``.
            consistent_projection: Not supported here: ``True`` raises ``ValueError``.

        Returns:
            The Flows in the order of their last change, without payloads. An empty list
            when none match.

        Raises:
            ValueError: There is no attribute and no state fact to search for.

        On the FerricStore server the index follows a write a moment later, so a Flow you
        created just now may be missing; ferricstore2 finds it at once.

        Example:
            >>> client.create(
            ...     "order-1", type="order", partition_key="shop", attributes={"region": "eu"}
            ... )
            b'OK'
            >>> found = client.search("order", partition_key="shop", attributes={"region": "eu"})
            >>> [flow.id for flow in found]
            ['order-1']
        """
        query, params = build_flow_search_query(
            type,
            state=state,
            partition_key=partition_key,
            count=count,
            from_ms=from_ms,
            to_ms=to_ms,
            rev=rev,
            terminal_only=terminal_only,
            include_cold=include_cold,
            consistent_projection=consistent_projection,
            attributes=attributes,
            state_meta=state_meta,
        )
        return self._execute_flow_record_query(query, params)

    def stats(
        self,
        type: str,
        *,
        state: str | None = None,
        partition_key: str | bytes | None = None,
        count: int | None = None,
        attributes: dict[str, Any] | None = None,
        consistent_projection: bool | None = None,
    ) -> dict[str, Any]:
        """Count the Flows of a type in one state, or with given attributes.

        Use it for states of your own, such as ``paid``. ``info`` counts the five built-in
        states in one call.

        Args:
            type: The type of Flow.
            state: The state; ``"queued"`` when left out. ``"any"`` counts every state and
                needs ``attributes``.
            partition_key: Only this partition. Flows created without one when left out.
            count: Accepted by the server, but it does not limit the count.
            attributes: Only Flows with these attributes. With ``state="any"`` the type's
                policy must index them, or the count is 0: see ``attributes``.
            consistent_projection: ``False`` accepts a count that is a moment old, for a
                faster answer. ferricstore2 is always up to date.

        Returns:
            A dict; the number is under ``"count"``.

        Example:
            >>> client.create("order-1", type="order", state="paid")
            b'OK'
            >>> client.stats("order", state="paid")["count"]
            1
        """
        args: builtins.list[Any] = ["FLOW.STATS", type]
        _append(args, "STATE", state)
        _append(args, "COUNT", count)
        _append(args, "PARTITION", partition_key)
        _append_attributes(args, attributes=attributes)
        _append_bool(args, "CONSISTENT_PROJECTION", consistent_projection)
        return _parse_kv_response(self.executor.execute_command(*args))

    def attributes(
        self,
        type: str,
        *,
        state: str | None = None,
        partition_key: str | bytes | None = None,
        count: int | None = None,
        consistent_projection: bool | None = None,
    ) -> builtins.list[dict[str, Any]]:
        """List the indexed attributes of a type, and how many Flows have each.

        Use it to fill the filter menu of a dashboard. Only attributes that the type's
        policy indexes are listed: name them once with
        ``install_policy(indexed_attributes=...)``.

        Args:
            type: The type of Flow.
            state: Count only Flows in this state; ``"queued"`` when left out, ``"any"``
                for every state.
            partition_key: Only this partition. Flows created without one when left out.
            count: At most this many attributes, up to 1,000. 100 when left out.
            consistent_projection: ``True`` waits until the index has taken in every write
                up to now. ferricstore2 is always up to date.

        Returns:
            A list of ``{"name": ..., "count": ...}``, the most used first.

        Example:
            >>> policy = client.install_policy("ticket", indexed_attributes=["region", "plan"])
            >>> client.create("ticket-1", type="ticket", attributes={"region": "eu"})
            b'OK'
            >>> client.attributes("ticket") == [{"name": "region", "count": 1}]
            True
        """

        args: builtins.list[Any] = ["FLOW.ATTRIBUTES", type]
        _append(args, "STATE", state)
        _append(args, "PARTITION", partition_key)
        _append(args, "COUNT", count)
        _append_bool(args, "CONSISTENT_PROJECTION", consistent_projection)
        return cast(
            builtins.list[dict[str, Any]],
            _normalize_admin_response(self.executor.execute_command(*args)),
        )

    def attribute_values(
        self,
        type: str,
        attribute: str,
        *,
        state: str | None = None,
        partition_key: str | bytes | None = None,
        count: int | None = None,
        consistent_projection: bool | None = None,
    ) -> builtins.list[dict[str, Any]]:
        """List the values of one indexed attribute, and how many Flows have each.

        Use it for "how many tickets for each region?". The type's policy must index the
        attribute; see ``attributes``.

        Args:
            type: The type of Flow.
            attribute: The attribute.
            state: Count only Flows in this state; ``"queued"`` when left out, ``"any"``
                for every state.
            partition_key: Only this partition. Flows created without one when left out.
            count: At most this many values, up to 1,000. 100 when left out.
            consistent_projection: ``True`` waits until the index has taken in every write
                up to now. ferricstore2 is always up to date.

        Returns:
            A list of ``{"value": ..., "count": ...}``, the most used first.

        Example:
            >>> policy = client.install_policy("ticket", indexed_attributes=["region"])
            >>> for number, region in enumerate(["eu", "eu", "us"]):
            ...     made = client.create(
            ...         f"ticket-{number}", type="ticket", attributes={"region": region}
            ...     )
            >>> [row["value"] for row in client.attribute_values("ticket", "region")]
            ['eu', 'us']
        """

        args: builtins.list[Any] = ["FLOW.ATTRIBUTE_VALUES", type, attribute]
        _append(args, "STATE", state)
        _append(args, "PARTITION", partition_key)
        _append(args, "COUNT", count)
        _append_bool(args, "CONSISTENT_PROJECTION", consistent_projection)
        return cast(
            builtins.list[dict[str, Any]],
            _normalize_admin_response(self.executor.execute_command(*args)),
        )

    def terminals(
        self,
        type: str,
        *,
        state: str | None = None,
        partition_key: str | bytes | None = None,
        count: int | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        rev: bool | None = None,
        include_cold: bool | None = None,
        consistent_projection: bool | None = None,
    ) -> builtins.list[FlowRecord]:
        """List the Flows of a type that have ended: completed, failed or cancelled.

        Args:
            type: The type of Flow.
            state: Only ``"completed"``, ``"failed"`` or ``"cancelled"``. All three when
                left out.
            partition_key: The partition to look in. Required: ``ValueError`` without it.
            count: At most this many, 1 to 100. 100 when left out.
            from_ms: Only Flows changed at or after this time, in milliseconds since 1970.
            to_ms: Only Flows changed at or before this time.
            rev: ``True`` puts the newest change first. Oldest first when left out.
            include_cold: Not supported here: ``True`` raises ``ValueError``.
            consistent_projection: Not supported here: ``True`` raises ``ValueError``.

        Returns:
            The Flows in the order in which they ended, without payloads. An ended Flow is
            there until its retention is over, 7 days unless the policy says otherwise.

        On the FerricStore server the index follows a write a moment later, so a Flow you
        created just now may be missing; ferricstore2 finds it at once.

        Example:
            >>> client.create("order-1", type="order", partition_key="shop")
            b'OK'
            >>> client.cancel("order-1", partition_key="shop", fencing_token=0)
            b'OK'
            >>> [flow.state for flow in client.terminals("order", partition_key="shop")]
            ['cancelled']
        """
        query, params = build_flow_terminal_query(
            type,
            state=state,
            partition_key=partition_key,
            count=count,
            from_ms=from_ms,
            to_ms=to_ms,
            rev=rev,
            include_cold=include_cold,
            consistent_projection=consistent_projection,
        )
        return self._execute_flow_record_query(query, params)

    def failures(
        self,
        type: str,
        *,
        partition_key: str | bytes | None = None,
        count: int | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        rev: bool | None = None,
        include_cold: bool | None = None,
        consistent_projection: bool | None = None,
    ) -> builtins.list[FlowRecord]:
        """List the Flows of a type that failed.

        Use it for the page your support team opens in the morning. ``history`` says why one
        failed, and ``rewind`` gives it another chance.

        Args:
            type: The type of Flow.
            partition_key: The partition to look in. Required: ``ValueError`` without it.
            count: At most this many, 1 to 100. 100 when left out.
            from_ms: Only Flows changed at or after this time, in milliseconds since 1970.
            to_ms: Only Flows changed at or before this time.
            rev: ``True`` puts the newest change first. Oldest first when left out.
            include_cold: Not supported here: ``True`` raises ``ValueError``.
            consistent_projection: Not supported here: ``True`` raises ``ValueError``.

        Returns:
            The Flows in the order in which they failed, without payloads or errors.

        On the FerricStore server the index follows a write a moment later, so a Flow you
        created just now may be missing; ferricstore2 finds it at once.

        Example:
            >>> client.create("order-1", type="order", partition_key="shop")
            b'OK'
            >>> [job] = client.claim_flows("order", worker="w1", partition_key="shop")
            >>> client.fail(
            ...     job.id,
            ...     lease_token=job.lease_token,
            ...     fencing_token=job.fencing_token,
            ...     partition_key="shop",
            ...     error="card refused",
            ... )
            b'OK'
            >>> [flow.id for flow in client.failures("order", partition_key="shop", rev=True)]
            ['order-1']
        """
        query, params = build_flow_failure_query(
            type,
            partition_key=partition_key,
            count=count,
            from_ms=from_ms,
            to_ms=to_ms,
            rev=rev,
            include_cold=include_cold,
            consistent_projection=consistent_projection,
        )
        return self._execute_flow_record_query(query, params)

    def by_parent(
        self,
        parent_flow_id: str,
        *,
        partition_key: str | bytes | None,
        state: str | None = None,
        count: int | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        rev: bool | None = None,
        attributes: Mapping[str, Any] | None = None,
        terminal_only: bool | None = None,
        include_cold: bool | None = None,
        consistent_projection: bool | None = None,
    ) -> builtins.list[FlowRecord]:
        """List the children of a Flow.

        ``child_results`` is better when you want what the children returned. ``by_root``
        finds grandchildren as well.

        Args:
            parent_flow_id: The parent.
            partition_key: The partition of the children. Required.
            state: Only Flows in this state. Every state when left out, or with ``"any"``.
            count: At most this many, 1 to 100. 100 when left out.
            from_ms: Only Flows changed at or after this time, in milliseconds since 1970.
            to_ms: Only Flows changed at or before this time.
            rev: ``True`` puts the newest change first. Oldest first when left out.
            attributes: Only Flows with these attributes, as a dict. The type's policy must
                index each name.
            terminal_only: ``True`` finds only Flows that have ended.
            include_cold: Not supported here: ``True`` raises ``ValueError``.
            consistent_projection: Not supported here: ``True`` raises ``ValueError``.

        Returns:
            The children in the order of their last change, without payloads.

        Example:
            >>> client.create(
            ...     "parcel-1", type="parcel", partition_key="shop", parent_flow_id="order-1"
            ... )
            b'OK'
            >>> [flow.id for flow in client.by_parent("order-1", partition_key="shop")]
            ['parcel-1']
        """
        query, params = build_flow_lineage_query(
            "parent_flow_id", parent_flow_id, **_lineage_query_options(locals())
        )
        return self._execute_flow_record_query(query, params)

    def by_root(
        self,
        root_flow_id: str,
        *,
        partition_key: str | bytes | None,
        state: str | None = None,
        count: int | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        rev: bool | None = None,
        attributes: Mapping[str, Any] | None = None,
        terminal_only: bool | None = None,
        include_cold: bool | None = None,
        consistent_projection: bool | None = None,
    ) -> builtins.list[FlowRecord]:
        """List every Flow of one family: children, grandchildren and further.

        Use it to see all the work one order caused.

        Args:
            root_flow_id: The Flow the family began with.
            partition_key: The partition of the family. Required.
            state: Only Flows in this state. Every state when left out, or with ``"any"``.
            count: At most this many, 1 to 100. 100 when left out.
            from_ms: Only Flows changed at or after this time, in milliseconds since 1970.
            to_ms: Only Flows changed at or before this time.
            rev: ``True`` puts the newest change first. Oldest first when left out.
            attributes: Only Flows with these attributes, as a dict. The type's policy must
                index each name.
            terminal_only: ``True`` finds only Flows that have ended.
            include_cold: Not supported here: ``True`` raises ``ValueError``.
            consistent_projection: Not supported here: ``True`` raises ``ValueError``.

        Returns:
            The Flows in the order of their last change, without payloads.

        Example:
            >>> client.create(
            ...     "label-1",
            ...     type="label",
            ...     partition_key="shop",
            ...     parent_flow_id="parcel-1",
            ...     root_flow_id="order-1",
            ... )
            b'OK'
            >>> [flow.id for flow in client.by_root("order-1", partition_key="shop")]
            ['label-1']
        """
        query, params = build_flow_lineage_query(
            "root_flow_id", root_flow_id, **_lineage_query_options(locals())
        )
        return self._execute_flow_record_query(query, params)

    def by_correlation(
        self,
        correlation_id: str,
        *,
        partition_key: str | bytes | None,
        state: str | None = None,
        count: int | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        rev: bool | None = None,
        attributes: Mapping[str, Any] | None = None,
        terminal_only: bool | None = None,
        include_cold: bool | None = None,
        consistent_projection: bool | None = None,
    ) -> builtins.list[FlowRecord]:
        """List the Flows that carry one correlation id, whatever their type.

        Give the Flows of one web request or one customer visit the same
        ``correlation_id`` when you create them, and this finds them again from the id in
        your logs.

        Args:
            correlation_id: The id.
            partition_key: The partition to look in. Required.
            state: Only Flows in this state. Every state when left out, or with ``"any"``.
            count: At most this many, 1 to 100. 100 when left out.
            from_ms: Only Flows changed at or after this time, in milliseconds since 1970.
            to_ms: Only Flows changed at or before this time.
            rev: ``True`` puts the newest change first. Oldest first when left out.
            attributes: Only Flows with these attributes, as a dict. The type's policy must
                index each name.
            terminal_only: ``True`` finds only Flows that have ended.
            include_cold: Not supported here: ``True`` raises ``ValueError``.
            consistent_projection: Not supported here: ``True`` raises ``ValueError``.

        Returns:
            The Flows in the order of their last change, without payloads.

        Example:
            >>> client.create(
            ...     "email-1", type="email", partition_key="shop", correlation_id="request-81"
            ... )
            b'OK'
            >>> [flow.type for flow in client.by_correlation("request-81", partition_key="shop")]
            ['email']
        """
        query, params = build_flow_lineage_query(
            "correlation_id", correlation_id, **_lineage_query_options(locals())
        )
        return self._execute_flow_record_query(query, params)

    def info(
        self,
        type: str,
        *,
        partition_key: str | bytes | None = None,
        include_cold: bool | None = None,
        consistent_projection: bool | None = None,
    ) -> dict[Any, Any]:
        """Count the Flows of a type in the five built-in states.

        It is the quick look at a queue: how much waits, how much runs, how much failed.
        Flows in states of your own, such as ``paid``, are not in it: count those with
        ``stats``.

        Args:
            type: The type of Flow.
            partition_key: Only this partition. Flows created without one when left out.
            include_cold: ``True`` also counts ended Flows that the FerricStore server keeps
                on disk only. ferricstore2 always counts all.
            consistent_projection: ``True`` waits until the index has taken in every write
                up to now. ferricstore2 is always up to date.

        Returns:
            A dict with ``bytes`` keys: ``b"queued"``, ``b"running"``, ``b"completed"``,
            ``b"failed"``, ``b"cancelled"`` and ``b"inflight"``, how many are leased now.

        Example:
            >>> client.create("email-1", type="email", partition_key="shop")
            b'OK'
            >>> client.info("email", partition_key="shop")[b"queued"]
            1
        """
        args: builtins.list[Any] = ["FLOW.INFO", type]
        _append(args, "PARTITION", partition_key)
        _append_bool(args, "INCLUDE_COLD", include_cold)
        _append_bool(args, "CONSISTENT_PROJECTION", consistent_projection)
        return dict(self.executor.execute_command(*args) or {})

    def stuck(
        self,
        type: str,
        *,
        partition_key: str | bytes | None = None,
        count: int | None = None,
        older_than_ms: int | None = None,
        now_ms: int | None = None,
    ) -> builtins.list[FlowRecord]:
        """List the running Flows whose lease has run out: their worker is gone.

        They come back to a worker by themselves with the next claim. When this list keeps
        growing, no worker is claiming the type.

        Args:
            type: The type of Flow.
            partition_key: The partition to look in. Required: ``ValueError`` without it.
            count: At most this many, 1 to 100. 100 when left out.
            older_than_ms: Only Flows whose lease ran out more than this many milliseconds
                ago.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            The Flows, the longest without a worker first, without payloads.

        On the FerricStore server the index follows a write a moment later, so a Flow you
        created just now may be missing; ferricstore2 finds it at once.

        Example:
            >>> client.create("order-1", type="order", partition_key="shop")
            b'OK'
            >>> import time
            >>> lost = client.claim_flows("order", worker="w1", partition_key="shop", lease_ms=10)
            >>> time.sleep(0.05)
            >>> [flow.id for flow in client.stuck("order", partition_key="shop")]
            ['order-1']
        """
        query, params = build_flow_stuck_query(
            type,
            partition_key=partition_key,
            count=count,
            older_than_ms=older_than_ms,
            now_ms=now_ms,
        )
        return self._execute_flow_record_query(query, params)

    def _execute_flow_query(
        self,
        query: str,
        params: Mapping[str, Any] | None,
        *,
        deadline_ms: int | None = None,
        routing_key: str | bytes | None = None,
    ) -> Any:
        args = build_flow_query_args(query, params)
        deadline = None if deadline_ms is None else normalize_flow_query_deadline(deadline_ms)
        try:
            return execute_flow_query_read_with_retry(
                lambda: self.executor.execute_flow_query_command(
                    *args,
                    deadline_ms=deadline,
                    routing_key=routing_key,
                ),
                self.backpressure,
                deadline_ms=deadline,
            )
        except FerricStoreError as exc:
            self._raise_flow_query_error(exc)

    def _execute_flow_record_query(
        self, query: str, params: dict[str, Any]
    ) -> builtins.list[FlowRecord]:
        partition_key = params.get("partition_key")
        routing_key = flow_logical_partition_routing_key(partition_key)
        result = decode_flow_query_result(
            self._execute_flow_query(query, params, routing_key=routing_key)
        )
        if result.records is None:
            raise FerricStoreError("FLOW record convenience query returned a count result")
        return self._records(list(result.records))

    def _explain_query(
        self,
        prefix: str,
        query: FlowQueryInput,
        params: Mapping[str, Any] | None,
        *,
        deadline_ms: int | None = None,
    ) -> FlowExplainResult:
        query_text, resolved_params, routing_key = resolve_flow_explain_input(query, params)
        validate_flow_query_text(query_text)
        if has_explain_prefix(query_text):
            raise ValueError("query already contains an EXPLAIN prefix")
        value = self._execute_flow_query(
            prefix + query_text,
            resolved_params,
            deadline_ms=deadline_ms,
            routing_key=routing_key,
        )
        return decode_flow_explain_result(value)

    @staticmethod
    def _raise_flow_query_error(exc: FerricStoreError) -> None:
        diagnostic = decode_flow_query_error(exc.raw, raw=exc.raw)
        if diagnostic is not None:
            raise diagnostic from exc
        raise exc

    def history(
        self,
        id: str,
        *,
        partition_key: str | bytes | None = None,
        count: int = 100,
        from_event: str | None = None,
        to_event: str | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        from_version: int | None = None,
        to_version: int | None = None,
        rev: bool | None = None,
        event: str | None = None,
        worker: str | None = None,
        include_cold: bool | None = None,
        consistent_projection: bool | None = None,
        values: bool | None = None,
        payload_max_bytes: int | None = None,
    ) -> builtins.list[Any]:
        """Read what happened to one Flow: every claim, move, retry and signal.

        Use it to answer "why did this order take four hours?", and to find the event to
        ``rewind`` to. Both servers answer it; the older ``flow_history`` works on
        FerricStore only.

        Args:
            id: The Flow.
            partition_key: The partition it was created with. Leave it out for a Flow
                created without one.
            count: At most this many events, up to 10,000.
            from_event: Only from this event id on.
            to_event: Only up to this event id.
            from_ms: Only events at or after this time, in milliseconds since 1970.
            to_ms: Only events at or before this time.
            from_version: Only from this version of the Flow on.
            to_version: Only up to this version.
            rev: ``True`` puts the newest event first.
            event: Only events of this kind, such as ``"claimed"``, ``"retry"`` or
                ``"failed"``.
            worker: Only events of this worker.
            include_cold: ``False`` leaves out the events that the FerricStore server has
                moved to disk, which can be all of them. ferricstore2 always returns all.
            consistent_projection: ``False`` accepts a history that is a moment old, for a
                faster answer. ferricstore2 is always up to date.
            values: ``True`` adds the payload, result and error of each event.
            payload_max_bytes: Leave out a payload, result or error larger than this many
                bytes. 64 KiB, the most, when left out.

        Returns:
            A list of ``[event id, fields]`` with the oldest of the newest ``count`` events
            first. Keys and values are ``bytes``, also the numbers. An empty list when
            there is no such Flow.

        Example:
            >>> client.create("order-1", type="order")
            b'OK'
            >>> jobs = client.claim_flows("order", worker="w1")
            >>> [fields[b"event"] for event_id, fields in client.history("order-1")]
            [b'created', b'claimed']
        """
        args: builtins.list[Any] = ["FLOW.HISTORY", id, "COUNT", count]
        _append(args, "PARTITION", partition_key)
        _append(args, "FROM_EVENT", from_event)
        _append(args, "TO_EVENT", to_event)
        _append(args, "FROM_MS", from_ms)
        _append(args, "TO_MS", to_ms)
        _append(args, "FROM_VERSION", from_version)
        _append(args, "TO_VERSION", to_version)
        _append_bool(args, "REV", rev)
        _append(args, "EVENT", event)
        _append(args, "WORKER", worker)
        _append_bool(args, "INCLUDE_COLD", include_cold)
        _append_bool(args, "CONSISTENT_PROJECTION", consistent_projection)
        _append_bool(args, "VALUES", values)
        _append(args, "PAYLOAD_MAX_BYTES", payload_max_bytes)
        return list(self.executor.execute_command(*args) or [])

    def spawn_children(
        self,
        parent_flow_id: str,
        children: builtins.list[ChildSpec],
        *,
        partition_key: str | bytes | None = None,
        lease_token: bytes | None = None,
        fencing_token: int | None = None,
        group_id: str = "default",
        wait: str = "all",
        wait_state: str | None = None,
        success: str | None = None,
        failure: str | None = None,
        from_state: str | None = None,
        on_child_failed: str | None = None,
        on_parent_closed: str | None = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        max_active_ms: int | float | str | None = None,
        now_ms: int | None = None,
    ) -> Any:
        """Start child Flows and let the parent wait for them.

        An order starts one Flow for each parcel and moves on by itself when all are
        done. The parent waits in a state of its own; no worker holds it meanwhile. Read
        the children's results with ``child_results``.

        The children live in the parent's partition. Their workers claim that partition,
        or ``"ANY"``.

        Args:
            parent_flow_id: The parent.
            children: The children to start.
            partition_key: The parent's partition, which the children get too. The server
                requires it. For a parent created without one, give the
                ``partition_key`` of the claimed job.
            lease_token: The parent's token, when you hold it.
            fencing_token: The parent's fencing token. Required; 0 for a Flow that was
                never claimed.
            group_id: The group's name in the parent. A parent can have several groups,
                one after another.
            wait: ``"all"`` moves the parent on when every child is done, ``"any"`` at the
                first one that works. ``"none"`` waits for no child: the parent goes to
                ``success`` at once.
            wait_state: The state the parent waits in. Required, except with ``"none"``.
            success: The state the parent goes to when the group worked. Required.
            failure: The state the parent goes to when it did not. Required, except with
                ``"none"``, where it is ``success`` when left out.
            from_state: The state the parent must be in now: ``"running"`` when you hold
                it.
            on_child_failed: ``"fail_parent"`` sends the parent to ``failure`` at the
                first failed child and is the default. ``"ignore"`` waits for the others.
            on_parent_closed: What happens to children that still run when the parent
                ends. ``"cancel_children"`` is the default.
            values: Named values for every child, run through the client's codec.
            value_refs: Named values for every child, given by reference.
            max_active_ms: Give up on a child this many milliseconds after it was
                created.
            now_ms: The time to use as "now", in milliseconds since 1970. The server's
                clock when left out; set it in tests only.

        Returns:
            ``b"OK"``. The same group with the same children again answers the same, so a
            retry is safe.

        Raises:
            StaleLeaseError: You no longer hold the Flow: the lease ran out and another
                worker has it, or finished it. Stop, and do not repeat the work.
            FlowAlreadyExistsError: A child's id is taken.
            ValueError: ``success``, ``failure`` or ``wait_state`` is missing, or some
                children have a ``partition_key`` and some do not.

        Example:
            >>> from ferricstore import ChildSpec
            >>> client.create("order-1", type="order", partition_key="shop")
            b'OK'
            >>> [job] = client.claim_flows("order", worker="w1", partition_key="shop")
            >>> client.spawn_children(
            ...     job.id,
            ...     [
            ...         ChildSpec("parcel-1", "parcel", "3 books"),
            ...         ChildSpec("parcel-2", "parcel", "lamp"),
            ...     ],
            ...     partition_key="shop",
            ...     lease_token=job.lease_token,
            ...     fencing_token=job.fencing_token,
            ...     group_id="parcels",
            ...     from_state="running",
            ...     wait_state="packing",
            ...     success="packed",
            ...     failure="needs_help",
            ... )
            b'OK'
            >>> client.get("order-1", partition_key="shop").state
            'packing'
        """
        success, failure = _spawn_targets(wait, wait_state, success, failure)
        args: builtins.list[Any] = [
            "FLOW.SPAWN_CHILDREN",
            parent_flow_id,
            "GROUP",
            group_id,
            "WAIT",
            wait,
        ]
        _append(args, "NOW", now_ms)
        _append(args, "PARTITION", partition_key)
        _append(args, "LEASE_TOKEN", lease_token)
        _append(args, "FENCING", fencing_token)
        _append(args, "WAIT_STATE", wait_state)
        _append(args, "SUCCESS", success)
        _append(args, "FAILURE", failure)
        _append(args, "FROM_STATE", from_state)
        _append(args, "ON_CHILD_FAILED", on_child_failed)
        _append(args, "ON_PARENT_CLOSED", on_parent_closed)
        _append(args, "MAX_ACTIVE_MS", normalize_optional_max_active_ms(max_active_ms))
        mixed = any(child.partition_key is not None for child in children)
        has_child_max_active = any(child.max_active_ms is not None for child in children)
        if any(child.attributes for child in children):
            args.extend(["ITEMS_MAPS", len(children)])
            for child in children:
                if mixed and child.partition_key is None:
                    raise ValueError("mixed spawn_children items require partition_key")
                args.append(
                    _spawn_child_item_map(self.codec, child, values=values, value_refs=value_refs)
                )
        elif _has_named_item_values(children) or has_child_max_active:
            args.extend(["ITEMS_EXT_V2" if has_child_max_active else "ITEMS_EXT", len(children)])
            for child in children:
                if mixed and child.partition_key is None:
                    raise ValueError("mixed spawn_children items require partition_key")
                child_values = _merge_named_map(values, child.values)
                child_refs = _merge_named_map(value_refs, child.value_refs)
                args.extend(
                    [
                        child.id,
                        child.partition_key if child.partition_key is not None else "-",
                        child.type,
                        self.codec.encode(child.payload),
                    ]
                )
                if has_child_max_active:
                    child_max_active = normalize_optional_max_active_ms(child.max_active_ms)
                    args.append(child_max_active if child_max_active is not None else "-")
                _append_named_counts(args, self.codec, child_values, child_refs)
        else:
            _append_named_values(args, self.codec, values=values, value_refs=value_refs)
            args.append("ITEMS")
            if mixed:
                args.append("MIXED")
            for child in children:
                if mixed:
                    if child.partition_key is None:
                        raise ValueError("mixed spawn_children items require partition_key")
                    args.extend(
                        [
                            child.id,
                            child.partition_key,
                            child.type,
                            self.codec.encode(child.payload),
                        ]
                    )
                else:
                    args.extend([child.id, child.type, self.codec.encode(child.payload)])
        return self.executor.execute_command(*args)
