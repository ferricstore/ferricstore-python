"""Named values and shared values."""

from __future__ import annotations

import builtins
from typing import Any

from ferricstore.batch_core import require_batch_items
from ferricstore.client_helpers import (
    _append,
    _append_bool,
    _append_named_values,
    _append_priority,
    _now_ms,
)
from ferricstore.client_state import _ClientMixinBase
from ferricstore.model_core import _normalize_ref_meta


class _ClientValuesMixin(_ClientMixinBase):
    """Methods of :class:`FlowClient` that store values for Flows and tell them of events."""

    def value_put(
        self,
        value: Any,
        *,
        partition_key: str | bytes | None = None,
        owner_flow_id: str | None = None,
        name: str | None = None,
        override: bool | None = None,
        ttl_ms: int | None = None,
        now_ms: int | None = None,
    ) -> Any:
        """Store a value for Flows and return its reference.

        Without an owner it is a *shared value*: store a large input once and point a
        thousand Flows at it with ``value_refs``. With ``owner_flow_id`` and ``name`` it
        is a named value of that one Flow, such as a step's draft.

        Args:
            value: The value, run through the client's codec.
            partition_key: The partition of the Flows that will use it. A shared value
                needs one: only Flows created in the same partition can use its reference,
                and the server refuses it for all others (``CROSSSLOT``).
            owner_flow_id: The Flow it belongs to. Goes with ``name``.
            name: Its name in that Flow, up to 256 bytes.
            override: ``True`` replaces a value that is there under that name.
            ttl_ms: Remove a shared value after this many milliseconds. It is kept when
                left out. Not for a named value, which goes when its Flow goes.
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.

        Returns:
            A dict with ``bytes`` keys. ``b"ref"`` is the reference for ``value_refs`` and
            ``value_mget``. A named value also has ``b"version"`` and ``b"created"``.

        Raises:
            FlowAlreadyExistsError: The name has another value and ``override`` is not
                set.

        Example:
            One price list for every shop of a tenant:

            >>> prices = client.value_put("books 10, pens 2", partition_key="acme")
            >>> client.create(
            ...     "reprice-1",
            ...     type="reprice",
            ...     partition_key="acme",
            ...     value_refs={"prices": prices[b"ref"]},
            ... )
            b'OK'
            >>> flow = client.get("reprice-1", partition_key="acme", values=["prices"])
            >>> flow.values
            {'prices': b'books 10, pens 2'}
        """
        args: builtins.list[Any] = [
            "FLOW.VALUE.PUT",
            self.codec.encode(value),
            "NOW",
            now_ms if now_ms is not None else _now_ms(),
        ]
        _append(args, "PARTITION", partition_key)
        _append(args, "OWNER_FLOW_ID", owner_flow_id)
        _append(args, "NAME", name)
        _append_bool(args, "OVERRIDE", override)
        _append(args, "TTL", ttl_ms)
        return self.executor.execute_command(*args)

    def value_mget(
        self, refs: builtins.list[str], *, max_bytes: int | None = None
    ) -> builtins.list[Any]:
        """Read stored values by their references.

        This is how to read a finished Flow's result, and any value too large to come
        with the Flow itself.

        Args:
            refs: References from ``value_put``, or a Flow's ``payload_ref``,
                ``result_ref``, ``error_ref`` and ``value_refs``.
            max_bytes: Leave out a value larger than this many bytes and say its size
                instead. The server uses 65,536.

        Returns:
            A list in the order of ``refs``: the value run through the client's codec,
            ``None`` for one that is not there, or a dict with ``value_size`` and
            ``value_omitted`` for one that is too large. Ask again with a ``max_bytes``
            of that size.

        Example:
            >>> stored = client.value_put("a long report")
            >>> client.value_mget([stored[b"ref"]])
            [b'a long report']
            >>> [skipped] = client.value_mget([stored[b"ref"]], max_bytes=4)
            >>> skipped["value_size"]
            13
        """
        if not refs:
            return []
        args: builtins.list[Any] = ["FLOW.VALUE.MGET", *refs]
        _append(args, "MAX_BYTES", max_bytes)
        response = self.executor.execute_command(*args)
        items = require_batch_items(response, len(refs), operation="FLOW.VALUE.MGET")
        return [
            _normalize_ref_meta(value)
            if isinstance(value, dict)
            else value
            if value is None
            else self.codec.decode(value)
            for value in items
        ]

    def signal(
        self,
        id: str,
        *,
        signal: str,
        partition_key: str | bytes | None = None,
        idempotency_key: str | None = None,
        if_state: str | builtins.list[str] | tuple[str, ...] | None = None,
        transition_to: str | None = None,
        run_at_ms: int | None = None,
        now_ms: int | None = None,
        priority: int | None = None,
        values: dict[str, Any] | None = None,
        value_refs: dict[str, str] | None = None,
        drop_values: builtins.list[str] | None = None,
        override_values: builtins.list[str] | None = None,
    ) -> Any:
        """Tell a Flow that something happened outside, and move it on if you like.

        The customer paid, a person approved, a webhook came. The signal goes into the
        Flow's history, can leave named values, and can move a waiting Flow to its next
        state. It needs no lease.

        Args:
            id: The Flow's id.
            signal: What happened, in a name of your own.
            partition_key: The partition it was created with. Leave it out for a Flow
                created without one.
            idempotency_key: The event's own id, for a webhook that may come twice. On
                ferricstore2 a second signal with it changes nothing and answers like the
                first. FerricStore works on it again, so a move that was made already is
                refused with ``ERR flow state mismatch``.
            if_state: Move it only when it is in this state, or in one of several. Checked
                only together with ``transition_to``: without a move the signal is kept
                whatever the state.
            transition_to: Move it to this state. Needs ``if_state``.
            run_at_ms: With a move: not to be claimed before this time, in milliseconds
                since 1970.
            now_ms: The time to use as "now", in milliseconds since 1970. The client's
                clock when left out; set it in tests only.
            priority: With a move: the new priority, 0, 1 or 2.
            values: Named values to leave with the Flow, run through the client's codec.
            value_refs: Named values to leave, given by reference.
            drop_values: Names of values to take away.
            override_values: Names in ``values`` that may replace a value that is there.

        Returns:
            ``b"OK"``.

        Raises:
            FlowNotFoundError: There is no such Flow in that partition.
            FerricStoreError: The Flow to move is not in ``if_state``, or the key was used
                by a signal with other content.

        Example:
            An order waits in a state that no worker claims, until the payment provider
            calls back:

            >>> client.create("order-7", type="shop", state="awaiting_payment")
            b'OK'
            >>> client.signal(
            ...     "order-7",
            ...     signal="paid",
            ...     if_state="awaiting_payment",
            ...     transition_to="paid",
            ...     idempotency_key="evt_81",
            ...     values={"receipt": "R-556"},
            ... )
            b'OK'
            >>> [job] = client.claim_flows("shop", state="paid", worker="packer-1")
            >>> job.id
            'order-7'
        """
        args: builtins.list[Any] = ["FLOW.SIGNAL", id, "SIGNAL", signal]
        _append(args, "PARTITION", partition_key)
        _append(args, "IDEMPOTENCY", idempotency_key)
        if isinstance(if_state, (list, tuple)):
            for state in if_state:
                _append(args, "IF_STATE", state)
        else:
            _append(args, "IF_STATE", if_state)
        _append(args, "TRANSITION_TO", transition_to)
        _append(args, "RUN_AT", run_at_ms)
        _append(args, "NOW", now_ms if now_ms is not None else _now_ms())
        _append_priority(args, priority)
        _append_named_values(
            args,
            self.codec,
            values=values,
            value_refs=value_refs,
            drop_values=drop_values,
            override_values=override_values,
        )
        return self.executor.execute_command(*args)

    def flow_signal(self, id: str, **kwargs: Any) -> Any:
        """Do what ``signal`` does, under its older name. New code should call ``signal``.

        Args:
            id: The Flow's id.
            **kwargs: The options of ``signal``.

        Returns:
            ``b"OK"``.

        Example:
            >>> client.create("ticket-1", type="ticket")
            b'OK'
            >>> client.flow_signal("ticket-1", signal="customer_wrote")
            b'OK'
        """
        return self.signal(id, **kwargs)
