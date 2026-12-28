"""The values the client takes and returns: Flow records, claimed jobs, items for
batches, and the results of budgets, approvals, effects and locks.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING, Any, TypeAlias

from ferricstore.config_validation import (
    normalize_optional_max_active_ms,
    validate_optional_positive_int,
    validate_positive_int,
)
from ferricstore.errors import FerricStoreError
from ferricstore.model_core import (
    _bytes,
    _get,
    _int,
    _MappingResult,
    _normalize_ref_meta,
    _optional_int,
    _optional_str,
    _optional_str_or_bytes,
    _optional_str_or_int,
    _raw_map,
    _str,
    _str_key_map,
    _str_or_bytes,
)
from ferricstore.schedule_types import (
    ScheduleFireDueResult as ScheduleFireDueResult,
)
from ferricstore.schedule_types import ScheduleFireResult as ScheduleFireResult
from ferricstore.schedule_types import ScheduleRecord as ScheduleRecord

#: The name of a partition: text or bytes. Flows of one partition live on one shard.
PartitionKey: TypeAlias = str | bytes

if TYPE_CHECKING:
    from ferricstore.retry_policy import RetryPolicy as RetryPolicy
    from ferricstore.worker_config import ExceptionPolicy as ExceptionPolicy
    from ferricstore.worker_config import ValueConfig as ValueConfig
    from ferricstore.worker_config import WorkerConfig as WorkerConfig
    from ferricstore.worker_config import (
        normalize_exception_policy as normalize_exception_policy,
    )
    from ferricstore.worker_config import (
        resolve_worker_connection_counts as resolve_worker_connection_counts,
    )


class FlowStateMode(str, Enum):
    """How the server hands out the Flows that wait in one state.

    Set it with ``install_policy``, through :class:`FlowStatePolicy`.

    Attributes:
        PARALLEL: As many at once as there are workers. This is the default.
        FIFO: One at a time in each partition, in the order in which they came. The
            next one waits until the one before has left the state. Flows in such a
            state need a partition and cannot have a priority.

    Example:
        >>> from ferricstore import FlowStateMode, FlowStatePolicy
        >>> policy = client.install_policy(
        ...     "payment", states={"charge": FlowStatePolicy(mode=FlowStateMode.FIFO)}
        ... )
        >>> policy.states["charge"]["mode"]
        'fifo'
    """

    PARALLEL = "parallel"
    FIFO = "fifo"


_FLOW_STATE_MODE_VALUES = {mode.value for mode in FlowStateMode}


def normalize_flow_state_mode(
    value: FlowStateMode | str | None,
    *,
    argument: str = "mode",
) -> str | None:
    """Turn a mode given as text or as :class:`FlowStateMode` into the server's word."""
    if value is None:
        return None
    if isinstance(value, FlowStateMode):
        return value.value
    if isinstance(value, str):
        normalized = value.lower()
        if normalized in _FLOW_STATE_MODE_VALUES:
            return normalized
    raise ValueError(
        f"{argument} must be FlowStateMode.PARALLEL, FlowStateMode.FIFO, 'parallel', or 'fifo'"
    )


@dataclass(frozen=True, slots=True)
class FlowStatePolicy:
    """The rules for one state of a type, as given to ``install_policy``.

    Attributes:
        mode: ``FlowStateMode.FIFO`` works the state one Flow at a time in each
            partition. Left out, workers take as many at once as they can.
        retry: How to retry work that failed in this state. The type's own retry policy
            when left out.
        retention_ttl_ms: How long to keep a Flow that ended from this state, in
            milliseconds. The type's own when left out.
        history_max_events: How many events of its history to keep.
        max_running: At most this many Flows of the state run at once, over all workers and
            partitions. A claim that asks for more than there is room for is refused as a
            whole, so let workers claim one Flow at a time.

    Example:
        Charge one customer's payments in order, but send e-mails side by side:

        >>> from ferricstore import FlowStatePolicy, RetryPolicy
        >>> policy = client.install_policy(
        ...     "order",
        ...     states={
        ...         "charge": FlowStatePolicy.fifo(retry=RetryPolicy(max_retries=5)),
        ...         "notify": FlowStatePolicy.parallel(),
        ...     },
        ... )
        >>> policy.states["charge"]["retry"]["max_retries"]
        5
    """

    mode: FlowStateMode | str | None = None
    retry: RetryPolicy | None = None
    retention_ttl_ms: int | None = None
    history_max_events: int | None = None
    max_running: int | None = None

    def __post_init__(self) -> None:
        """Refuse values that could not work, before anything is sent."""
        normalize_flow_state_mode(self.mode)
        for name in ("retention_ttl_ms", "history_max_events", "max_running"):
            validate_optional_positive_int(getattr(self, name), name=name)

    @classmethod
    def fifo(cls, *, retry: RetryPolicy | None = None) -> FlowStatePolicy:
        """Make a policy that works the state one Flow at a time in each partition.

        Use it where order matters, such as the payments of one account. Flows in the state
        need a partition and cannot have a priority.

        Args:
            retry: How to retry work that failed in this state.

        Example:
            >>> from ferricstore import FlowStatePolicy
            >>> FlowStatePolicy.fifo().mode
            <FlowStateMode.FIFO: 'fifo'>
        """
        return cls(mode=FlowStateMode.FIFO, retry=retry)

    @classmethod
    def parallel(cls, *, retry: RetryPolicy | None = None) -> FlowStatePolicy:
        """Make a policy that works as many Flows at once as there are workers.

        This is how a state behaves without a policy. Use it to take ``fifo`` back, or to
        give the state its own retry rules.

        Args:
            retry: How to retry work that failed in this state.

        Example:
            >>> from ferricstore import FlowStatePolicy, RetryPolicy
            >>> FlowStatePolicy.parallel(retry=RetryPolicy(max_retries=1)).retry.max_retries
            1
        """
        return cls(mode=FlowStateMode.PARALLEL, retry=retry)


if TYPE_CHECKING:
    FlowStatePolicyLike = RetryPolicy | FlowStatePolicy
else:
    FlowStatePolicyLike = Any


@dataclass(frozen=True, slots=True)
class BudgetPolicy:
    """A spending limit for one state of a workflow, kept for you by the worker.

    Give it to ``@workflow.state(..., budget=...)``. The worker sets ``amount`` aside
    before it calls your handler and spends all of it when the handler returns. When the
    handler fails, the budget gets it back. When there is not enough left the handler is
    not called: the Flow is retried, or fails, as the state's ``exception_policy`` says.

    When you know only afterwards what was used, such as the tokens of a model, open the
    budget in the handler with ``ctx.budget`` and commit the real amount.

    Attributes:
        scope: The budget's name, or a function that gets the workflow context and
            returns one, for example a budget for each customer.
        amount: How much one run uses, in a whole unit of your choice: tokens, cents.
        limit: How much there is in one window. Needed the first time a budget is used.
        window_ms: How long a window is, in milliseconds. Needed the first time.
        usage_key: The name under which the amount is noted with the commit.
        attribute_prefix: How the names of the attributes begin in which the worker
            notes the reservation on the Flow.

    Raises:
        ValueError: ``scope`` is empty, or a number is not above 0.

    Example:
        Send at most 100 text messages an hour for each customer:

        >>> from ferricstore import BudgetPolicy, WorkflowClient, complete
        >>> flows = WorkflowClient(client)
        >>> notify = flows.workflow(type="notify", initial_state="send")
        >>> budget = BudgetPolicy(
        ...     scope=lambda ctx: "sms:" + ctx.payload.decode(),
        ...     amount=1,
        ...     limit=100,
        ...     window_ms=3_600_000,
        ... )
        >>> @notify.state("send", budget=budget)
        ... def send(ctx):
        ...     return complete(result="sent")
        >>> notify.start("notify-1", payload="ann")
        b'OK'
        >>> notify.worker().run_once().applied
        1
        >>> client.budget_get("sms:ann").remaining
        99
    """

    scope: str | Callable[[Any], str]
    amount: int
    limit: int | None = None
    window_ms: int | None = None
    usage_key: str = "amount"
    attribute_prefix: str = "governance_budget"

    def __post_init__(self) -> None:
        """Refuse values that could not work, before anything is sent."""
        if not callable(self.scope) and not (isinstance(self.scope, str) and self.scope != ""):
            raise ValueError("scope must be a non-empty string or callable")
        validate_positive_int(self.amount, name="amount")
        validate_optional_positive_int(self.limit, name="limit")
        validate_optional_positive_int(self.window_ms, name="window_ms")
        if not isinstance(self.usage_key, str) or not self.usage_key:
            raise ValueError("usage_key must be a non-empty string")
        if not isinstance(self.attribute_prefix, str) or not self.attribute_prefix:
            raise ValueError("attribute_prefix must be a non-empty string")


@dataclass(frozen=True, slots=True)
class BudgetResult:
    """A budget, and the reservation you made in it.

    Returned by ``budget_reserve``, ``budget_commit``, ``budget_release`` and
    ``budget_get``. ``result["remaining"]`` works as well as ``result.remaining``.

    Attributes:
        scope: The budget's name.
        limit: How much there is in one window.
        window_ms: How long a window is, in milliseconds.
        window_start_ms: When this window began, in milliseconds since 1970.
        used: How much is spent or set aside in this window.
        remaining: How much is left in this window.
        over_budget: Whether more was used than there is. That happens when a commit is
            larger than its reservation.
        reservations_count: How many reservations were made in this window.
        reservation_id: Your reservation: give it to ``budget_commit`` or
            ``budget_release``.
        reserved_amount: How much you set aside.
        actual_amount: How much you committed.
        status: Your reservation: ``"reserved"``, ``"committed"`` or ``"released"``.
        usage: The notes you gave with the commit.
        overage_amount: How much more you committed than you set aside.
        reserved_at_ms: When you set it aside.
        settled_at_ms: When you committed or released it.
        raw: The server's whole answer.

    Example:
        >>> budget = client.budget_reserve("tokens:ann", 400, limit=1_000, window_ms=60_000)
        >>> budget.status, budget.remaining
        ('reserved', 600)
    """

    scope: str = ""
    limit: int = 0
    window_ms: int = 0
    window_start_ms: int = 0
    used: int = 0
    remaining: int = 0
    over_budget: bool = False
    reservations_count: int = 0
    reservation_id: str | None = None
    reserved_amount: int | None = None
    actual_amount: int | None = None
    status: str | None = None
    usage: dict[str, Any] | None = None
    overage_amount: int = 0
    reserved_at_ms: int | None = None
    settled_at_ms: int | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_resp(cls, value: dict[Any, Any]) -> BudgetResult:
        """Build a result from the server's answer. The client does this; only tests need it.

        Args:
            value: The answer.

        Example:
            >>> from ferricstore import BudgetResult
            >>> BudgetResult.from_resp(
            ...     {"scope": "sms", "limit": 10, "used": 7, "remaining": 3}
            ... ).remaining
            3
        """
        raw = {_str(key): _normalize_ref_meta(item) for key, item in value.items()}
        usage = raw.get("usage")
        return cls(
            scope=_str(raw.get("scope")),
            limit=_int(raw.get("limit")),
            window_ms=_int(raw.get("window_ms")),
            window_start_ms=_int(raw.get("window_start_ms")),
            used=_int(raw.get("used")),
            remaining=_int(raw.get("remaining")),
            over_budget=bool(raw.get("over_budget")),
            reservations_count=_int(raw.get("reservations_count")),
            reservation_id=_optional_str(raw.get("reservation_id")),
            reserved_amount=_optional_int(raw.get("reserved_amount")),
            actual_amount=_optional_int(raw.get("actual_amount")),
            status=_optional_str(raw.get("status")),
            usage=usage if isinstance(usage, dict) else None,
            overage_amount=_int(raw.get("overage_amount")),
            reserved_at_ms=_optional_int(raw.get("reserved_at_ms")),
            settled_at_ms=_optional_int(raw.get("settled_at_ms")),
            raw=raw,
        )

    def to_dict(self) -> dict[str, Any]:
        """Return the budget as a dict, for a log line or a JSON answer.

        What the server did not send is left out.

        Example:
            >>> client.budget_reserve("sms", 1, limit=10, window_ms=1_000).to_dict()["limit"]
            10
        """
        data: dict[str, Any] = {
            "scope": self.scope,
            "limit": self.limit,
            "window_ms": self.window_ms,
            "window_start_ms": self.window_start_ms,
            "used": self.used,
            "remaining": self.remaining,
            "over_budget": self.over_budget,
            "reservations_count": self.reservations_count,
            "overage_amount": self.overage_amount,
        }
        optional = {
            "reservation_id": self.reservation_id,
            "reserved_amount": self.reserved_amount,
            "actual_amount": self.actual_amount,
            "status": self.status,
            "usage": self.usage,
            "reserved_at_ms": self.reserved_at_ms,
            "settled_at_ms": self.settled_at_ms,
        }
        data.update({key: value for key, value in optional.items() if value is not None})
        return data

    def __getitem__(self, key: str) -> Any:
        """Read one field by its name. A name that is not there raises ``KeyError``."""
        return self.to_dict()[key]

    def get(self, key: str, default: Any = None) -> Any:
        """Read one field by name.

        Args:
            key: The field.
            default: What to give when the field is not there.

        Example:
            >>> budget = client.budget_reserve("sms", 1, limit=10, window_ms=1_000)
            >>> budget.get("remaining", 0)
            9
        """
        return self.to_dict().get(key, default)

    def items(self) -> Iterator[tuple[str, Any]]:
        """Go through the fields as ``(name, value)`` pairs.

        Example:
            >>> budget = client.budget_reserve("sms", 1, limit=10, window_ms=1_000)
            >>> dict(budget.items())["used"]
            1
        """
        return iter(self.to_dict().items())


@dataclass(frozen=True, slots=True)
class PubSubMessage:
    """A message that arrived on a channel you subscribed to.

    Legacy command, kept for compatibility: ferricstore2 does not support it.

    Attributes:
        kind: ``"message"``, ``"pmessage"`` when it came through a pattern, or
            ``"smessage"`` from a sharded channel. ``"event"`` for anything else.
        channel: The channel it was sent to.
        message: What was sent, run through the client's codec, or the bytes with
            ``decode=False``.
        pattern: The pattern that matched, for ``"pmessage"``.
        raw: The server's whole answer.

    Example:
        Tell open browser pages that an order changed::

            session = client.pubsub_session()
            session.subscribe("orders")
            for event in session.listen():
                push_to_browser(event.channel, event.message)
    """

    kind: str
    channel: str
    message: Any
    pattern: str | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_event(
        cls,
        value: Any,
        *,
        decode: Callable[[Any], Any] | None = None,
    ) -> PubSubMessage:
        """Build a message from what the server sent. The session does this; only tests need it.

        Args:
            value: What the server sent.
            decode: Turns the message's bytes into an object. When left out, they stay bytes.

        Example:
            >>> from ferricstore import PubSubMessage
            >>> PubSubMessage.from_event([b"message", b"orders", b"order-1 paid"]).message
            b'order-1 paid'
        """
        if isinstance(value, (list, tuple)) and value:
            kind = _str(value[0], "event")
            if kind in ("message", "smessage") and len(value) >= 3:
                message = value[2]
                if decode is not None:
                    message = decode(message)
                return cls(kind=kind, channel=_str(value[1]), message=message, raw={"event": value})
            if kind == "pmessage" and len(value) >= 4:
                message = value[3]
                if decode is not None:
                    message = decode(message)
                return cls(
                    kind=kind,
                    pattern=_optional_str(value[1]),
                    channel=_str(value[2]),
                    message=message,
                    raw={"event": value},
                )

        if not isinstance(value, dict):
            return cls(kind="event", channel="", message=value, raw={"event": value})

        raw = _raw_map(value)
        payload = _get(value, "payload")
        message_source = value
        if _str(raw.get("event")) == "PUBSUB_MESSAGE" and isinstance(payload, dict):
            raw = _raw_map(payload)
            message_source = payload

        message = _get(message_source, "message")
        if message is None:
            message = raw.get("message")
        if decode is not None and message is not None:
            message = decode(message)

        return cls(
            kind=_str(raw.get("kind"), "message"),
            channel=_str(raw.get("channel")),
            message=message,
            pattern=_optional_str(raw.get("pattern")),
            raw=raw,
        )

    def to_dict(self) -> dict[str, Any]:
        """Return the message as a dict with ``kind``, ``channel``, ``message`` and, when there
        is one, ``pattern``.

        Example:
            >>> from ferricstore import PubSubMessage
            >>> PubSubMessage("message", "orders", b"order-7 paid").to_dict()
            {'kind': 'message', 'channel': 'orders', 'message': b'order-7 paid'}
        """
        data = {
            "kind": self.kind,
            "channel": self.channel,
            "message": self.message,
        }
        if self.pattern is not None:
            data["pattern"] = self.pattern
        return data

    def __getitem__(self, key: str) -> Any:
        """Read one field by its name. A name that is not there raises ``KeyError``."""
        return self.to_dict()[key]

    def get(self, key: str, default: Any = None) -> Any:
        """Read one field by name.

        Args:
            key: The field.
            default: What to give when the field is not there.

        Example:
            >>> from ferricstore import PubSubMessage
            >>> PubSubMessage("message", "orders", b"order-7 paid").get("pattern", "none")
            'none'
        """
        return self.to_dict().get(key, default)

    def items(self) -> Iterator[tuple[str, Any]]:
        """Go through the fields as ``(name, value)`` pairs.

        Example:
            >>> from ferricstore import PubSubMessage
            >>> dict(PubSubMessage("message", "orders", b"order-7 paid").items())["channel"]
            'orders'
        """
        return iter(self.to_dict().items())


@dataclass(frozen=True, slots=True)
class EffectResult(_MappingResult):
    """An effect as the server recorded it: something done outside, such as a charge.

    Returned by ``effect_reserve``, ``effect_confirm``, ``effect_fail``,
    ``effect_compensate`` and ``effect_get``.

    It reads like an object (``result.status``) and like the dict the server sent
    (``result["status"]``).

    Attributes:
        id: Empty with the current servers: an effect is found by its Flow and
            ``effect_key``.
        flow_id: The Flow it belongs to.
        partition_key: The Flow's partition.
        flow_type: The Flow's type. In the dict it is ``"type"``.
        state: The state the Flow was in.
        effect_key: The effect's name in this Flow, such as ``"charge"``.
        effect_type: What kind it is, such as ``"payment"``.
        status: ``"reserved"``, ``"confirmed"``, ``"failed"`` or ``"compensated"``.
        decision: What this call did: ``"reserved"`` means go ahead,
            ``"already_reserved"`` means somebody was here before, so look at
            ``status``.
        scope: The policy scope it was checked against, when the server says it.
        external_id: What the other system calls it, such as the charge's id.
        error: Why it failed.
        reason: Why it was undone.
        operation_digest: The hash of what was to be done.
        idempotency_key: The key you gave the other system.
        policy_hash: The policy it was checked against.
        policy_version: That policy's version.
        latency_ms: How long the other system took, when you said so.
        created_at_ms: When it was reserved, in milliseconds since 1970.
        updated_at_ms: When it last changed.
        reserved_at_ms: When it was reserved.
        confirmed_at_ms: When it was confirmed.
        failed_at_ms: When it failed.
        compensated_at_ms: When it was undone.
        raw: The server's whole answer.

    Example:
        Charge a card once, also when the worker runs again after a crash::

            effect = client.effect_reserve(
                job.id,
                "charge",
                "payment",
                operation_digest=digest,
                idempotency_key=f"charge:{job.id}",
                **lease,
            )
            if effect.decision == "reserved":
                charge = stripe.charge(amount, idempotency_key=effect.idempotency_key)
                client.effect_confirm(job.id, "charge", external_id=charge.id, **lease)
    """

    id: str = ""
    flow_id: str = ""
    partition_key: PartitionKey | None = None
    flow_type: str | None = None
    state: str | None = None
    effect_key: str = ""
    effect_type: str = ""
    status: str = ""
    decision: str | None = None
    scope: str | None = None
    external_id: str | None = None
    error: str | None = None
    reason: str | None = None
    operation_digest: str | None = None
    idempotency_key: str | None = None
    policy_hash: str | None = None
    policy_version: str | int | None = None
    latency_ms: int | None = None
    created_at_ms: int | None = None
    updated_at_ms: int | None = None
    reserved_at_ms: int | None = None
    confirmed_at_ms: int | None = None
    failed_at_ms: int | None = None
    compensated_at_ms: int | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_resp(cls, value: dict[Any, Any]) -> EffectResult:
        """Build a result from the server's answer. The client does this; only tests need it.

        Args:
            value: The answer.

        Example:
            >>> from ferricstore import EffectResult
            >>> EffectResult.from_resp({"flow_id": "order-1", "status": "confirmed"}).status
            'confirmed'
        """
        raw = _raw_map(value)
        status = _str(raw.get("status"))
        created_at_ms = _optional_int(raw.get("created_at_ms"))
        updated_at_ms = _optional_int(raw.get("updated_at_ms"))
        reserved_at_ms = _optional_int(raw.get("reserved_at_ms"))
        confirmed_at_ms = _optional_int(raw.get("confirmed_at_ms"))
        failed_at_ms = _optional_int(raw.get("failed_at_ms"))
        compensated_at_ms = _optional_int(raw.get("compensated_at_ms"))
        return cls(
            id=_str(raw.get("id")),
            flow_id=_str(raw.get("flow_id")),
            partition_key=_optional_str_or_bytes(raw.get("partition_key")),
            flow_type=_optional_str(raw.get("type")),
            state=_optional_str(raw.get("state")),
            effect_key=_str(raw.get("effect_key")),
            effect_type=_str(raw.get("effect_type")),
            status=status,
            decision=_optional_str(raw.get("decision")),
            scope=_optional_str(raw.get("scope")),
            external_id=_optional_str(raw.get("external_id")),
            error=_optional_str(raw.get("error")),
            reason=_optional_str(raw.get("reason")),
            operation_digest=_optional_str(raw.get("operation_digest")),
            idempotency_key=_optional_str(raw.get("idempotency_key")),
            policy_hash=_optional_str(raw.get("policy_hash")),
            policy_version=_optional_str_or_int(raw.get("policy_version")),
            latency_ms=_optional_int(raw.get("latency_ms")),
            created_at_ms=created_at_ms,
            updated_at_ms=updated_at_ms,
            reserved_at_ms=created_at_ms if reserved_at_ms is None else reserved_at_ms,
            confirmed_at_ms=(updated_at_ms if status == "confirmed" else None)
            if confirmed_at_ms is None
            else confirmed_at_ms,
            failed_at_ms=(updated_at_ms if status == "failed" else None)
            if failed_at_ms is None
            else failed_at_ms,
            compensated_at_ms=(updated_at_ms if status == "compensated" else None)
            if compensated_at_ms is None
            else compensated_at_ms,
            raw=raw,
        )


@dataclass(frozen=True, slots=True)
class ApprovalResult(_MappingResult):
    """A question for a person, and the answer.

    Returned by ``approval_request``, ``approval_approve``, ``approval_reject``,
    ``approval_get`` and ``approval_list``.

    It reads like an object (``result.status``) and like the dict the server sent
    (``result["status"]``).

    Attributes:
        id: The approval's id.
        flow_id: The Flow that asks.
        scope: What it is about, such as ``"refunds"``.
        status: ``"pending"``, ``"approved"``, ``"rejected"`` or ``"expired"``.
        reason: Why the Flow asks.
        requested_by: Who asks.
        approver: Who answered. In the dict it is ``"decided_by"``.
        decision_reason: What they said.
        assignees: Who may answer. A note for your screen: the server does not check it.
        policy_hash: Your note on the rule that made you ask.
        policy_version: Your note on that rule's version.
        requested_at_ms: When it was asked, in milliseconds since 1970.
        decided_at_ms: When it was answered.
        expires_at_ms: When it is too late to answer.
        raw: The server's whole answer.

    Example:
        >>> ask = client.approval_request("refund-7", flow_id="order-7", scope="refunds")
        >>> answer = client.approval_approve("refund-7", approver="ann", reason="broken lamp")
        >>> answer.status, answer.approver, answer.decision_reason
        ('approved', 'ann', 'broken lamp')
    """

    id: str = ""
    flow_id: str = ""
    scope: str = ""
    status: str = ""
    reason: str | None = None
    requested_by: str | None = None
    approver: str | None = None
    decision_reason: str | None = None
    assignees: list[str] | None = None
    policy_hash: str | None = None
    policy_version: str | int | None = None
    requested_at_ms: int | None = None
    decided_at_ms: int | None = None
    expires_at_ms: int | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_resp(cls, value: dict[Any, Any]) -> ApprovalResult:
        """Build a result from the server's answer. The client does this; only tests need it.

        Args:
            value: The answer.

        Example:
            >>> from ferricstore import ApprovalResult
            >>> ApprovalResult.from_resp({"id": "refund-9", "status": "pending"}).status
            'pending'
        """
        raw = _raw_map(value)
        assignees = raw.get("assignees")
        return cls(
            id=_str(raw.get("id")),
            flow_id=_str(raw.get("flow_id")),
            scope=_str(raw.get("scope")),
            status=_str(raw.get("status")),
            reason=_optional_str(raw.get("reason")),
            requested_by=_optional_str(raw.get("requested_by")),
            approver=_optional_str(raw.get("approver", raw.get("decided_by"))),
            decision_reason=_optional_str(raw.get("decision_reason")),
            assignees=[_str(item) for item in assignees] if isinstance(assignees, list) else None,
            policy_hash=_optional_str(raw.get("policy_hash")),
            policy_version=_optional_str_or_int(raw.get("policy_version")),
            requested_at_ms=_optional_int(raw.get("requested_at_ms")),
            decided_at_ms=_optional_int(raw.get("decided_at_ms")),
            expires_at_ms=_optional_int(raw.get("expires_at_ms")),
            raw=raw,
        )

    @property
    def decided_by(self) -> str | None:
        """Who answered: the same as ``approver``, under the server's name."""

        return self.approver


@dataclass(frozen=True, slots=True)
class CircuitBreakerStatus(_MappingResult):
    """Whether workers may call one service now, and the rules for that.

    Returned by ``circuit_open``, ``circuit_close`` and ``circuit_get``.

    It reads like an object (``result.status``) and like the dict the server sent
    (``result["status"]``).

    Attributes:
        scope: The service, such as ``"stripe"``.
        status: ``"open"`` means do not call it, ``"half_open"`` means a few workers may
            try, ``"closed"`` means all is well.
        failure_threshold: Your rule: how many failures open it.
        open_ms: How long it stays open before a worker may try again, in milliseconds.
        opened_at_ms: When it was opened, in milliseconds since 1970.
        failures: How many failures were counted.
        failure_count: The same number under its newer name.
        window_ms: Your rule: count failures over this time.
        min_calls: Your rule: do not open before this many calls.
        failure_rate_pct: Your rule: open at this share of failures, in percent.
        latency_threshold_ms: Your rule: a slower answer counts as a failure.
        error_classes: Your rule: only these kinds of error count.
        half_open_max_probes: How many workers may try at once while it is half open.
        half_open_success_threshold: How many tries must work to close it.
        half_open_in_flight: How many are trying now.
        half_open_successes: How many of them have worked.
        half_open_started_at_ms: When the tries began.
        last_failure_ms: When the last failure was counted.
        last_success_ms: When the last success was counted.
        updated_at_ms: When it last changed.
        events: What happened to it lately, oldest first.
        event_count: How many events there are.
        retry_after_ms: How long to wait before the next try, when the server says it.
        raw: The server's whole answer.

    Example:
        >>> circuit = client.circuit_open("stripe", open_ms=60_000)
        >>> circuit.status
        'open'
    """

    scope: str = ""
    status: str = ""
    failure_threshold: int = 0
    open_ms: int = 0
    opened_at_ms: int | None = None
    failures: int = 0
    failure_count: int = 0
    window_ms: int | None = None
    min_calls: int | None = None
    failure_rate_pct: int | None = None
    latency_threshold_ms: int | None = None
    error_classes: list[str] | None = None
    half_open_max_probes: int = 1
    half_open_success_threshold: int = 1
    half_open_in_flight: int = 0
    half_open_successes: int = 0
    half_open_started_at_ms: int | None = None
    last_failure_ms: int | None = None
    last_success_ms: int | None = None
    updated_at_ms: int | None = None
    events: list[dict[str, Any]] | None = None
    event_count: int = 0
    retry_after_ms: int | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_resp(cls, value: dict[Any, Any]) -> CircuitBreakerStatus:
        """Build a status from the server's answer. The client does this; only tests need it.

        Args:
            value: The answer.

        Example:
            >>> from ferricstore import CircuitBreakerStatus
            >>> CircuitBreakerStatus.from_resp({"scope": "sms-provider", "status": "open"}).status
            'open'
        """
        raw = _raw_map(value)
        return cls(
            scope=_str(raw.get("scope")),
            status=_str(raw.get("status")),
            failure_threshold=_int(raw.get("failure_threshold")),
            open_ms=_int(raw.get("open_ms")),
            opened_at_ms=_optional_int(raw.get("opened_at_ms")),
            failures=_int(raw.get("failures")),
            failure_count=_int(raw.get("failure_count")),
            window_ms=_optional_int(raw.get("window_ms")),
            min_calls=_optional_int(raw.get("min_calls")),
            failure_rate_pct=_optional_int(raw.get("failure_rate_pct")),
            latency_threshold_ms=_optional_int(raw.get("latency_threshold_ms")),
            error_classes=[_str(item) for item in raw.get("error_classes", [])]
            if isinstance(raw.get("error_classes"), list)
            else None,
            half_open_max_probes=_int(raw.get("half_open_max_probes") or 1),
            half_open_success_threshold=_int(raw.get("half_open_success_threshold") or 1),
            half_open_in_flight=_int(raw.get("half_open_in_flight")),
            half_open_successes=_int(raw.get("half_open_successes")),
            half_open_started_at_ms=_optional_int(raw.get("half_open_started_at_ms")),
            last_failure_ms=_optional_int(raw.get("last_failure_ms")),
            last_success_ms=_optional_int(raw.get("last_success_ms")),
            updated_at_ms=_optional_int(raw.get("updated_at_ms")),
            events=raw.get("events") if isinstance(raw.get("events"), list) else None,
            event_count=_int(raw.get("event_count")),
            retry_after_ms=_optional_int(raw.get("retry_after_ms")),
            raw=raw,
        )


@dataclass(frozen=True, slots=True)
class GovernanceOverview(_MappingResult):
    """Everything an operator wants on one screen. Returned by ``governance_overview``.

    It reads like an object (``result.status``) and like the dict the server sent
    (``result["status"]``).

    Attributes:
        counts: How many there are of each kind, among them ``"pending_approvals"`` and
            ``"open_circuits"``.
        approvals: The approvals.
        budgets: The budgets and what is left in them.
        limits: The limits, as the server sent them.
        circuits: The circuits.
        effects: The effects, when the server sends them. The current ones do not: use
            ``governance_ledger``.
        raw: The server's whole answer.

    Example:
        >>> ask = client.approval_request("refund-7", flow_id="order-7", scope="refunds")
        >>> client.governance_overview().counts["pending_approvals"]
        1
    """

    counts: dict[str, Any] | None = None
    approvals: list[ApprovalResult] | None = None
    budgets: list[BudgetResult] | None = None
    limits: list[dict[str, Any]] | None = None
    circuits: list[CircuitBreakerStatus] | None = None
    effects: list[EffectResult] | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_resp(cls, value: dict[Any, Any]) -> GovernanceOverview:
        """Build an overview from the server's answer. The client does this; only tests need it.

        Args:
            value: The answer.

        Example:
            >>> from ferricstore import GovernanceOverview
            >>> overview = GovernanceOverview.from_resp({"budgets": [{"scope": "sms", "used": 7}]})
            >>> overview.budgets[0].used
            7
        """
        raw = _raw_map(value)
        approvals = raw.get("approvals")
        budgets = raw.get("budgets")
        circuits = raw.get("circuits")
        effects = raw.get("effects")
        limits = raw.get("limits")
        counts = raw.get("counts")
        return cls(
            counts=counts if isinstance(counts, dict) else None,
            approvals=[
                ApprovalResult.from_resp(item) for item in approvals if isinstance(item, dict)
            ]
            if isinstance(approvals, list)
            else None,
            budgets=[BudgetResult.from_resp(item) for item in budgets if isinstance(item, dict)]
            if isinstance(budgets, list)
            else None,
            limits=[_raw_map(item) for item in limits if isinstance(item, dict)]
            if isinstance(limits, list)
            else None,
            circuits=[
                CircuitBreakerStatus.from_resp(item) for item in circuits if isinstance(item, dict)
            ]
            if isinstance(circuits, list)
            else None,
            effects=[EffectResult.from_resp(item) for item in effects if isinstance(item, dict)]
            if isinstance(effects, list)
            else None,
            raw=raw,
        )


@dataclass(frozen=True, slots=True)
class ChildSpec:
    """One child to start with ``spawn_children``.

    A child starts in the state ``queued``, so the workflow of its type needs a handler for it.

    Attributes:
        id: The child's id. Make it from the parent's id, so that a retry names the same
            child.
        type: The child's type: the workers of this type will do it.
        payload: The child's input, run through the client's codec.
        partition_key: Leave it out. A child lives in its parent's partition, and the
            server refuses nearly every other name with ``CROSSSLOT``.
        values: Named values to store beside the payload, run through the client's
            codec. They win over the values given for the whole batch.
        value_refs: Named values given by reference (name to ``ref``).
        attributes: Facts to filter by later, up to 16.
        max_active_ms: Give up on the child this many milliseconds after it was
            created. ``"infinity"`` never gives up.

    Example:
        >>> from ferricstore import ChildSpec
        >>> scenes = [ChildSpec(f"video-7:scene-{n}", "encode-scene", f"{n}.mov") for n in (1, 2)]
        >>> [scene.id for scene in scenes]
        ['video-7:scene-1', 'video-7:scene-2']
    """

    id: str
    type: str
    payload: Any = None
    partition_key: PartitionKey | None = None
    values: dict[str, Any] | None = None
    value_refs: dict[str, str] | None = None
    attributes: dict[str, Any] | None = None
    max_active_ms: int | float | str | None = None

    def __post_init__(self) -> None:
        """Refuse values that could not work, before anything is sent."""
        normalize_optional_max_active_ms(self.max_active_ms)


@dataclass(frozen=True, slots=True)
class CreateItem:
    """One Flow of a batch, for ``create_many`` and ``enqueue_many``.

    Attributes:
        id: The Flow's id.
        payload: Its input, run through the client's codec.
        partition_key: Its partition. ``enqueue_many`` takes it from here;
            ``create_many`` takes it from the call.
        values: Named values to store beside the payload, run through the client's
            codec. They win over the values given for the whole batch.
        value_refs: Named values given by reference (name to ``ref``).
        attributes: Facts to filter by later, up to 16.
        state_meta: Facts about the state it starts in, up to 16.
        max_active_ms: Give up on it this many milliseconds after it was created.
            ``"infinity"`` never gives up.

    Example:
        Queue one e-mail for each customer in a single request:

        >>> from ferricstore import CreateItem
        >>> mails = [CreateItem(f"welcome:{name}", name) for name in ("ann", "bob")]
        >>> client.enqueue_many(mails, type="welcome")
        [b'OK', b'OK']
    """

    id: str
    payload: Any = None
    partition_key: PartitionKey | None = None
    values: dict[str, Any] | None = None
    value_refs: dict[str, str] | None = None
    attributes: dict[str, Any] | None = None
    state_meta: dict[str, Any] | None = None
    max_active_ms: int | float | str | None = None

    def __post_init__(self) -> None:
        """Refuse values that could not work, before anything is sent."""
        normalize_optional_max_active_ms(self.max_active_ms)


@dataclass(frozen=True, slots=True)
class ClaimedFlow:
    """A Flow a worker has just taken. ``claim_flows`` and push subscriptions return it.

    It carries what you need to finish the Flow: give ``lease_token``,
    ``fencing_token`` and ``partition_key`` back with ``complete``, ``retry`` or
    ``fail``. ``ClaimedItem`` is another name for this class.

    Attributes:
        id: The Flow.
        lease_token: Proves that you hold it. Another claim gets another token.
        fencing_token: A number that grows with every claim. Hand it to other systems
            that can refuse an older one.
        partition_key: The partition the server keeps it in.
        type: The type it was claimed as.
        state: Always ``"running"`` for a claimed Flow.
        run_state: The state it was claimed from. Only with ``include_state=True``.
        payload: The Flow's input, or ``None`` when it was left out.
        attributes: The Flow's attributes. Only with ``include_attributes=True``. ferricstore2
            up to 0.2.13 always leaves them empty here: read them with ``get``.

    Example:
        >>> client.create("order-1", type="order", payload="3 books")
        b'OK'
        >>> [job] = client.claim_flows("order", worker="w1")
        >>> client.complete(
        ...     job.id,
        ...     lease_token=job.lease_token,
        ...     fencing_token=job.fencing_token,
        ...     partition_key=job.partition_key,
        ... )
        b'OK'
    """

    id: str
    lease_token: bytes
    fencing_token: int
    partition_key: PartitionKey | None = None
    type: str = ""
    state: str = "running"
    run_state: str | None = None
    payload: Any = None
    attributes: dict[str, Any] | None = None

    @classmethod
    def from_resp(cls, value: dict[Any, Any] | list[Any] | tuple[Any, ...]) -> ClaimedFlow:
        """Build a job from a row of the server's answer. The client does this; only tests need it.

        Args:
            value: The row: the id, the partition, the lease token and the fencing token, then the
                state and the attributes when they were asked for. Or a dict with these names.

        Example:
            >>> from ferricstore import ClaimedFlow
            >>> ClaimedFlow.from_resp([b"order-1", b"shop", b"lease-1", 1]).partition_key
            'shop'
        """
        if isinstance(value, (list, tuple)):
            raw_id = value[0]
            raw_partition = value[1]
            raw_lease = value[2]
            raw_fencing = value[3]
            if raw_id is None:
                id_value = ""
            elif isinstance(raw_id, bytes):
                id_value = raw_id.decode()
            else:
                id_value = str(raw_id)

            partition_key = _optional_str_or_bytes(raw_partition)

            if isinstance(raw_lease, bytes):
                lease_token = raw_lease
            elif raw_lease is None:
                lease_token = b""
            else:
                lease_token = str(raw_lease).encode()

            fencing_token = raw_fencing if isinstance(raw_fencing, int) else int(raw_fencing)

            run_state: str | None = None
            attributes: dict[str, Any] | None = None
            if len(value) > 4:
                if isinstance(value[4], dict):
                    attributes = _str_key_map(value[4])
                else:
                    run_state = _optional_str(value[4])
            if len(value) > 5 and isinstance(value[5], dict):
                attributes = _str_key_map(value[5])

            return cls(
                id=id_value,
                partition_key=partition_key,
                lease_token=lease_token,
                fencing_token=fencing_token,
                run_state=run_state,
                attributes=attributes,
            )

        raw_attributes = _get(value, "attributes")

        return cls(
            id=_str(_get(value, "id")),
            lease_token=_bytes(_get(value, "lease_token")),
            fencing_token=_int(_get(value, "fencing_token")),
            partition_key=_optional_str_or_bytes(_get(value, "partition_key")),
            type=_str(_get(value, "type")),
            state=_optional_str(_get(value, "state")) or "running",
            run_state=_optional_str(_get(value, "run_state")),
            payload=_get(value, "payload"),
            attributes=_str_key_map(raw_attributes) if isinstance(raw_attributes, dict) else None,
        )

    @classmethod
    def from_compact_rows(cls, values: list[Any], *, type: str = "") -> list[ClaimedFlow]:
        """Build jobs from all rows of an answer. The client does this; only tests need it.

        Args:
            values: The rows, each as in ``from_resp``.
            type: The type that was claimed. The rows do not carry it.

        Example:
            >>> from ferricstore import ClaimedFlow
            >>> rows = [[b"order-1", b"shop", b"lease-1", 1], [b"order-2", b"shop", b"lease-2", 1]]
            >>> [job.id for job in ClaimedFlow.from_compact_rows(rows)]
            ['order-1', 'order-2']
        """
        items: list[ClaimedFlow] = []
        append = items.append

        for value in values:
            if not isinstance(value, (list, tuple)):
                append(cls.from_resp(value))
                continue

            raw_id = value[0]
            raw_partition = value[1]
            raw_lease = value[2]
            raw_fencing = value[3]

            if raw_id is None:
                id_value = ""
            elif isinstance(raw_id, bytes):
                id_value = raw_id.decode()
            else:
                id_value = str(raw_id)

            partition_key = _optional_str_or_bytes(raw_partition)

            if isinstance(raw_lease, bytes):
                lease_token = raw_lease
            elif raw_lease is None:
                lease_token = b""
            else:
                lease_token = str(raw_lease).encode()

            run_state: str | None = None
            attributes: dict[str, Any] | None = None
            if len(value) > 4:
                if isinstance(value[4], dict):
                    attributes = _str_key_map(value[4])
                else:
                    run_state = _optional_str(value[4])
            if len(value) > 5 and isinstance(value[5], dict):
                attributes = _str_key_map(value[5])

            append(
                cls(
                    id=id_value,
                    partition_key=partition_key,
                    lease_token=lease_token,
                    fencing_token=raw_fencing if isinstance(raw_fencing, int) else int(raw_fencing),
                    type=type,
                    run_state=run_state,
                    attributes=attributes,
                )
            )

        return items


#: Another name for ``ClaimedFlow``.
ClaimedItem = ClaimedFlow


@dataclass(frozen=True, slots=True)
class FencedItem:
    """One Flow to finish or move in a batch, with the proof that you hold it.

    For ``complete_many``, ``retry_many``, ``fail_many``, ``transition_many`` and
    ``cancel_many``. ``complete_jobs`` takes claimed jobs as they are.

    Attributes:
        id: The Flow.
        fencing_token: The fencing token its claim gave you.
        lease_token: The token its claim gave you. ``cancel_many`` works without it for
            Flows nobody holds.
        partition_key: Its partition, when the batch spans several.

    Example:
        >>> from ferricstore import FencedItem
        >>> client.create("order-1", type="order", partition_key="shop")
        b'OK'
        >>> jobs = client.claim_flows("order", worker="w1", partition_key="shop")
        >>> done = [FencedItem(job.id, job.fencing_token, job.lease_token) for job in jobs]
        >>> client.complete_many("shop", done)
        b'OK'
    """

    id: str
    fencing_token: int
    lease_token: bytes | None = None
    partition_key: PartitionKey | None = None


@dataclass(frozen=True, slots=True)
class RateLimitResult:
    """The answer of ``ratelimit_add``: go ahead, or wait.

    Legacy command, kept for compatibility: ferricstore2 does not support it.

    Attributes:
        status: ``"allowed"`` or ``"denied"``.
        count: How much was used in the window, this call included when it was allowed.
        remaining: How much is left.
        reset_ms: In how many milliseconds the window starts anew.

    Example:
        >>> from ferricstore import RateLimitResult
        >>> answer = RateLimitResult("denied", count=100, remaining=0, reset_ms=850)
        >>> f"try again in {answer.reset_ms} ms" if not answer.allowed else "welcome"
        'try again in 850 ms'
    """

    status: str
    count: int
    remaining: int
    reset_ms: int

    @property
    def allowed(self) -> bool:
        """Whether you may go ahead."""
        return self.status == "allowed"

    @classmethod
    def from_resp(cls, value: list[Any] | tuple[Any, ...]) -> RateLimitResult:
        """Build a result from the server's answer. The client does this; only tests need it.

        Args:
            value: The answer: the status, the count, how many are left, and the milliseconds until
                the window ends.

        Example:
            >>> from ferricstore import RateLimitResult
            >>> RateLimitResult.from_resp([b"allowed", 1, 99, 60_000]).remaining
            99
        """
        return cls(
            status=_str(value[0]),
            count=_int(value[1]),
            remaining=_int(value[2]),
            reset_ms=_int(value[3]),
        )


@dataclass(frozen=True, slots=True)
class KeyInfo:
    """What the server knows about one key. Returned by ``key_info``.

    Legacy command, kept for compatibility: ferricstore2 does not support it.

    Attributes:
        type: ``"string"``, ``"hash"``, ``"list"``, ``"set"``, ``"zset"``, ``"stream"``
            or ``"none"`` when there is no such key.
        value_size: Its size in bytes.
        ttl_ms: How long it still lives, in milliseconds. ``-1`` for ever, ``-2`` when
            there is no such key.
        hot_cache_status: ``"hot"`` when the value is in memory, ``"cold"`` when the
            next read goes to disk.
        last_write_shard: The part of the server that keeps it.
        raw: The server's whole answer.

    Example:
        Find out why a key is slow to read::

            info = client.key_info("report:2026")
            print(info.value_size, info.hot_cache_status)
    """

    type: str
    value_size: int
    ttl_ms: int
    hot_cache_status: str
    last_write_shard: int
    raw: dict[str, Any]

    @classmethod
    def from_resp(cls, value: dict[Any, Any] | list[Any] | tuple[Any, ...]) -> KeyInfo:
        """Build the info from the server's answer. The client does this; only tests need it.

        Args:
            value: The answer: a dict, or a list of names and values in turn.

        Example:
            >>> from ferricstore import KeyInfo
            >>> KeyInfo.from_resp([b"type", b"string", b"value_size", 13]).value_size
            13
        """
        if isinstance(value, dict):
            raw = {_str(key): item for key, item in value.items()}
        else:
            raw = {}
            items = list(value)
            for idx in range(0, len(items) - 1, 2):
                raw[_str(items[idx])] = items[idx + 1]

        return cls(
            type=_str(raw.get("type")),
            value_size=_int(raw.get("value_size")),
            ttl_ms=_int(raw.get("ttl_ms")),
            hot_cache_status=_str(raw.get("hot_cache_status")),
            last_write_shard=_int(raw.get("last_write_shard")),
            raw=raw,
        )


@dataclass(frozen=True, slots=True)
class FetchOrComputeResult:
    """The answer of ``fetch_or_compute``: a cached value, or the order to make it.

    Legacy command, kept for compatibility: ferricstore2 does not support it.

    Attributes:
        status: ``"hit"`` or ``"compute"``.
        value: The cached value, for a hit.
        hint: The hint you gave with the call, for a compute.
        ownership_token: Proves that computing it is your job. Give it to
            ``fetch_or_compute_result`` or ``fetch_or_compute_error``.

    Example:
        Let one process build a report while the others wait for it::

            found = client.fetch_or_compute("report:today", ttl_ms=60_000)
            if found.should_compute:
                report = build_report()
                client.fetch_or_compute_result(
                    "report:today", found.ownership_token, report, ttl_ms=60_000
                )
    """

    status: str
    value: Any = None
    hint: Any = None
    ownership_token: bytes = b""

    @property
    def hit(self) -> bool:
        """Whether ``value`` holds the cached value."""
        return self.status == "hit"

    @property
    def should_compute(self) -> bool:
        """Whether it is your job to make the value and store it."""
        return self.status == "compute"

    @classmethod
    def from_resp(
        cls,
        value: Any,
        *,
        decode: Callable[[Any], Any],
    ) -> FetchOrComputeResult:
        """Build a result from the server's answer. The client does this; only tests need it.

        Args:
            value: The answer.
            decode: Turns the kept bytes into an object: the ``decode`` of the client's codec.

        Raises:
            FerricStoreError: The answer has another form.

        Example:
            >>> from ferricstore import FetchOrComputeResult
            >>> FetchOrComputeResult.from_resp(
            ...     [b"hit", b"winter dishes"], decode=bytes.decode
            ... ).value
            'winter dishes'
        """
        if not isinstance(value, (list, tuple)) or not value:
            raise FerricStoreError("FETCH_OR_COMPUTE returned an invalid response", raw=value)
        status = _str(value[0])
        if status == "hit" and len(value) == 2:
            return cls(status=status, value=decode(value[1]))
        if status == "compute" and len(value) == 3:
            token = value[2]
            if not isinstance(token, bytes) or not token:
                raise FerricStoreError(
                    "FETCH_OR_COMPUTE returned an invalid ownership token",
                    raw=value,
                )
            return cls(status=status, hint=value[1], ownership_token=token)
        raise FerricStoreError("FETCH_OR_COMPUTE returned an invalid response", raw=value)


@dataclass(frozen=True, slots=True)
class FlowRecord:
    """A Flow as the server keeps it. Returned by ``get``, the lists, and every call with
    ``return_record=True``.

    Attributes:
        id: The Flow's id.
        type: Its type.
        state: The state it is in.
        partition_key: The partition the server keeps it in. For a Flow created without
            one this is a name the server made up.
        run_state: While a worker holds it: the state it was claimed from.
        payload: Its input, when the call returns it: a claim does, and ``get`` with
            ``payload=True``.
        lease_token: The token of the worker that holds it, else empty.
        fencing_token: A number that grows with every claim.
        version: How often it was changed.
        parent_flow_id: The Flow that started it.
        root_flow_id: The Flow its family began with; itself when it has no parent.
        correlation_id: Your id for everything that belongs to one request.
        attributes: Facts to filter by.
        state_meta: Facts about its states, by state.
        indexed_state_meta: The state fact that the type's policy named when the Flow was
            made.
        value_refs: Its named values by reference: ``value_refs["address"]["ref"]``.
        values: The named values you asked for.
        value_sizes: How many bytes the values left out for ``value_max_bytes`` have:
            ``{"photo": 5000}``.
        value_omitted: The values left out for it: ``{"photo": True}``.
        value_missing: The values you asked for that are not there. The current servers
            send nothing here: look for the name in ``values``.
        max_active_ms: How long it may take in all, from when it was created.
        result: What it was completed with. Only ``get`` with ``payload=True`` returns it.
        error: What it failed with. Only ``get`` with ``payload=True`` returns it. An error
            the server made itself is a dict with a ``reason``.
        raw: The server's whole answer with ``bytes`` keys. Fields without an attribute
            of their own are only here, such as ``raw[b"priority"]`` and
            ``raw[b"lease_deadline_ms"]``.

    Example:
        >>> client.create("order-1", type="order", attributes={"region": "eu"})
        b'OK'
        >>> flow = client.get("order-1")
        >>> flow.state, flow.attributes["region"], flow.attempts
        ('queued', 'eu', 0)
    """

    id: str
    type: str
    state: str
    partition_key: PartitionKey
    run_state: str | None = None
    payload: Any = None
    lease_token: bytes = b""
    fencing_token: int = 0
    version: int = 0
    parent_flow_id: str | None = None
    root_flow_id: str | None = None
    correlation_id: str | None = None
    attributes: dict[str, Any] | None = None
    state_meta: dict[str, Any] | None = None
    indexed_state_meta: str | None = None
    value_refs: dict[str, Any] | None = None
    values: dict[str, Any] | None = None
    value_sizes: dict[str, Any] | None = None
    value_omitted: dict[str, Any] | None = None
    value_missing: dict[str, Any] | None = None
    max_active_ms: int | str | None = None
    result: Any = None
    error: dict[str, Any] | Any = None
    raw: dict[Any, Any] | None = None

    @property
    def failure_reason(self) -> str | None:
        """The ``reason`` of an error the server made itself, such as ``"max_active_ms"``.

        ``None`` for an error a worker gave, and whenever ``error`` was not returned.
        """
        if isinstance(self.error, dict):
            return _optional_str(self.error.get("reason"))
        return None

    @property
    def releases(self) -> int:
        """How often workers handed the Flow back with ``release`` since it last moved on."""
        return _optional_int(_get(self.raw or {}, "releases")) or 0

    @property
    def attempts(self) -> int:
        """How often a try has failed in the state it is in."""
        return _optional_int(_get(self.raw or {}, "attempts")) or 0

    @property
    def created_at_ms(self) -> int | None:
        """When it was created, in milliseconds since 1970."""
        return _optional_int(_get(self.raw or {}, "created_at_ms"))

    @property
    def updated_at_ms(self) -> int | None:
        """When it last changed, in milliseconds since 1970."""
        return _optional_int(_get(self.raw or {}, "updated_at_ms"))

    @property
    def next_run_at_ms(self) -> int | None:
        """When a worker may claim it next. ``None`` while it runs and once it has ended."""
        return _optional_int(_get(self.raw or {}, "next_run_at_ms"))

    @property
    def result_ref(self) -> str | None:
        """Where the server keeps the result: give it to ``value_mget``, or read the Flow with
        ``get(..., payload=True)``.
        """
        return _optional_str(_get(self.raw or {}, "result_ref"))

    @property
    def error_ref(self) -> str | None:
        """Where the server keeps the error: give it to ``value_mget``, or read the Flow with
        ``get(..., payload=True)``.
        """
        return _optional_str(_get(self.raw or {}, "error_ref"))

    @property
    def result_size(self) -> int | None:
        """The result's size in bytes, or ``None`` when the call did not return it."""
        return _optional_int(_get(self.raw or {}, "result_size"))

    @property
    def result_omitted(self) -> bool:
        """Whether the server left the result out because it was too large."""
        return _get(self.raw or {}, "result_omitted") in (True, "true", b"true")

    @property
    def error_size(self) -> int | None:
        """The error's size in bytes, or ``None`` when the call did not return it."""
        return _optional_int(_get(self.raw or {}, "error_size"))

    @property
    def error_omitted(self) -> bool:
        """Whether the server left the error out because it was too large."""
        return _get(self.raw or {}, "error_omitted") in (True, "true", b"true")

    @property
    def payload_ref(self) -> str | None:
        """Where to read a payload the server kept apart: give it to ``value_mget``."""
        return _optional_str(_get(self.raw or {}, "payload_ref"))

    @property
    def payload_size(self) -> int | None:
        """The payload's size in bytes, or ``None`` when the call did not return it."""
        return _optional_int(_get(self.raw or {}, "payload_size"))

    @property
    def payload_omitted(self) -> bool:
        """Whether the server left the payload out because it was too large."""
        return _get(self.raw or {}, "payload_omitted") in (True, "true", b"true")

    @classmethod
    def from_resp(
        cls,
        value: dict[Any, Any],
        payload: Any = None,
        values: dict[str, Any] | None = None,
    ) -> FlowRecord:
        """Build a record from the server's answer. The client does this; only tests need it.

        Args:
            value: The answer.
            payload: The payload, already read with the codec.
            values: The named values, already read with the codec.

        Example:
            Try a handler without a server:

            >>> from ferricstore import FlowRecord
            >>> def pack(order):
            ...     return f"packed {order.payload}"
            >>> pack(FlowRecord.from_resp({"id": "order-1", "type": "order"}, payload="3 books"))
            'packed 3 books'
        """
        return cls(
            id=_str(_get(value, "id")),
            type=_str(_get(value, "type")),
            state=_str(_get(value, "state")),
            partition_key=_str_or_bytes(_get(value, "partition_key")),
            run_state=_optional_str(_get(value, "run_state")),
            payload=payload,
            lease_token=_bytes(_get(value, "lease_token")),
            fencing_token=_int(_get(value, "fencing_token")),
            version=_int(_get(value, "version")),
            parent_flow_id=_optional_str(_get(value, "parent_flow_id")),
            root_flow_id=_optional_str(_get(value, "root_flow_id")),
            correlation_id=_optional_str(_get(value, "correlation_id")),
            attributes=_str_key_map(_get(value, "attributes")),
            state_meta=_str_key_map(_get(value, "state_meta")),
            indexed_state_meta=_optional_str(_get(value, "indexed_state_meta")),
            value_refs=_str_key_map(_get(value, "value_refs")),
            values=values,
            value_sizes=_str_key_map(_get(value, "value_sizes")),
            value_omitted=_str_key_map(_get(value, "value_omitted")),
            value_missing=_str_key_map(_get(value, "value_missing")),
            max_active_ms=_optional_str_or_int(_get(value, "max_active_ms")),
            result=_normalize_ref_meta(_get(value, "result")),
            error=(
                _str_key_map(_get(value, "error"))
                if isinstance(_get(value, "error"), dict)
                else _normalize_ref_meta(_get(value, "error"))
            ),
            raw=value,
        )


def __getattr__(name: str) -> Any:
    if name == "RetryPolicy":
        from ferricstore.retry_policy import RetryPolicy

        globals()[name] = RetryPolicy
        return RetryPolicy
    worker_config_exports = {
        "ExceptionPolicy",
        "ValueConfig",
        "WorkerConfig",
        "normalize_exception_policy",
        "resolve_worker_connection_counts",
    }
    if name in worker_config_exports:
        from ferricstore import worker_config

        value = getattr(worker_config, name)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
