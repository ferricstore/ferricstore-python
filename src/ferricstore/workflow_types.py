"""What a workflow handler returns, and the settings of a state."""

from __future__ import annotations

import builtins
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol, TypeVar, cast

if TYPE_CHECKING:
    from ferricstore.async_client_core import AsyncFlowClient
    from ferricstore.client_core import FlowClient
    from ferricstore.retry_policy import RetryPolicy
    from ferricstore.types import BudgetPolicy, BudgetResult, FlowStateMode


#: How many Flows one batch of a workflow worker finishes or moves at most.
FLOW_MANY_BATCH_LIMIT = 1000


class WorkflowHost(Protocol):
    """Minimal synchronous runtime surface consumed by a workflow context."""

    client: FlowClient
    type: str
    initial_state: str
    value_config: Any
    _states: dict[str, StateConfig]

    def lease_ms(self, state_name: str) -> int:
        pass


class AsyncWorkflowHost(Protocol):
    """Minimal asynchronous runtime surface consumed by a workflow context."""

    client: AsyncFlowClient
    type: str
    initial_state: str
    value_config: Any
    value_max_bytes: int | None
    lease_ms: int


class WorkflowBudgetContext(Protocol):
    """Synchronous context operations required by budget settlement."""

    @property
    def client(self) -> FlowClient:
        pass

    def _record_budget_result(self, prefix: str, result: BudgetResult) -> None:
        pass


class AsyncWorkflowBudgetContext(Protocol):
    """Asynchronous context operations required by budget settlement."""

    @property
    def client(self) -> AsyncFlowClient:
        pass

    def _record_budget_result(self, prefix: str, result: BudgetResult) -> None:
        pass


@dataclass(frozen=True, slots=True)
class StateConfig:
    """The settings of one workflow state, as ``@workflow.state(...)`` keeps them.

    You do not make one yourself: give the same names to ``state(...)``.

    Attributes:
        name: The state.
        mode: ``"fifo"`` works the Flows of a partition one after the other,
            ``"parallel"`` at the same time. Sent with ``install_policy``.
        lease_ms: How long a worker holds a Flow of this state, in milliseconds. The
            ``worker_config`` decides when left out, else 30 seconds.
        claim_payload: Whether the handler gets the payload.
        claim_record: Whether the handler gets the whole :class:`FlowRecord`. ``False``
            gives a :class:`ClaimedFlow`, which has less in it and costs less.
        claim_values: Names of the named values to load with each Flow.
        value_max_bytes: Leave out a named value larger than this many bytes;
            ``ctx.value`` then gives a dict with its ``value_size``. ferricstore2 up to
            0.2.13 and FerricStore up to 0.12.26 send every value whole.
        on_error: What to do when the handler raises: ``"retry"``, ``"fail"`` or
            ``"raise"``.
        retry: How to retry work of this state. Sent with ``install_policy``.
        return_record: Whether ``run_once`` and the like return the Flows after the
            change instead of ``b"OK"``. Costs one more read for each.
        budget: A spending limit the worker keeps for this state.

    Example:
        >>> from ferricstore import WorkflowClient
        >>> encode = WorkflowClient(client).workflow(type="encode", initial_state="render")
        >>> @encode.state("render", lease_ms=600_000, exception_policy="fail")
        ... def render(ctx):
        ...     return "done"
    """

    name: str
    mode: str | None = None
    lease_ms: int | None = None
    claim_payload: bool = True
    claim_record: bool = True
    claim_values: builtins.list[str] | None = None
    value_max_bytes: int | None = None
    on_error: str = "retry"
    retry: RetryPolicy | None = None
    return_record: bool = False
    budget: BudgetPolicy | None = None


@dataclass(frozen=True, slots=True)
class WorkflowWorkerResult:
    """What a workflow worker did, in numbers.

    Attributes:
        claimed: How many Flows it took.
        applied: How many handler answers the server stored: moved on, completed, to be
            tried again or failed.
        claim_calls: How many times it asked for work.
        empty_claims: How many of those found nothing.
        released: How many Flows it gave back unworked, for example in ``drain``.
        lost: How many it no longer held when their handler was done, so the server kept
            nothing of the answer. The lease ran out, or someone cancelled the Flow.

    Example:
        >>> from ferricstore import WorkflowClient
        >>> flows = WorkflowClient(client)
        >>> notify = flows.workflow(type="notify", initial_state="send")
        >>> @notify.state("send")
        ... def send(ctx):
        ...     return "sent"
        >>> notify.start("notify-1", payload="ann@example.com")
        b'OK'
        >>> result = notify.worker().run_once()
        >>> result.claimed, result.applied
        (1, 1)
    """

    claimed: int = 0
    applied: int = 0
    claim_calls: int = 0
    empty_claims: int = 0
    released: int = 0
    lost: int = 0


@dataclass(frozen=True, slots=True)
class Transition:
    """A handler's answer "move this Flow to another state". Made by :func:`transition`.

    Attributes:
        to_state: The state to move to.
        payload: A new payload. The old one stays when it is ``None``.
        run_at_ms: Not to be claimed before this time, in milliseconds since 1970.
        priority: A new priority, 0 to 2.
        values: Named values to store with it.
        value_refs: Named values to add by reference.
        drop_values: Names of values to take away.
        override_values: Names in ``values`` that may replace an existing value.
        attributes_merge: Attributes to set.
        state_meta: Facts about the new state.

    Example:
        See the answer of a handler in a test, without a server:

        >>> from ferricstore import Transition, transition
        >>> def check_stock(order):
        ...     return transition("ship" if order["in_stock"] else "back_order")
        >>> isinstance(check_stock({"in_stock": True}), Transition)
        True
        >>> check_stock({"in_stock": False}).to_state
        'back_order'
    """

    to_state: str
    payload: Any = None
    run_at_ms: int | None = None
    priority: int | None = None
    values: dict[str, Any] | None = None
    value_refs: dict[str, str] | None = None
    drop_values: builtins.list[str] | None = None
    override_values: builtins.list[str] | None = None
    attributes_merge: dict[str, Any] | None = None
    state_meta: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class Complete:
    """A handler's answer "this Flow is done". Made by :func:`complete`.

    Attributes:
        result: What came out. Stored beside the Flow.
        payload: A new payload. The old one stays when it is ``None``.
        ttl_ms: How long to keep the Flow from now, in milliseconds.
        values: Named values to store with it.
        value_refs: Named values to add by reference.
        drop_values: Names of values to take away.
        override_values: Names in ``values`` that may replace an existing value.
        attributes_merge: Attributes to set.
        state_meta: Facts about the state it ends in.

    Example:
        >>> from ferricstore import complete
        >>> complete(result="tracking-881").result
        'tracking-881'
    """

    result: Any = None
    payload: Any = None
    ttl_ms: int | None = None
    values: dict[str, Any] | None = None
    value_refs: dict[str, str] | None = None
    drop_values: builtins.list[str] | None = None
    override_values: builtins.list[str] | None = None
    attributes_merge: dict[str, Any] | None = None
    state_meta: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class Retry:
    """A handler's answer "try this Flow again later". Made by :func:`retry`.

    Attributes:
        error: Why it did not work.
        payload: A new payload. The old one stays when it is ``None``.
        run_at_ms: Not before this time, in milliseconds since 1970. The retry policy
            decides when it is ``None``.
        values: Named values to store with it.
        value_refs: Named values to add by reference.
        drop_values: Names of values to take away.
        override_values: Names in ``values`` that may replace an existing value.
        attributes_merge: Attributes to set.
        state_meta: Facts about the state it goes back to.

    Example:
        >>> from ferricstore import retry
        >>> retry(error="the bank did not answer").error
        'the bank did not answer'
    """

    error: Any = None
    payload: Any = None
    run_at_ms: int | None = None
    values: dict[str, Any] | None = None
    value_refs: dict[str, str] | None = None
    drop_values: builtins.list[str] | None = None
    override_values: builtins.list[str] | None = None
    attributes_merge: dict[str, Any] | None = None
    state_meta: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class Fail:
    """A handler's answer "this Flow cannot succeed". Made by :func:`fail`.

    Attributes:
        error: Why it did not work.
        payload: A new payload. The old one stays when it is ``None``.
        ttl_ms: How long to keep the Flow from now, in milliseconds.
        values: Named values to store with it.
        value_refs: Named values to add by reference.
        drop_values: Names of values to take away.
        override_values: Names in ``values`` that may replace an existing value.
        attributes_merge: Attributes to set.
        state_meta: Facts about the state it ends in.

    Example:
        >>> from ferricstore import fail
        >>> fail(error="the card was stolen").error
        'the card was stolen'
    """

    error: Any = None
    payload: Any = None
    ttl_ms: int | None = None
    values: dict[str, Any] | None = None
    value_refs: dict[str, str] | None = None
    drop_values: builtins.list[str] | None = None
    override_values: builtins.list[str] | None = None
    attributes_merge: dict[str, Any] | None = None
    state_meta: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class Release:
    """A handler's answer "I did not work on this Flow". Made by :func:`release`.

    Attributes:
        reason: A short word for the Flow's history, up to 64 bytes.
        run_at_ms: Not before this time, in milliseconds since 1970. At once when it is
            ``None``.

    Raises:
        ValueError: ``reason`` is empty or longer than 64 bytes.

    Example:
        >>> from ferricstore import release
        >>> release(reason="draining").reason
        'draining'
    """

    reason: str | None = None
    run_at_ms: int | None = None


# These public value objects were originally defined in ferricstore.workflow.
# Keep that identity so pickles remain readable across the module split.
for _pickle_type in (StateConfig, WorkflowWorkerResult, Transition, Complete, Retry, Fail, Release):
    _pickle_type.__module__ = "ferricstore.workflow"
del _pickle_type


#: What a handler returns to say what comes next.
Outcome = Transition | Complete | Retry | Fail | Release
#: A function that handles one Flow in one state. It takes the context and returns an
#: :data:`Outcome`, or a plain value, which completes the Flow.
Handler = Callable[..., Any]
_HandlerT = TypeVar("_HandlerT", bound=Handler)


def transition(
    to_state: str,
    *,
    payload: Any = None,
    run_at_ms: int | None = None,
    priority: int | None = None,
    values: dict[str, Any] | None = None,
    value_refs: dict[str, str] | None = None,
    drop_values: builtins.list[str] | None = None,
    override_values: builtins.list[str] | None = None,
    attributes_merge: dict[str, Any] | None = None,
    state_meta: dict[str, Any] | None = None,
) -> Transition:
    """Say that the Flow goes on in another state. Return it from a handler.

    Args:
        to_state: The state to move to. A worker for that state picks the Flow up.
        payload: A new payload for the next state. The old one stays when left out.
        run_at_ms: Not to be claimed before this time, in milliseconds since 1970. Use
            it to wait without holding a worker.
        priority: A new priority: 0, 1 or 2, higher first.
        values: Named values to store with the Flow in the same write.
        value_refs: Named values to add by reference (name to ``ref``).
        drop_values: Names of values to take away.
        override_values: Names in ``values`` that may replace a value that is already
            there.
        attributes_merge: Attributes to set. The others stay as they are.
        state_meta: Facts about the new state, up to 16.

    Returns:
        A :class:`Transition` for the worker.

    Example:
        Charge an order, then let another handler ship it:

        >>> from ferricstore import WorkflowClient, complete, transition
        >>> orders = WorkflowClient(client).workflow(type="order", initial_state="charge")
        >>> @orders.state("charge")
        ... def charge(ctx):
        ...     return transition("ship", values={"receipt": "rec-77"})
        >>> @orders.state("ship", claim_values=["receipt"])
        ... def ship(ctx):
        ...     print("shipping", ctx.id, "paid with", ctx.value("receipt").decode())
        ...     return complete(result="on its way")
        >>> orders.start("order-1")
        b'OK'
        >>> worker = orders.worker()
        >>> [worker.run_once().applied, worker.run_once().applied]
        shipping order-1 paid with rec-77
        [1, 1]
    """
    return Transition(
        to_state=to_state,
        payload=payload,
        run_at_ms=run_at_ms,
        priority=priority,
        values=values,
        value_refs=value_refs,
        drop_values=drop_values,
        override_values=override_values,
        attributes_merge=attributes_merge,
        state_meta=state_meta,
    )


def complete(
    *,
    result: Any = None,
    payload: Any = None,
    ttl_ms: int | None = None,
    values: dict[str, Any] | None = None,
    value_refs: dict[str, str] | None = None,
    drop_values: builtins.list[str] | None = None,
    override_values: builtins.list[str] | None = None,
    attributes_merge: dict[str, Any] | None = None,
    state_meta: dict[str, Any] | None = None,
) -> Complete:
    """Say that the Flow is done. Return it from a handler.

    A plain value, ``None`` too, means the same as ``complete(result=value)``.

    Args:
        result: What came out. Read it later with ``client.get(id, payload=True).result``, or
            in a parent with ``child_results``.
        payload: A new payload. The old one stays when left out.
        ttl_ms: How long to keep the Flow from now, in milliseconds. The type's
            retention decides when left out.
        values: Named values to store with the Flow in the same write.
        value_refs: Named values to add by reference (name to ``ref``).
        drop_values: Names of values to take away.
        override_values: Names in ``values`` that may replace a value that is already
            there.
        attributes_merge: Attributes to set. The others stay as they are.
        state_meta: Facts about the state it ends in.

    Returns:
        A :class:`Complete` for the worker.

    Example:
        >>> from ferricstore import WorkflowClient, complete
        >>> videos = WorkflowClient(client).workflow(type="video", initial_state="encode")
        >>> @videos.state("encode")
        ... def encode(ctx):
        ...     return complete(result="clip.mp4", attributes_merge={"seconds": 42})
        >>> videos.start("video-1", payload="clip.mov")
        b'OK'
        >>> videos.worker().run_once().applied
        1
        >>> client.get("video-1").attributes
        {'seconds': 42}
    """
    return Complete(
        result=result,
        payload=payload,
        ttl_ms=ttl_ms,
        values=values,
        value_refs=value_refs,
        drop_values=drop_values,
        override_values=override_values,
        attributes_merge=attributes_merge,
        state_meta=state_meta,
    )


def retry(
    *,
    error: Any = None,
    payload: Any = None,
    run_at_ms: int | None = None,
    values: dict[str, Any] | None = None,
    value_refs: dict[str, str] | None = None,
    drop_values: builtins.list[str] | None = None,
    override_values: builtins.list[str] | None = None,
    attributes_merge: dict[str, Any] | None = None,
    state_meta: dict[str, Any] | None = None,
) -> Retry:
    """Say that the work did not succeed, but may later. Return it from a handler.

    An exception does the same when the state's ``exception_policy`` is ``"retry"``.
    Return ``retry`` when you want to say when, or keep something for the next attempt.
    Each one uses up an attempt; when none is left the Flow ends as ``failed``.

    Args:
        error: Why it did not work. Kept with the Flow.
        payload: A new payload for the next attempt. The old one stays when left out.
        run_at_ms: Not before this time, in milliseconds since 1970. The retry policy
            decides when left out: 1 second, then doubling.
        values: Named values to store with the Flow in the same write.
        value_refs: Named values to add by reference (name to ``ref``).
        drop_values: Names of values to take away.
        override_values: Names in ``values`` that may replace a value that is already
            there.
        attributes_merge: Attributes to set. The others stay as they are.
        state_meta: Facts about the state it goes back to.

    Returns:
        A :class:`Retry` for the worker.

    Example:
        The mail service says to come back in a minute:

        >>> import time
        >>> from ferricstore import WorkflowClient, retry
        >>> mails = WorkflowClient(client).workflow(type="mail", initial_state="send")
        >>> @mails.state("send")
        ... def send(ctx):
        ...     in_a_minute = int(time.time() * 1000) + 60_000
        ...     return retry(error="too many messages", run_at_ms=in_a_minute)
        >>> mails.start("mail-1", payload="ann@example.com")
        b'OK'
        >>> mails.worker().run_once().applied
        1
        >>> client.get("mail-1").state
        'send'
    """
    return Retry(
        error=error,
        payload=payload,
        run_at_ms=run_at_ms,
        values=values,
        value_refs=value_refs,
        drop_values=drop_values,
        override_values=override_values,
        attributes_merge=attributes_merge,
        state_meta=state_meta,
    )


def fail(
    *,
    error: Any = None,
    payload: Any = None,
    ttl_ms: int | None = None,
    values: dict[str, Any] | None = None,
    value_refs: dict[str, str] | None = None,
    drop_values: builtins.list[str] | None = None,
    override_values: builtins.list[str] | None = None,
    attributes_merge: dict[str, Any] | None = None,
    state_meta: dict[str, Any] | None = None,
) -> Fail:
    """Say that the work can never succeed. Return it from a handler.

    The Flow ends as ``failed`` at once, without the attempts it has left. For an
    error that may pass, return :func:`retry`.

    Args:
        error: Why it did not work. Kept with the Flow.
        payload: A new payload. The old one stays when left out.
        ttl_ms: How long to keep the Flow from now, in milliseconds. The type's
            retention decides when left out.
        values: Named values to store with the Flow in the same write.
        value_refs: Named values to add by reference (name to ``ref``).
        drop_values: Names of values to take away.
        override_values: Names in ``values`` that may replace a value that is already
            there.
        attributes_merge: Attributes to set. The others stay as they are.
        state_meta: Facts about the state it ends in.

    Returns:
        A :class:`Fail` for the worker.

    Example:
        >>> from ferricstore import WorkflowClient, fail
        >>> mails = WorkflowClient(client).workflow(type="mail", initial_state="send")
        >>> @mails.state("send")
        ... def send(ctx):
        ...     if b"@" not in ctx.payload:
        ...         return fail(error="not an address")
        >>> mails.start("mail-1", payload="ann")
        b'OK'
        >>> mails.worker().run_once().applied
        1
        >>> client.get("mail-1").state
        'failed'
    """
    return Fail(
        error=error,
        payload=payload,
        ttl_ms=ttl_ms,
        values=values,
        value_refs=value_refs,
        drop_values=drop_values,
        override_values=override_values,
        attributes_merge=attributes_merge,
        state_meta=state_meta,
    )


def release(*, reason: str | None = None, run_at_ms: int | None = None) -> Release:
    """Say that you did not work on the Flow and another worker may. Return it from a handler.

    The Flow goes back to its state and no attempt is spent. After 100 releases in a
    row (``max_releases`` in the policy) one more counts as a failed attempt.
    Needs ferricstore2 0.2.11 or newer; the FerricStore server has no release.

    Args:
        reason: A short word for the Flow's history, up to 64 bytes, such as
            ``"draining"``.
        run_at_ms: Not before this time, in milliseconds since 1970. At once when left
            out, so another worker may take it right away.

    Returns:
        A :class:`Release` for the worker.

    Raises:
        ValueError: ``reason`` is empty or longer than 64 bytes.

    Example:
        A GPU worker has another model loaded:

        >>> from ferricstore import WorkflowClient, release
        >>> images = WorkflowClient(client).workflow(type="image", initial_state="draw")
        >>> @images.state("draw")
        ... def draw(ctx):
        ...     if ctx.payload != b"model-a":
        ...         return release(reason="wrong-model")
        >>> images.start("image-1", payload="model-b")
        b'OK'
        >>> images.worker().run_once().applied
        1
        >>> client.get("image-1").state
        'draw'
    """
    from ferricstore.config_validation import validate_release_reason

    return Release(reason=validate_release_reason(reason), run_at_ms=run_at_ms)


def state(
    name: str,
    *,
    mode: FlowStateMode | str | None = None,
    lease_ms: int | None = None,
    claim_payload: bool = True,
    claim_record: bool = True,
    claim_values: builtins.list[str] | None = None,
    value_max_bytes: int | None = None,
    exception_policy: str | None = None,
    on_error: str | None = None,
    retry_policy: RetryPolicy | None = None,
    retry: RetryPolicy | None = None,
    return_record: bool = False,
    budget: BudgetPolicy | None = None,
) -> Callable[[_HandlerT], _HandlerT]:
    """Mark a method of a :class:`Workflow` class as the handler of a state.

    For a workflow made with ``client.workflow(...)`` use ``@workflow.state(...)``
    instead; both take the same settings.

    ``python -m ferricstore.check .`` reads your code and finds states without a handler,
    forgotten returns and Flows that never end, before you run it.

    Args:
        name: The state this method handles.
        mode: ``"fifo"`` works the Flows of a partition one after the other, for example
            the events of one customer. ``"parallel"`` is the default. The server gets
            it with ``install_policy``.
        lease_ms: How long a worker holds a Flow, in milliseconds. It renews the lease
            while the handler runs, so this is how soon another worker takes over after a
            crash. The ``worker_config`` decides when left out, else 30 seconds.
        claim_payload: ``False`` leaves the payload out, when the handler does not need
            it.
        claim_record: ``False`` gives the handler a :class:`ClaimedFlow` instead of the
            whole :class:`FlowRecord`, which costs less.
        claim_values: Names of the named values to load with each Flow. Others are
            fetched when the handler calls ``ctx.value``.
        value_max_bytes: Leave out a named value larger than this many bytes;
            ``ctx.value`` then gives a dict with its ``value_size``. ferricstore2 up to
            0.2.13 and FerricStore up to 0.12.26 send every value whole.
        exception_policy: What to do when the handler raises: ``"retry"``, ``"fail"``
            or ``"raise"``. See :class:`ExceptionPolicy`.
        on_error: The older name of ``exception_policy``. Give only one of the two.
        retry_policy: How to retry work of this state. The server gets it with
            ``install_policy``.
        retry: The same thing under a shorter name. Give only one of the two.
        return_record: ``True`` makes ``run_once`` return the Flows after the change,
            at the cost of one more read for each.
        budget: A spending limit the worker keeps for this state. See
            :class:`BudgetPolicy`.

    Returns:
        The decorator. It returns the method unchanged.

    Raises:
        ValueError: Both names of a pair were given, or a setting is out of range.

    Example:
        >>> from ferricstore import Workflow, state, transition
        >>> class Order(Workflow):
        ...     type = "order"
        ...     initial_state = "charge"
        ...
        ...     @state("charge", exception_policy="fail")
        ...     def charge(self, ctx):
        ...         return transition("ship")
        ...
        ...     @state("ship")
        ...     def ship(self, ctx):
        ...         return "on its way"
        >>> orders = Order(client)
        >>> orders.enqueue("order-1")
        b'OK'
        >>> worker = orders.worker()
        >>> [worker.run_once().applied, worker.run_once().applied]
        [1, 1]
        >>> client.get("order-1").state
        'completed'
    """
    if exception_policy is not None and on_error is not None:
        raise ValueError("exception_policy and on_error are mutually exclusive")
    if retry_policy is not None and retry is not None:
        raise ValueError("retry_policy and retry are mutually exclusive")
    from ferricstore.types import normalize_flow_state_mode
    from ferricstore.worker_config import normalize_exception_policy

    resolved_on_error = normalize_exception_policy(
        exception_policy if exception_policy is not None else on_error,
        argument="exception_policy" if exception_policy is not None else "on_error",
    )
    resolved_retry_policy = retry_policy if retry_policy is not None else retry
    resolved_mode = normalize_flow_state_mode(mode)

    def decorate(fn: _HandlerT) -> _HandlerT:
        cast(Any, fn).__ferric_state__ = StateConfig(
            name=name,
            mode=resolved_mode,
            lease_ms=lease_ms,
            claim_payload=claim_payload,
            claim_record=claim_record,
            claim_values=claim_values,
            value_max_bytes=value_max_bytes,
            on_error=resolved_on_error,
            retry=resolved_retry_policy,
            return_record=return_record,
            budget=budget,
        )
        return fn

    return decorate


__all__ = [
    "Complete",
    "Fail",
    "Handler",
    "Outcome",
    "Release",
    "Retry",
    "StateConfig",
    "Transition",
    "WorkflowWorkerResult",
    "complete",
    "fail",
    "release",
    "retry",
    "state",
    "transition",
]
