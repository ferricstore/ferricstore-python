"""The errors the SDK raises, and what to do about each."""

from __future__ import annotations

import re
from typing import Any, TypedDict

_MAX_RETRY_AFTER_MS = 2**64 - 1


_GOVERNANCE_REASONS: dict[Any, str] = {
    "GOVERNANCE_APPROVAL_REQUIRED": "approval_required",
    "GOVERNANCE_BUDGET_EXHAUSTED": "budget_exhausted",
    "GOVERNANCE_CIRCUIT_OPEN": "circuit_open",
    "GOVERNANCE_EFFECT_DENIED": "effect_denied",
    "GOVERNANCE_LIMIT_EXCEEDED": "limit_exhausted",
    "GOVERNANCE_UNAVAILABLE": "governance_unavailable",
}

#: How a refused claim begins where there is no room for the code, as in the answer to a
#: completion and a claim in one request.
_LIMIT_EXHAUSTED = "Governance credits exhausted for "

#: These say "not found" or "already exists" too, but of something else than a Flow.
_NOT_ABOUT_FLOWS = re.compile(
    r"^(?:err )?(?:topk|cms|tdigest|bf|cf|bloom|busygroup|distlock|user|command|query index)\b"
)


def refusal_field(raw: Any, name: str) -> Any:
    """Read one field of what the server sent with a refusal. ``None`` when it is not there."""
    if isinstance(raw, (list, tuple)) and len(raw) == 2:
        raw = raw[1]
    for inner in ("error", "value"):
        nested = raw.get(inner, raw.get(inner.encode())) if isinstance(raw, dict) else None
        if isinstance(nested, dict):
            raw = nested
    if not isinstance(raw, dict):
        return None
    value = raw.get(name, raw.get(name.encode()))
    return value.decode("utf-8", errors="replace") if isinstance(value, bytes) else value


def _optional_retry_after_ms(value: object) -> int | None:
    if type(value) is not int or not 0 <= value <= _MAX_RETRY_AFTER_MS:
        return None
    return value


class _RetryMetadata(TypedDict):
    retryable: bool | None
    safe_to_retry: bool | None
    retry_after_ms: int | None


class FerricStoreError(RuntimeError):
    """The server refused a request, or the SDK found something wrong with it.

    Every error of the SDK is a subclass, so ``except FerricStoreError`` catches them all.
    A refusal without a class of its own comes as this one.

    Args:
        message: What went wrong.
        raw: What the server sent, or the original exception.
        retryable: Whether the server says that a later try may work.
        safe_to_retry: Whether the server says that nothing was done.
        retry_after_ms: How long the server asks you to wait.

    Attributes:
        code: A short, stable name for the kind of error, for logs and metrics.
        message: The server's text. It may change between releases: decide by the class,
            not by the text.
        raw: What the server sent.
        retryable: ``True`` when a later try may work, ``None`` when the server did not
            say.
        safe_to_retry: ``True`` when nothing was done, so that sending the same request
            again cannot do it twice.
        retry_after_ms: How long to wait before that, in milliseconds.
        results: Only after a batch: what became of each item, in the order you sent them. An
            item that was refused has its error in the list, and the others were carried out.
            ``None`` when nothing is known about the items.
        claimed: Only after ``complete_flows_and_claim_flows``: the new claims, when only the
            completion was refused. They are yours, so work on them or give them back.

    Example:
        >>> from ferricstore import FerricStoreError
        >>> try:
        ...     client.cancel("order-404", fencing_token=0)
        ... except FerricStoreError as error:
        ...     print(error.code, error.safe_to_retry)
        flow_not_found False
    """

    code = "ferricstore_error"

    def __init__(
        self,
        message: str,
        *,
        raw: Any = None,
        retryable: bool | None = None,
        safe_to_retry: bool | None = None,
        retry_after_ms: int | None = None,
    ) -> None:
        """Make the error. The SDK does this; the class describes the arguments."""
        super().__init__(message)
        self.message = message
        self.raw = raw
        self.retryable = retryable
        self.safe_to_retry = safe_to_retry
        self.retry_after_ms = _optional_retry_after_ms(retry_after_ms)
        self.results: list[Any] | None = None
        self.claimed: list[Any] | None = None


class FlowNotFoundError(FerricStoreError):
    """There is no such Flow, schedule, approval or budget reservation.

    Check the ``partition_key``: a Flow created with one is only found with the same one.
    A Flow is also gone once its retention is over, 7 days after it ended unless the
    policy says otherwise.

    Example:
        >>> from ferricstore import FlowNotFoundError
        >>> try:
        ...     client.cancel("order-404", fencing_token=0)
        ... except FlowNotFoundError:
        ...     print("nothing to cancel")
        nothing to cancel
    """

    code = "flow_not_found"


class FlowWrongStateError(FerricStoreError):
    """The Flow is not in the state you said it was in.

    Somebody else moved it. Read it with ``get`` and decide again; do not repeat the call.

    Example:
        >>> from ferricstore import FlowWrongStateError
        >>> client.create("order-1", type="order")
        b'OK'
        >>> [job] = client.claim_flows("order", worker="w1")
        >>> try:
        ...     client.transition(
        ...         job.id,
        ...         from_state="paid",
        ...         to_state="shipped",
        ...         lease_token=job.lease_token,
        ...         fencing_token=job.fencing_token,
        ...         partition_key=job.partition_key,
        ...     )
        ... except FlowWrongStateError:
        ...     print("the order is not paid yet")
        the order is not paid yet
    """

    code = "flow_wrong_state"


class StaleLeaseError(FerricStoreError):
    """You no longer hold the Flow: your lease ran out and another worker has it.

    Stop working on it and do not repeat the call: the other worker does the work now.
    The SDK's workers renew their leases and count such a Flow as ``lost``. When you claim
    yourself and this happens often, raise ``lease_ms``, or call ``extend_lease`` while you
    work.

    Example:
        Leave quietly when another worker took over::

            from ferricstore import StaleLeaseError

            try:
                client.complete(job.id, lease_token=job.lease_token,
                fencing_token=job.fencing_token)
            except StaleLeaseError:
                log.info("lost %s to another worker", job.id)
    """

    code = "stale_lease"


class TransactionAbortedError(FerricStoreError):
    """A watched key changed before the transaction was sent, so nothing was done.

    Read the keys again, decide again, and repeat the block.

    Example:
        Try again until nobody was faster::

            from ferricstore import TransactionAbortedError

            while True:
                try:
                    with client.transaction(watch=["stock"], multi=False) as tx:
                        if int(tx.kv_get("stock")) > 0:
                            tx.multi()
                            tx.decr("stock")
                    break
                except TransactionAbortedError:
                    continue
    """

    code = "transaction_aborted"


class StalePolicyGenerationError(FerricStoreError):
    """Somebody changed the policy after you read it, so your change was not written.

    Read it again with ``policy_get``, make your change on what you find, and send it with
    the new ``generation``.

    Args:
        message: What went wrong.
        raw: What the server sent.

    Example:
        >>> from ferricstore import RetryPolicy, StalePolicyGenerationError
        >>> policy = client.install_policy("order", retry=RetryPolicy())
        >>> try:
        ...     client.install_policy(
        ...         "order", retry=RetryPolicy(max_retries=9), expected_generation=41
        ...     )
        ... except StalePolicyGenerationError:
        ...     print("read the policy again")
        read the policy again
    """

    code = "stale_policy_generation"

    def __init__(self, message: str, *, raw: Any = None) -> None:
        """Make the error. The SDK does this; the class describes the arguments."""
        super().__init__(
            message,
            raw=raw,
            retryable=False,
            safe_to_retry=False,
        )


class FlowAlreadyExistsError(FerricStoreError):
    """There is a Flow with this id already.

    Often that is good news: the order was queued by your first try, whose answer got
    lost. ``create(..., idempotent=True)`` accepts that case without an error. An effect
    key that was used with another ``operation_digest`` and an approval id that is taken
    raise this too.

    Example:
        >>> from ferricstore import FlowAlreadyExistsError
        >>> client.create("order-1", type="order")
        b'OK'
        >>> try:
        ...     client.create("order-1", type="order")
        ... except FlowAlreadyExistsError:
        ...     print("already queued")
        already queued
    """

    code = "flow_already_exists"


class EffectAlreadyReservedError(FerricStoreError):
    """A handler ran again and found that its outside call may already have been made.

    ``ctx.effect(...)`` raises it instead of calling twice, from ``call``, a decorated
    function or ``with``. Look at the ``status`` of the note. ``"confirmed"``: the call was
    made. ``"failed"``: it raised an error. ``"reserved"``: nobody knows, so ask the other
    system. ``call`` can also take a ``replay=`` that returns the answer instead of the error.

    Args:
        reservation: The effect as the server has it.

    Attributes:
        reservation: The effect: look at its ``status`` and ``external_id``.

    Example:
        Look up the charge an earlier run made::

            from ferricstore import EffectAlreadyReservedError

            try:
                ctx.effect("charge", "payment", idempotency_key=key).call(charge_card)
            except EffectAlreadyReservedError as error:
                charge = stripe.find(idempotency_key=error.reservation.idempotency_key)
    """

    code = "effect_already_reserved"

    def __init__(self, reservation: Any) -> None:
        """Make the error. The SDK does this; the class describes the arguments."""
        text = "workflow effect is already reserved; external call was not replayed"
        key, status = (getattr(reservation, name, None) for name in ("effect_key", "status"))
        if key and status:
            text += f' (effect "{key}", status "{status}")'
        super().__init__(text, raw=reservation)
        self.reservation = reservation


class LockHeldError(FerricStoreError):
    """Another owner holds the lock.

    Wait and try again, or leave the work to the owner. Locks are legacy: ferricstore2 does not
    support them.

    Example:
        Let one machine build the nightly report::

            from ferricstore import LockHeldError

            try:
                client.lock("report:nightly", owner="web-1", ttl_ms=60_000)
            except LockHeldError:
                return  # another machine is at it
    """

    code = "lock_held"


class LockNotOwnedError(FerricStoreError):
    """You do not hold the lock you wanted to release or extend.

    It ran out and may belong to somebody else by now. Stop the work it protected. Locks are
    legacy: ferricstore2 does not support them.

    Example:
        Stop when the lock was lost on the way::

            from ferricstore import LockNotOwnedError

            try:
                client.extend_lock("report:nightly", owner="web-1", ttl_ms=60_000)
            except LockNotOwnedError:
                raise SystemExit("lost the lock, another machine builds the report")
    """

    code = "lock_not_owned"


class InvalidCommandError(FerricStoreError):
    """A command was written wrong: an argument is missing, or there is one too many.

    Correct the call. The same call never works on a later try.

    Example:
        >>> from ferricstore import InvalidCommandError
        >>> try:
        ...     client.command("FLOW.GET")
        ... except InvalidCommandError as error:
        ...     print(error)
        FLOW.GET is missing argument 1
    """

    code = "invalid_command"


class GovernanceError(FerricStoreError):
    """A rule of yours said no: a budget is used up, a limit is full, an effect is not allowed.

    Nothing was done. Ask again when there is room, or do something else.

    Args:
        message: What went wrong.
        raw: What the server sent.
        retryable: Whether the server says that a later try may work.
        safe_to_retry: Whether the server says that nothing was done.
        retry_after_ms: How long the server asks you to wait.

    Attributes:
        reason: Which rule it was: ``"budget_exhausted"``, ``"limit_exhausted"``,
            ``"effect_denied"``, ``"approval_required"`` or ``"circuit_open"``. ``None`` when
            the server did not say.
        retry_after_ms: For a budget: how long until it starts anew, in milliseconds.
        raw: What the server sent, such as the ``limit`` and how much was ``requested``.

    Example:
        >>> from ferricstore import GovernanceError
        >>> held = client.budget_reserve("sms:tenant-9", amount=60, limit=100, window_ms=60_000)
        >>> try:
        ...     client.budget_reserve("sms:tenant-9", amount=60, limit=100, window_ms=60_000)
        ... except GovernanceError as error:
        ...     print(error.reason)
        budget_exhausted
    """

    code = "governance_refused"

    def __init__(
        self,
        message: str,
        *,
        raw: Any = None,
        retryable: bool | None = None,
        safe_to_retry: bool | None = None,
        retry_after_ms: int | None = None,
    ) -> None:
        """Make the error. The SDK does this; the class describes the arguments."""
        super().__init__(
            message,
            raw=raw,
            retryable=retryable,
            safe_to_retry=safe_to_retry,
            retry_after_ms=retry_after_ms,
        )
        self.reason = _GOVERNANCE_REASONS.get(refusal_field(raw, "code"))
        if self.reason is None and message.startswith(_LIMIT_EXHAUSTED):
            self.reason = "limit_exhausted"


class RequestOutcomeUnknownError(FerricStoreError):
    """The connection was lost before the answer came. The server may have done it or not.

    Do not send the request again blindly. Look first: ``get`` the Flow, or repeat the call
    in a form that is safe to repeat, such as ``create(..., idempotent=True)``. The SDK
    never retries by itself in this case.

    Args:
        message: What went wrong.
        raw: The original exception.

    Example:
        Queue an order exactly once over a bad network::

            from ferricstore import RequestOutcomeUnknownError

            try:
                client.create("order-7", type="order", payload=order)
            except RequestOutcomeUnknownError:
                client.create("order-7", type="order", payload=order, idempotent=True)
    """

    code = "request_outcome_unknown"

    def __init__(self, message: str, *, raw: Any = None) -> None:
        """Make the error. The SDK does this; the class describes the arguments."""
        super().__init__(
            message,
            raw=raw,
            retryable=False,
            safe_to_retry=False,
        )


class OverloadedError(FerricStoreError):
    """The server is too busy to take the request, and did not do it.

    Wait ``retry_after_ms`` and try again. Creating Flows does that by itself, as the
    client's :class:`BackpressurePolicy` says; this error means it gave up.

    Args:
        message: What went wrong.
        raw: What the server sent.
        retry_after_ms: How long the server asks you to wait.
        reason: What it is short of.
        retryable: Whether the server says that a later try may work.
        safe_to_retry: Whether the server says that nothing was done.

    Attributes:
        reason: What the server is short of, when it says so.

    Example:
        Tell a web client when to come back::

            from ferricstore import OverloadedError

            try:
                client.create("order-7", type="order")
            except OverloadedError as error:
                return Response(status=503, headers={"Retry-After": seconds(error.retry_after_ms)})
    """

    code = "overloaded"

    def __init__(
        self,
        message: str,
        *,
        raw: Any = None,
        retry_after_ms: int | None = None,
        reason: str | None = None,
        retryable: bool | None = None,
        safe_to_retry: bool | None = None,
    ) -> None:
        """Make the error. The SDK does this; the class describes the arguments."""
        super().__init__(
            message,
            raw=raw,
            retryable=retryable,
            safe_to_retry=safe_to_retry,
            retry_after_ms=retry_after_ms,
        )
        self.reason = reason


class HttpError(FerricStoreError):
    """An ``http://`` or ``https://`` server refused a request.

    Args:
        message: What went wrong.
        status_code: The HTTP status.
        error_code: The server's name for the error.
        raw: The body of the answer.
        retryable: Whether the server says that a later try may work.
        safe_to_retry: Whether the server says that nothing was done.
        retry_after_ms: How long the server asks you to wait.

    Attributes:
        status_code: The HTTP status, such as 401 for a wrong password, or ``None`` when
            no answer came.
        error_code: The server's name for the error, when it gave one.

    Example:
        Tell a wrong password from a server that is down::

            from ferricstore import HttpError

            try:
                client.get("order-1")
            except HttpError as error:
                print("check the password" if error.status_code == 401 else "server is down")
    """

    code = "http_error"

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        error_code: str | None = None,
        raw: Any = None,
        retryable: bool | None = None,
        safe_to_retry: bool | None = None,
        retry_after_ms: int | None = None,
    ) -> None:
        """Make the error. The SDK does this; the class describes the arguments."""
        super().__init__(
            message,
            raw=raw,
            retryable=retryable,
            safe_to_retry=safe_to_retry,
            retry_after_ms=retry_after_ms,
        )
        self.status_code = status_code
        self.error_code = error_code


def classify_server_error(
    message: str,
    *,
    raw: Any = None,
    retryable: bool | None = None,
    safe_to_retry: bool | None = None,
    retry_after_ms: int | None = None,
) -> FerricStoreError:
    """Turn the server's error text into the matching error class.

    The client does it for you. Use it in an adapter of your own.

    Args:
        message: The server's text.
        raw: What the server sent, kept as ``error.raw``.
        retryable: Whether a later try may work.
        safe_to_retry: Whether nothing was done.
        retry_after_ms: How long to wait, in milliseconds.

    Returns:
        The error, ready to raise. :class:`FerricStoreError` when no class fits.

    Example:
        >>> from ferricstore.errors import classify_server_error
        >>> classify_server_error("ERR flow not found").code
        'flow_not_found'
    """
    lower = message.lower()
    validated_retry_after_ms = _optional_retry_after_ms(retry_after_ms)
    metadata: _RetryMetadata = {
        "retryable": retryable,
        "safe_to_retry": safe_to_retry,
        "retry_after_ms": validated_retry_after_ms,
    }

    about_flows = _NOT_ABOUT_FLOWS.match(lower) is None
    if about_flows and ("overloaded" in lower or "busy" in lower):
        return OverloadedError(
            message,
            raw=raw,
            retry_after_ms=(
                validated_retry_after_ms
                if validated_retry_after_ms is not None
                else _int_field(lower, "retry_after_ms")
            ),
            reason=_str_field(lower, "reason"),
            retryable=retryable,
            safe_to_retry=safe_to_retry,
        )
    if refusal_field(raw, "code") in _GOVERNANCE_REASONS or message.startswith(_LIMIT_EXHAUSTED):
        return GovernanceError(message, raw=raw, **metadata)
    if about_flows and "already exists" in lower:
        return FlowAlreadyExistsError(message, raw=raw, **metadata)
    if "wrong state" in lower:
        return FlowWrongStateError(message, raw=raw, **metadata)
    if "stale flow policy generation" in lower or "stale policy generation" in lower:
        return StalePolicyGenerationError(message, raw=raw)
    if "stale flow lease" in lower or "stale lease" in lower or "stale token" in lower:
        return StaleLeaseError(message, raw=raw, **metadata)
    if about_flows and ("not found" in lower or "does not exist" in lower):
        return FlowNotFoundError(message, raw=raw, **metadata)
    if "lock is held" in lower or "held by another owner" in lower:
        return LockHeldError(message, raw=raw, **metadata)
    if "not the lock owner" in lower or "lock does not exist" in lower:
        return LockNotOwnedError(message, raw=raw, **metadata)
    if "wrong number of arguments" in lower or "syntax error" in lower:
        return InvalidCommandError(message, raw=raw, **metadata)

    return FerricStoreError(
        message,
        raw=raw,
        retryable=retryable,
        safe_to_retry=safe_to_retry,
        retry_after_ms=validated_retry_after_ms,
    )


def _int_field(message: str, name: str) -> int | None:
    match = re.search(rf"\b{name}=([0-9]+)(?![0-9.])\b", message)
    if not match:
        return None
    digits = match.group(1).lstrip("0")
    if not digits:
        return 0
    if len(digits) > len(str(_MAX_RETRY_AFTER_MS)):
        return None
    return _optional_retry_after_ms(int(digits))


def _str_field(message: str, name: str) -> str | None:
    match = re.search(rf"\b{name}=([a-z0-9_:-]+)\b", message)
    if not match:
        return None
    return match.group(1)


def map_exception(exc: Exception) -> Exception:
    """Turn an exception of another Redis-like client into one of the SDK's.

    Use it in an adapter of your own, so that callers catch the same classes everywhere.

    Args:
        exc: The exception. One that did not come from a server is returned as it is.

    Returns:
        The exception to raise.

    Example:
        >>> from ferricstore.errors import map_exception
        >>> type(map_exception(RuntimeError("ERR flow already exists"))).__name__
        'FlowAlreadyExistsError'
    """
    if isinstance(exc, FerricStoreError):
        if type(exc) is FerricStoreError:
            classified = classify_server_error(
                exc.message,
                raw=exc.raw,
                retryable=exc.retryable,
                safe_to_retry=exc.safe_to_retry,
                retry_after_ms=exc.retry_after_ms,
            )
            if type(classified) is not FerricStoreError:
                classified.results = exc.results
                classified.claimed = exc.claimed
                return classified
        return exc

    name = exc.__class__.__name__
    message = str(exc)
    server_like = name == "ResponseError" or message.startswith(("ERR ", "WRONGTYPE ", "DISTLOCK "))

    if not server_like:
        return exc

    return classify_server_error(message, raw=exc)
