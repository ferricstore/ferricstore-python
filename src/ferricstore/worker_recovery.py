"""What lets a worker go on when it lost a Flow, or the server for a while."""

from __future__ import annotations

import asyncio
import logging
import threading
import weakref
from collections import OrderedDict
from typing import Any, Final, TypeVar

from ferricstore.batch_core import refused_batch_results
from ferricstore.errors import (
    FerricStoreError,
    FlowNotFoundError,
    FlowWrongStateError,
    HttpError,
    InvalidCommandError,
    OverloadedError,
    RequestOutcomeUnknownError,
    StaleLeaseError,
)
from ferricstore.worker_core import expand_many_result, many_item_error

logger = logging.getLogger("ferricstore")

_FIRST_PAUSE_S: Final = 0.1
_LONGEST_PAUSE_S: Final = 5.0
_MARK: Final = "_ferricstore_origin"
_HANDLER: Final = "handler"
_AFTER_STEP: Final = "after a step"

#: The server says one of these when a Flow is no longer the worker's to finish.
LOST_FLOW_ERRORS: Final = (StaleLeaseError, FlowWrongStateError, FlowNotFoundError)

_Failure = TypeVar("_Failure", bound=BaseException)
_FALLBACK_LOCK = threading.Lock()
_FALLBACK_WEAK: weakref.WeakKeyDictionary[BaseException, str] = weakref.WeakKeyDictionary()
_FALLBACK_BOUNDED: OrderedDict[int, tuple[BaseException, str]] = OrderedDict()
_MAX_FALLBACK_MARKS: Final = 256


def _mark(error: _Failure, origin: str) -> _Failure:
    try:
        setattr(error, _MARK, origin)
    except (AttributeError, TypeError):
        with _FALLBACK_LOCK:
            try:
                _FALLBACK_WEAK[error] = origin
            except TypeError:
                key = id(error)
                _FALLBACK_BOUNDED[key] = (error, origin)
                _FALLBACK_BOUNDED.move_to_end(key)
                while len(_FALLBACK_BOUNDED) > _MAX_FALLBACK_MARKS:
                    _FALLBACK_BOUNDED.popitem(last=False)
    return error


def _origin(error: BaseException) -> str | None:
    origin = getattr(error, _MARK, None)
    if isinstance(origin, str):
        return origin
    with _FALLBACK_LOCK:
        try:
            weak_origin = _FALLBACK_WEAK.get(error)
        except TypeError:
            weak_origin = None
        if weak_origin is not None:
            return weak_origin
        entry = _FALLBACK_BOUNDED.get(id(error))
        if entry is not None and entry[0] is error:
            return entry[1]
    return None


def from_handler(error: _Failure) -> _Failure:
    """Mark what a handler raised, so that it is not taken for trouble with the server."""
    return _mark(error, _HANDLER)


def is_from_handler(error: BaseException) -> bool:
    """Whether a handler raised it."""
    return _origin(error) is not None


def is_after_step(error: BaseException) -> bool:
    """Whether a handler raised it after a durable step.

    The Flow waits then for the end of its lease, and the worker can go on.
    """
    return _origin(error) == _AFTER_STEP


def lost_the_server(error: BaseException) -> bool:
    """Whether the server could not be asked, or not now: a later try may work."""
    if is_from_handler(error):
        return False
    cause: Any = error
    while isinstance(cause, BaseException):
        if isinstance(
            cause,
            (OSError, asyncio.TimeoutError, OverloadedError, RequestOutcomeUnknownError),
        ):
            return True
        if not isinstance(cause, FerricStoreError):
            return False
        if cause.retryable is True:
            return True
        cause = cause.raw
    return False


def concerns_one_batch(error: BaseException) -> bool:
    """Whether the other batches of the same claim can still have their turn."""
    if is_after_step(error):
        return True
    return (
        isinstance(error, FerricStoreError)
        and not is_from_handler(error)
        and not lost_the_server(error)
    )


def is_local_size_failure(error: BaseException) -> bool:
    """Whether the SDK refused a request locally because it exceeded a frame or body byte limit."""
    if isinstance(error, HttpError):
        return (
            error.status_code is None
            and error.error_code == "request_too_large"
            and error.raw is None
            and error.results is None
        )
    return (
        isinstance(error, InvalidCommandError)
        and error.raw is None
        and error.results is None
        and "max_frame_bytes" in str(error)
    )


def is_local_failure(error: BaseException) -> bool:
    """Whether it was raised here, before the server was asked."""
    if isinstance(error, InvalidCommandError):
        return error.raw is None and error.results is None
    if is_local_size_failure(error):
        return True
    return not isinstance(error, (FerricStoreError, OSError, asyncio.TimeoutError))


class ServerPauses:
    """How long a worker's loop waits after it lost the server. Each time in a row is longer.

    A worker that has not reached the server yet ends: its address may be wrong.
    """

    def __init__(self, worker: str) -> None:
        """Start as a worker that has not reached the server."""
        self._worker = worker
        self._reached = False
        self._next_s = _FIRST_PAUSE_S

    def reached(self) -> None:
        """Say that the server answered."""
        self._reached = True
        self._next_s = _FIRST_PAUSE_S

    def after(self, error: Exception) -> float:
        """The pause in seconds. Raises the error when the worker cannot go on."""
        if is_after_step(error):
            logger.warning(
                "worker %s: a handler raised after a step, and its Flow waits for the end of "
                "its lease: %s: %s",
                self._worker,
                type(error).__name__,
                error,
            )
            return 0.0
        if not self._reached or not lost_the_server(error):
            raise error
        pause_s = self._next_s
        self._next_s = min(pause_s * 2, _LONGEST_PAUSE_S)
        if isinstance(error, FerricStoreError) and error.retry_after_ms is not None:
            pause_s = max(pause_s, error.retry_after_ms / 1000)
        logger.warning(
            "worker %s lost the server and asks again in %.1f s: %s: %s",
            self._worker,
            pause_s,
            type(error).__name__,
            error,
        )
        return pause_s


class Settlement:
    """Counts what the server took of a batch, and the Flows that were lost to others.

    Any other refusal is kept until all of the batch had its turn.
    """

    def __init__(self, worker: str) -> None:
        """Start with nothing taken and nothing lost."""
        self.taken = 0
        self.lost = 0
        self._worker = worker
        self._refusal: BaseException | None = None

    def answers(self, error: FerricStoreError, count: int) -> list[Any]:
        """What became of each Flow of a refused request. Raises when that is not known."""
        if isinstance(error, LOST_FLOW_ERRORS) and error.results is None:
            return [error] * count
        return refused_batch_results(error, count)

    def count(self, response: Any, count: int, *, operation: str) -> int:
        """How many Flows of the batch the server took."""
        taken = 0
        for answer in expand_many_result(response, count, operation=operation):
            refusal = many_item_error(answer)
            if refusal is None:
                taken += 1
            elif isinstance(refusal, LOST_FLOW_ERRORS):
                self.lost += 1
                logger.warning(
                    "worker %s no longer held a Flow when it was done with it: %s",
                    self._worker,
                    refusal,
                )
            elif self._refusal is None:
                self._refusal = refusal
        return taken

    def failed_after_step(self, error: BaseException, *, ends_worker: bool) -> None:
        """Keep what a handler raised after a durable step."""
        marked = _mark(error, _HANDLER if ends_worker else _AFTER_STEP)
        if self._refusal is None or ends_worker:
            self._refusal = marked

    def raise_refusal(self) -> None:
        """Raise the first refusal, when there was one."""
        refusal = self._refusal
        if refusal is not None:
            raise refusal


def unstorable_message(error: BaseException) -> str:
    """What a Flow keeps as its error when the handler's answer cannot be sent."""
    return f"what the handler returned cannot be stored: {type(error).__name__}: {error}"


__all__ = [
    "LOST_FLOW_ERRORS",
    "ServerPauses",
    "Settlement",
    "concerns_one_batch",
    "from_handler",
    "is_after_step",
    "is_from_handler",
    "is_local_failure",
    "is_local_size_failure",
    "logger",
    "lost_the_server",
    "unstorable_message",
]
