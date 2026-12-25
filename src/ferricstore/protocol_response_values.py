"""Turns an answer into a value or an error."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from ferricstore.batch_core import batch_results, is_pipeline_status_batch
from ferricstore.errors import (
    FerricStoreError,
    OverloadedError,
    RequestOutcomeUnknownError,
    classify_server_error,
)
from ferricstore.protocol_common import _error_message, _map_get, _optional_text
from ferricstore.protocol_constants import (
    _KNOWN_RESPONSE_STATUSES,
    _STATUS_BUSY,
    _STATUS_OK,
    ProtocolResponse,
)
from ferricstore.protocol_retry import request_outcome_error


def _response_value(response: ProtocolResponse) -> Any:
    if response.status == _STATUS_OK:
        return response.value
    if response.status not in _KNOWN_RESPONSE_STATUSES:
        message = f"unknown native protocol status {response.status}"
        cause = FerricStoreError(message, raw=response)
        raise request_outcome_error(response.opcode, cause, message=message)

    message = _error_message(response.value)
    retryable = _optional_bool_field(response.value, "retryable")
    safe_to_retry = _optional_bool_field(response.value, "safe_to_retry")
    retry_after_ms = _retry_after_ms(response.value)
    if response.status == _STATUS_BUSY:
        raise OverloadedError(
            message,
            raw=response.value,
            retry_after_ms=retry_after_ms,
            reason=_optional_text(response.value, "reason"),
            retryable=retryable,
            safe_to_retry=safe_to_retry,
        )
    raise classify_server_error(
        message,
        raw=response.value,
        retryable=retryable,
        safe_to_retry=safe_to_retry,
        retry_after_ms=retry_after_ms,
    )


def _optional_bool_field(value: Any, key: str) -> bool | None:
    raw = _map_get(value, key) if isinstance(value, dict) else None
    return raw if type(raw) is bool else None


def _batch_item_value(item: Any) -> Any:
    if (isinstance(item, list) and len(item) == 2) or (isinstance(item, tuple) and len(item) == 2):
        status = _status_text(item[0]) or "error"
        value = item[1]
        raw: Any = item
    else:
        if not isinstance(item, dict):
            raise FerricStoreError(
                "protocol PIPELINE item is not a map or status pair",
                raw=item,
            )
        status = _optional_text(item, "status") or "error"
        value = _map_get(item, "value")
        raw = item

    if status == "ok":
        return value
    message = _error_message(value)
    if status == "busy":
        raise OverloadedError(
            message,
            raw=raw,
            retryable=_optional_bool_field(value, "retryable"),
            safe_to_retry=_optional_bool_field(value, "safe_to_retry"),
            retry_after_ms=_retry_after_ms(value),
        )
    raise classify_server_error(
        message,
        raw=raw,
        retryable=_optional_bool_field(value, "retryable"),
        safe_to_retry=_optional_bool_field(value, "safe_to_retry"),
        retry_after_ms=_retry_after_ms(value),
    )


def _batch_answers(
    items: list[Any],
    item_value: Callable[[Any], Any] = _batch_item_value,
) -> list[Any]:
    """Every item's value, or the error it was refused with."""
    answers: list[Any] = []
    for item in items:
        try:
            answers.append(item_value(item))
        except FerricStoreError as error:
            answers.append(error)
    return answers


def _retry_after_ms(value: Any) -> int | None:
    raw = _map_get(value, "retry_after_ms") if isinstance(value, dict) else None
    if raw is None:
        return None
    if type(raw) is not int or not 0 <= raw <= 2**64 - 1:
        raise FerricStoreError(
            "invalid server response: retry_after_ms must be an unsigned 64-bit integer",
            raw=value,
            retryable=False,
            safe_to_retry=False,
        )
    return raw


def _pipeline_pair_list(value: list[Any]) -> bool:
    return is_pipeline_status_batch(value)


def _flow_many_group_values(value: Any, expected_count: int) -> list[Any]:
    if _ok_scalar(value):
        return [b"OK"] * expected_count
    if not isinstance(value, list) or len(value) != expected_count:
        raise FerricStoreError("protocol Flow many returned invalid result", raw=value)
    if _pipeline_pair_list(value):
        return batch_results(_batch_answers(value))
    return value


def _flow_many_group_answers(
    response: ProtocolResponse,
    response_value: Callable[[ProtocolResponse], Any],
    expected_count: int,
) -> list[Any]:
    """What became of each Flow of one many command, a refusal as its error.

    A command that was refused as a whole refused each of its Flows.
    """
    try:
        return _flow_many_group_values(response_value(response), expected_count)
    except RequestOutcomeUnknownError:
        raise
    except FerricStoreError as error:
        return [error] * expected_count if error.results is None else error.results


def _ok_scalar(value: Any) -> bool:
    if isinstance(value, bytes):
        return value.lower() == b"ok"
    if isinstance(value, str):
        return value.lower() == "ok"
    return False


def _status_text(value: Any) -> str | None:
    if isinstance(value, str):
        return value
    if isinstance(value, bytes):
        try:
            return value.decode()
        except UnicodeDecodeError as exc:
            raise FerricStoreError(
                "protocol PIPELINE status is not valid UTF-8",
                raw=value,
            ) from exc
    return None


__all__ = [
    "_batch_answers",
    "_batch_item_value",
    "_flow_many_group_answers",
    "_flow_many_group_values",
    "_ok_scalar",
    "_pipeline_pair_list",
    "_response_value",
    "_status_text",
]
