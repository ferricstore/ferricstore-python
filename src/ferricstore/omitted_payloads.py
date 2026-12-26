"""Payloads a claim left out because they exceed the inline limit (64 KiB).

A claim fills them by reference in one ``FLOW.VALUE.MGET`` with ``MAX_BYTES``
at the largest size: a server may otherwise apply its inline limit there too.
A claim that declined payloads or capped them with ``payload_max_bytes``
keeps the omission.
"""

from __future__ import annotations

import builtins
from collections.abc import Callable
from concurrent.futures import Future
from dataclasses import replace
from typing import Any

from ferricstore.batch_core import require_batch_items
from ferricstore.codecs import Codec
from ferricstore.command_grammar import flow_value_mget_args
from ferricstore.errors import map_exception
from ferricstore.lifecycle_core import try_set_future_exception, try_set_future_result
from ferricstore.types import FlowRecord


def omitted_payload_read(
    records: builtins.list[Any],
    *,
    payload: bool | None,
    payload_max_bytes: int | None,
) -> tuple[builtins.list[int], builtins.list[Any]] | None:
    """The records to fill and the ``FLOW.VALUE.MGET`` arguments, or ``None``."""
    if payload is False or payload_max_bytes is not None:
        return None
    indexes: builtins.list[int] = []
    refs: builtins.list[str] = []
    largest: int | None = 0
    for index, record in enumerate(records):
        if (
            isinstance(record, FlowRecord)
            and record.payload_omitted
            and record.payload is None
            and record.payload_ref
        ):
            indexes.append(index)
            refs.append(record.payload_ref)
            if record.payload_size is None or record.payload_size <= 0:
                largest = None
            elif largest is not None:
                largest = max(largest, record.payload_size)
    if not refs:
        return None
    return indexes, flow_value_mget_args(refs, largest if largest else None)


def fill_omitted_payloads(
    records: builtins.list[Any],
    indexes: builtins.list[int],
    response: Any,
    codec: Codec,
) -> builtins.list[Any]:
    """``records`` with the payloads ``response`` read for those left out."""
    items = require_batch_items(response, len(indexes), operation="FLOW.VALUE.MGET")
    filled = list(records)
    for index, item in zip(indexes, items, strict=True):
        if item is None or isinstance(item, dict):
            continue
        filled[index] = replace(filled[index], payload=codec.decode(item))
    return filled


def fill_omitted_from(
    execute: Callable[..., Any],
    records: builtins.list[Any],
    codec: Codec,
    *,
    payload: bool | None,
    payload_max_bytes: int | None,
) -> builtins.list[Any]:
    """``records``, with any omitted payloads read through ``execute``."""
    read = omitted_payload_read(records, payload=payload, payload_max_bytes=payload_max_bytes)
    if read is None:
        return records
    indexes, args = read
    return fill_omitted_payloads(records, indexes, execute(*args), codec)


def settle_claim_future(
    future: Future[Any],
    records: builtins.list[Any],
    submit_command: Callable[..., Future[Any]],
    codec: Codec,
    *,
    payload: bool | None,
    payload_max_bytes: int | None,
) -> None:
    """Completes ``future`` with ``records`` once any omitted payloads are read."""
    read = omitted_payload_read(records, payload=payload, payload_max_bytes=payload_max_bytes)
    if read is None:
        try_set_future_result(future, records)
        return
    indexes, args = read
    try:
        source = submit_command(*args)
    except Exception as exc:
        try_set_future_exception(future, map_exception(exc))
        return

    def filled(done: Future[Any]) -> None:
        try:
            value = fill_omitted_payloads(records, indexes, done.result(), codec)
        except Exception as exc:
            try_set_future_exception(future, map_exception(exc))
        else:
            try_set_future_result(future, value)

    source.add_done_callback(filled)
