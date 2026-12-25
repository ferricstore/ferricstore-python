"""Which class a refusal of the server gets."""

from __future__ import annotations

from typing import Any

import pytest

from ferricstore.errors import (
    FerricStoreError,
    FlowAlreadyExistsError,
    FlowNotFoundError,
    GovernanceError,
    LockNotOwnedError,
    OverloadedError,
    classify_server_error,
)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("ERR flow not found", FlowNotFoundError),
        ("ERR flow schedule not found", FlowNotFoundError),
        ("ERR flow approval not found", FlowNotFoundError),
        ("ERR not found", FlowNotFoundError),
        ("ERR TOPK: key does not exist", FerricStoreError),
        ("ERR CMS: key does not exist", FerricStoreError),
        ("ERR TDIGEST: key does not exist", FerricStoreError),
        ("ERR User 'ann' does not exist", FerricStoreError),
        ("ERR User 'ann' not found", FerricStoreError),
        ("ERR Command 'nope' not found", FerricStoreError),
        (
            "ERR query index not found; use FLOW.QUERY.INDEXES to list valid indexes",
            FerricStoreError,
        ),
        ("DISTLOCK lock does not exist or has expired", LockNotOwnedError),
        ("ERR flow already exists", FlowAlreadyExistsError),
        ("ERR item already exists", FlowAlreadyExistsError),
        ("Approval already exists", FlowAlreadyExistsError),
        ("ERR TDIGEST: key already exists", FerricStoreError),
        ("BUSYGROUP Consumer Group name already exists", FerricStoreError),
        ("BUSY FerricStore overloaded: new Flow creates paused", OverloadedError),
        ("ERR overloaded", OverloadedError),
    ],
)
def test_the_class_says_what_the_text_says(text: str, expected: type[FerricStoreError]) -> None:
    assert type(classify_server_error(text)) is expected


@pytest.mark.parametrize(
    "raw",
    [
        {b"code": b"GOVERNANCE_BUDGET_EXHAUSTED", b"reason": b"budget_exhausted"},
        {"status": "error", "error": {"code": "GOVERNANCE_BUDGET_EXHAUSTED", "message": "x"}},
        [b"error", {b"code": b"GOVERNANCE_BUDGET_EXHAUSTED"}],
        {b"status": b"error", b"value": {b"code": b"GOVERNANCE_BUDGET_EXHAUSTED"}},
    ],
)
def test_a_governance_refusal_has_a_class_and_a_reason(raw: Any) -> None:
    error = classify_server_error("Governance budget exhausted", raw=raw, retry_after_ms=500)
    assert isinstance(error, GovernanceError)
    assert error.reason == "budget_exhausted"
    assert error.retry_after_ms == 500


def test_a_conflict_keeps_the_class_it_had() -> None:
    raw = {b"code": b"GOVERNANCE_CONFLICT", b"reason": b"governance_conflict"}
    text = "Effect key already exists with a different operation_digest"
    assert type(classify_server_error(text, raw=raw)) is FlowAlreadyExistsError
