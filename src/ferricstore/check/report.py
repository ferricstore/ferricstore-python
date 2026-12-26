"""Writes the result of a run, as text for people and AI or as JSON for programs."""

from __future__ import annotations

import json
from collections.abc import Iterator
from dataclasses import asdict

from ferricstore.check.rules import ERROR, RECOMMENDATION, WARNING, Report, StateView, WorkflowView


def as_json(report: Report) -> str:
    """The result as one JSON object."""
    return json.dumps(
        {
            "workflows": len(report.views),
            "errors": count_errors(report),
            "suppressed": report.suppressed,
            "not_checked": len(report.unread),
            "unread": [asdict(place) for place in report.unread],
            "diagnostics": [asdict(diagnostic) for diagnostic in report.diagnostics],
            "graph": [asdict(view) for view in report.views],
        },
        indent=2,
    )


def as_text(report: Report) -> str:
    """The result as text: each workflow, what is wrong, and a line of totals."""
    lines: list[str] = []
    for view in report.views:
        lines += [*_workflow(view), ""]
    for found in report.diagnostics:
        lines += [
            f"{found.file}:{found.line}: {found.severity} {found.code}: {found.message}",
            f"  why: {found.why}",
            f"  fix: {found.fix}",
            "",
        ]
    if report.unread:
        lines.append("not checked, because it cannot be read before the program runs:")
        lines += [f"  {place.file}:{place.line}: {place.what}" for place in report.unread]
        lines.append("")
    if report.views:
        lines.append(_totals(report))
    else:
        files = _count(report.files, "file")
        lines.append(f"no workflow found in {files}: nothing was checked")
    return "\n".join(lines)


def count_errors(report: Report) -> int:
    """How many of the diagnostics are errors."""
    return _count_of(report, ERROR)


def _workflow(view: WorkflowView) -> Iterator[str]:
    yield f"{view.workflow} ({view.file}:{view.line})"
    for state in view.states:
        yield f"  {state.state}{_ways(state)}{_notes(state)}"
    if not view.complete:
        yield "  ... and states, or handlers, that cannot be read"


def _ways(state: StateView) -> str:
    names = list(dict.fromkeys(step.state for step in state.next))
    ways = [*names, *state.ends, *([] if state.reads else ["?"])]
    return f" -> {' | '.join(ways)}" if ways else ""


def _notes(state: StateView) -> str:
    notes = []
    if state.note:
        notes.append(f"no handler: {state.note}")
    elif state.reached is False:
        notes.append("never reached")
    if not state.reads:
        notes.append("not all of it can be read")
    return f"  ({'; '.join(notes)})" if notes else ""


def _count_of(report: Report, severity: str) -> int:
    return sum(found.severity == severity for found in report.diagnostics)


def _totals(report: Report) -> str:
    return ", ".join(
        (
            _count(len(report.views), "workflow"),
            _count(count_errors(report), "error"),
            _count(_count_of(report, WARNING), "warning"),
            _count(_count_of(report, RECOMMENDATION), "recommendation"),
            f"{report.suppressed} suppressed",
            f"{len(report.unread)} not checked",
        )
    )


def _count(number: int, name: str) -> str:
    return f"{number} {name}" + ("" if number == 1 else "s")
