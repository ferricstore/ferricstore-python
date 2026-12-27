"""Runs ``python -m ferricstore.check`` on code that a test writes, and reads its answer."""

from __future__ import annotations

import json
import textwrap
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from ferricstore.check.cli import main

IMPORTS = """\
from ferricstore import WorkflowClient, complete, fail, release, retry, transition
flows = WorkflowClient.from_url("ferric://127.0.0.1:6388")
"""


@dataclass(frozen=True)
class Checked:
    """What one run of the command said."""

    exit_code: int
    data: dict[str, Any]

    @property
    def found(self) -> list[tuple[str, str, str | None]]:
        return [(d["code"], d["severity"], d["state"]) for d in self.data["diagnostics"]]

    @property
    def codes(self) -> list[str]:
        return [d["code"] for d in self.data["diagnostics"]]

    def only(self, code: str) -> dict[str, Any]:
        assert self.codes == [code]
        diagnostic: dict[str, Any] = self.data["diagnostics"][0]
        return diagnostic

    def goes_to(self, workflow: str | None = None) -> dict[str, list[str]]:
        [graph] = [graph for graph in self.data["graph"] if workflow in (None, graph["workflow"])]
        return {
            state["state"]: [step["state"] for step in state["next"]] + state["ends"]
            for state in graph["states"]
        }


class Checker:
    """Writes files and runs the command on them."""

    def __init__(self, root: Path, capsys: pytest.CaptureFixture[str]) -> None:
        self.root = root
        self._capsys = capsys

    def write(self, name: str, code: str) -> Path:
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(code), encoding="utf-8")
        return path

    def run(self, *args: str) -> tuple[int, str, str]:
        exit_code = main([*args, str(self.root)])
        out, err = self._capsys.readouterr()
        return exit_code, out, err

    def __call__(self, code: str, *args: str, imports: str = IMPORTS) -> Checked:
        self.write("app.py", imports + textwrap.dedent(code))
        return self.files(*args)

    def files(self, *args: str) -> Checked:
        exit_code, out, _err = self.run("--json", *args)
        return Checked(exit_code, json.loads(out))
