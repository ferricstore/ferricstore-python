"""Every example of the comments and the guides fits the SDK as it is.

The examples are put into one file, each in a function of its own, and checked by mypy. That
finds syntax errors, methods and options that do not exist, and values of the wrong type.
``tests/integration/test_documentation_examples_integration.py`` runs them on a real server.
"""

from __future__ import annotations

import re
import subprocess
import sys
import textwrap
from pathlib import Path

import ferricstore
from tests.documentation_examples import (
    CONTEXT_MODULES,
    ROOT,
    Example,
    comment_examples,
    guide_examples,
)

_ERROR = re.compile(r"examples\.py:(\d+): error: (.*?)(?:  \[([\w-]+)\])?$")
_UNKNOWN_NAME = re.compile(r'Name "(\w+)" is not defined')
_SDK_IMPORT = re.compile(r"^( *)from ferricstore import (\([^)]*\)|[^\n(]+)$", re.M)

# Checked by mypy, but true of any short example.
_NOT_A_MISTAKE = {
    # A dict that holds a lease's two tokens, given as ``**lease``. And two places where the SDK
    # takes more than its types say: ``FencedItem`` in ``complete_many`` and its siblings, and
    # ``@state`` on a method.
    "arg-type": re.compile(
        r'incompatible type "\*\*dict\[str, object\]"'
        r'|"list\[FencedItem\]"; expected "list\[ClaimedFlow\]"'
        r'|"Callable\[\[\w+, Any\], Any\]"; expected "Callable\[\[Any\], Transition'
    ),
    # ``retry`` and its siblings answer bytes, or the record when it was asked for.
    # ``from_url`` of a pool answers the kind of connection the options ask for.
    "union-attr": re.compile(r'^Item "[^"]+" of "[^"]+ \| [^"]+" has no attribute'),
    # A module of the reader's own, or one without types.
    "import-not-found": re.compile("."),
    "import-untyped": re.compile("."),
    # A guide shows another version of a function it had before.
    "no-redef": re.compile("."),
}
_CONFIG = """\
[mypy]
python_version = 3.10
check_untyped_defs = true
strict_optional = false
allow_redefinition = true
follow_imports = silent

[mypy-langgraph.*,langchain_core.*]
follow_imports = skip

# The SDK itself has a stricter check of its own. mypy leaves out its mistakes here anyway when
# the package is installed from this very directory, and shows them when it is not.
[mypy-ferricstore.*]
ignore_errors = true
"""


def test_examples_fit_the_sdk(tmp_path: Path) -> None:
    file = _CheckedFile()
    for example in comment_examples():
        file.add([example], given=_given(example))
    for blocks in guide_examples().values():
        if blocks:
            file.add(blocks)

    mistakes = file.check(tmp_path)

    assert not mistakes, "\n" + "\n".join(mistakes)


def test_examples_are_found() -> None:
    comments = comment_examples()
    fences = [example for blocks in guide_examples().values() for example in blocks]

    assert sum(example.kind == "session" for example in comments) > 1300
    assert sum(example.kind == "block" for example in comments) > 130
    assert len(fences) > 150


def _given(example: Example) -> dict[str, str]:
    kind = "Async" if example.is_async else ""
    given = {"client": f"{kind}FlowClient"}
    if example.module in CONTEXT_MODULES and re.search(r"\bctx\b", example.code):
        in_async_module = example.module.startswith("async_")
        given["ctx"] = "AsyncWorkflowContext" if in_async_module else "WorkflowContext"
    return given


class _CheckedFile:
    """The file mypy reads, with the example that each of its lines comes from."""

    def __init__(self) -> None:
        self.lines = ["import typing", "import ferricstore", ""]
        self.sources: list[tuple[Example, int] | None] = [None, None, None]

    def add(self, examples: list[Example], given: dict[str, str] | None = None) -> None:
        arguments = ", ".join(f"{name}: ferricstore.{kind}" for name, kind in (given or {}).items())
        # ``async`` allows ``await``; ``Any`` allows a ``return``, as in a handler's body.
        self._append(f"async def example_{len(self.lines)}({arguments}) -> typing.Any:")
        for example in examples:
            code = _SDK_IMPORT.sub(_import_from_the_defining_module, example.code)
            for offset, line in enumerate(textwrap.indent(code, "    ").split("\n")):
                self._append(line, (example, offset))
        self._append("    ...")

    def _append(self, line: str, source: tuple[Example, int] | None = None) -> None:
        self.lines.append(line)
        self.sources.append(source)

    def check(self, directory: Path) -> list[str]:
        (directory / "examples.py").write_text("\n".join(self.lines) + "\n", encoding="utf-8")
        (directory / "mypy.ini").write_text(_CONFIG, encoding="utf-8")
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "mypy",
                "--config-file=mypy.ini",
                "--cache-dir=cache",
                "--no-pretty",
                "--no-error-summary",
                "examples.py",
            ],
            cwd=directory,
            env={"MYPYPATH": str(ROOT / "src"), "PATH": ""},
            capture_output=True,
            text=True,
        )
        assert result.returncode in (0, 1), result.stdout + result.stderr
        assert not result.stderr, result.stderr
        return [mistake for line in result.stdout.splitlines() if (mistake := self._mistake(line))]

    def _mistake(self, line: str) -> str | None:
        match = _ERROR.search(line)
        if match is None:
            return None if ": note: " in line else line
        number, message, code = int(match[1]), match[2], match[3] or ""
        source = self.sources[number - 1]
        assert source is not None, line
        example, offset = source
        unknown = _UNKNOWN_NAME.match(message)
        if unknown is not None and example.kind != "session" and not _must_be_imported(unknown[1]):
            return None
        harmless = _NOT_A_MISTAKE.get(code)
        if harmless is not None and harmless.search(message):
            return None
        shown = self.lines[number - 1].strip()
        return f"{example.where}, line {offset + 1} of the example: {message}\n    {shown}"


def _must_be_imported(name: str) -> bool:
    """Whether a reader could not guess where a name comes from.

    A block may use a function or an object of the reader's own, such as ``send`` or ``orders``.
    """
    return name in ferricstore.__all__ or name in sys.stdlib_module_names


def _import_from_the_defining_module(match: re.Match[str]) -> str:
    """Name the module that defines a class, on as many lines as before.

    mypy sees no types behind ``from ferricstore import QueueClient``.
    """
    names = [name.strip() for name in match[2].strip("()").split(",") if name.strip()]
    imports = []
    for name in names:
        exported = ferricstore._EXPORTS.get(name.split(" as ")[0])
        module, original = exported if exported else ("ferricstore", name.split(" as ")[0])
        imports.append(f"from {module} import {original} as {name.split(' as ')[-1]}")
    return match[1] + "; ".join(imports) + "\n" * match[0].count("\n")
