"""Every Python example of the comments and the guides, ready to be compiled, checked or run.

An example in a comment is either a session (``>>>`` lines with their results) or a block (the
indented lines after ``::``). An example in a guide is a fenced ``python`` block. The blocks of
one guide belong together: a later one may use what an earlier one made. A ``text`` block right
after it shows what it prints.

Guides say in comments that readers do not see what cannot be run: ``<!-- not run: reason -->``
above a block, ``<!-- needs: ferricstore2 0.2.15 -->`` above one that an older server may refuse,
and ``<!-- examples run on: legacy -->`` in a page for deprecated legacy commands.

A comment may use ``client`` without making it: a ``FlowClient``, or an ``AsyncFlowClient`` when
the example awaits. Comments about a workflow's context may use ``ctx`` as well.
"""

from __future__ import annotations

import ast
import doctest
import re
import textwrap
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "src" / "ferricstore"
GUIDES = (ROOT / "README.md", *sorted((ROOT / "docs").glob("*.md")))

# The modules whose comments show a handler's context as ``ctx``.
CONTEXT_MODULES = frozenset({"workflow_models", "async_workflow_context", "langgraph.flow"})

_FENCE = re.compile(
    r"(?:^ *<!-- (?P<note>not run|needs): [^\n]*-->\n)?"
    r"^(?P<pad> *)```(?P<language>[^\n`]*)\n(?P<code>.*?)^(?P=pad)```"
    r"(?:\n\n(?P=pad)```text\n(?P<output>.*?)^(?P=pad)```)?",
    re.M | re.S,
)
_SERVER = re.compile(r"^<!-- examples run on: (\S+) -->$", re.M)
_AWAITS = re.compile(r"\bawait\b|\basync (?:with|for)\b")
_PARSER = doctest.DocTestParser()


@dataclass(frozen=True)
class Example:
    """One example, and where a reader finds it.

    ``comments`` is what the reader is told: the item's comment, and those of its class and module.
    """

    path: Path
    line: int
    owner: str
    code: str
    kind: str
    is_async: bool = False
    module: str = ""
    comments: str = ""
    results: tuple[doctest.Example, ...] = field(default=(), repr=False)
    output: str | None = None
    runs: bool = True
    may_be_refused: bool = False

    @property
    def where(self) -> str:
        """The file, the line and the item, for a message."""
        place = f"{self.path.relative_to(ROOT)}:{self.line}"
        return f"{place} ({self.owner})" if self.owner else place


def comment_examples() -> list[Example]:
    """The examples of all comments in the package."""
    return [
        example
        for path in sorted(PACKAGE.rglob("*.py"))
        for owner, comments, line in _comments(path)
        for example in _of_comment(path, owner, comments, line)
    ]


def guide_examples() -> dict[Path, list[Example]]:
    """The fenced Python blocks of each guide, in reading order."""
    return {path: list(_of_guide(path)) for path in GUIDES}


def _comments(path: Path) -> Iterator[tuple[str, list[str], int]]:
    """Each item with a comment, after the comments of the module and the classes it is in."""

    def walk(node: ast.AST, prefix: str, above: list[str]) -> Iterator[tuple[str, list[str], int]]:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
                name = f"{prefix}{child.name}"
                comments = [*above, ast.get_docstring(child) or ""]
                if comments[-1]:
                    yield name, comments, child.body[0].lineno
                yield from walk(child, f"{name}.", comments)

    tree = ast.parse(path.read_text(encoding="utf-8"))
    comments = [ast.get_docstring(tree) or ""]
    if comments[0]:
        yield "", comments, 1
    yield from walk(tree, "", comments)


def _of_comment(path: Path, owner: str, comments: list[str], line: int) -> Iterator[Example]:
    comment = comments[-1]
    module = ".".join(path.relative_to(PACKAGE).with_suffix("").parts)
    awaits_by_module = path.stem.startswith("async_")
    everything = "\n".join(comments)
    results = tuple(_PARSER.get_examples(comment))
    if results:
        code = "".join(result.source for result in results)
        yield Example(
            path,
            line + results[0].lineno,
            owner,
            code,
            "session",
            awaits_by_module or bool(_AWAITS.search(code)),
            module,
            everything,
            results,
        )
    for offset, code in _indented_blocks(comment):
        if not code.startswith("pip install "):
            awaits = awaits_by_module or bool(_AWAITS.search(code))
            yield Example(path, line + offset, owner, code, "block", awaits, module, everything)


def _indented_blocks(comment: str) -> Iterator[tuple[int, str]]:
    lines = comment.split("\n")
    index = 0
    while index < len(lines):
        line = lines[index]
        index += 1
        if not line.rstrip().endswith("::") or line.lstrip().startswith((">>>", "...")):
            continue
        start = index
        while index < len(lines) and (
            not lines[index].strip() or _indent(lines[index]) > _indent(line)
        ):
            index += 1
        while start < index and not lines[start].strip():
            start += 1
        yield start, textwrap.dedent("\n".join(lines[start:index])).rstrip()


def _indent(line: str) -> int:
    return len(line) - len(line.lstrip())


def _of_guide(path: Path) -> Iterator[Example]:
    text = path.read_text(encoding="utf-8")
    for match in _FENCE.finditer(text):
        if match["language"].strip() == "python":
            code = textwrap.dedent(match["code"]).rstrip()
            yield Example(
                path,
                text.count("\n", 0, match.start("code")) + 1,
                "",
                code,
                "fence",
                bool(_AWAITS.search(code)),
                output=match["output"] and textwrap.dedent(match["output"]),
                runs=match["note"] != "not run",
                may_be_refused=match["note"] == "needs",
            )


def guide_server(path: Path) -> str | None:
    """The only server a guide's examples run on, or ``None`` when both do."""
    match = _SERVER.search(path.read_text(encoding="utf-8"))
    return match[1] if match else None
