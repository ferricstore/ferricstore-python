"""Count lines of code, for the tests that keep modules, classes and functions small.

Docstrings, comments and blank lines do not count, so documentation never has to be
shortened to pass a size limit.
"""

from __future__ import annotations

import ast
import io
import tokenize
from functools import cache
from pathlib import Path

_NOT_CODE = {
    tokenize.COMMENT,
    tokenize.NL,
    tokenize.NEWLINE,
    tokenize.INDENT,
    tokenize.DEDENT,
    tokenize.ENDMARKER,
}


@cache
def _code_line_numbers(source: str) -> frozenset[int]:
    lines: set[int] = set()
    for token in tokenize.generate_tokens(io.StringIO(source).readline):
        if token.type not in _NOT_CODE:
            lines.update(range(token.start[0], token.end[0] + 1))
    for node in ast.walk(ast.parse(source)):
        if not isinstance(
            node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)
        ) or (ast.get_docstring(node, clean=False) is None):
            continue
        docstring = node.body[0]
        lines.difference_update(range(docstring.lineno, (docstring.end_lineno or 0) + 1))
    return frozenset(lines)


def code_lines(source: str) -> int:
    """Return how many lines of the source hold code."""

    return len(_code_line_numbers(source))


def module_code_lines(path: Path) -> int:
    """Return how many lines of the file hold code."""

    return code_lines(path.read_text())


def node_code_lines(source: str, node: ast.stmt) -> int:
    """Return how many lines of one class or function hold code."""

    assert node.end_lineno is not None
    extent = range(node.lineno, node.end_lineno + 1)
    return len(_code_line_numbers(source).intersection(extent))
