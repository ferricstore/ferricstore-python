from __future__ import annotations

import argparse
import ast
import doctest
import subprocess
import sys
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[1]
SOURCE = REPOSITORY / "src" / "ferricstore" / "commands.py"
TARGET = REPOSITORY / "src" / "ferricstore" / "async_commands.py"

# Names used in the examples of commands.py, and the calls on them that are not awaited.
_EXAMPLE_CLIENTS = {"client", "session", "tx"}
_SYNC_EXAMPLE_CALLS = {"pipeline", "pubsub_session", "transaction"}


def _sync_class_source() -> str:
    source = SOURCE.read_text()
    tree = ast.parse(source)
    node = next(
        item
        for item in tree.body
        if isinstance(item, ast.ClassDef) and item.name == "DataCommandsMixin"
    )
    if node.end_lineno is None:
        raise RuntimeError("DataCommandsMixin has no source extent")
    return "\n".join(source.splitlines()[node.lineno - 1 : node.end_lineno])


class _CommandCallCollector(ast.NodeVisitor):
    """Find executable self.command calls without descending into nested scopes."""

    def __init__(self) -> None:
        self.calls: list[ast.Call] = []

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        return None

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        return None

    def visit_Lambda(self, node: ast.Lambda) -> None:
        return None

    def visit_Call(self, node: ast.Call) -> None:
        function = node.func
        if (
            isinstance(function, ast.Attribute)
            and function.attr == "command"
            and isinstance(function.value, ast.Name)
            and function.value.id == "self"
        ):
            self.calls.append(node)
        self.generic_visit(node)


class _ExampleTransformer(ast.NodeVisitor):
    """Collect the edits that turn one sync example into its async form."""

    def __init__(self, source: str) -> None:
        self.lines = source.splitlines(keepends=True)
        self.offsets: list[int] = []
        offset = 0
        for line in self.lines:
            self.offsets.append(offset)
            offset += len(line)
        self.edits: list[tuple[int, int, str]] = []
        self.parents: dict[ast.AST, ast.AST] = {}

    def _offset(self, lineno: int, col: int) -> int:
        return _source_offset(self.lines, self.offsets, lineno, col)

    def visit(self, node: ast.AST) -> None:
        for child in ast.iter_child_nodes(node):
            self.parents[child] = node
        super().visit(node)

    def visit_With(self, node: ast.With) -> None:
        start = self._offset(node.lineno, node.col_offset)
        self.edits.append((start, start, "async "))
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        function = node.func
        if (
            isinstance(function, ast.Attribute)
            and isinstance(function.value, ast.Name)
            and function.value.id in _EXAMPLE_CLIENTS
            and function.attr not in _SYNC_EXAMPLE_CALLS
        ):
            start = self._offset(node.lineno, node.col_offset)
            end = self._offset(node.end_lineno or node.lineno, node.end_col_offset or 0)
            if isinstance(self.parents.get(node), (ast.Attribute, ast.Subscript)):
                self.edits.extend([(start, start, "(await "), (end, end, ")")])
            else:
                self.edits.append((start, start, "await "))
        self.generic_visit(node)


def _async_example(source: str) -> str:
    transformer = _ExampleTransformer(source)
    transformer.visit(ast.parse(source))
    for start, end, replacement in sorted(transformer.edits, reverse=True):
        source = source[:start] + replacement + source[end:]
    return source


def _async_docstring(text: str) -> str:
    """Return a docstring for the async twin: its examples await every client call."""

    lines = text.replace("``FlowClient``", "``AsyncFlowClient``").split("\n")
    for example in doctest.DocTestParser().get_examples(text):
        for number, line in enumerate(_async_example(example.source).splitlines()):
            prompt = "... " if number else ">>> "
            lines[example.lineno + number] = " " * example.indent + prompt + line
    return "\n".join(lines)


def _source_offset(
    lines: list[str],
    line_offsets: list[int],
    lineno: int,
    utf8_col_offset: int,
) -> int:
    line = lines[lineno - 1]
    character_offset = len(line.encode()[:utf8_col_offset].decode())
    return line_offsets[lineno - 1] + character_offset


def _async_class_source(source: str) -> str:
    tree = ast.parse(source)
    classes = [node for node in tree.body if isinstance(node, ast.ClassDef)]
    if len(classes) != 1 or classes[0].name != "DataCommandsMixin":
        raise RuntimeError("expected exactly one DataCommandsMixin class")
    class_node = classes[0]

    lines = source.splitlines(keepends=True)
    line_offsets: list[int] = []
    offset = 0
    for line in lines:
        line_offsets.append(offset)
        offset += len(line)

    replacements: list[tuple[int, int, str]] = []
    class_start = _source_offset(lines, line_offsets, class_node.lineno, class_node.col_offset)
    name_start = source.find(
        class_node.name,
        class_start,
        class_start + len(lines[class_node.lineno - 1]),
    )
    if name_start < 0:
        raise RuntimeError("could not locate DataCommandsMixin name")
    replacements.append((name_start, name_start + len(class_node.name), "AsyncDataCommandsMixin"))

    for method in class_node.body:
        if not isinstance(method, ast.FunctionDef):
            continue
        method_start = _source_offset(lines, line_offsets, method.lineno, method.col_offset)
        replacements.append((method_start, method_start, "async "))
        collector = _CommandCallCollector()
        for statement in method.body:
            collector.visit(statement)
        for call in collector.calls:
            call_start = _source_offset(lines, line_offsets, call.lineno, call.col_offset)
            replacements.append((call_start, call_start, "await "))

    for documented in (class_node, *class_node.body):
        if not isinstance(documented, (ast.ClassDef, ast.FunctionDef)):
            continue
        if ast.get_docstring(documented, clean=False) is None:
            continue
        expression = documented.body[0]
        start = _source_offset(lines, line_offsets, expression.lineno, expression.col_offset)
        end = _source_offset(
            lines,
            line_offsets,
            expression.end_lineno or expression.lineno,
            expression.end_col_offset or expression.col_offset,
        )
        start = source.index('"""', start) + 3
        end -= 3
        replacements.append((start, end, _async_docstring(source[start:end])))

    generated = source
    for start, end, replacement in sorted(replacements, reverse=True):
        generated = generated[:start] + replacement + generated[end:]
    compile(generated, "<generated async commands>", "exec")
    return generated


def render() -> str:
    class_source = _async_class_source(_sync_class_source())
    module_docstring = _async_docstring(ast.get_docstring(ast.parse(SOURCE.read_text())) or "")
    generated = f"""# Generated by tools/generate_async_commands.py; do not edit directly.
\"\"\"{module_docstring}
\"\"\"

from __future__ import annotations

import builtins
from typing import Any

from ferricstore.codecs import Codec
from ferricstore.command_helpers import (
    _expire_args,
    _getex_args,
    _set_args,
    _validate_mset_slots,
    _xread_args,
    _zadd_conditions,
)
from ferricstore.config_validation import validate_bool, validate_positive_int

{class_source}


__all__ = ["AsyncDataCommandsMixin"]
"""
    formatted = subprocess.run(
        [
            sys.executable,
            "-m",
            "ruff",
            "format",
            "--stdin-filename",
            str(TARGET),
            "-",
        ],
        input=generated,
        capture_output=True,
        check=True,
        text=True,
    )
    return formatted.stdout


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    expected = render()
    if args.check:
        if not TARGET.is_file() or TARGET.read_text() != expected:
            parser.error("generated async commands are stale; run tools/generate_async_commands.py")
        return 0
    TARGET.write_text(expected)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
