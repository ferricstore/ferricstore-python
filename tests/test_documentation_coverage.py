"""Everything a user can reach has a comment that tells how to use it.

Ruff's D1 rules look at names: they skip classes that start with an underscore, and the
clients inherit most of their methods from such classes. This test starts from what users
import and follows base classes, methods and return types instead.
"""

from __future__ import annotations

import ast
import dataclasses
import importlib
import inspect
import re
import sys
from collections.abc import Iterator
from enum import Enum
from pathlib import Path
from types import FunctionType
from typing import Any, NamedTuple

import pytest

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib

_ROOT = Path(__file__).resolve().parents[1]
_PACKAGE = _ROOT / "src" / "ferricstore"
# The modules that users import from.
_ENTRY_MODULES = (
    "ferricstore",
    "ferricstore.adapters",
    "ferricstore.flow_query_limits",
    "ferricstore.http_adapter",
    "ferricstore.langgraph",
    "ferricstore.protocol",
)
# Ruff's D105 checks the other special methods.
_CHECKED_SPECIAL_METHODS = {"__init__", "__call__"}


class _Item(NamedTuple):
    module: str
    name: str
    value: Any
    doc: str

    @property
    def label(self) -> str:
        return f"{self.module}.{self.name}"

    @property
    def is_special(self) -> bool:
        return self.name.rpartition(".")[2] in _CHECKED_SPECIAL_METHODS


def _own_doc(value: Any) -> str:
    doc = vars(value).get("__doc__") if inspect.isclass(value) else value.__doc__
    if not doc or (inspect.isclass(value) and doc.startswith(f"{value.__name__}(")):
        return ""  # Missing, or only the signature that ``dataclass`` fills in.
    return inspect.cleandoc(doc)


def _classes_by_name() -> dict[str, type]:
    found: dict[str, type] = {}
    for path in sorted(_PACKAGE.rglob("*.py")):
        parts = ("ferricstore", *path.relative_to(_PACKAGE).with_suffix("").parts)
        module = importlib.import_module(".".join(parts).removesuffix(".__init__"))
        for value in vars(module).values():
            if inspect.isclass(value) and value.__module__.startswith("ferricstore"):
                found[value.__name__] = value
    return found


def _exports(module_name: str) -> Iterator[Any]:
    module = importlib.import_module(module_name)
    names = getattr(module, "__all__", None) or [
        name
        for name, value in vars(module).items()
        if getattr(value, "__module__", None) == module_name
    ]
    return (getattr(module, name) for name in names if not name.startswith("_"))


def _members(owner: type) -> Iterator[Any]:
    """Yield the methods, properties and nested classes that ``owner`` really uses."""
    names: set[str] = set()
    for base in owner.__mro__:
        if not base.__module__.startswith("ferricstore"):
            continue
        for name, value in vars(base).items():
            if name in names or (name.startswith("_") and name not in _CHECKED_SPECIAL_METHODS):
                continue
            names.add(name)
            member = value.__func__ if isinstance(value, (classmethod, staticmethod)) else value
            if isinstance(member, FunctionType):
                if member.__code__.co_filename.startswith("<"):
                    continue  # The ``__init__`` that ``dataclass`` writes.
                yield member
            elif isinstance(member, property) or inspect.isclass(member):
                yield member


def _reachable() -> list[_Item]:
    classes = _classes_by_name()
    found: dict[tuple[str, str], _Item] = {}
    waiting = [value for name in _ENTRY_MODULES for value in _exports(name)]
    while waiting:
        value = waiting.pop()
        source = value.fget if isinstance(value, property) else value
        if not (inspect.isclass(source) or isinstance(source, FunctionType)):
            continue
        key = (source.__module__, source.__qualname__)
        if key in found or not source.__module__.startswith("ferricstore"):
            continue
        found[key] = _Item(*key, value, _own_doc(value))
        if inspect.isclass(source):
            waiting.extend(_members(source))
            continue
        returned = str(source.__annotations__.get("return", ""))
        waiting.extend(
            classes[name]
            for name in re.findall(r"\w+", returned)
            if name in classes and not name.startswith("_")
        )
    return sorted(found.values(), key=lambda item: item.label)


def _section(doc: str, name: str) -> str:
    match = re.search(rf"^{name}:\n(.*?)(?=^\S|\Z)", doc, re.DOTALL | re.MULTILINE)
    return match.group(1) if match else ""


def _entries(section: str) -> set[str]:
    names = re.findall(r"^    ([\w*, ]+):", section, re.MULTILINE)
    return {name.strip(" *") for line in names for name in line.split(",")}


def _fields(value: type) -> list[str]:
    if dataclasses.is_dataclass(value):
        return [field.name for field in dataclasses.fields(value) if field.name[0] != "_"]
    if issubclass(value, Enum):
        return list(value.__members__)
    return list(value.__annotations__) if hasattr(value, "__total__") else []


@pytest.fixture(scope="module")
def reachable() -> list[_Item]:
    items = _reachable()
    # A walk that finds little would let every test below pass.
    assert len(items) > 1_400
    names = {item.name for item in items}
    assert {
        "FlowClient",
        "AsyncDataCommandsMixin.zadd",
        "ClaimedFlow",
        "AsyncFlowPushSubscription.recv",
        "LangGraphFlow.resume",
    } <= names
    return items


def test_everything_users_reach_has_a_comment(reachable: list[_Item]) -> None:
    assert [item.label for item in reachable if not item.doc] == []


def test_every_class_function_and_method_shows_an_example(reachable: list[_Item]) -> None:
    missing = []
    for item in reachable:
        if isinstance(item.value, property) or item.is_special:
            continue
        example = _section(item.doc, "Example")
        if ">>> " not in example and "::\n" not in example:
            missing.append(item.label)
    assert missing == []


def test_parameters_are_described(reachable: list[_Item]) -> None:
    """Every parameter when there is an ``Args`` section, and always the optional ones."""
    docs = {item.label: item.doc for item in reachable}
    missing = []
    for item in reachable:
        if not isinstance(item.value, FunctionType):
            continue
        section = _section(item.doc, "Args")
        described = _entries(section)
        if item.is_special and not section:
            described = _entries(_section(docs[item.label.rpartition(".")[0]], "Args"))
        for parameter in inspect.signature(item.value).parameters.values():
            name = parameter.name
            if name in {"self", "cls"} or name.startswith("_") or name in described:
                continue
            if section or parameter.default is not parameter.empty:
                missing.append(f"{item.label}: {name}")
    assert missing == []


def test_fields_and_enum_members_are_described(reachable: list[_Item]) -> None:
    missing = []
    for item in reachable:
        if inspect.isclass(item.value):
            described = _entries(_section(item.doc, "Attributes"))
            missing += [
                f"{item.label}: {name}" for name in _fields(item.value) if name not in described
            ]
    assert missing == []


def _public_modules(reachable: list[_Item]) -> dict[str, Path]:
    found = {}
    for name in sorted({*_ENTRY_MODULES, *(item.module for item in reachable)}):
        source = importlib.import_module(name).__file__
        assert source is not None
        found[name] = Path(source).resolve()
    return found


def test_exported_constants_and_aliases_are_described(reachable: list[_Item]) -> None:
    missing = []
    for name, path in _public_modules(reachable).items():
        lines = path.read_text(encoding="utf-8").splitlines()
        for node in ast.parse("\n".join(lines)).body:
            if isinstance(node, ast.Assign):
                target = node.targets[0]
            elif isinstance(node, ast.AnnAssign):
                target = node.target
            else:
                continue
            if not isinstance(target, ast.Name) or target.id.startswith("_"):
                continue
            if isinstance(node.value, ast.Call) and "TypeVar" in ast.dump(node.value.func):
                continue
            if not lines[node.lineno - 2].startswith("#: "):
                missing.append(f"{name}.{target.id}")
    assert missing == []


def test_the_lint_rule_covers_every_public_module(reachable: list[_Item]) -> None:
    """Only internal modules may be left out of the rules for missing comments."""
    lint = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))["tool"]["ruff"][
        "lint"
    ]
    assert "D1" in lint["select"]
    left_out = {
        (_ROOT / pattern).resolve()
        for pattern, rules in lint["per-file-ignores"].items()
        if pattern.startswith("src/") and any(rule.startswith("D") for rule in rules)
    }
    assert all(path.is_file() for path in left_out)
    public = _public_modules(reachable)
    assert [name for name, path in public.items() if path in left_out] == []
    for pattern, rules in lint["per-file-ignores"].items():
        if pattern.startswith("src/"):
            assert "D1" not in rules
            assert "D100" not in rules
