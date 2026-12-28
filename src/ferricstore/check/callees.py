"""Which function a call is for, when that is not simply its name, and what gives plain data."""

from __future__ import annotations

import ast
from collections.abc import Collection
from typing import NamedTuple

from ferricstore.check.source import (
    Bound,
    Outside,
    Project,
    Scope,
    is_standard,
    root_name,
)

# Packages that know nothing of workflows, so that what they return is a value.
_KNOWN_PACKAGES = frozenset(
    {
        "aiohttp",
        "aiosmtplib",
        "anthropic",
        "asyncpg",
        "boto3",
        "django",
        "ferricstore",
        "httpx",
        "numpy",
        "openai",
        "orjson",
        "pandas",
        "psycopg",
        "psycopg2",
        "pydantic",
        "pymongo",
        "redis",
        "requests",
        "resend",
        "sendgrid",
        "slack_sdk",
        "sqlalchemy",
        "stripe",
        "twilio",
    }
)
_DATA = (
    ast.BinOp,
    ast.Compare,
    ast.Constant,
    ast.Dict,
    ast.DictComp,
    ast.GeneratorExp,
    ast.JoinedStr,
    ast.List,
    ast.ListComp,
    ast.Set,
    ast.SetComp,
    ast.Tuple,
    ast.UnaryOp,
)


class Callee(NamedTuple):
    """One function that a call may be for, with what ``partial`` gives it already."""

    node: ast.expr
    scope: Scope
    args: tuple[ast.expr, ...] = ()
    keywords: tuple[ast.keyword, ...] = ()


class Callees:
    """Follows ``RULES[kind](order)`` and ``partial(decide, limit=3)``."""

    def __init__(self, project: Project) -> None:
        """Take the files to look in."""
        self._project = project
        self._data: dict[tuple[object, frozenset[str]], bool] = {}

    def of(
        self, node: ast.expr, scope: Scope, seen: frozenset[ast.AST] = frozenset()
    ) -> list[Callee] | None:
        """The functions that this may be, or ``None`` when it is nothing of the kind."""
        several = self._project.values_of(node, scope) if isinstance(node, ast.Name) else []
        found = Bound(node, scope) if several else self._project.resolve(node, scope)
        if not isinstance(found, Bound):
            return None
        value, where = found
        if value in seen:
            return []  # It is among the others.
        parts: list[tuple[ast.expr, Scope]] | None = several
        if isinstance(value, ast.IfExp):
            parts = [(value.body, where), (value.orelse, where)]
        elif isinstance(value, ast.BoolOp) and isinstance(value.op, ast.Or):
            parts = [(part, where) for part in value.values]
        elif isinstance(value, (ast.Call, ast.Subscript)):
            if isinstance(value, ast.Call):
                maker = self._project.resolve(value.func, where)
                if isinstance(maker, Outside) and maker.name == "functools.partial" and value.args:
                    made = Callee(value.args[0], where, (*value.args[1:],), (*value.keywords,))
                    return [made]
            parts = self._project.entries(value, where)
        if not parts:
            return None
        callees: list[Callee] = []
        for part, around in parts:
            inner = self.of(part, around, seen | {value})
            callees += [Callee(part, around)] if inner is None else inner
        return callees

    def is_plain(self, call: ast.Call, scope: Scope, contexts: Collection[str]) -> bool:
        """Whether a call that is not followed surely gives a value, and no outcome."""
        return self._gives_data(call, scope, contexts)

    def is_known(self, found: Outside) -> bool:
        """Whether something is of Python itself, or of a package that knows no workflows."""
        return is_standard(found) or found.name.partition(".")[0] in _KNOWN_PACKAGES

    def is_data(self, node: ast.expr, scope: Scope, contexts: Collection[str]) -> bool:
        """Whether this is data, or an object whose methods give data: ``ctx.payload``.

        Each question is asked once. In a circle the answer is yes, so that the others decide.
        """
        key = (self._project.identity(node, scope), frozenset(contexts))
        if key not in self._data:
            self._data[key] = True
            self._data[key] = self._read_data(node, scope, contexts)
        return self._data[key]

    def _read_data(self, node: ast.expr, scope: Scope, contexts: Collection[str]) -> bool:
        if isinstance(node, _DATA):
            return True
        if isinstance(node, ast.Await):
            return self.is_data(node.value, scope, contexts)
        if isinstance(node, ast.IfExp):
            sides = (node.body, node.orelse)
            return all(self.is_data(side, scope, contexts) for side in sides)
        if isinstance(node, ast.Call):
            return self._gives_data(node, scope, contexts)
        if not isinstance(node, (ast.Attribute, ast.Name, ast.Subscript)):
            return False
        if root_name(node) in contexts:
            return True
        found = self._project.resolve(node, scope)
        if isinstance(found, Outside):
            return self.is_known(found)
        if isinstance(found, Bound) and found.node is not node:
            value = found.node
            return isinstance(value, ast.expr) and self.is_data(value, found.scope, contexts)
        if not isinstance(node, ast.Name):
            return self.is_data(node.value, scope, contexts)
        assigned = self._project.assigned(node, scope)
        if assigned is not None:
            return self.is_data(*assigned, contexts)
        return self._is_given_data(node, scope, contexts)

    def _is_given_data(self, node: ast.expr, scope: Scope, contexts: Collection[str]) -> bool:
        """The same for a parameter: by its type, or by what each caller gives."""
        type_ = self._type(node, scope)
        if type_ is not None:
            return self.is_known(type_)
        if not self._project.given(node, scope):
            return False
        origins = self._project.origins(node, scope, lambda *each: self._type(*each) is not None)
        return all(self.is_data(*each, contexts) for each in origins)

    def _type(self, node: ast.expr, scope: Scope) -> Outside | None:
        """The type that a function writes at a parameter, when a package has it."""
        noted = self._project.annotation(node, scope)
        type_ = self._project.resolve(*noted) if noted is not None else None
        return type_ if isinstance(type_, Outside) else None

    def _gives_data(self, call: ast.Call, scope: Scope, contexts: Collection[str]) -> bool:
        found = self._project.resolve(call.func, scope)
        if isinstance(found, Outside):
            return self.is_known(found)
        if isinstance(found, Bound):
            return isinstance(found.node, ast.ClassDef)
        return isinstance(call.func, ast.Attribute) and self.is_data(
            call.func.value, scope, contexts
        )


__all__ = ["Callee", "Callees"]
