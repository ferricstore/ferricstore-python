"""Idempotency keys: whether a call gets one, and whether it is the same in the next run."""

from __future__ import annotations

import ast
import re
from collections.abc import Callable, Iterable, Iterator, Mapping
from typing import NamedTuple, TypeVar

from ferricstore.check.source import (
    Bound,
    Outside,
    Project,
    Scope,
    arguments,
    gets_self,
    has_open_arguments,
    is_none,
    returned_values,
    root_name,
)

_KEY = re.compile("idempoten|paypal-request-id", re.IGNORECASE)
# Names that one service takes for a key, and that another only writes to its log.
_PERHAPS_A_KEY = re.compile("request.?id|dedup|nonce|client.?token", re.IGNORECASE)
# What is another one each time that it is asked for.
_CHANGES = re.compile(
    r"uuid\.uuid[1467]"
    r"|random\.(choices?|getrandbits|randbytes|randint|random|randrange|sample|uniform)"
    r"|secrets\.(choice|randbelow|randbits|token_bytes|token_hex|token_urlsafe)"
    r"|time\.(monotonic|time)(_ns)?"
    r"|datetime\.(datetime\.(now|today|utcnow)|date\.today)"
    r"|os\.urandom"
)
# Fields of the Flow that are different when the same handler runs again.
_CHANGING_FIELDS = frozenset({"attempts", "fencing_token", "lease_token", "version"})
# A chain of names this long is not followed to its end.
_MAX_DEPTH = 50
_Answer = TypeVar("_Answer")


class _Entry(NamedTuple):
    """One entry of a table such as ``headers``, and the scope of the names in its value."""

    name: str
    value: ast.expr
    scope: Scope


class _Table(NamedTuple):
    """The entries that can be read. ``whole`` when there are no others."""

    entries: tuple[_Entry, ...] = ()
    whole: bool = True


_UNKNOWN = _Table(whole=False)


def names_a_key(name: str) -> bool:
    """Whether something with this name is an idempotency key."""
    return bool(_KEY.search(name))


class Keys:
    """Finds the keys in the arguments of calls."""

    def __init__(self, project: Project) -> None:
        """Take the files."""
        self._project = project
        self._tables: dict[tuple[ast.expr, Scope], _Table] = {}
        self._full_names: dict[tuple[ast.expr, Scope], str | None] = {}
        self._depth = 0

    def _ask(
        self,
        kept: dict[tuple[ast.expr, Scope], _Answer],
        read: Callable[[ast.expr, Scope], _Answer],
        node: ast.expr,
        scope: Scope,
        unknown: _Answer,
    ) -> _Answer:
        """Ask each question once.

        ``unknown`` stands there while the answer is looked for, so that names which lead in a
        circle come to an end. It is also the answer at the end of a very long chain of names.
        """
        key = (node, scope)
        if key not in kept:
            kept[key] = unknown
            if self._depth < _MAX_DEPTH:
                self._depth += 1
                kept[key] = read(node, scope)
                self._depth -= 1
        return kept[key]

    def may_be_given(self, call: ast.Call, scope: Scope, places: Mapping[int, str]) -> bool:
        """Whether a call gets a key, or gets something that nobody can look into.

        ``places`` names arguments that are given without their name.
        """
        if has_open_arguments(call) or any(isinstance(part, ast.Starred) for part in call.args):
            return True
        given = [(item.arg or "", item.value) for item in call.keywords]
        given += [(places.get(place, ""), value) for place, value in enumerate(call.args)]
        tables = [(name, self._table(value, scope)) for name, value in given]
        # The key would be among the headers or options. A body often cannot be read.
        if any(name in ("headers", "options") and not table.whole for name, table in tables):
            return True
        names = [name for name, _value in given]
        names += [entry.name for _name, table in tables for entry in table.entries]
        for name, values in scope.names.items():
            if any(value is call for _line, value in values):
                names += [entry.name for entry in self._set_later(name, scope).entries]
        return any(names_a_key(name) or _PERHAPS_A_KEY.search(name) for name in names)

    def what_changes(self, call: ast.Call, scope: Scope, context: str | None) -> str | None:
        """What makes the key of a call another one in the next run, such as ``uuid4()``."""
        found = (
            self._changing_part(value, where, context) for value, where in self._keys(call, scope)
        )
        return next((part for part in found if part is not None), None)

    def _keys(self, call: ast.Call, scope: Scope) -> Iterator[tuple[ast.expr, Scope]]:
        for item in call.keywords:
            if item.arg is not None and names_a_key(item.arg):
                yield item.value, scope
        for value in (*call.args, *(item.value for item in call.keywords)):
            for entry in self._table(value, scope).entries:
                # What a caller made is told at the call that it is made for.
                if names_a_key(entry.name) and entry.scope is scope:
                    yield entry.value, entry.scope
        found = self._project.function(call, scope)
        if found is not None:
            for name, value in arguments(call, found[0], gets_self(*found)).items():
                if names_a_key(name):
                    yield value, scope

    def _changing_part(self, node: ast.expr, scope: Scope, context: str | None) -> str | None:
        waiting = [(node, scope)]
        seen: set[tuple[ast.expr, Scope]] = set()
        while waiting:
            node, scope = each = waiting.pop()
            if each in seen or isinstance(node, ast.Lambda):
                continue
            seen.add(each)
            parts = [
                (part, scope) for part in ast.iter_child_nodes(node) if isinstance(part, ast.expr)
            ]
            if isinstance(node, ast.Call):
                if context is not None and root_name(node.func) == context:
                    continue  # ``ctx.step`` and ``ctx.value`` give what is stored.
                if _CHANGES.fullmatch(self.full_name(node.func, scope) or ""):
                    return scope.file.code(node)
                parts += self._answers(node, scope)
            elif context is not None and root_name(node) == context:
                if isinstance(node, ast.Attribute) and node.attr in _CHANGING_FIELDS:
                    return scope.file.code(node)
                continue
            elif isinstance(node, (ast.Attribute, ast.Name)):
                found = self._project.assigned(node, scope) or self._project.resolve(node, scope)
                if found is not None and isinstance(found[0], ast.expr):
                    parts.append((found[0], found[1]))
            waiting += reversed(parts)
        return None

    def _answers(self, call: ast.Call, scope: Scope) -> list[tuple[ast.expr, Scope]]:
        """What a function of your own can return."""
        found = self._project.function(call, scope)
        if found is None:
            return []
        inner = self._project.inner_scope(*found)
        if isinstance(found[0], ast.Lambda):
            return [(found[0].body, inner)]
        return [(value, inner) for value in returned_values(found[0])]

    # Tables: headers, options, bodies

    def _table(self, node: ast.expr, scope: Scope) -> _Table:
        """The entries of ``{"a": 1}``, ``dict(a=1)``, ``OLD | {"a": 1}``, and of a name for it."""
        return self._ask(self._tables, self._read_table, node, scope, _UNKNOWN)

    def _read_table(self, node: ast.expr, scope: Scope) -> _Table:
        if is_none(node):
            return _Table()
        if isinstance(node, ast.Dict):
            return _together(
                self._entry(key, value, scope) if key is not None else self._table(value, scope)
                for key, value in zip(node.keys, node.values, strict=True)
            )
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):
            return _together((self._table(node.left, scope), self._table(node.right, scope)))
        if isinstance(node, ast.Call):
            return self._table_that_is_made(node, scope)
        if not isinstance(node, (ast.Attribute, ast.Name)):
            return _UNKNOWN
        found = self._project.resolve(node, scope)
        if isinstance(found, Bound) and isinstance(found.node, ast.expr) and found.node is not node:
            table = self._table(found.node, found.scope)
            if isinstance(node, ast.Name):
                table = _together((table, self._set_later(node.id, scope)))
            return table
        given = self._project.given(node, scope)
        default = self._project.default(node, scope)
        given += [default] if default is not None else []
        return _together(self._table(*each) for each in given) if given else _UNKNOWN

    def _table_that_is_made(self, call: ast.Call, scope: Scope) -> _Table:
        maker = self._project.resolve(call.func, scope)
        if isinstance(maker, Outside) and maker.name == "builtins.dict":
            named = [
                _Table((_Entry(item.arg, item.value, scope),))
                if item.arg is not None
                else self._table(item.value, scope)
                for item in call.keywords
            ]
            return _together([*(self._table(part, scope) for part in call.args), *named])
        if isinstance(call.func, ast.Attribute) and call.func.attr == "copy" and not call.args:
            return self._table(call.func.value, scope)
        answers = self._answers(call, scope)
        return _together(self._table(*each) for each in answers) if answers else _UNKNOWN

    def _entry(self, key: ast.expr, value: ast.expr, scope: Scope) -> _Table:
        names = self._project.names(key, scope)
        if names is None:
            return _UNKNOWN
        return _Table(tuple(_Entry(name, value, scope) for name in names.values))

    def _set_later(self, name: str, scope: Scope) -> _Table:
        """What ``headers["a"] = 1``, ``headers.update(...)`` and the like add to a table."""
        owner: Scope | None = scope
        while owner is not None and name not in owner.names:
            owner = owner.parent
        found: list[_Table] = []
        for node in ast.walk(owner.node) if owner is not None else ():
            if isinstance(node, ast.Assign):
                found += [
                    self._entry(target.slice, node.value, scope)
                    for target in node.targets
                    if isinstance(target, ast.Subscript) and _is_name(target.value, name)
                ]
            elif (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and _is_name(node.func.value, name)
            ):
                if node.func.attr in ("add_header", "setdefault") and len(node.args) == 2:
                    found.append(self._entry(node.args[0], node.args[1], scope))
                elif node.func.attr == "update":
                    found += [self._table(part, scope) for part in node.args]
                    found += [
                        self._entry(ast.Constant(item.arg), item.value, scope)
                        for item in node.keywords
                    ]
        return _together(found)

    # Names

    def full_name(self, node: ast.expr, scope: Scope) -> str | None:
        """The name of a function in another package: ``httpx.Client().post``."""
        return self._ask(self._full_names, self._read_full_name, node, scope, None)

    def _read_full_name(self, node: ast.expr, scope: Scope) -> str | None:
        if isinstance(node, ast.Await):
            return self.full_name(node.value, scope)
        if isinstance(node, ast.Call):
            return self._name_of_what_is_made(node, scope)
        if not isinstance(node, (ast.Attribute, ast.Name)):
            return None
        found = self._project.resolve(node, scope)
        if isinstance(found, Outside):
            return found.name
        if isinstance(found, Bound):
            if not isinstance(found.node, ast.expr) or found.node is node:
                return None
            return self.full_name(found.node, found.scope)
        if isinstance(node, ast.Name):
            given = self._project.assigned(node, scope)
            if given is not None:
                return self.full_name(*given)
            type_ = self._project.annotation(node, scope)
            made = self._project.resolve(*type_) if type_ is not None else None
            return f"{made.name}()" if isinstance(made, Outside) else None
        owner = self.full_name(node.value, scope)
        return f"{owner}.{node.attr}" if owner is not None else None

    def _name_of_what_is_made(self, call: ast.Call, scope: Scope) -> str | None:
        name = self.full_name(call.func, scope)
        if name == "boto3.client":
            which = self._project.names(call.args[0], scope) if call.args else None
            return f"{name}({which.values[0]!r})" if which is not None else None
        if name is not None:
            return f"{name}()"
        made = {self.full_name(value, where) for value, where in self._answers(call, scope)}
        return made.pop() if len(made) == 1 else None


def _together(tables: Iterable[_Table]) -> _Table:
    found = list(tables)
    entries = tuple(dict.fromkeys(entry for table in found for entry in table.entries))
    return _Table(entries, all(table.whole for table in found))


def _is_name(node: ast.expr, name: str) -> bool:
    return isinstance(node, ast.Name) and node.id == name
