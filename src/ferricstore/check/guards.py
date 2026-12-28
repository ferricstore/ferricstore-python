"""What keeps a line of code from doing its work twice, or lets it run many times.

A handler that runs again is safe when it saved a key together with its change and looks at that
key first. This module finds such code, so that it is not told to do what it does already.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator, Mapping, Sequence
from typing import NamedTuple

from ferricstore.check.source import Bound, Project, Scope, keyword
from ferricstore.check.sql import Statement, statements

_Function = ast.FunctionDef | ast.AsyncFunctionDef
_LOOPS = (ast.For, ast.AsyncFor, ast.While)
_LISTS = (ast.DictComp, ast.GeneratorExp, ast.ListComp, ast.SetComp)
# How many functions that call each other are followed.
_MAX_STEPS = 20
_LEAVES = (ast.Break, ast.Continue, ast.Raise, ast.Return)
# Methods of database libraries that take SQL, and the names of their argument for it.
_RUNS_SQL = frozenset(
    {
        "exec_driver_sql",
        "execute",
        "executemany",
        "executescript",
        "fetch",
        "fetch_all",
        "fetch_one",
        "fetch_val",
        "fetchrow",
        "fetchval",
        "scalar",
        "scalars",
    }
)
_SQL_ARGUMENTS = ("query", "sql", "statement", "operation", "command")
# ``text("...")`` of SQLAlchemy and ``SQL("...")`` of psycopg.
_SQL_WRAPPERS = frozenset({"SQL", "text"})
# What a cursor says about the statement it ran before.
_ANSWERS = frozenset(
    {"fetchall", "fetchmany", "fetchone", "fetchval", "rowcount", "scalar", "statusmessage"}
)
# What the code reads to learn whether an earlier run made the call of an effect.
_NOTE = frozenset({"reservation", "reserve"})
_DUPLICATE = re.compile("alreadyexists|duplicate|integrity|unique", re.IGNORECASE)


class Way(NamedTuple):
    """How a handler comes to a line, besides the state its Flow is in."""

    # A call through ``ctx.effect``, which the server keeps a note of.
    by_effect: bool = False
    # A function that ``ctx.step`` runs. What it returns is a value and no outcome.
    in_step: bool = False
    in_loop: bool = False
    # Only when a key that was saved before is new.
    once: bool = False


STRAIGHT = Way()


class _Event(NamedTuple):
    """A statement about a table. ``node`` is the call that runs it, or leads to it."""

    does: str
    table: str
    node: ast.Call


class _Words(NamedTuple):
    """What an expression speaks of."""

    nodes: frozenset[ast.AST]
    names: frozenset[str]
    # The cursors that it asks for an answer: ``db`` for ``db.rowcount``.
    asked: frozenset[str]


_Condition = ast.If | ast.IfExp
_Attempt = ast.Try | ast.With | ast.AsyncWith


class _Body:
    """The conditions of a function. It is read once, because every call in it asks for them."""

    def __init__(self, root: _Function) -> None:
        parts = list(ast.walk(root))
        self.keeps_a_note = _keeps_a_note({p.attr for p in parts if isinstance(p, ast.Attribute)})
        self._conditions = [
            (part, _words(part.test)) for part in parts if isinstance(part, _Condition)
        ]
        self._assigned = [
            (target.id, _words(part.value))
            for part in parts
            if isinstance(part, (ast.Assign, ast.AnnAssign, ast.NamedExpr)) and part.value
            for target in (part.targets if isinstance(part, ast.Assign) else [part.target])
            if isinstance(target, ast.Name)
        ]
        self._about: dict[ast.Call, list[tuple[_Condition, _Words]]] = {}

    def conditions_about(self, call: ast.Call) -> list[tuple[_Condition, _Words]]:
        """The conditions on what a statement answered, or on something made of it."""
        if call not in self._about:
            owner = call.func.value if isinstance(call.func, ast.Attribute) else None
            cursor = owner.id if isinstance(owner, ast.Name) else None
            names: set[str] = set()
            size = -1
            while size < len(names):
                size = len(names)
                names |= {
                    name for name, words in self._assigned if _speak_of(words, call, cursor, names)
                }
            self._about[call] = [
                each for each in self._conditions if _speak_of(each[1], call, cursor, names)
            ]
        return self._about[call]


def _words(node: ast.expr) -> _Words:
    parts = frozenset(ast.walk(node))
    return _Words(
        parts,
        frozenset(part.id for part in parts if isinstance(part, ast.Name)),
        frozenset(
            part.value.id
            for part in parts
            if isinstance(part, ast.Attribute)
            and part.attr in _ANSWERS
            and isinstance(part.value, ast.Name)
        ),
    )


def _speak_of(words: _Words, call: ast.Call, cursor: str | None, names: set[str]) -> bool:
    return call in words.nodes or cursor in words.asked or not names.isdisjoint(words.names)


def _keeps_a_note(names: set[str]) -> bool:
    """Whether a function keeps an effect by hand, and looks at its note."""
    return "effect_reserve" in names or bool("effect" in names and names & _NOTE)


class Guards:
    """Reads the code around a call. Every answer is kept, because many calls ask for it."""

    def __init__(self, project: Project) -> None:
        """Take the files."""
        self._project = project
        self._statements: dict[ast.Call, tuple[Statement, ...]] = {}
        self._events: dict[ast.AST, tuple[_Event, ...]] = {}
        self._bodies: dict[ast.AST, _Body] = {}
        self._once: dict[tuple[ast.AST, str | None], bool] = {}

    def way(self, node: ast.AST, scope: Scope, before: Way) -> Way:
        """The way to this place, for one that was reached like ``before``."""
        parents = list(scope.file.around(node))
        root = _outer_function(parents)
        is_noted = root is not None and self._body(root).keeps_a_note
        return Way(
            before.by_effect or is_noted or self._is_in_an_effect(parents, scope),
            before.in_step,
            before.in_loop or _is_in_a_loop(node, parents),
            before.once or self.is_once(node, scope),
        )

    def _is_in_an_effect(self, parents: Sequence[ast.AST], scope: Scope) -> bool:
        """Whether this is in the block of a ``with ctx.effect(...)``."""
        effects = (
            self._project.assigned(item.context_expr, scope) or (item.context_expr, scope)
            for parent in parents
            if isinstance(parent, (ast.With, ast.AsyncWith))
            for item in parent.items
        )
        return any(makes_an_effect(effect) for effect, _scope in effects)

    def statements(self, call: ast.Call, scope: Scope) -> tuple[Statement, ...]:
        """The SQL that a call runs, when its text is in the code."""
        if call not in self._statements:
            found: list[Statement] = []
            name = call.func.attr if isinstance(call.func, ast.Attribute) else ""
            if name in _RUNS_SQL:
                given = call.args[0] if call.args else keyword(call, *_SQL_ARGUMENTS)
                for text in self._texts(given, scope):
                    found += statements(text)
            self._statements[call] = tuple(found)
        return self._statements[call]

    def _texts(self, node: ast.expr | None, scope: Scope, steps: int = 0) -> tuple[str, ...]:
        if node is None or steps > 5:
            return ()
        names = self._project.names(node, scope)
        if names is not None:
            return names.values
        found = self._project.resolve(node, scope)
        if not isinstance(found, Bound) or not isinstance(found.node, ast.Call):
            return ()
        function = found.node.func
        name = getattr(function, "attr", None) or getattr(function, "id", None)
        is_wrapper = name in _SQL_WRAPPERS and bool(found.node.args)
        return self._texts(found.node.args[0], found.scope, steps + 1) if is_wrapper else ()

    # Whether something runs only once

    def is_once(self, node: ast.AST, scope: Scope, inserts: str | None = None) -> bool:
        """Whether this runs only when a key is new, or a row is not there yet.

        ``inserts`` is the table that the call at this place adds a row to.
        """
        key = (node, inserts)
        if key not in self._once:
            self._once[key] = self._is_once(node, scope, inserts)
        return self._once[key]

    def _is_once(self, node: ast.AST, scope: Scope, inserts: str | None) -> bool:
        parents = list(scope.file.around(node))
        root = _outer_function(parents)
        if root is None:
            return False
        place = _Reached(node, scope.file.parents, {*parents, node})
        events = self._events_in(root, scope)
        added = {event.table for event in events if event.does != "looks"} | {inserts}
        for event in events:
            if event.node is node:
                continue
            is_guard = event.does == "saves" or (event.does == "looks" and event.table in added)
            if is_guard and any(
                place.depends_on(*each) for each in self._body(root).conditions_about(event.node)
            ):
                return True
        return any(
            place.is_after_a_new_row(event.node) for event in events if event.does == "inserts"
        )

    def _body(self, function: _Function) -> _Body:
        if function not in self._bodies:
            self._bodies[function] = _Body(function)
        return self._bodies[function]

    def _events_in(self, function: _Function, scope: Scope, steps: int = 0) -> tuple[_Event, ...]:
        """What a function does with tables, also through functions of your own."""
        if function not in self._events:
            self._events[function] = ()  # The answer while it is looked for: it may call itself.
            events = (
                event
                for call in ast.walk(function)
                if isinstance(call, ast.Call)
                for event in self._events_of(call, scope.file.scope_of(call), steps)
            )
            # One of each: functions that call each other often would double them at every step.
            self._events[function] = tuple(dict.fromkeys(events))
        return self._events[function]

    def _events_of(self, call: ast.Call, scope: Scope, steps: int) -> Iterator[_Event]:
        for statement in self.statements(call, scope):
            if statement.verb == "select":
                yield _Event("looks", statement.table, call)
            elif statement.verb == "insert":
                yield _Event("saves" if statement.saves_a_key else "inserts", statement.table, call)
        called = self._project.resolve(call.func, scope)
        if isinstance(called, Bound) and isinstance(called.node, _Function) and steps < _MAX_STEPS:
            for event in self._events_in(called.node, called.scope, steps + 1):
                yield event._replace(node=call)


def _is_in_a_loop(node: ast.AST, parents: Sequence[ast.AST]) -> bool:
    """Whether a function runs this line many times, also in a function that is made there."""
    inside = node
    for parent in parents:
        if isinstance(parent, _LOOPS) and inside in parent.body:
            return True
        if isinstance(parent, _LISTS) and inside is not parent.generators[0]:
            return True
        if isinstance(parent, _Function):
            return False
        inside = parent
    return False


def _outer_function(parents: Sequence[ast.AST]) -> _Function | None:
    """The function that all of this is in, when one is made in another."""
    return next((part for part in reversed(parents) if isinstance(part, _Function)), None)


def makes_an_effect(node: ast.AST) -> bool:
    """Whether this is ``ctx.effect(...)``."""
    return (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "effect"
    )


class _Reached(NamedTuple):
    """A place in a function, and what decides whether it is reached."""

    node: ast.AST
    parents: Mapping[ast.AST, ast.AST]
    # The place and all that it is in.
    around: set[ast.AST]

    def depends_on(self, condition: _Condition, words: _Words) -> bool:
        """Whether the place is on one side of a condition, or after one that leaves."""
        if condition in self.around:
            return words.nodes.isdisjoint(self.around)
        if isinstance(condition, ast.IfExp):
            return False
        leaves = any(
            side and isinstance(side[-1], _LEAVES) for side in (condition.body, condition.orelse)
        )
        return leaves and self._comes_after(condition)

    def _comes_after(self, first: ast.stmt) -> bool:
        """Whether a later statement of the same block leads to the place."""
        for name in ("body", "orelse", "finalbody"):
            block = getattr(self.parents[first], name, None)
            if isinstance(block, list) and first in block:
                return self._is_in(block[block.index(first) + 1 :])
        return False

    def _is_in(self, parts: Sequence[ast.AST]) -> bool:
        return any(part in self.around for part in parts)

    def is_after_a_new_row(self, insert: ast.Call) -> bool:
        """Whether a row that is there already is an error, which is caught before the place."""
        inside: ast.AST = insert
        while inside in self.parents:
            attempt = self.parents[inside]
            if (
                isinstance(attempt, _Attempt)
                and inside in attempt.body
                and self._needs_the_row(attempt, attempt.body[attempt.body.index(inside) :])
            ):
                return True
            inside = attempt
        return False

    def _needs_the_row(self, attempt: _Attempt, rest: Sequence[ast.stmt]) -> bool:
        """``rest`` is what runs only without the error, beginning with the INSERT."""
        if isinstance(attempt, ast.Try):
            catches = [part for part in attempt.handlers if part.type and _is_duplicate(part.type)]
            if not catches:
                return False
            leaves = all(isinstance(part.body[-1], _LEAVES) for part in catches)
            is_after = attempt not in self.around and _ends_before(attempt, self.node)
            if (leaves and is_after) or self._is_in(attempt.orelse):
                return True
        elif not any(_suppresses_a_duplicate(item.context_expr) for item in attempt.items):
            return False
        return self._is_in(rest)


def _suppresses_a_duplicate(node: ast.expr) -> bool:
    """Whether this is ``contextlib.suppress(UniqueViolation)``."""
    if not isinstance(node, ast.Call):
        return False
    name = getattr(node.func, "attr", None) or getattr(node.func, "id", None)
    return name == "suppress" and any(_is_duplicate(argument) for argument in node.args)


def _is_duplicate(node: ast.expr) -> bool:
    return bool(_DUPLICATE.search(ast.unparse(node)))


def _ends_before(first: ast.stmt, node: ast.AST) -> bool:
    return (first.end_lineno or first.lineno) < getattr(node, "lineno", 0)
