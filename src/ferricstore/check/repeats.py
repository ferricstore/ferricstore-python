"""What a second run of a handler would do twice: FLOW101, FLOW102 and FLOW103.

A worker can die after it charged a card and before the Flow moved on, and the handler then runs
again. All of this is advice, because the code does not show what the other system does with a
second call.
"""

from __future__ import annotations

import ast
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from typing import NamedTuple

from ferricstore.check.guards import Guards, Way, effect_around
from ferricstore.check.handlers import CallMade
from ferricstore.check.keys import Keys
from ferricstore.check.services import Service, Services
from ferricstore.check.source import Project, SourceFile
from ferricstore.check.sql import Statement

_DIES = "if the worker dies after this and before the Flow moves on, the handler runs again"


class Advice(NamedTuple):
    """One recommendation."""

    code: str
    file: SourceFile
    node: ast.AST
    state: str
    message: str
    why: str
    fix: str


@dataclass(eq=False)
class _Found:
    """A call that is not safe to repeat, with every state in which the handlers make it."""

    code: str
    made: CallMade
    about: Service | Statement | str
    in_loop: bool = False
    states: set[str] = field(default_factory=set)


@dataclass(frozen=True)
class WorkflowFacts:
    """What the graph of a workflow says about the keys that its handlers make."""

    # What each handler calls its context.
    contexts: Mapping[str, str]
    # The order of the states in the code.
    order: Callable[[str], tuple[int, int, str]]
    comes_again: Callable[[str], bool]
    has_partitions: bool


class Repeats:
    """Finds the calls of handlers that are not safe to repeat."""

    def __init__(self, project: Project, guards: Guards) -> None:
        """Take the files."""
        self._guards = guards
        self._keys = Keys(project)
        self._services = Services(project, self._keys)

    def find(self, calls: Iterator[CallMade], facts: WorkflowFacts) -> Iterator[Advice]:
        """Give one recommendation for each such call, however many states come there."""
        found: dict[tuple[str, ast.AST], _Found] = {}
        for made in calls:
            way = self._guards.way(made.node, made.scope, made.way)
            for code, about in self._problems(made, way):
                each = found.setdefault((code, made.node), _Found(code, made, about))
                each.states |= made.states
                each.in_loop |= way.in_loop
        writer = _Writer(facts, [each for each in found.values() if each.states])
        yield from writer.advice()

    def _problems(
        self, made: CallMade, way: Way
    ) -> Iterator[tuple[str, Service | Statement | str]]:
        if way.once:
            return
        changes = self._keys.what_changes(made.call, made.scope, made.context)
        if changes is not None:
            yield "FLOW102", changes
        if way.by_effect:
            return
        service = self._services.without_a_key(made.call, made.scope)
        if service is not None:
            yield "FLOW101", service
        for statement in self._guards.statements(made.call, made.scope):
            adds_a_row = statement.verb == "insert" and not statement.keeps_one_row
            table = statement.table if adds_a_row else None
            if statement.change is None and not adds_a_row:
                continue
            if not self._guards.is_once(made.node, made.scope, table):
                yield "FLOW103", statement
                return


class _Writer:
    """Writes the advice. A key that does not fit the place would do harm of its own."""

    def __init__(self, facts: WorkflowFacts, found: list[_Found]) -> None:
        self._facts = facts
        self._found = found

    def advice(self) -> Iterator[Advice]:
        for each in self._found:
            state = self._states(each)[0]
            if isinstance(each.about, Statement):
                texts = self._change(each, state, each.about)
            elif isinstance(each.about, Service):
                texts = self._call(each, state, each.about)
            else:
                texts = self._changing_key(each, state, each.about)
            message, why, fix = texts
            others = ", ".join(f'"{other}"' for other in self._states(each)[1:])
            yield Advice(
                each.code,
                each.made.scope.file,
                each.made.node,
                state,
                message + (f" (also in {others})" if others else ""),
                why,
                ". ".join([fix, *self._notes(each, state)]),
            )

    def _states(self, each: _Found) -> list[str]:
        return sorted(each.states, key=self._facts.order)

    def _key(self, each: _Found, state: str) -> str:
        context = each.made.context or self._facts.contexts.get(state, "ctx")
        partition = f"{{{context}.partition_key}}:" if self._facts.has_partitions else ""
        return f'f"{partition}{{{context}.id}}:{state}"'

    def _call(self, each: _Found, state: str, service: Service) -> tuple[str, str, str]:
        name = _name_of(each.made)
        key = self._key(each, state)
        effect = f'ctx.effect("{state}", ..., idempotency_key={key}, replay=...).call(...)'
        effect = effect.replace("ctx.", f"{each.made.context or 'ctx'}.", 1)
        why = f"{_DIES} and {service.again}"
        if effect_around(each.made.node, each.made.scope) is not None:
            return (
                f'"{state}" calls {name} again on a second run, also inside this "with"',
                '"with ctx.effect(...)" writes the call down, but does not skip it when it was '
                "made before",
                f"make the call with {effect}",
            )
        if service.takes is None:
            return (
                f'"{state}" calls {name}, which takes no idempotency key',
                why,
                f"make the call with {effect}. When nobody knows whether the first one went out, "
                "replay decides what is worse: twice or not at all",
            )
        fix = f"pass {service.takes.format(key)}"
        if service.takes.startswith("headers"):
            fix = (
                f"when the service knows such a key, {fix}. When it does not, make the call with "
                f"{effect}, where replay decides what to do when nobody knows whether the first "
                "one arrived"
            )
        return f'"{state}" calls {name} without an idempotency key', why, fix

    def _changing_key(self, each: _Found, state: str, changes: str) -> tuple[str, str, str]:
        return (
            f'"{state}" makes an idempotency key with {changes}, which is another one on each run',
            f"{_DIES} and sends another key, so the call counts as a new one",
            f"make the key of what stays the same: {self._key(each, state)}",
        )

    def _change(self, each: _Found, state: str, statement: Statement) -> tuple[str, str, str]:
        key = self._key(each, state)
        if statement.change is not None:
            return (
                f'"{state}" changes {statement.table} by an amount: {statement.change}',
                f"{_DIES} and changes it once more",
                f"in the same transaction, first INSERT the key {key} into a table where it is "
                "unique, with ON CONFLICT DO NOTHING, and make the change only when that added a "
                "row",
            )
        return (
            f'can "{state}" add a second row to {statement.table}? This INSERT has no conflict '
            "clause",
            f"{_DIES}: it adds the row again, or fails on every run when a unique constraint "
            "forbids that",
            f"save the key {key} with the row, in a column with a unique constraint, and add "
            "ON CONFLICT DO NOTHING",
        )

    def _notes(self, each: _Found, state: str) -> Iterator[str]:
        """What else the key has to say at this place."""
        if self._facts.comes_again(state):
            yield (
                f'A Flow can come to "{state}" again: add the number of the round to the key, '
                "counted in a value of the Flow, or the next round is taken for a repeat"
            )
        if each.in_loop:
            yield (
                "This runs in a loop: add what differs in each turn to the key, such as the id of "
                "the item, unless the loop only tries again"
            )
        calls = [other for other in self._found if other.code == each.code == "FLOW101"]
        if sum(state in other.states for other in calls) > 1:
            yield "This state makes more than one such call: give each a key of its own"
        if len(each.states) > 1:
            yield "More than one state comes here, and each state needs a key of its own"
        if each.made.context is None:
            yield "Make the key in the handler and hand it to this function"


def _name_of(made: CallMade) -> str:
    return f"{ast.unparse(made.call.func)}(...)"
