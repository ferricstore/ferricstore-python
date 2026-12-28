"""What a handler can do with its Flow: every state it may move it to, and every way it may end.

A handler is followed line by line with the state the Flow is in at that line, because
``ctx.step`` and ``ctx.advance`` move the Flow while the handler goes on. Functions of your own
that it calls are followed too. Both sides of an ``if`` count, whatever the condition says.
"""

from __future__ import annotations

import ast
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import NamedTuple, TypeVar

from ferricstore.check.callees import Callee, Callees
from ferricstore.check.flows import Handler, Workflow
from ferricstore.check.guards import STRAIGHT, Guards, Way, makes_an_effect
from ferricstore.check.source import (
    Bound,
    FunctionNode,
    Names,
    Outside,
    Parameter,
    Project,
    Scope,
    SourceFile,
    arguments,
    defaults,
    either,
    gets_self,
    has_a_time,
    has_open_arguments,
    is_standard,
    keyword,
    parameters,
    returned_values,
    root_name,
)

_OUTCOMES = {
    "transition": "transition",
    "complete": "completed",
    "fail": "failed",
    "retry": "retry",
    "release": "release",
}
# Calls of ``ctx.flow`` and ``ctx.client`` that move or end the Flow by hand.
_BY_HAND = ("cancel", "complete", "fail", "release", "retry", "rewind", "step", "transition")
# Functions that call the function they are given, in another thread.
_THREADS = frozenset(
    {
        "anyio.to_thread.run_sync",
        "asyncio.to_thread",
        "starlette.concurrency.run_in_threadpool",
    }
)
# States that stand for "the server moves this Flow now" and "nobody can tell".
_PARKED = "\0parked"
_SOMEWHERE = "\0somewhere"
_MAX_DEPTH = 25
# What holds outcomes and gives them back: ``{"paid": transition("ship")}[answer]``.
_CONTAINERS = (ast.Dict, ast.List, ast.Set, ast.Starred, ast.Tuple)
# An outcome that code got which cannot be read, and one that such code may give.
_UNREAD = "unread"
_UNKNOWN = "unknown"
_Item = TypeVar("_Item")


@dataclass(frozen=True)
class Outcome:
    """What a handler returns: a kind, and for a transition where it goes."""

    kind: str
    node: ast.AST | None = None
    file: SourceFile | None = None
    targets: Names | None = None
    waits: bool = False


_VALUE = Outcome("completed")
_Values = frozenset[Outcome]
_PLAIN: _Values = frozenset({_VALUE})


@dataclass(frozen=True)
class Edge:
    """A way from one state to another, and the code that opens it."""

    source: str
    target: str
    by: str
    node: ast.AST
    file: SourceFile
    sure: bool = True
    waits: bool = False


class Place(NamedTuple):
    """A piece of code, and the state in which the Flow comes there."""

    state: str
    node: ast.AST
    file: SourceFile


class Dropped(NamedTuple):
    """An outcome that nothing returns. It is not sure when the function returns another one."""

    place: Place
    outcome: Outcome
    sure: bool


@dataclass(eq=False)
class CallMade:
    """A call that a handler makes, and what is known of the way there."""

    # As it is made: ``post(url)`` for ``asyncio.to_thread(post, url)``.
    call: ast.Call
    # As it is written.
    node: ast.expr
    scope: Scope
    # What this function calls the handler's context. ``None`` when it does not have it.
    context: str | None
    way: Way
    states: set[str]


@dataclass
class Reading:
    """What the handlers of a workflow do."""

    edges: list[Edge] = field(default_factory=list)
    ends: dict[str, set[str]] = field(default_factory=dict)
    # States whose handler raises, or lets other code move the Flow.
    raises: set[str] = field(default_factory=set)
    by_hand: set[str] = field(default_factory=set)
    # Targets, and outcomes, that cannot be read.
    computed: list[Place] = field(default_factory=list)
    unread: list[Place] = field(default_factory=list)
    # Outcomes that are made and thrown away.
    dropped: list[Dropped] = field(default_factory=list)
    calls: dict[tuple[ast.expr, Way], CallMade] = field(default_factory=dict)
    # What each handler calls its context.
    contexts: dict[str, str] = field(default_factory=dict)


def read_handlers(project: Project, workflow: Workflow, guards: Guards) -> Reading:
    """Follow every handler of a workflow."""
    reading = Reading()
    for handler in workflow.handlers.values():
        if handler.function is None:
            reading.unread.append(Place(handler.state, handler.node, handler.file))
        else:
            _Reader(project, reading, guards, handler).read(handler.function)
            _wrapped(project, handler, reading)
    return reading


def _wrapped(project: Project, handler: Handler, reading: Reading) -> None:
    """Note what a decorator can do to the outcome of a handler."""
    for wrapper in handler.wrappers:
        maker = project.resolve(_called(wrapper), handler.scope)
        if is_standard(maker):
            continue
        # It may leave the outcome out, and then the Flow completes.
        reading.raises.add(handler.state)
        if isinstance(maker, Bound) and any(
            isinstance(node, ast.Call) and _outcome_kind(project, node, maker.scope)
            for node in ast.walk(maker.node)
        ):
            reading.unread.append(Place(handler.state, wrapper, handler.file))


@dataclass(frozen=True)
class _Point:
    """The states the Flow may be in at a line, and the outcomes that variables hold there."""

    states: frozenset[str]
    values: tuple[tuple[str, _Values], ...] = ()

    def moved(self, states: Iterable[str]) -> _Point:
        return _Point(frozenset(states), self.values)

    def with_value(self, name: str, value: _Values) -> _Point:
        others = tuple(item for item in self.values if item[0] != name)
        return _Point(self.states, tuple(sorted((*others, (name, value)), key=lambda i: i[0])))


def _join(points: Iterable[_Point | None]) -> _Point | None:
    """Where the code can be when several ways come together. ``None`` when none does."""
    reached = [point for point in points if point is not None]
    if not reached:
        return None
    values: dict[str, _Values] = {}
    for point in reached:
        for name, value in point.values:
            values[name] = values.get(name, frozenset()) | value
    states = frozenset(state for point in reached for state in point.states)
    return _Point(states, tuple(sorted(values.items(), key=lambda item: item[0])))


_Returns = list[tuple[_Point, _Values]]
_Given = tuple[tuple[str, Names], ...]


class _Call(NamedTuple):
    """A function that is followed, the states in which it is called, and its texts."""

    function: FunctionNode
    states: frozenset[str]
    given: _Given


class _Key(NamedTuple):
    """All that decides what a function does."""

    call: _Call
    context: str | None
    way: Way


@dataclass
class _Loop:
    """The points at which the lines in a loop leave it, or start its next round."""

    breaks: list[_Point] = field(default_factory=list)
    continues: list[_Point] = field(default_factory=list)


@dataclass
class _Frame:
    """One function that is being followed."""

    scope: Scope
    context: str | None
    # The texts that this call gives for parameters.
    given: _Given = ()
    way: Way = STRAIGHT
    returns: _Returns = field(default_factory=list)
    loops: list[_Loop] = field(default_factory=list)
    # For each ``try`` around the line: every point at which its body may raise.
    tries: list[list[_Point]] = field(default_factory=list)


class _Reader:
    """Follows one handler, and notes what it does."""

    def __init__(
        self, project: Project, reading: Reading, guards: Guards, handler: Handler
    ) -> None:
        self._project = project
        self._handler = handler
        self._reading = reading
        self._guards = guards
        self._callees = Callees(project)
        self._active: list[_Call] = []
        # The active functions that something in them comes back to.
        self._comes_back: set[_Call] = set()
        # The functions without an end that wait for one of those.
        self._open: list[_Key] = []
        self._known: dict[_Key, _Returns] = {}
        self._made_at: dict[object, _Values] = {}

    def read(self, function: FunctionNode) -> None:
        """Follow the handler, whose function this is."""
        handler = self._handler
        names = parameters(function)
        is_method = isinstance(handler.scope.node, ast.ClassDef)
        context = names[int(is_method)] if len(names) > int(is_method) else None
        if context is not None:
            self._reading.contexts[handler.state] = context
        start = _Point(frozenset({handler.state}))
        for point, values in self._function(function, handler.scope, context, start):
            for state in sorted(point.states - {_PARKED, _SOMEWHERE}):
                for outcome in sorted(values, key=_position):
                    self._outcome(state, outcome)

    def _outcome(self, state: str, outcome: Outcome) -> None:
        if outcome.node is None or outcome.file is None:
            self._reading.ends.setdefault(state, set()).add(outcome.kind)
        elif outcome.kind in (_UNREAD, _UNKNOWN):
            _add(self._reading.unread, Place(state, outcome.node, outcome.file))
        elif outcome.kind != "transition":
            self._reading.ends.setdefault(state, set()).add(outcome.kind)
        elif outcome.targets is None:
            _add(self._reading.computed, Place(state, outcome.node, outcome.file))
        else:
            self._edges(
                [state], outcome.targets, "transition", outcome.node, outcome.file, outcome.waits
            )

    def _edges(
        self,
        sources: Iterable[str],
        targets: Names,
        by: str,
        node: ast.AST,
        file: SourceFile,
        waits: bool = False,
    ) -> None:
        for source in sorted(set(sources) - {_PARKED, _SOMEWHERE}):
            for target in targets.values:
                edge = Edge(source, target, by, node, file, targets.sure, waits)
                _add(self._reading.edges, edge)

    # Functions

    def _function(
        self,
        function: FunctionNode,
        scope: Scope,
        context: str | None,
        start: _Point,
        given: _Given = (),
        way: Way = STRAIGHT,
    ) -> _Returns:
        """Follow a function, and tell where it returns and with what."""
        call = _Call(function, start.states, given)
        key = _Key(call, context, way)
        if key in self._known:
            return self._known[key]
        begin = self._begin(call)
        if begin is not None:
            self._comes_back.add(begin)
            return []  # It calls itself: that adds nothing new.
        if len(self._active) > _MAX_DEPTH:
            return self._too_deep(start)
        self._active.append(call)
        frame = _Frame(self._project.inner_scope(function, scope), context, given, way)
        point = _Point(start.states)
        if isinstance(function, ast.Lambda):
            frame.returns.extend(self._ways(function.body, point, frame))
        else:
            end = self._block(function.body, point, frame)
            if end is not None:
                frame.returns.append((end, _PLAIN))
        self._active.pop()
        returns = list(dict.fromkeys(frame.returns))
        self._known[key] = self._settled(key, returns, frame.scope.file)
        return self._known[key]

    def _begin(self, call: _Call) -> _Call | None:
        """The active call that this one comes back to.

        It is one that is the same, or the first one when a function gives itself another text
        each time: ``send(ctx, text + "x")``.
        """
        if call in self._active:
            return call
        if len(self._active) <= _MAX_DEPTH:
            return None
        times = Counter(active.function for active in self._active)
        return next((active for active in self._active if times[active.function] > 2), None)

    def _too_deep(self, start: _Point) -> _Returns:
        """What is known of a function that is not followed.

        The place to tell is the handler, so that it is no new way each time.
        """
        unread = Outcome(_UNREAD, self._handler.node, self._handler.file)
        return [(_Point(start.states), frozenset({unread}))]

    def _settled(self, key: _Key, returns: _Returns, file: SourceFile) -> _Returns:
        """What a function returns, when it may be one that has no end."""
        is_around = key.call in self._comes_back
        self._comes_back.discard(key.call)
        if self._comes_back:
            # It comes back to a function around it, and only that one can tell. Until then it is
            # known to have no end, so that it is followed once.
            if not returns:
                self._open.append(key)
            return returns
        for each in self._open:
            self._known.pop(each, None)
        self._open.clear()
        if not returns and is_around:
            # No code runs in a circle for ever: another function, in no file here, is what runs.
            unread = Outcome(_UNREAD, key.call.function, file)
            return [(_Point(key.call.states), frozenset({unread}))]
        return returns

    # Statements

    def _block(
        self, statements: Sequence[ast.stmt], point: _Point | None, frame: _Frame
    ) -> _Point | None:
        for index, statement in enumerate(statements):
            if point is None:
                return None
            _may_fail(point, frame)
            if isinstance(statement, (ast.With, ast.AsyncWith)) and (
                statements[index + 1 :] or self._leaves_errors_out(statement, frame)
            ):
                point = self._with(statement, point, frame)
            else:
                point = self._statement(statement, point, frame)
        return point

    def _statement(self, node: ast.stmt, point: _Point, frame: _Frame) -> _Point | None:
        if isinstance(node, ast.Return):
            if node.value is None:
                frame.returns.append((point, _PLAIN))
            else:
                frame.returns.extend(self._ways(node.value, point, frame))
            return None
        if isinstance(node, ast.Raise):
            point = self._parts(node, point, frame)
            self._reading.raises |= point.states
            return None
        if isinstance(node, ast.Expr):
            return self._unused(node.value, point, frame)
        if isinstance(node, ast.If):
            point = self._value(node.test, point, frame)[0]
            sides = (node.body, node.orelse)
            return _join([self._block(side, point, frame) for side in sides])
        if isinstance(node, (ast.For, ast.AsyncFor, ast.While)):
            return self._loop(node, point, frame)
        if isinstance(node, (ast.Break, ast.Continue)):
            loop = frame.loops[-1]
            (loop.breaks if isinstance(node, ast.Break) else loop.continues).append(point)
            return None
        if isinstance(node, (ast.With, ast.AsyncWith)):
            for item in node.items:
                point = self._value(item.context_expr, point, frame)[0]
            return self._block(node.body, point, frame)
        if isinstance(node, ast.Match):
            point = self._value(node.subject, point, frame)[0]
            ways = [self._block(case.body, point, frame) for case in node.cases]
            last = node.cases[-1]
            takes_the_rest = (
                isinstance(last.pattern, ast.MatchAs)
                and last.pattern.pattern is None
                and last.guard is None
            )
            return _join([None if takes_the_rest else point, *ways])
        if hasattr(node, "handlers"):  # ``try``, and ``try`` with ``except*``.
            return self._try(node, point, frame)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            return point
        return self._assign(node, point, frame)

    def _leaves_errors_out(self, node: ast.With | ast.AsyncWith, frame: _Frame) -> bool:
        """Whether it is ``with suppress(Empty):``, which goes on after an error."""
        makers = [self._project.resolve(_called(i.context_expr), frame.scope) for i in node.items]
        return any(isinstance(m, Outside) and m.name == "contextlib.suppress" for m in makers)

    def _with(self, node: ast.With | ast.AsyncWith, point: _Point, frame: _Frame) -> _Point | None:
        """A ``with`` that goes on after an error, or has code after it.

        When it never ends, that code is for an error.
        """
        anywhere = [point]
        frame.tries.append(anywhere)
        end = self._statement(node, point, frame)
        frame.tries.pop()
        return end or _join(anywhere)

    def _assign(self, node: ast.stmt, point: _Point, frame: _Frame) -> _Point:
        value = getattr(node, "value", None)
        if isinstance(node, (ast.Assign, ast.AnnAssign)) and isinstance(value, ast.expr):
            point, values = self._value(value, point, frame)
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for target in targets:
                point = self._given_to(target, value, values, point, frame)
            return point
        return self._parts(node, point, frame)

    def _given_to(
        self, target: ast.expr, value: ast.expr, values: _Values, point: _Point, frame: _Frame
    ) -> _Point:
        """What each name gets in ``next_, order = decide(ctx.payload), ctx.payload``."""
        if isinstance(target, ast.Name):
            return point.with_value(target.id, values)
        if not isinstance(target, (ast.List, ast.Tuple)):
            return point
        parts = self._listed(value, frame)
        if parts is not None and len(parts) == len(target.elts):
            for name, part in zip(target.elts, parts, strict=True):
                held = self._value(part, point, frame)[1]
                point = self._given_to(name, part, held, point, frame)
            return point
        return self._part_of(target, value, values, point, frame)

    def _part_of(
        self, target: ast.expr, value: ast.expr, values: _Values, point: _Point, frame: _Frame
    ) -> _Point:
        """The same when nobody can tell which part of an answer it is."""
        part = Outcome(_UNKNOWN, value, frame.scope.file)
        held = frozenset({part}) if values - _PLAIN else _PLAIN
        for name in ast.walk(target):
            if isinstance(name, ast.Name) and isinstance(name.ctx, ast.Store):
                point = point.with_value(name.id, held)
        return point

    def _listed(self, node: ast.expr, frame: _Frame) -> list[ast.expr] | None:
        """What is in a list, also in ``await asyncio.gather(charge(order), load(order))``."""
        node = node.value if isinstance(node, ast.Await) else node
        parts = node.elts if isinstance(node, (ast.List, ast.Tuple)) else None
        if isinstance(node, ast.Call):
            maker = self._project.resolve(node.func, frame.scope)
            is_all = isinstance(maker, Outside) and maker.name == "asyncio.gather"
            parts = node.args if is_all else None
        is_whole = parts is not None and not any(isinstance(part, ast.Starred) for part in parts)
        return parts if is_whole else None

    def _loop(
        self, node: ast.For | ast.AsyncFor | ast.While, point: _Point, frame: _Frame
    ) -> _Point | None:
        head = node.test if isinstance(node, ast.While) else node.iter
        endless = isinstance(node, ast.While) and _is_true(node.test)
        point, values = self._value(head, point, frame)
        if not isinstance(node, ast.While):
            point = self._part_of(node.target, node.iter, values, point, frame)
        while True:
            loop = _Loop()
            frame.loops.append(loop)
            end = self._block(node.body, point, frame)
            frame.loops.pop()
            again = _join([point, end, *loop.continues]) or point
            if again == point:
                break
            point = again
        finished = None if endless else self._block(node.orelse, point, frame)
        return _join([finished, *loop.breaks])

    def _try(self, node: ast.stmt, point: _Point, frame: _Frame) -> _Point | None:
        body: list[_Point] = [point]
        before = len(frame.returns)
        frame.tries.append(body)
        end = self._block(getattr(node, "body", []), point, frame)
        frame.tries.pop()
        anywhere = _join(body)
        ends = [self._block(getattr(node, "orelse", []), end, frame)]
        ends += [
            self._block(handler.body, anywhere, frame) for handler in getattr(node, "handlers", [])
        ]
        last = getattr(node, "finalbody", [])
        after = _join(ends)
        if not last:
            return after
        made = len(frame.returns)
        finished = self._block(last, after or anywhere, frame)
        if finished is None:
            # A ``return`` in ``finally`` counts, and not the ones before it.
            del frame.returns[before:made]
        return finished if after is not None else None

    # Expressions

    def _unused(self, node: ast.expr, point: _Point, frame: _Frame) -> _Point:
        """An expression on a line of its own: an outcome in it is lost."""
        after, values = self._value(node, point, frame)
        call = node.value if isinstance(node, ast.Await) else node
        if isinstance(call, ast.Call):
            is_direct = _outcome_kind(self._project, call, frame.scope) is not None
            if not is_direct and self._own(call, frame) is None:
                return after
            for outcome in sorted(values, key=_position):
                if _is_made(outcome) and (is_direct or outcome.kind != "completed"):
                    self._drop(call, outcome, point, frame)
                    break
        return after

    def _drop(self, call: ast.Call, outcome: Outcome, point: _Point, frame: _Frame) -> None:
        states = sorted(point.states - {_PARKED, _SOMEWHERE})
        if states and not any(drop.place.node is call for drop in self._reading.dropped):
            function = frame.scope.node
            answers_later = isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)) and any(
                answer.lineno > call.lineno for answer in returned_values(function)
            )
            place = Place(states[0], call, frame.scope.file)
            sure = outcome.node is call or not answers_later
            self._reading.dropped.append(Dropped(place, outcome, sure))

    def _value(self, node: ast.expr, point: _Point, frame: _Frame) -> tuple[_Point, _Values]:
        """Follow an expression, and tell every outcome it may be."""
        ways = self._ways(node, point, frame)
        values = frozenset(value for _point, found in ways for value in found)
        return _join([way[0] for way in ways]) or point, values

    def _ways(self, node: ast.expr, point: _Point, frame: _Frame) -> _Returns:
        """Follow an expression, and tell which outcome belongs to which state of the Flow."""
        if isinstance(node, (ast.Lambda, ast.Constant)):
            return [(point, _PLAIN)]
        if isinstance(node, ast.Await):
            return self._ways(node.value, point, frame)
        if isinstance(node, ast.NamedExpr):
            ways = self._ways(node.value, point, frame)
            return [(end.with_value(node.target.id, values), values) for end, values in ways]
        if isinstance(node, ast.IfExp):
            point = self._value(node.test, point, frame)[0]
            return [
                way for side in (node.body, node.orelse) for way in self._ways(side, point, frame)
            ]
        if isinstance(node, ast.BoolOp):
            return self._either(node, point, frame)
        if isinstance(node, ast.Name):
            return [(point, self._variable(node, point, frame))]
        if isinstance(node, ast.Call):
            return self._call(node, point, frame)
        if isinstance(node, _CONTAINERS):
            held: _Values = frozenset()
            for part in ast.iter_child_nodes(node):
                if isinstance(part, ast.expr):
                    point, values = self._value(part, point, frame)
                    held |= _outcomes_in(values)
            return [(point, held or _PLAIN)]
        if isinstance(node, ast.Subscript):
            point, held = self._value(node.value, point, frame)
            point, values = self._value(node.slice, point, frame)
            held = self._entries(node, frame) or held
            return [(point, (held | _outcomes_in(values)) - _PLAIN or _PLAIN)]
        if isinstance(node, ast.Attribute):
            point, values = self._value(node.value, point, frame)
            unclear = frozenset(value for value in values if value.kind in (_UNREAD, _UNKNOWN))
            return [(point, self._made_before(node, frame.scope) or unclear or _PLAIN)]
        return [(self._parts(node, point, frame), _PLAIN)]

    def _either(self, node: ast.BoolOp, point: _Point, frame: _Frame) -> _Returns:
        """``a or b``: an outcome counts as true, so ``b`` matters only when ``a`` is none."""
        is_or = isinstance(node.op, ast.Or)
        done: _Returns = []
        going = [point]
        for index, part in enumerate(node.values):
            ways = [way for start in going for way in self._ways(part, start, frame)]
            if index == len(node.values) - 1:
                return done + ways
            ways = list(dict.fromkeys(ways))
            going = []
            for end, values in ways:
                made = frozenset(value for value in values if _is_made(value))
                unknown = frozenset(v for v in values if v.kind in (_UNREAD, _UNKNOWN))
                stays, goes_on = made | unknown, values - made
                if not is_or:
                    # What counts as false is a value.
                    stays, goes_on = _PLAIN if values - made else frozenset(), values
                if stays:
                    done.append((end, stays))
                may_be_none = is_or and self._may_be_none(part, frame.scope)
                if (goes_on or may_be_none) and end not in going:
                    going.append(end)
        return done

    def _may_be_none(self, node: ast.expr, scope: Scope) -> bool:
        """Whether this is ``NEXT.get(kind)``, or a name for it: the table may not have it."""
        assigned = self._project.assigned(node, scope)
        value, where = assigned or (node, scope)
        return (
            isinstance(value, ast.Call)
            and len(value.args) == 1
            and self._project.entries(value, where) is not None
        )

    def _variable(self, node: ast.Name, point: _Point, frame: _Frame) -> _Values:
        for name, values in point.values:
            if name == node.id:
                return values
        return self._made_before(node, frame.scope) or _PLAIN

    def _made_before(self, node: ast.expr, scope: Scope) -> _Values:
        """The outcomes in code that runs before the handler: ``DONE = complete()``.

        Each question is asked once. In a circle the answer is none, so that the others decide.
        """
        key = self._project.identity(node, scope)
        if key not in self._made_at:
            self._made_at[key] = frozenset()
            self._made_at[key] = self._read_made(node, scope)
        return self._made_at[key]

    def _read_made(self, node: ast.expr, scope: Scope) -> _Values:
        found = self._project.resolve(node, scope)
        if found is None:
            origins = self._project.origins(node, scope)
            return frozenset().union(*(self._made_before(*each) for each in origins))
        if isinstance(found, Outside):
            is_known = self._callees.is_known(found)
            return frozenset() if is_known else frozenset({Outcome(_UNKNOWN, node, scope.file)})
        value, where = found
        if isinstance(value, ast.Call):
            made = self._made(value, where)
            if made is None and self._callees.is_plain(value, where, ()):
                return frozenset()
            return frozenset({made or Outcome(_UNKNOWN, value, where.file)})
        if not isinstance(value, _CONTAINERS):
            return frozenset()
        parts = [part for part in ast.iter_child_nodes(value) if isinstance(part, ast.expr)]
        inside = (self._made_before(part, where) for part in parts)
        return frozenset(outcome for held in inside for outcome in _outcomes_in(held))

    def _entries(self, node: ast.Subscript | ast.Call, frame: _Frame) -> _Values:
        """What ``NEXT[kind]`` and ``NEXT.get(kind, SHIP)`` give, when the table is written out."""
        found = self._project.entries(node, frame.scope) or []
        values = [self._made_before(value, scope) or _PLAIN for value, scope in found]
        return frozenset(value for held in values for value in held)

    def _parts(self, node: ast.AST, point: _Point, frame: _Frame) -> _Point:
        """Follow the calls in a node, whatever it is."""
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.expr):
                point = self._value(child, point, frame)[0]
            elif not isinstance(child, ast.stmt):
                point = self._parts(child, point, frame)
        return point

    # Calls

    def _arguments(
        self, call: ast.Call, point: _Point, frame: _Frame
    ) -> tuple[_Point, list[Outcome]]:
        """Follow the arguments of a call, and tell the outcomes among them."""
        parts = [*call.args, *(item.value for item in call.keywords)]
        if isinstance(call.func, ast.Attribute):
            parts.insert(0, call.func.value)
        given: list[Outcome] = []
        for part in parts:
            point, values = self._value(part, point, frame)
            given += _outcomes_in(values)
        return point, given

    def _call(
        self, node: ast.Call, point: _Point, frame: _Frame, written: ast.expr | None = None
    ) -> _Returns:
        call = self._in_a_thread(node, frame) or node
        point, given = self._arguments(call, point, frame)
        self._note(call, written or node, point, frame)
        _may_fail(point, frame)
        outcome = self._made(call, frame.scope, frame)
        if outcome is not None:
            return [(point, frozenset({outcome}))]
        entries = self._entries(call, frame)
        if entries:
            return [(point, entries)]
        if given:
            return self._call_with_outcomes(call, point, frame, given)
        if frame.context is not None and root_name(call.func) == frame.context:
            return [(self._context_call(call, point, frame), _PLAIN)]
        callees = self._callees.of(call.func, frame.scope)
        followed = self._own_function(call, point, frame) if callees is None else None
        if followed is not None:
            return followed
        if callees:
            return [way for callee in callees for way in self._callee(callee, call, point, frame)]
        if _passes(call, frame.context) and not self._is_known_to_be_harmless(call, frame):
            # It may return an outcome, or move the Flow.
            self._reading.by_hand |= point.states
            return [(point, frozenset({Outcome(_UNREAD, node, frame.scope.file)}))]
        contexts = {*self._reading.contexts.values(), frame.context} - {None}
        if self._callees.is_plain(call, frame.scope, {name for name in contexts if name}):
            return [(point, _PLAIN)]
        return [(point, frozenset({Outcome(_UNKNOWN, node, frame.scope.file)}))]

    def _callee(self, callee: Callee, call: ast.Call, point: _Point, frame: _Frame) -> _Returns:
        """Follow one of the functions that a call may be for."""
        args, keywords = [*callee.args, *call.args], [*callee.keywords, *call.keywords]
        made = ast.copy_location(ast.Call(callee.node, args, keywords), call)
        kind = _outcome_kind(self._project, made, callee.scope)
        if kind is not None:
            targets = None
            if kind == "transition":
                target = args[0] if args else keyword(made, "to_state")
                is_whole = not call.args and not call.keywords
                targets = (
                    self._project.names(target, callee.scope)
                    if is_whole
                    else self._names(target, frame)
                )
            waits = has_open_arguments(made) or has_a_time(made)
            outcome = Outcome(kind, call, frame.scope.file, targets, waits)
            return [(point, frozenset({outcome}))]
        own = self._project.function(made, callee.scope)
        if own is not None:
            return self._follow(own, made, point, frame, written=call)
        if _passes(call, frame.context):
            self._reading.by_hand |= point.states
        return [(point, frozenset({Outcome(_UNREAD, call, frame.scope.file)}))]

    def _note(self, call: ast.Call, node: ast.expr, point: _Point, frame: _Frame) -> None:
        made = CallMade(call, node, frame.scope, frame.context, frame.way, set())
        states = point.states - {_PARKED, _SOMEWHERE}
        self._reading.calls.setdefault((node, frame.way), made).states.update(states)

    def _in_a_thread(self, call: ast.Call, frame: _Frame) -> ast.Call | None:
        """``pay(ctx)`` for ``asyncio.to_thread(pay, ctx)``."""
        is_method = isinstance(call.func, ast.Attribute) and call.func.attr == "run_in_executor"
        first = 1 if is_method else 0
        if len(call.args) <= first:
            return None
        if not is_method:
            found = self._project.resolve(call.func, frame.scope)
            if not isinstance(found, Outside) or found.name not in _THREADS:
                return None
        return _call_of(call.args[first], call.args[first + 1 :], call.keywords)

    def _call_with_outcomes(
        self, call: ast.Call, point: _Point, frame: _Frame, given: Sequence[Outcome]
    ) -> _Returns:
        """``audit(transition("ship"))``: it may give the outcome back, or keep it."""
        unread = Outcome(_UNREAD, call, frame.scope.file)
        made = [outcome.node for outcome in given if _is_made(outcome)]
        if any(node is part for node in made for part in ast.walk(call)):
            for state in sorted(point.states - {_PARKED, _SOMEWHERE}):
                _add(self._reading.unread, Place(state, call, frame.scope.file))
        ways = self._own_function(call, point, frame) or [(point, _PLAIN)]
        return [
            (end, (values - _PLAIN) | {unread} if values & _PLAIN else values)
            for end, values in ways
        ]

    def _is_known_to_be_harmless(self, call: ast.Call, frame: _Frame) -> bool:
        return is_standard(self._project.resolve(call.func, frame.scope))

    def _names(self, node: ast.expr | None, frame: _Frame) -> Names | None:
        """The texts an expression may be. A parameter is what this call gives for it."""
        if isinstance(node, ast.IfExp):
            return either([self._names(part, frame) for part in (node.body, node.orelse)])
        if isinstance(node, ast.Name):
            bound = frame.scope.names.get(node.id, ())
            if len(bound) == 1 and isinstance(bound[0][1], Parameter):
                return dict(frame.given).get(node.id)
        return self._project.names(node, frame.scope)

    def _made(self, call: ast.Call, scope: Scope, frame: _Frame | None = None) -> Outcome | None:
        """The outcome that a call of ``transition``, ``complete`` or another one makes."""
        kind = _outcome_kind(self._project, call, scope)
        if kind is None:
            return None
        if kind != "transition":
            return Outcome(kind, call, scope.file)
        target = call.args[0] if call.args else keyword(call, "to_state")
        waits = has_open_arguments(call) or has_a_time(call)
        targets = self._names(target, frame) if frame else self._project.names(target, scope)
        return Outcome(kind, call, scope.file, targets, waits)

    def _own_function(self, call: ast.Call, point: _Point, frame: _Frame) -> _Returns | None:
        """Follow a function that is among the files. ``None`` when it is not."""
        found = self._own(call, frame)
        return None if found is None else self._follow(found, call, point, frame)

    def _follow(
        self,
        found: tuple[FunctionNode, Scope],
        call: ast.Call,
        point: _Point,
        frame: _Frame,
        written: ast.Call | None = None,
    ) -> _Returns:
        """Follow a function for a call, which is ``written`` in another way in the code."""
        function, scope = found
        given = arguments(call, function, gets_self(function, scope))
        # A function in the handler sees the handler's own ``ctx``.
        context = frame.context if scope is frame.scope else None
        for name, value in given.items():
            if _is_name(value, frame.context):
                context = name
        texts = {name: self._names(value, frame) for name, value in given.items()}
        for name, value in defaults(call, function).items():
            texts.setdefault(name, self._project.names(value, scope))
        told = tuple(sorted((name, text) for name, text in texts.items() if text is not None))
        if any(
            not is_standard(self._project.resolve(_called(decorator), scope))
            for decorator in getattr(function, "decorator_list", ())
        ):
            self._reading.raises |= point.states  # Its decorator may leave the outcome out.
        way = self._guards.way(written or call, frame.scope, frame.way)
        if any(makes_an_effect(node) for node in getattr(function, "decorator_list", ())):
            way = way._replace(by_effect=True)
        ways = self._function(function, scope, context, point, told, way)
        return [(_Point(end.states, point.values), values) for end, values in ways]

    def _own(self, call: ast.Call, frame: _Frame) -> tuple[FunctionNode, Scope] | None:
        """The function of your own that a call is for."""
        found = self._project.resolve(call.func, frame.scope)
        if isinstance(found, Bound) and isinstance(
            found.node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)
        ):
            return found.node, found.scope
        return None

    def _context_call(self, call: ast.Call, point: _Point, frame: _Frame) -> _Point:
        method = call.func.attr if isinstance(call.func, ast.Attribute) else ""
        is_direct = isinstance(call.func, ast.Attribute) and isinstance(call.func.value, ast.Name)
        if is_direct and method in ("step", "advance"):
            return self._step(call, point, frame)
        if method == "spawn_children" and _says_none(keyword(call, "wait")):
            return point
        if method in ("wait_for_children", "spawn_children"):
            return self._children(call, point, frame)
        if _goes_through_client(call.func) and method.startswith(_BY_HAND):
            self._reading.by_hand |= point.states
        return point

    def _step(self, call: ast.Call, point: _Point, frame: _Frame) -> _Point:
        file = frame.scope.file
        self._run(keyword(call, "run"), point, frame)
        targets = self._names(keyword(call, "to_state"), frame)
        if targets is None:
            self._unknown_target(call, point, file)
            return point.moved({_SOMEWHERE})
        self._edges(point.states, targets, "step", call, file)
        return point.moved(targets.values)

    def _run(self, run: ast.expr | None, point: _Point, frame: _Frame) -> None:
        """Follow what ``ctx.step`` runs, for its calls only: what it returns is a value."""
        if run is None:
            return
        call = _call_of(run, [], [])
        if isinstance(run, ast.Call):
            maker = self._project.resolve(run.func, frame.scope)
            if not isinstance(maker, Outside) or maker.name != "functools.partial" or not run.args:
                return
            call = _call_of(run.args[0], run.args[1:], run.keywords)
        whole, self._reading = self._reading, Reading(calls=self._reading.calls)
        way = self._guards.way(run, frame.scope, frame.way)._replace(in_step=True)
        inner = _Frame(frame.scope, frame.context, frame.given, way)
        self._call(call, point, inner, written=run)
        self._reading = whole

    def _children(self, call: ast.Call, point: _Point, frame: _Frame) -> _Point:
        file = frame.scope.file
        waiting = self._names(keyword(call, "wait_state"), frame)
        if waiting is None:
            self._unknown_target(call, point, file)
            return point.moved({_PARKED})
        self._edges(point.states, waiting, "wait", call, file)
        for name in ("success", "failure") if self._can_fail(call, frame) else ("success",):
            targets = self._names(keyword(call, name), frame)
            if targets is None:
                self._unknown_target(call, point, file)
            else:
                self._edges(waiting.values, targets, "children", call, file)
        return point.moved({_PARKED})

    def _can_fail(self, call: ast.Call, frame: _Frame) -> bool:
        """Whether children that failed can send their parent to the state ``failure``."""
        failed = self._names(keyword(call, "on_child_failed"), frame)
        if failed is None or failed.values != ("ignore",):
            return True
        wait = keyword(call, "wait")
        names = self._names(wait, frame)
        # With "any" it goes there when not one of them went well.
        return wait is not None and (names is None or names.values != ("all",))

    def _unknown_target(self, call: ast.Call, point: _Point, file: SourceFile) -> None:
        for state in sorted(point.states - {_PARKED, _SOMEWHERE}):
            _add(self._reading.computed, Place(state, call, file))


def _call_of(
    function: ast.expr, arguments: list[ast.expr], keywords: list[ast.keyword]
) -> ast.Call:
    """The call that other code makes with a function that it is given."""
    return ast.copy_location(ast.Call(function, arguments, keywords), function)


def _may_fail(point: _Point, frame: _Frame) -> None:
    """The next thing the code does may raise, and then an ``except`` goes on from here."""
    for body in frame.tries:
        if body[-1:] != [point]:
            body.append(point)


def _outcome_kind(project: Project, call: ast.Call, scope: Scope) -> str | None:
    """``transition`` for a call of the SDK's ``transition``, and so on for the others."""
    name = project.sdk_name(call.func, scope)
    return _OUTCOMES.get(name.lower()) if name is not None else None


def _add(items: list[_Item], item: _Item) -> None:
    if item not in items:
        items.append(item)


def _position(outcome: Outcome) -> tuple[int, int, str]:
    node = outcome.node
    return getattr(node, "lineno", 0), getattr(node, "col_offset", 0), outcome.kind


def _is_made(outcome: Outcome) -> bool:
    """Whether ``transition``, ``complete`` or another one made this, and not a plain value."""
    return outcome.node is not None and outcome.kind not in (_UNREAD, _UNKNOWN)


def _outcomes_in(values: _Values) -> _Values:
    """The outcomes among some values. What may be one, or not, is taken for a value."""
    return frozenset(value for value in values if value.kind != _UNKNOWN) - _PLAIN


def _is_true(node: ast.expr) -> bool:
    return isinstance(node, ast.Constant) and bool(node.value)


def _says_none(node: ast.expr | None) -> bool:
    return isinstance(node, ast.Constant) and node.value == "none"


def _is_name(node: ast.expr, name: str | None) -> bool:
    return isinstance(node, ast.Name) and node.id == name


def _passes(call: ast.Call, name: str | None) -> bool:
    values = [*call.args, *(item.value for item in call.keywords)]
    return any(_is_name(value, name) for value in values)


def _goes_through_client(node: ast.expr) -> bool:
    """Whether this is a method of ``ctx.flow`` or ``ctx.client``."""
    owner = node.value if isinstance(node, ast.Attribute) else node
    return isinstance(owner, ast.Attribute) and owner.attr in ("flow", "client")


def _called(decorator: ast.expr) -> ast.expr:
    """``limit`` for ``@limit`` and for ``@limit(3)``."""
    return decorator.func if isinstance(decorator, ast.Call) else decorator
