"""The rules: what in a workflow does not fit together, and how to correct it."""

from __future__ import annotations

import ast
import difflib
import re
from collections.abc import Collection, Iterable, Iterator, Sequence
from dataclasses import dataclass, field, replace

from ferricstore.check.flows import FIRST_STATE, Begin, Flows, Mention, Start, Workflow
from ferricstore.check.guards import Guards
from ferricstore.check.handlers import Edge, Place, Reading, read_handlers
from ferricstore.check.repeats import Repeats, WorkflowFacts
from ferricstore.check.source import (
    Bound,
    Names,
    Project,
    SourceFile,
    Unread,
    has_a_time,
    keyword,
    root_name,
)

ERROR = "error"
WARNING = "warning"
RECOMMENDATION = "recommendation"

_CODES = frozenset(
    {
        *(f"FLOW00{number}" for number in range(7)),
        *("FLOW101", "FLOW102", "FLOW103"),
    }
)
_IGNORE = re.compile(r"ignore\s+(FLOW\d{3}(?:\s*,\s*FLOW\d{3})*)\b")
_EXTERNAL = re.compile(r"external\b")

# The states that only the server puts a Flow in, and what a handler writes in place of them.
_END_STATES = {
    "completed": "return complete()",
    "failed": "return fail(error=...)",
    "cancelled": "return fail(error=...), or cancel the Flow from outside its handler",
}
_RESERVED = {
    **_END_STATES,
    "running": "a state of your own: the server calls a Flow running while a worker holds it",
}


@dataclass(frozen=True)
class Diagnostic:
    """One thing that is wrong or doubtful, with the reason and the way to correct it."""

    code: str
    severity: str
    file: str
    line: int
    workflow: str
    state: str | None
    message: str
    why: str
    fix: str


@dataclass(frozen=True)
class UnreadPlace:
    """A place that nothing can be said about before the program runs."""

    file: str
    line: int
    what: str


@dataclass(frozen=True)
class Step:
    """A way on from a state, for the overview."""

    state: str
    by: str


@dataclass(frozen=True)
class StateView:
    """A state in the overview. ``reached`` is ``None`` when that cannot be said."""

    state: str
    line: int | None
    next: tuple[Step, ...]
    ends: tuple[str, ...]
    reads: bool
    reached: bool | None
    note: str


@dataclass(frozen=True)
class WorkflowView:
    """A workflow in the overview."""

    workflow: str
    file: str
    line: int
    initial_state: str | None
    complete: bool
    states: tuple[StateView, ...]


@dataclass
class Report:
    """The result of a run."""

    files: int
    views: list[WorkflowView] = field(default_factory=list)
    diagnostics: list[Diagnostic] = field(default_factory=list)
    suppressed: int = 0
    unread: list[UnreadPlace] = field(default_factory=list)


def check(flows: Flows, external: Collection[str]) -> Report:
    """Apply every rule to every workflow."""
    guards = Guards(flows.project)
    repeats = Repeats(flows.project, guards)
    readings = {id(flow): read_handlers(flows.project, flow, guards) for flow in flows.workflows}
    results = _Results(flows.project)
    unread: dict[ast.AST, UnreadPlace] = {}
    views = []
    for flow in flows.workflows:
        rules = _Rules(flows, flow, readings, external, results)
        rules.apply()
        rules.recommend(repeats)
        views.append(rules.view())
        for node, file, what in _unread(flow, readings[id(flow)]):
            unread.setdefault(node, UnreadPlace(file.label, getattr(node, "lineno", 1), what))
    results.check_comments()
    views.sort(key=lambda view: (view.file, view.line))
    places = sorted(unread.values(), key=lambda place: (place.file, place.line))
    return Report(len(flows.project.files), views, results.sorted(), results.suppressed, places)


def _unread(flow: Workflow, reading: Reading) -> Iterator[Unread]:
    """The places in a workflow that cannot be read."""
    yield from flow.unread
    for place in reading.computed:
        yield Unread(place.node, place.file, "the name of the next state")
    unknown = {handler.node for handler in flow.handlers.values() if handler.function is None}
    for place in reading.unread:
        what = "the handler" if place.node in unknown else "what this returns"
        yield Unread(place.node, place.file, what)


class _Results:
    """Collects what the rules find, except for what a comment tells to ignore."""

    def __init__(self, project: Project) -> None:
        self._project = project
        self._found: dict[tuple[str, str, int, str | None, str], Diagnostic] = {}
        self._ignored: set[tuple[str, str, int, str | None, str]] = set()

    @property
    def suppressed(self) -> int:
        return len(self._ignored)

    def sorted(self) -> list[Diagnostic]:
        return sorted(self._found.values(), key=lambda d: (d.file, d.line, d.code))

    def add(
        self,
        code: str,
        severity: str,
        where: tuple[SourceFile, ast.AST],
        about: tuple[str, str | None],
        message: str,
        why: str,
        fix: str,
    ) -> None:
        file, node = where
        line = getattr(node, "lineno", 1)
        found = Diagnostic(code, severity, file.label, line, *about, message, why, fix)
        key = (code, file.label, line, about[1], message)
        if any(code in _ignored_codes(comment) for comment in comments_at(file, node)):
            self._ignored.add(key)
        else:
            self._found.setdefault(key, found)

    def check_comments(self) -> None:
        """Tell about a comment that was meant for this checker and says nothing to it."""
        for file in self._project.files:
            for line, comment in file.comments.items():
                word = (re.match(r"\w*", comment) or [""])[0]
                unknown = _ignored_codes(comment) - _CODES
                if _EXTERNAL.match(comment) or (_ignored_codes(comment) and not unknown):
                    continue
                if difflib.get_close_matches(word, ["ignore", "external"], cutoff=0.7):
                    self.add(
                        "FLOW000",
                        WARNING,
                        (file, ast.Pass(lineno=line, col_offset=0)),
                        ("", None),
                        f'"# flow: {comment}" does nothing',
                        "a comment has to name the rules it is about, so that it hides no others",
                        "write # flow: ignore FLOW001, or # flow: external for a state that "
                        "other code handles",
                    )


def comments_at(file: SourceFile, node: ast.AST) -> list[str]:
    """The comments on the lines of a node. For a function or class: on the lines of its head."""
    if not file.comments:
        return []
    first = getattr(node, "lineno", 1)
    last = getattr(node, "end_lineno", None) or first
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        first = min([first, *(decorator.lineno for decorator in node.decorator_list)])
        last = max(first, node.body[0].lineno - 1)
    return [text for line, text in file.comments.items() if first <= line <= last]


def _ignored_codes(comment: str) -> set[str]:
    match = _IGNORE.match(comment)
    return set(re.split(r"\s*,\s*", match[1])) if match else set()


@dataclass(frozen=True)
class _Known:
    """What the graph of a workflow says about one state."""

    next: tuple[Edge, ...]
    ends: tuple[str, ...]
    may_end: bool
    # False when the Flow may leave the state by ways that cannot be read.
    is_whole: bool


class _Rules:
    """The rules for one workflow."""

    def __init__(
        self,
        flows: Flows,
        flow: Workflow,
        readings: dict[int, Reading],
        external: Collection[str],
        results: _Results,
    ) -> None:
        self._flows = flows
        self._project = flows.project
        self._flow = flow
        self._own = readings[id(flow)]
        self._results = results
        # Another program, or another object, may handle other states of the same type.
        self._mates = [
            mate
            for mate in flows.workflows
            if mate is not flow and flow.type is not None and mate.type == flow.type
        ]
        self._readings = [self._own, *(readings[id(mate)] for mate in self._mates)]
        self._handled = set(flow.handlers).union(*(mate.handlers for mate in self._mates))
        self._signals = [
            signal for signal in flows.signals if signal.workflow in (None, flow, *self._mates)
        ]
        self._starters = [
            starter
            for starter in flows.starters
            if flow.type is not None and starter.type == flow.type and starter.is_made_here
        ]
        self._begins = [
            begin
            for begin in flows.begins
            if (begin.workflow is None and flow.type is not None and begin.type == flow.type)
            or begin.workflow in (flow, *self._mates, *self._starters)
        ]
        self._edges = self._all_edges()
        self._external = set(external) | self._marked_external()
        self._first_missing = False

    def apply(self) -> None:
        """Find everything that is wrong with this workflow."""
        self._missing_handlers()
        self._first_state()
        self._first_state_of_children()
        self._handlers_of_the_server()
        self._endless_loops()
        self._unreached_states()
        self._computed_targets()
        self._dropped_outcomes()

    def recommend(self, repeats: Repeats) -> None:
        """Find what a second run of a handler would do twice."""
        facts = WorkflowFacts(
            self._own.contexts,
            self._line_of,
            self._comes_again,
            self._flow.has_partitions or any(start.names_a_partition for start in self._starts()),
        )
        for found in repeats.find(iter(self._own.calls.values()), facts):
            where = (found.file, found.node)
            texts = (found.message, found.why, found.fix)
            self._add(found.code, RECOMMENDATION, where, found.state, *texts)

    def _comes_again(self, state: str) -> bool:
        """Whether a Flow can leave a state and come back to it."""
        # A step that is stored moves the Flow on. It does not run once more from there.
        ways = [
            edge.target
            for edge in self._edges
            if edge.source == state and not (edge.by == "step" and edge.target == state)
        ]
        return state in self._reach(ways)

    # The graph

    def _all_edges(self) -> list[Edge]:
        edges = [edge for reading in self._readings for edge in reading.edges]
        for flow in (self._flow, *self._mates):
            for state, handler in flow.handlers.items():
                target = self._after_retries(handler.retry_policy or flow.retry_policy)
                if target is not None:
                    edges.append(Edge(state, target, "retries", handler.node, handler.file))
        edges += [
            Edge(source, target, "signal", signal.node, signal.file, signal.enters.sure)
            for signal in self._signals
            if signal.leaves and signal.enters
            for source in signal.leaves.values
            for target in signal.enters.values
        ]
        return edges

    def _after_retries(self, policy: Bound | None) -> str | None:
        """The state of your own that a Flow goes to when its last try failed."""
        if policy is None or not isinstance(policy.node, ast.expr):
            return None
        found = self._project.resolve(policy.node, policy.scope)
        if not isinstance(found, Bound) or not isinstance(found.node, ast.Call):
            return None
        names = self._project.names(keyword(found.node, "exhausted_to"), found.scope)
        if names is None or len(names.values) != 1 or names.values[0] in _RESERVED:
            return None
        return names.values[0]

    def _marked_external(self) -> set[str]:
        """The states of lines with ``# flow: external``."""
        marked = {
            edge.target
            for edge in self._edges
            if any(_EXTERNAL.match(text) for text in comments_at(edge.file, edge.node))
        }
        starts = [
            *((each.first, each.file, each.node) for each in (self._flow, *self._starters)),
            *((each.states, each.file, each.node) for each in self._begins),
        ]
        for states, file, node in starts:
            if states and any(_EXTERNAL.match(text) for text in comments_at(file, node)):
                marked.update(states.values)
        return marked

    def _known(self, state: str) -> _Known:
        edges = tuple(edge for edge in self._edges if edge.source == state)
        ends = {end for reading in self._readings for end in reading.ends.get(state, ())}
        order = ("completed", "failed", "retry", "release")
        unread = any(
            state in reading.by_hand
            or any(place.state == state for place in (*reading.computed, *reading.unread))
            for reading in self._readings
        )
        # A state without a handler is left by what can be read, or by something else.
        is_waiting = state not in self._handled and state not in _RESERVED
        is_whole = not unread and (not is_waiting or any(edges))
        raises = any(state in reading.raises for reading in self._readings)
        may_end = bool(ends) or raises or unread or is_waiting or state in _RESERVED
        return _Known(edges, tuple(end for end in order if end in ends), may_end, is_whole)

    def _reach(self, start: Iterable[str], more: Sequence[Edge] = ()) -> set[str]:
        """Every state that a Flow can come to from these."""
        reached = set(start)
        waiting = list(reached)
        while waiting:
            state = waiting.pop()
            for edge in (*self._edges, *more):
                if edge.source == state and edge.target not in reached:
                    reached.add(edge.target)
                    waiting.append(edge.target)
        return reached

    # FLOW001 and FLOW002

    def _needs_handler(self, state: str) -> bool:
        """Whether nothing in the files handles a state, or moves Flows out of it."""
        return not (
            state in self._handled
            or state in self._external
            or any(signal.leaves and state in signal.leaves.values for signal in self._signals)
            or any(
                mention.states and state in mention.states.values
                for mention in self._about_type(self._flows.claimed)
            )
            or any(
                state in flow.handlers for flow in self._flows.workflows if not flow.is_made_here
            )
        )

    def _about_type(self, mentions: Iterable[Mention]) -> Iterator[Mention]:
        """What other code says about Flows of this type.

        A call with a type and a state that both cannot be read counts only in the same file.
        Elsewhere it would make every workflow of the project doubtful, and it is nearly always
        about something else.
        """
        for mention in mentions:
            is_any = None in (mention.type, self._flow.type)
            if mention.states is None and is_any:
                is_any = mention.file is self._flow.file
            if is_any or mention.type == self._flow.type:
                yield mention

    def _is_all_read(self, state: str, nodes: Sequence[ast.AST] = ()) -> bool:
        """Whether a handler or a signal for a state that is not found is really not there."""
        if not (self._flow.complete and all(mate.complete for mate in self._mates)):
            return False
        doubts = [
            (signal.file, signal.workflow is self._flow)
            for signal in self._signals
            if signal.leaves is None
        ]
        doubts += [
            (mention.file, mention.type is not None)
            for mention in self._about_type(self._flows.claimed)
            if mention.states is None
        ]
        doubts += [
            (flow.file, False)
            for flow in self._flows.workflows
            if not (flow.is_made_here or flow.handlers)
        ]
        # Code elsewhere that takes any state is about this one only when something names it.
        is_named = bool(doubts) and self._is_named_elsewhere(state, nodes)
        return not any(
            is_named or is_about_this or file is self._flow.file for file, is_about_this in doubts
        )

    def _is_named_elsewhere(self, state: str, places: Sequence[ast.AST]) -> bool:
        here = {id(node) for place in places for node in ast.walk(place)}
        here |= {id(node) for node in ast.walk(self._flow.node)}
        return any(id(node) not in here for node in self._project.mentions(state))

    def _missing_handlers(self) -> None:
        by_target: dict[str, list[Edge]] = {}
        for edge in self._own_edges():
            is_end_of_parent = edge.by == "children" and edge.target in _END_STATES
            if edge.by not in ("wait", "retries") and not is_end_of_parent:
                by_target.setdefault(edge.target, []).append(edge)
        for target, edges in by_target.items():
            refused = target in _RESERVED
            first = min(
                edges,
                key=lambda edge: (refused and not edge.sure, edge.file.label, _line(edge.node)),
            )
            if refused:
                self._refused(target, first)
            elif self._needs_handler(target):
                self._missing(target, first, edges)

    def _own_edges(self) -> list[Edge]:
        """The ways that this workflow opens itself, and those of signals that may be for it."""
        mine = [signal.node for signal in self._signals if signal.workflow is self._flow]
        # A signal of a client can be for another workflow with a state of the same name.
        others = [signal.node for signal in self._signals if signal.workflow is None]
        left = {*self._flow.handlers, *(edge.target for edge in self._own.edges)}
        signals = [edge for edge in self._edges if edge.by == "signal"]
        by_others = [
            # The server refuses its own states for every workflow.
            edge if edge.target in _RESERVED else replace(edge, sure=False)
            for edge in signals
            if edge.node in others
            and edge.source in left
            and (
                edge.target in _RESERVED
                or not any(edge.target in flow.handlers for flow in self._flows.workflows)
            )
        ]
        return [*self._own.edges, *(edge for edge in signals if edge.node in mine), *by_others]

    def _refused(self, target: str, edge: Edge) -> None:
        self._add(
            "FLOW001",
            ERROR if edge.sure else WARNING,
            (edge.file, edge.node),
            edge.source,
            f'"{edge.source}" {"goes" if edge.sure else "may go"} to "{target}", '
            "which the server refuses",
            "only the server puts a Flow in this state, so the Flow is not moved",
            f"write {_RESERVED[target]}",
        )

    def _missing(self, target: str, edge: Edge, edges: Sequence[Edge]) -> None:
        sure = self._is_all_read(target, [edge.node for edge in edges]) and any(
            edge.sure for edge in edges
        )
        lines = sorted({_line(other.node) for other in edges if other.file is edge.file})[1:]
        also = f" (also on line {', '.join(map(str, lines))})" if lines else ""
        why = "no worker takes a Flow in this state, so it stays there"
        fix = self._advice(target)
        if edge.by == "step":
            why = "if the worker dies after this line, no other worker goes on with the Flow"
            fix = "add a handler for it that does what comes after this line"
        elif all(has_a_time(other.node) for other in edges):
            why = "no worker takes a Flow in this state, also not when the time has come"
            fix = (
                f"{self._meant(target)}add a handler for it. It runs when the time has come, "
                "unless a signal moves the Flow before"
            )
        self._add(
            "FLOW001",
            ERROR if sure else WARNING,
            (edge.file, edge.node),
            edge.source,
            f'"{edge.source}" goes to "{target}", which has no handler{also}',
            why + ("" if sure else "; not all of the code can be read, so this may be right"),
            fix,
        )

    def _meant(self, state: str) -> str:
        close = difflib.get_close_matches(state, sorted(self._handled), n=1, cutoff=0.8)
        return f'write "{close[0]}" if that is what you mean, or ' if close else ""

    def _advice(self, state: str) -> str:
        return (
            f"{self._meant(state)}add a handler for it. If the Flow waits there on purpose, for a "
            "signal or another program, add no handler, which would end the wait: mark the line "
            "with # flow: external"
        )

    def _first_state(self) -> None:
        if not self._handled:
            return
        told = set()
        for flow in (self._flow, *self._mates, *self._starters):
            first = self._missing_first(flow)
            if first is None:
                continue
            if flow.handlers:
                told.add(first)
            if flow not in self._mates:
                self._first_missing = True
                self._wrong_first(flow, first)
        for begin in self._begins:
            missing = [state for state in begin.states.values if self._needs_handler(state)]
            if missing and (begin.is_named or not (FIRST_STATE in told or self._is_own(begin))):
                self._first_missing = True
                self._wrong_begin(begin, missing[0])

    def _is_own(self, begin: Begin) -> bool:
        """Whether it is ``ctx.flow.create`` in a handler, which knows the first state."""
        return any(
            made.node is begin.node and root_name(made.node.func) == made.context
            for reading in self._readings
            for made in reading.calls.values()
            if isinstance(made.node, ast.Call)
        )

    def _missing_first(self, flow: Workflow) -> str | None:
        """The state without a handler that Flows of a workflow start in, if there is one."""
        if flow.first is None or not flow.is_made_here or not self._uses_first(flow):
            return None
        return next((state for state in flow.first.values if self._needs_handler(state)), None)

    def _uses_first(self, flow: Workflow) -> bool:
        """Whether a Flow may start in the first state of a workflow.

        It does not when each start names a state: ``orders.start("order-1", state="charge")``.
        """
        starts = self._starts()
        own = [start.names_a_state for start in starts if start.workflow is flow]
        if flow in self._starters:
            return not all(own) if own else flow.first_is_given
        mine = [
            start.names_a_state for start in starts if start.workflow in (None, flow, *self._mates)
        ]
        if not mine and starts:
            return False  # Another program starts them.
        return not (mine and all(mine))

    def _wrong_first(self, flow: Workflow, first: str) -> None:
        message = f'Flows start in "{first}", which has no handler'
        if not flow.first_is_given:
            message = f'no initial_state is given, so Flows start in "{first}", with no handler'
        self._add(
            "FLOW002",
            ERROR if self._is_sure(flow.first, first, flow.node) else WARNING,
            (flow.file, flow.node),
            first,
            message,
            "no worker takes a new Flow, so nothing happens",
            self._advice(first)
            if flow.first_is_given
            else f'set initial_state to the first state, such as "{self._first_handler()}"',
        )

    def _wrong_begin(self, begin: Begin, state: str) -> None:
        self._add(
            "FLOW002",
            ERROR if self._is_sure(begin.states, state, begin.node) else WARNING,
            (begin.file, begin.node),
            state,
            f'this starts a Flow of type "{self._flow.type or self._flow.name}" in "{state}", '
            "which has no handler",
            "no worker takes it, so nothing happens",
            self._advice(state)
            if begin.is_named
            else f'name the state, state="{self._begin()}", or use start() of the workflow, which '
            "knows the first one",
        )

    def _is_sure(self, names: Names | None, state: str, node: ast.AST) -> bool:
        return names is not None and names.sure and self._is_all_read(state, nodes=[node])

    def _begin(self) -> str:
        """The state with a handler that Flows start in, as far as anybody can tell."""
        for flow in (*self._starters, self._flow):
            for state in flow.first.values if flow.first else ():
                if state in self._handled:
                    return state
        return self._first_handler()

    def _first_handler(self) -> str:
        return next(state for flow in (self._flow, *self._mates) for state in flow.handlers)

    def _first_state_of_children(self) -> None:
        flow = self._flow
        if (
            flow.type not in self._flows.child_types
            or not flow.handlers
            or not flow.is_made_here
            or not self._needs_handler(FIRST_STATE)
            or (flow.first is not None and FIRST_STATE in flow.first.values)
        ):
            return
        self._add(
            "FLOW002",
            ERROR if self._is_all_read(FIRST_STATE) else WARNING,
            (flow.file, flow.node),
            FIRST_STATE,
            f'children of type "{flow.type}" start in "{FIRST_STATE}", which has no handler',
            "a ChildSpec always starts there: initial_state counts only for start(). No worker "
            "takes the child, and its parent waits for ever",
            f'call the first state "{FIRST_STATE}", in initial_state and at its handler. When '
            "Flows of this type are also started in another way, a function may handle both states",
        )

    def _starts(self) -> list[Start]:
        """The calls that start Flows of this type."""
        type_ = self._flow.type
        return [
            start
            for start in self._flows.starts
            if start.workflow in (self._flow, *self._starters)
            or (start.workflow is None and type_ is not None and start.type == type_)
        ]

    # FLOW003

    def _endless_loops(self) -> None:
        states = {*self._handled, *(edge.target for edge in self._edges)}
        ending = {state for state in states if self._known(state).may_end}
        stuck = {state for state in self._flow.handlers if not self._reach([state]) & ending}
        told: set[str] = set()
        for state in sorted(stuck, key=self._line_of):
            loop = self._reach([state])
            # Only the loop itself is told, not the states that lead to it.
            if state in told or any(state not in self._reach([other]) for other in loop):
                continue
            told |= loop
            self._endless_loop(state, loop)

    def _endless_loop(self, state: str, loop: set[str]) -> None:
        waits = any(edge.waits for edge in self._edges if edge.source in loop)
        is_sure = all(signal.leaves is not None for signal in self._signals)
        others = ", ".join(f'"{other}"' for other in sorted(loop - {state}, key=self._line_of))
        message = f'"{state}" goes on for ever: it only leads back to itself'
        if others:
            message = f'"{state}" goes on for ever: it only leads to {others} and back'
        handler = self._flow.handlers[state]
        self._add(
            "FLOW003",
            WARNING if waits or not is_sure else ERROR,
            (handler.file, handler.node),
            state,
            message,
            "nothing in these states completes or fails the Flow"
            + (", so it ends only when something outside ends it" if waits else ""),
            "return complete() or fail(...) when the work is done"
            + (
                ". If it is meant to go on until it is cancelled, add # flow: ignore FLOW003"
                if waits
                else ""
            ),
        )

    def _line_of(self, state: str) -> tuple[int, int, str]:
        handler = self._flow.handlers.get(state)
        return (0, handler.line, state) if handler is not None else (1, 0, state)

    # FLOW004

    def _entries(self) -> set[str] | None:
        """The states a Flow can start in, or be put in. ``None`` when not all can be read."""
        flow = self._flow
        if flow.first is None or not flow.complete or self._first_missing:
            return None
        entries: set[str] = set()
        for each in (flow, *self._starters):
            if each.first is None:
                return None
            # A worker may leave out where Flows start: another program starts them.
            uses = self._uses_first(each)
            entries |= {s for s in each.first.values if uses or not self._needs_handler(s)}
        sources = {*self._handled, *(edge.target for edge in self._edges), *entries}
        for mention in self._about_type(self._flows.entered):
            if mention.states is None:
                return None
            entries |= sources.intersection(mention.states.values)
        for signal in self._signals:
            if signal.enters is None or signal.leaves is None:
                return None
            if not sources.intersection(signal.leaves.values):
                entries.update(signal.enters.values)
        return entries

    def _unreached(self, more: Sequence[Edge] = ()) -> set[str] | None:
        """The states with a handler that no Flow comes to, or ``None`` when nobody can say."""
        entries = self._entries()
        if entries is None:
            return None
        reached = self._reach(entries, more)
        if not all(self._known(state).is_whole for state in reached):
            return None
        return set(self._flow.handlers) - reached

    def _handlers_of_the_server(self) -> None:
        for state in sorted(self._flow.handlers.keys() & _RESERVED.keys(), key=self._line_of):
            handler = self._flow.handlers[state]
            self._add(
                "FLOW004",
                WARNING,
                (handler.file, handler.node),
                state,
                f'the handler of "{state}" never runs',
                "only the server puts a Flow in this state, and no worker takes it from there",
                "give the state another name, and end the Flow there with complete() or "
                "fail(error=...)",
            )

    def _unreached_states(self) -> None:
        # A forgotten ``return`` is told by itself, not once more for each state after it.
        meant = [
            Edge(place.state, target, "transition", place.node, place.file)
            for place, outcome, _sure in self._own.dropped
            for target in (outcome.targets.values if outcome.targets else ())
        ]
        waiting = (self._unreached(meant) or set()) - _RESERVED.keys()
        while waiting:
            before = {
                state: any(
                    edge.target == state and edge.source in waiting and edge.source != state
                    for edge in self._edges
                )
                for state in waiting
            }
            state = min(waiting, key=lambda name: (before[name], self._line_of(name)))
            waiting -= self._reach([state])
            handler = self._flow.handlers[state]
            self._add(
                "FLOW004",
                WARNING,
                (handler.file, handler.node),
                state,
                f'no Flow comes to "{state}"',
                f'nothing leads there from "{self._begin()}"',
                "go to it from another state, or remove it when no Flow is in it any more",
            )

    # FLOW005 and FLOW006

    def _computed_targets(self) -> None:
        for place in self._own.computed:
            self._add(
                "FLOW005",
                WARNING,
                (place.file, place.node),
                place.state,
                f'where "{place.state}" goes cannot be read here',
                "the name of the next state is computed, so nothing checks that it has a handler",
                "write the names out, for example with an if for each state",
            )

    def _dropped_outcomes(self) -> None:
        for place, outcome, sure in self._own.dropped:
            code = place.file.code(place.node)
            made = f"builds {code}" if place.node is outcome.node else f"calls {code}"
            self._add(
                "FLOW006",
                ERROR if sure else WARNING,
                (place.file, place.node),
                place.state,
                f'"{place.state}" {made} but does not return it',
                "only what a handler returns counts, and one that returns nothing completes "
                "the Flow"
                + ("" if sure else "; it returns something else later, so this may be right"),
                f"return {_awaited(place)}{code}" + ("" if sure else ", if that is the answer"),
            )

    def _add(
        self,
        code: str,
        severity: str,
        where: tuple[SourceFile, ast.AST],
        state: str | None,
        message: str,
        why: str,
        fix: str,
    ) -> None:
        self._results.add(code, severity, where, (self._flow.name, state), message, why, fix)

    # The overview

    def view(self) -> WorkflowView:
        """Describe the workflow: every state and what follows it."""
        flow = self._flow
        unreached = self._unreached()
        first = flow.first.values[0] if flow.first else None
        order: list[str] = []
        by_line = sorted(flow.handlers, key=self._line_of)
        for start in ([first] if first in flow.handlers else []) + by_line:
            self._visit(start, order)
        return WorkflowView(
            flow.name,
            flow.file.label,
            _line(flow.node),
            first,
            flow.complete,
            tuple(self._state_view(state, unreached) for state in order),
        )

    def _visit(self, state: str, order: list[str]) -> None:
        waiting = [state]
        while waiting:
            current = waiting.pop()
            if current in order or current in _RESERVED:
                continue
            order.append(current)
            waiting.extend(edge.target for edge in reversed(self._known(current).next))

    def _state_view(self, state: str, unreached: set[str] | None) -> StateView:
        known = self._known(state)
        handler = self._flow.handlers.get(state)
        steps = tuple(dict.fromkeys(Step(edge.target, edge.by) for edge in known.next))
        own = {place.state for place in (*self._own.computed, *self._own.unread)}
        return StateView(
            state,
            handler.line if handler is not None else None,
            steps,
            known.ends,
            state not in own,
            None if unreached is None else state not in unreached,
            "" if state in self._handled else self._why_no_handler(state, known),
        )

    def _why_no_handler(self, state: str, known: _Known) -> str:
        by = {edge.by for edge in known.next}
        if "children" in by:
            return "waits for its children"
        if "signal" in by:
            return "a signal moves it on"
        if state in self._external:
            return "external"
        return "nothing here moves it on"


def _awaited(place: Place) -> str:
    parents = (node for node in ast.walk(place.file.tree) if isinstance(node, ast.Await))
    return "await " if any(parent.value is place.node for parent in parents) else ""


def _line(node: ast.AST) -> int:
    return getattr(node, "lineno", 1)


__all__ = [
    "ERROR",
    "RECOMMENDATION",
    "WARNING",
    "Diagnostic",
    "Report",
    "StateView",
    "WorkflowView",
    "check",
]
