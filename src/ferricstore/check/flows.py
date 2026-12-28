"""The workflows in the code: where each starts, its handlers, and who else moves its Flows."""

from __future__ import annotations

import ast
from dataclasses import dataclass, field

from ferricstore.check.source import (
    Bound,
    FunctionNode,
    Names,
    Outside,
    Project,
    Scope,
    SourceFile,
    Unread,
    has_open_arguments,
    is_none,
    keyword,
    returned_values,
)

_WORKFLOW_CLASSES = frozenset({"AsyncWorkflow", "FlowWorkflow", "Workflow"})
# Where a Flow starts when nothing else is said, and where each child starts.
FIRST_STATE = "queued"
_STATE_NAME = "the name of the state"


@dataclass(frozen=True, eq=False)
class Handler:
    """A function that handles a state. ``function`` is ``None`` when it cannot be read."""

    state: str
    function: FunctionNode | None
    scope: Scope
    node: ast.AST
    retry_policy: Bound | None = None
    # Decorators between the function and its registration: they decide what it returns.
    wrappers: tuple[ast.expr, ...] = ()

    @property
    def file(self) -> SourceFile:
        """The file it is in."""
        return self.scope.file

    @property
    def line(self) -> int:
        """The line of the function, or of the call that registers it."""
        return getattr(self.node, "lineno", 1)


@dataclass(eq=False)
class Workflow:
    """A workflow, or a class of one."""

    name: str
    type: str | None
    file: SourceFile
    node: ast.expr | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef
    scope: Scope
    first: Names | None
    first_is_given: bool = True
    retry_policy: Bound | None = None
    handlers: dict[str, Handler] = field(default_factory=dict)
    # Names of states and base classes that cannot be read. It may have more handlers then.
    unread: list[Unread] = field(default_factory=list)
    # False for an object that has handlers, but nothing shows how it was made.
    is_made_here: bool = True
    # Whether its Flows are kept in partitions. An id is unique only in its own.
    has_partitions: bool = False

    @property
    def complete(self) -> bool:
        """Whether all of its handlers are known."""
        return not self.unread


@dataclass(frozen=True)
class Signal:
    """A ``signal`` call that moves a Flow. ``None`` stands for what cannot be read."""

    leaves: Names | None
    enters: Names | None
    workflow: Workflow | None
    node: ast.Call
    file: SourceFile


@dataclass(frozen=True)
class Mention:
    """States that other code names for Flows of a type. ``None`` stands for any or unknown."""

    type: str | None
    states: Names | None
    file: SourceFile


@dataclass(frozen=True)
class Start:
    """A call that starts a Flow, and whether it names the state itself."""

    workflow: Workflow | None
    type: str | None
    names_a_state: bool
    names_a_partition: bool


@dataclass(frozen=True)
class Begin:
    """A call that puts a new Flow in a state by itself, whatever the workflow says."""

    workflow: Workflow | None
    type: str | None
    states: Names
    # False when the state is left out, and it is ``queued``.
    is_named: bool
    node: ast.expr
    file: SourceFile


@dataclass
class Flows:
    """Everything the files say about workflows."""

    project: Project
    workflows: list[Workflow] = field(default_factory=list)
    signals: list[Signal] = field(default_factory=list)
    # States that a worker loop without a workflow takes Flows from.
    claimed: list[Mention] = field(default_factory=list)
    # States that Flows are put in by other calls than an outcome or a signal.
    entered: list[Mention] = field(default_factory=list)
    starts: list[Start] = field(default_factory=list)
    # Workflows without handlers: a program makes one to start Flows with it.
    starters: list[Workflow] = field(default_factory=list)
    begins: list[Begin] = field(default_factory=list)
    # The types that a ``ChildSpec`` names.
    child_types: set[str] = field(default_factory=set)


def find_flows(project: Project) -> Flows:
    """Collect the workflows of all files, with their handlers and signals."""
    return _Finder(project).find()


class _Finder:
    def __init__(self, project: Project) -> None:
        self._project = project
        self._flows = Flows(project)
        self._by_node: dict[ast.AST, Workflow] = {}

    def find(self) -> Flows:
        for file in self._project.files:
            for call, scope in file.calls:
                self._workflow_call(call, scope)
        self._classes()
        for file in self._project.files:
            for function, scope in file.functions:
                self._decorated(function, scope)
            for call, scope in file.calls:
                self._registered(call, scope)
        for file in self._project.files:
            for call, scope in file.calls:
                self._other_call(call, scope)
        for flow in self._by_node.values():
            (self._flows.workflows if _has_handlers(flow) else self._flows.starters).append(flow)
        return self._flows

    # Workflows

    def _workflow_call(self, call: ast.Call, scope: Scope) -> None:
        by_client = isinstance(call.func, ast.Attribute) and call.func.attr == "workflow"
        type_ = keyword(call, "type")
        if type_ is None or not (
            by_client or self._project.sdk_name(call.func, scope) in _WORKFLOW_CLASSES
        ):
            return
        first, given = self._first_state(call, scope)
        name = self._text(type_, scope)
        self._by_node[call] = Workflow(
            name or _variable(call, scope) or "workflow",
            name,
            scope.file,
            call,
            scope,
            first,
            given,
            _policy(call, scope),
            has_partitions=not is_none(keyword(call, "partition_by", "partition_key")),
        )

    def _first_state(self, call: ast.Call, scope: Scope) -> tuple[Names | None, bool]:
        given = keyword(call, "initial_state")
        if given is not None:
            return self._project.names(given, scope), True
        if has_open_arguments(call):
            return None, False
        # Async workflows name their states, and start in the first unless one is "queued".
        states = keyword(call, "states")
        if states is None:
            return Names((FIRST_STATE,), sure=True), False
        listed = self._project.name_list(states, scope)
        if listed is None or not listed.values:
            return None, False
        first = FIRST_STATE if FIRST_STATE in listed.values else listed.values[0]
        return Names((first,), listed.sure), False

    def _classes(self) -> None:
        classes = [class_ for file in self._project.files for class_ in file.classes]
        made = {
            self._class_of(call.func, scope)
            for file in self._project.files
            for call, scope in file.calls
        }
        inherited = {
            base.node for class_ in classes for base in self._project.lineage(class_)[0][1:]
        }
        for class_ in classes:
            # A class that only others inherit from need not be complete.
            if class_.node not in inherited or class_.node in made:
                self._class(class_)

    def _class_of(self, node: ast.expr, scope: Scope) -> ast.AST | None:
        found = self._project.resolve(node, scope)
        return (
            found.node
            if isinstance(found, Bound) and isinstance(found.node, ast.ClassDef)
            else None
        )

    def _class(self, class_: Bound) -> None:
        lineage, from_sdk, unread = self._project.lineage(class_)
        methods: dict[str, tuple[FunctionNode, Scope]] = {}
        for part in reversed(lineage):
            for name, bound in self._project.inner_scope(part.node, part.scope).names.items():
                value = bound[-1][1]
                if isinstance(value, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    methods[name] = (value, self._project.inner_scope(part.node, part.scope))
        handlers: dict[str, Handler] = {}
        for function, scope in methods.values():
            for decorator in getattr(function, "decorator_list", ()):
                if (
                    isinstance(decorator, ast.Call)
                    and self._project.sdk_name(decorator.func, scope) == "state"
                ):
                    states = self._handler_states(decorator, scope)
                    if states is None:
                        unread.append(Unread(decorator, scope.file, _STATE_NAME))
                    for state in states or ():
                        policy = _policy(decorator, scope)
                        handlers[state] = Handler(
                            state,
                            function,
                            scope,
                            function,
                            policy,
                            self._wrappers(function, scope, decorator),
                        )
        named = handlers or any(part.what == _STATE_NAME for part in unread)
        if not named and not from_sdk & _WORKFLOW_CLASSES:
            return
        node = class_.node
        if not isinstance(node, ast.ClassDef):
            return
        type_ = self._class_value(class_, "type")
        first = self._class_value(class_, "initial_state")
        type_name = self._text(type_.node, type_.scope) if type_ is not None else None
        default = Names((FIRST_STATE,), sure=True) if not unread else None
        self._by_node[node] = Workflow(
            type_name or node.name,
            type_name,
            class_.scope.file,
            node,
            class_.scope,
            default if first is None else self._names_of(first),
            first is not None,
            self._class_value(class_, "retry_policy"),
            handlers,
            unread,
            has_partitions=self._class_value(class_, "partition_by") is not None,
        )

    def _class_value(self, class_: Bound, name: str) -> Bound | None:
        """What a class, or one it inherits from, sets a name to."""
        for part in self._project.lineage(class_)[0]:
            scope = self._project.inner_scope(part.node, part.scope)
            if name in scope.names:
                value = scope.names[name][-1][1]
                # Set more than once, in ``__init__`` for example: nobody knows which one holds.
                known = len(scope.names[name]) == 1 and isinstance(value, ast.expr)
                return Bound(value if known and isinstance(value, ast.expr) else _UNKNOWN, scope)
        return None

    def _names_of(self, bound: Bound) -> Names | None:
        node = bound.node
        return self._project.names(node, bound.scope) if isinstance(node, ast.expr) else None

    def _text(self, node: ast.AST | None, scope: Scope) -> str | None:
        names = self._project.names(node, scope) if isinstance(node, ast.expr) else None
        return names.values[0] if names is not None and len(names.values) == 1 else None

    def _workflow_of(self, node: ast.expr, scope: Scope, steps: int = 0) -> Workflow | None:
        """The workflow that an expression stands for."""
        found = self._project.resolve(node, scope)
        if not isinstance(found, Bound) or steps > 5:
            return None
        value, where = found
        if value in self._by_node:
            return self._by_node[value]
        if isinstance(value, ast.Await):
            return self._workflow_of(value.value, where, steps + 1)
        if not isinstance(value, ast.Call):
            return None
        made_by = self._project.resolve(value.func, where)
        if not isinstance(made_by, Bound):
            return None
        if made_by.node in self._by_node:
            return self._by_node[made_by.node]
        if isinstance(made_by.node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            inner = self._project.inner_scope(made_by.node, made_by.scope)
            for answer in returned_values(made_by.node):
                flow = self._workflow_of(answer, inner, steps + 1)
                if flow is not None:
                    return flow
        return None

    def _workflows_of(self, node: ast.expr, scope: Scope, steps: int = 0) -> list[Workflow]:
        """The workflows an expression may be: a parameter is what each caller gives for it."""
        flow = self._workflow_of(node, scope)
        if flow is not None or steps > 5:
            return [flow] if flow is not None else []
        origins = self._project.origins(
            node, scope, lambda *each: self._workflow_of(*each) is not None
        )
        flows = [flow for each in origins for flow in self._workflows_of(*each, steps + 1)]
        return list(dict.fromkeys(flows))

    def _only_workflow_of(self, node: ast.expr, scope: Scope) -> Workflow | None:
        flows = self._workflows_of(node, scope)
        return flows[0] if len(flows) == 1 else None

    # Handlers

    def _decorated(self, function: ast.FunctionDef | ast.AsyncFunctionDef, scope: Scope) -> None:
        for decorator in function.decorator_list:
            if isinstance(decorator, ast.Call):
                self._handler(decorator, scope, function, scope, function)

    def _registered(self, call: ast.Call, scope: Scope) -> None:
        """``workflow.state("ship")(ship)``, without the ``@``."""
        if not isinstance(call.func, ast.Call) or not call.args:
            return
        found = self._project.resolve(call.args[0], scope)
        if isinstance(found, Bound) and isinstance(
            found.node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)
        ):
            self._handler(call.func, scope, found.node, found.scope, call)
        else:
            self._handler(call.func, scope, None, scope, call)

    def _handler(
        self,
        registration: ast.Call,
        scope: Scope,
        function: FunctionNode | None,
        function_scope: Scope,
        node: ast.AST,
    ) -> None:
        method = registration.func
        if not isinstance(method, ast.Attribute) or method.attr not in ("state", "on"):
            return
        if self._project.sdk_name(method, scope) is not None:
            return  # ``@ferricstore.state`` in a class.
        flows = self._workflows_of(method.value, scope)
        if not flows:
            if method.attr != "state" or not _uses_sdk(scope.file):
                return
            flows = [self._part_of_a_workflow(method.value, scope)]
        states = self._handler_states(registration, scope)
        policy = _policy(registration, scope)
        wrappers = self._wrappers(function, function_scope, registration)
        for flow in flows:
            if states is None:
                flow.unread.append(Unread(registration, scope.file, _STATE_NAME))
            for state in states or ():
                handler = Handler(state, function, function_scope, node, policy, wrappers)
                flow.handlers.setdefault(state, handler)

    def _wrappers(
        self, function: FunctionNode | None, scope: Scope, registration: ast.Call
    ) -> tuple[ast.expr, ...]:
        """The decorators below the one that registers a function: that one gets what they make."""
        decorators: list[ast.expr] = list(getattr(function, "decorator_list", ()))
        if registration in decorators:
            decorators = decorators[decorators.index(registration) + 1 :]
        return tuple(node for node in decorators if not self._registers(node, scope))

    def _registers(self, node: ast.expr, scope: Scope) -> bool:
        return isinstance(node, ast.Call) and (
            self._project.sdk_name(node.func, scope) == "state"
            or (isinstance(node.func, ast.Attribute) and node.func.attr in ("state", "on"))
        )

    def _handler_states(self, registration: ast.Call, scope: Scope) -> tuple[str, ...] | None:
        given = (
            registration.args[0]
            if registration.args
            else keyword(registration, "name", "state_name")
        )
        names = self._project.names(given, scope)
        return names.values if names is not None and names.sure else None

    def _part_of_a_workflow(self, owner: ast.expr, scope: Scope) -> Workflow:
        """Handlers are added to something that was made elsewhere, such as a parameter."""
        name = ast.unparse(owner)
        for flow in self._by_node.values():
            if not flow.is_made_here and flow.scope is scope and flow.name == name:
                return flow
        unread = [Unread(owner, scope.file, "which workflow this is")]
        flow = Workflow(
            name, None, scope.file, owner, scope, None, unread=unread, is_made_here=False
        )
        self._by_node[owner] = flow
        return flow

    # Who else moves Flows

    def _other_call(self, call: ast.Call, scope: Scope) -> None:
        name = call.func.attr if isinstance(call.func, ast.Attribute) else ""
        if name == "signal":
            self._signal(call, scope)
        elif self._project.sdk_name(call.func, scope) == "ChildSpec":
            type_ = call.args[1] if len(call.args) > 1 else keyword(call, "type")
            queued = Names((FIRST_STATE,), sure=True)
            named = self._text(type_, scope)
            self._flows.entered.append(Mention(named, queued, scope.file))
            self._flows.child_types |= {named} if named is not None else set()
        elif self._project.sdk_name(call.func, scope) == "RetryPolicy":
            self._mention(self._flows.entered, scope, keyword(call, "exhausted_to"), None)
        elif name == "schedule_create":
            self._schedule(call, keyword(call, "target"), scope)
        elif "claim" in name or name == "queue":
            states = keyword(call, "state", "states")
            type_ = keyword(call, "type") or (call.args[0] if call.args else None)
            self._mention(self._flows.claimed, scope, states, type_)
            self._mention(self._flows.entered, scope, keyword(call, "initial_state"), None)
        elif name.startswith(("create", "enqueue", "start")):
            states = keyword(call, "state", "initial_state")
            self._mention(self._flows.entered, scope, states, keyword(call, "type"))
            receiver = call.func.value if isinstance(call.func, ast.Attribute) else call.func
            names_a_state = states is not None or has_open_arguments(call)
            started = self._text(keyword(call, "type"), scope)
            in_partition = not is_none(keyword(call, "partition_key"))
            flow = self._only_workflow_of(receiver, scope)
            self._flows.starts.append(Start(flow, started, names_a_state, in_partition))
            if name in _BEGINS and (flow is None or states is not None):
                self._begin(call, scope, flow, started, states)
        elif name.startswith(("transition", "step", "advance")):
            self._mention(self._flows.entered, scope, keyword(call, "to_state"), None)

    def _begin(
        self,
        call: ast.Call,
        scope: Scope,
        flow: Workflow | None,
        type_: str | None,
        states: ast.expr | None,
    ) -> None:
        """Note where ``client.create`` starts a Flow. Without a state that is ``queued``."""
        named = Names((FIRST_STATE,), sure=not has_open_arguments(call))
        if states is not None:
            read = self._project.name_list(states, scope)
            if read is None:
                return
            named = read
        elif has_open_arguments(call):
            return
        if flow is None:
            receiver = call.func.value if isinstance(call.func, ast.Attribute) else call.func
            is_client = self._is_a_client(receiver, scope)
            if type_ is None or is_client is False or not _uses_sdk(scope.file):
                return
            named = named._replace(sure=named.sure and is_client is True)
        is_named = states is not None
        self._flows.begins.append(Begin(flow, type_, named, is_named, call, scope.file))

    def _is_a_client(self, node: ast.expr, scope: Scope, steps: int = 0) -> bool | None:
        """Whether an object is a client of this SDK. ``None`` when nobody can tell."""
        if steps > 5:
            return None
        found = self._project.resolve(node, scope)
        if isinstance(found, Outside):
            return found.name.startswith("ferricstore.")
        if found is None and isinstance(node, ast.Attribute) and node.attr in ("client", "flow"):
            return self._is_a_client(node.value, scope, steps + 1)
        if found is None:
            noted = self._project.annotation(node, scope)
            if noted is not None:
                return self._is_a_client(*noted, steps + 1)
            origins = self._project.origins(
                node, scope, lambda *each: self._project.annotation(*each) is not None
            )
            given = {self._is_a_client(*each, steps + 1) for each in origins}
            return given.pop() if len(given) == 1 else None
        value, where = found
        if isinstance(value, ast.Await):
            return self._is_a_client(value.value, where, steps + 1)
        if isinstance(value, ast.Call):
            maker = self._project.resolve(value.func, where)
            if isinstance(maker, Bound) and isinstance(
                maker.node, (ast.FunctionDef, ast.AsyncFunctionDef)
            ):
                inner = self._project.inner_scope(maker.node, maker.scope)
                made = {
                    self._is_a_client(answer, inner, steps + 1)
                    for answer in returned_values(maker.node)
                }
                return made.pop() if len(made) == 1 else None
            return self._is_a_client(value.func, where, steps + 1) if maker is not None else None
        return False if isinstance(value, ast.ClassDef) else None

    def _schedule(self, call: ast.Call, target: ast.expr | None, scope: Scope) -> None:
        """The Flow that a schedule makes each time. Without a state it starts in ``queued``."""
        fields = _written_fields(target)
        if fields is None:
            # It may be filled elsewhere, and start anywhere.
            self._flows.entered.append(Mention(None, None, scope.file))
            return
        type_ = self._text(fields.get("type"), scope)
        state = fields.get("state")
        states = Names((FIRST_STATE,), sure=True)
        named = states if state is None else self._project.name_list(state, scope)
        self._flows.entered.append(Mention(type_, named, scope.file))
        in_partition = not is_none(fields.get("partition_key"))
        self._flows.starts.append(Start(None, type_, True, in_partition))
        if type_ is not None and named is not None:
            begin = Begin(None, type_, named, state is not None, call, scope.file)
            self._flows.begins.append(begin)

    def _mention(
        self,
        mentions: list[Mention],
        scope: Scope,
        states: ast.expr | None,
        type_: ast.expr | None,
    ) -> None:
        if states is not None:
            named = self._project.name_list(states, scope)
            mentions.append(Mention(self._text(type_, scope), named, scope.file))

    def _signal(self, call: ast.Call, scope: Scope) -> None:
        enters = keyword(call, "transition_to")
        if enters is None and not has_open_arguments(call):
            return  # It only leaves a note.
        receiver = call.func.value if isinstance(call.func, ast.Attribute) else call.func
        self._flows.signals.append(
            Signal(
                self._project.name_list(keyword(call, "if_state"), scope),
                self._project.names(enters, scope),
                self._only_workflow_of(receiver, scope),
                call,
                scope.file,
            )
        )


def _written_fields(table: ast.expr | None) -> dict[str, ast.expr] | None:
    """The entries of ``{"type": "order"}`` or ``dict(type="order")``, when all can be read."""
    if isinstance(table, ast.Call) and isinstance(table.func, ast.Name) and not table.args:
        if table.func.id != "dict" or has_open_arguments(table):
            return None
        return {item.arg: item.value for item in table.keywords if item.arg is not None}
    if not isinstance(table, ast.Dict):
        return None
    fields = {
        key.value: value
        for key, value in zip(table.keys, table.values, strict=True)
        if isinstance(key, ast.Constant) and isinstance(key.value, str)
    }
    return fields if len(fields) == len(table.keys) else None


_UNKNOWN = ast.Constant(None)
# The calls of a client, and of a workflow, that make Flows.
_BEGINS = frozenset(
    {"create", "create_many", "enqueue", "enqueue_many", "start", "start_and_claim", "start_flow"}
)


def _policy(call: ast.Call, scope: Scope) -> Bound | None:
    policy = keyword(call, "retry_policy", "retry")
    return Bound(policy, scope) if policy is not None else None


def _has_handlers(flow: Workflow) -> bool:
    return bool(flow.handlers) or any(part.what == _STATE_NAME for part in flow.unread)


def _variable(call: ast.Call, scope: Scope) -> str | None:
    """The name that the code gives to what a call returns."""
    for name, values in scope.names.items():
        if any(value is call for _line, value in values):
            return name
    return None


def _uses_sdk(file: SourceFile) -> bool:
    return any(
        (
            isinstance(node, ast.ImportFrom)
            and (node.module or "").partition(".")[0] == "ferricstore"
        )
        or (
            isinstance(node, ast.Import)
            and any(alias.name.partition(".")[0] == "ferricstore" for alias in node.names)
        )
        for node in ast.walk(file.tree)
    )


__all__ = [
    "FIRST_STATE",
    "Begin",
    "Flows",
    "Handler",
    "Mention",
    "Signal",
    "Workflow",
    "find_flows",
]
