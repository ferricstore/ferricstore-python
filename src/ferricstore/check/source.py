"""Python files that are read but never run, and what the names in them stand for."""

from __future__ import annotations

import ast
import builtins
import io
import re
import sys
import tokenize
import warnings
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from functools import cached_property
from itertools import takewhile
from pathlib import Path
from typing import NamedTuple

FunctionNode = ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda
_SDK = "ferricstore"
_SKIPPED_FOLDERS = frozenset({"__pycache__", "node_modules", "site-packages"})
_COMMENT = re.compile(r"#\s*flow:\s*([^#]*)")
# Functions of Python that make a list of another one, with the same things in it.
_COPIES = frozenset(f"builtins.{name}" for name in ("frozenset", "list", "set", "sorted", "tuple"))
# A chain of names this long is a loop of names.
_MAX_STEPS = 50


class Imported(NamedTuple):
    """A name that an import statement made."""

    module: str
    name: str | None
    level: int


class Parameter(NamedTuple):
    """A name that the caller of a function fills in."""


class Unreadable(NamedTuple):
    """A name with a value that only running the code would tell."""

    # The list that a loop takes it from.
    item_of: ast.expr | None = None


Value = ast.expr | ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef
Binding = Value | Imported | Parameter | Unreadable


@dataclass(eq=False)
class Scope:
    """A module, class or function, and the names that are set in it."""

    node: ast.AST
    file: SourceFile
    parent: Scope | None = None
    names: dict[str, list[tuple[int, Binding]]] = field(default_factory=dict)

    def bind(self, name: str, line: int, value: Binding) -> None:
        """Note that a line gives a name this value."""
        self.names.setdefault(name, []).append((line, value))

    def enclosing_class(self) -> Scope | None:
        """The class whose method this is, or is in."""
        scope: Scope | None = self
        while scope is not None and not isinstance(scope.node, ast.ClassDef):
            scope = scope.parent
        return scope


class Bound(NamedTuple):
    """A value in the code, and the scope its own names belong to."""

    node: Value
    scope: Scope


class Outside(NamedTuple):
    """Something of a module that is not among the files, by its full name."""

    name: str
    importer: SourceFile


Found = Bound | Outside


class Unread(NamedTuple):
    """A piece of code that says something about a workflow, and that cannot be read."""

    node: ast.AST
    file: SourceFile
    what: str


class Names(NamedTuple):
    """The texts that an expression may be. ``sure`` when each of them really can occur."""

    values: tuple[str, ...]
    sure: bool


@dataclass(eq=False)
class SourceFile:
    """One file, parsed."""

    path: Path
    label: str
    text: str
    tree: ast.Module
    comments: dict[int, str]
    scope: Scope = field(init=False)
    calls: list[tuple[ast.Call, Scope]] = field(default_factory=list)
    functions: list[tuple[ast.FunctionDef | ast.AsyncFunctionDef, Scope]] = field(
        default_factory=list
    )
    classes: list[Bound] = field(default_factory=list)
    star_imports: list[Imported] = field(default_factory=list)
    scopes: dict[ast.AST, Scope] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Collect the names of every scope."""
        self.scope = Scope(self.tree, self)
        _Binder(self).visit_all(self.tree.body, self.scope)

    @cached_property
    def parents(self) -> dict[ast.AST, ast.AST]:
        """What each node is in."""
        return {child: node for node in ast.walk(self.tree) for child in ast.iter_child_nodes(node)}

    def around(self, node: ast.AST) -> Iterator[ast.AST]:
        """What a node is in, nearest first."""
        while node in self.parents:
            node = self.parents[node]
            yield node

    def scope_of(self, node: ast.AST) -> Scope:
        """The scope that the names of a node belong to."""
        return next(
            (self.scopes[part] for part in self.around(node) if part in self.scopes), self.scope
        )

    def code(self, node: ast.AST) -> str:
        """The code of a node as it is written, or on one line when it takes several."""
        written = ast.get_source_segment(self.text, node)
        return written if written and "\n" not in written else ast.unparse(node)


class _Binder:
    """Fills the scopes of a file, and lists its calls, functions and classes."""

    def __init__(self, file: SourceFile) -> None:
        self._file = file

    def visit_all(self, nodes: Iterable[ast.AST], scope: Scope) -> None:
        for node in nodes:
            self.visit(node, scope)

    def visit(self, node: ast.AST, scope: Scope) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            self._function(node, scope)
            return
        if isinstance(node, ast.ClassDef):
            scope.bind(node.name, node.lineno, node)
            self._file.classes.append(Bound(node, scope))
            self.visit_all([*node.decorator_list, *node.bases, *node.keywords], scope)
            self.visit_all(node.body, self._inner(node, scope))
            return
        if isinstance(node, ast.Call):
            self._file.calls.append((node, scope))
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            self._import(node, scope)
        else:
            self._assignment(node, scope)
        self.visit_all(ast.iter_child_nodes(node), scope)

    def _inner(self, node: ast.AST, scope: Scope) -> Scope:
        inner = Scope(node, self._file, scope)
        self._file.scopes[node] = inner
        return inner

    def _function(self, node: FunctionNode, scope: Scope) -> None:
        outside: list[ast.AST] = [*node.args.defaults, *(d for d in node.args.kw_defaults if d)]
        inner = self._inner(node, scope)
        for name in parameters(node):
            inner.bind(name, node.lineno, Parameter())
        if isinstance(node, ast.Lambda):
            self.visit_all(outside, scope)
            self.visit(node.body, inner)
            return
        scope.bind(node.name, node.lineno, node)
        self._file.functions.append((node, scope))
        self.visit_all([*outside, *node.decorator_list], scope)
        self.visit_all(node.body, inner)

    def _import(self, node: ast.Import | ast.ImportFrom, scope: Scope) -> None:
        for alias in node.names:
            if isinstance(node, ast.Import):
                # ``import a.b`` makes the name ``a``.
                module = alias.name if alias.asname else alias.name.partition(".")[0]
                scope.bind(alias.asname or module, node.lineno, Imported(module, None, 0))
            elif alias.name == "*":
                self._file.star_imports.append(Imported(node.module or "", None, node.level))
            else:
                scope.bind(
                    alias.asname or alias.name,
                    node.lineno,
                    Imported(node.module or "", alias.name, node.level),
                )

    def _assignment(self, node: ast.AST, scope: Scope) -> None:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                self._target(target, node.value, scope)
        elif isinstance(node, ast.AnnAssign):
            if node.value is not None:
                self._target(node.target, node.value, scope)
        elif isinstance(node, ast.NamedExpr):
            self._target(node.target, node.value, scope)
        elif isinstance(node, ast.withitem):
            if node.optional_vars is not None:
                self._target(node.optional_vars, node.context_expr, scope)
        elif isinstance(node, (ast.For, ast.AsyncFor)) and isinstance(node.target, ast.Name):
            scope.bind(node.target.id, node.target.lineno, Unreadable(node.iter))
        elif isinstance(node, (ast.AugAssign, ast.For, ast.AsyncFor)):
            self._target(node.target, None, scope)
        elif isinstance(node, ast.ExceptHandler) and node.name:
            scope.bind(node.name, node.lineno, Unreadable())

    def _target(self, target: ast.expr, value: ast.expr | None, scope: Scope) -> None:
        bound: Binding = Unreadable() if value is None else value
        if isinstance(target, ast.Name):
            scope.bind(target.id, target.lineno, bound)
        elif isinstance(target, ast.Attribute):
            owner = scope.enclosing_class()
            if owner is not None and _is_self(target.value, scope):
                owner.bind(target.attr, target.lineno, bound)
        elif isinstance(target, (ast.Tuple, ast.List)):
            for part, given in zip(target.elts, _shared_out(target, value), strict=True):
                self._target(part, given, scope)
        elif isinstance(target, ast.Starred):
            self._target(target.value, None, scope)


def _shared_out(target: ast.Tuple | ast.List, value: ast.expr | None) -> Sequence[ast.expr | None]:
    """What each name of ``A, B = "a", "b"`` gets."""
    if (
        isinstance(value, (ast.Tuple, ast.List))
        and len(value.elts) == len(target.elts)
        and not any(isinstance(part, ast.Starred) for part in (*target.elts, *value.elts))
    ):
        return value.elts
    return [None] * len(target.elts)


def parameters(node: FunctionNode) -> list[str]:
    """The names of a function's parameters, in order."""
    args = node.args
    found = [arg.arg for arg in (*args.posonlyargs, *args.args)]
    found += [args.vararg.arg] if args.vararg else []
    found += [arg.arg for arg in args.kwonlyargs]
    return found + ([args.kwarg.arg] if args.kwarg else [])


def arguments(call: ast.Call, function: FunctionNode, skipped: int = 0) -> dict[str, ast.expr]:
    """What a call gives for the parameters of a function, as far as it can be read.

    ``skipped`` is 1 for a method, which gets ``self`` without being given it.
    """
    args = function.args
    by_place = [arg.arg for arg in (*args.posonlyargs, *args.args)][skipped:]
    # Nobody knows how many arguments ``*values`` stands for.
    known = takewhile(lambda value: not isinstance(value, ast.Starred), call.args)
    given = dict(zip(by_place, known, strict=False))
    by_name = {arg.arg for arg in (*args.args, *args.kwonlyargs)}
    given.update({item.arg: item.value for item in call.keywords if item.arg in by_name})
    return given


def defaults(call: ast.Call, function: FunctionNode) -> dict[str, ast.expr]:
    """What parameters are when a call does not give them. Empty when that cannot be told."""
    if has_open_arguments(call) or any(isinstance(value, ast.Starred) for value in call.args):
        return {}
    return all_defaults(function)


def all_defaults(function: FunctionNode) -> dict[str, ast.expr]:
    """What the parameters of a function are when nothing is given for them."""
    args = function.args
    places = [arg.arg for arg in (*args.posonlyargs, *args.args)]
    found = dict(zip(reversed(places), reversed(args.defaults), strict=False))
    pairs = zip(args.kwonlyargs, args.kw_defaults, strict=True)
    return found | {arg.arg: value for arg, value in pairs if value is not None}


def is_static(function: ast.AST) -> bool:
    """Whether a method is called without its object."""
    return any(
        isinstance(decorator, ast.Name) and decorator.id == "staticmethod"
        for decorator in getattr(function, "decorator_list", ())
    )


def gets_self(function: FunctionNode, scope: Scope | None) -> bool:
    """Whether this is a method, so that a call does not give its first parameter."""
    return scope is not None and isinstance(scope.node, ast.ClassDef) and not is_static(function)


def _is_self(node: ast.expr, scope: Scope) -> bool:
    """Whether this is the first parameter of a method, as seen in it or in a function in it."""
    if not isinstance(node, ast.Name):
        return False
    inner: Scope | None = scope
    while inner is not None and not isinstance(inner.node, ast.ClassDef):
        if node.id in inner.names:
            function = inner.node
            return (
                isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda))
                and gets_self(function, inner.parent)
                and parameters(function)[:1] == [node.id]
            )
        inner = inner.parent
    return False


def keyword(call: ast.Call, *names: str) -> ast.expr | None:
    """The value of the first of these arguments that a call names."""
    return next((item.value for item in call.keywords if item.arg in names), None)


def is_none(node: ast.expr | None) -> bool:
    """Whether a value is left out, or written as ``None``."""
    return node is None or (isinstance(node, ast.Constant) and node.value is None)


def root_name(node: ast.AST) -> str | None:
    """``ctx`` for ``ctx.flow.signal``."""
    while isinstance(node, ast.Attribute):
        node = node.value
    return node.id if isinstance(node, ast.Name) else None


def has_open_arguments(call: ast.Call) -> bool:
    """Whether a call passes ``**something``, so that not all of its arguments can be read."""
    return any(item.arg is None for item in call.keywords)


def has_a_time(node: ast.AST) -> bool:
    """Whether a move says when the next handler runs: ``run_at_ms=deadline``."""
    return isinstance(node, ast.Call) and not is_none(keyword(node, "run_at_ms"))


def returned_values(function: ast.FunctionDef | ast.AsyncFunctionDef) -> Iterator[ast.expr]:
    """What the ``return`` lines of a function return, without those of functions in it."""
    waiting: list[ast.AST] = list(function.body)
    while waiting:
        node = waiting.pop(0)
        if isinstance(node, ast.Return) and node.value is not None:
            yield node.value
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
            waiting.extend(ast.iter_child_nodes(node))


class BadInputError(Exception):
    """A path that is missing, or a file that is not Python. The text names all of them."""


class Project:
    """All files of a run, and the way from a name to what it stands for."""

    def __init__(self, files: Sequence[SourceFile]) -> None:
        """Take the parsed files."""
        self.files = files
        self._by_path = {file.path: file for file in files}
        self._modules = {
            file.path.parent.name if file.path.stem == "__init__" else file.path.stem
            for file in files
        }
        self._located: dict[tuple[Path, int, str], SourceFile | None] = {}
        self._texts: dict[str, list[ast.Constant]] | None = None
        self._callers: dict[ast.AST, list[tuple[ast.Call, Scope]]] | None = None
        # Each question is asked once. ``None`` stands there while the answer is looked for, so
        # that names which lead in a circle come to an end.
        self._imports: dict[tuple[Imported, Path], Found | None] = {}
        self._names: dict[ast.expr, Names | None] = {}
        self._given: dict[tuple[FunctionNode, str], list[tuple[ast.expr, Scope]]] = {}

    @classmethod
    def read(cls, paths: Sequence[Path]) -> Project:
        """Parse the files and folders.

        Raises:
            BadInputError: A path is missing, or a file cannot be parsed.
        """
        files: dict[Path, SourceFile] = {}
        problems: list[str] = []
        for root in paths:
            if not root.exists():
                problems.append(f"{root}: no such file or folder")
            for path in _python_files(root) if root.is_dir() else [root] if root.exists() else []:
                full = path.resolve()
                if full in files:
                    continue
                try:
                    files[full] = _parse(path, full)
                except RecursionError:
                    problems.append(f"{path}: nested too deeply to be read")
                except (SyntaxError, ValueError, OSError) as error:
                    problems.append(f"{path}: {error or type(error).__name__}")
        if problems:
            raise BadInputError("\n".join(problems))
        return cls(list(files.values()))

    def resolve(self, node: ast.expr, scope: Scope, steps: int = 0) -> Found | None:
        """Tell what a name, or a name of a name, stands for. ``None`` when it cannot be read."""
        if steps > _MAX_STEPS:
            return None
        if isinstance(node, ast.Name):
            bound = self._lookup(node, scope)
            if bound is None:
                return self._unbound(node.id, scope.file, steps)
            return self._follow(bound[0], bound[1], steps)
        if not isinstance(node, ast.Attribute):
            return Bound(node, scope)
        if _is_self(node.value, scope):
            owner = scope.enclosing_class()
            return self._member(owner, node.attr, steps) if owner is not None else None
        base = self.resolve(node.value, scope, steps + 1)
        if isinstance(base, Outside):
            return self._import(Imported(base.name, node.attr, 0), base.importer, steps + 1)
        if isinstance(base, Bound):
            return self._attribute(base, node.attr, steps)
        return None

    def given(self, node: ast.expr, scope: Scope) -> list[tuple[ast.expr, Scope]]:
        """What the calls of a function give for one of its parameters."""
        found = self._parameter(node, scope)
        if found is None:
            return []
        function, owner, name = found
        if (function, name) not in self._given:
            skipped = gets_self(function, owner.parent)
            called = self._calls_of(function)
            if skipped and owner.parent and getattr(function, "name", "") == "__init__":
                called = [*called, *self._calls_of(owner.parent.node)]
            calls = [(arguments(call, function, skipped), where) for call, where in called]
            values = [(given[name], where) for given, where in calls if name in given]
            self._given[function, name] = values
        return self._given[function, name]

    def origins(
        self,
        node: ast.expr,
        scope: Scope,
        is_known: Callable[[ast.expr, Scope], bool] = lambda _node, _scope: False,
    ) -> list[tuple[ast.expr, Scope]]:
        """What a parameter is in the end, when functions hand it on to each other.

        A parameter that nobody gives is an end too, and one that ``is_known`` says yes to.
        """
        found: list[tuple[ast.expr, Scope]] = []
        seen = {self.identity(node, scope)}
        waiting = [*reversed(self.given(node, scope))]
        while waiting:
            each = waiting.pop()
            identity = self.identity(*each)
            if identity in seen:
                continue
            seen.add(identity)
            given = [] if is_known(*each) else self.given(*each)
            waiting += reversed(given)
            if not given:
                found.append(each)
        return found

    def identity(self, node: ast.expr, scope: Scope) -> object:
        """The same for each place that names one parameter, and else the place itself."""
        found = self._parameter(node, scope)
        return node if found is None else (found[0], found[2])

    def values_of(self, node: ast.Name, scope: Scope) -> list[tuple[ast.expr, Scope]]:
        """All that a name may be, when that is more than one thing: each value that it gets."""
        values, owner = self._bindings(node.id, scope) or ([], scope)
        written = [(value, owner) for _line, value in values if isinstance(value, ast.expr)]
        if len(written) == len(values) > 1:
            return written
        first = values[0][1] if len(values) == 1 else None
        if not isinstance(first, Unreadable) or first.item_of is None:
            return []
        found = self.resolve(first.item_of, owner)
        items = found.node if isinstance(found, Bound) else None
        if not isinstance(found, Bound) or not isinstance(items, (ast.List, ast.Set, ast.Tuple)):
            return []
        is_whole = not any(isinstance(item, ast.Starred) for item in items.elts)
        return [(item, found.scope) for item in items.elts] if is_whole else []

    def assigned(self, node: ast.expr, scope: Scope) -> tuple[ast.expr, Scope] | None:
        """The code that gave a name its value, also when that only says ``uuid4().hex``."""
        bound = self._lookup(node, scope) if isinstance(node, ast.Name) else None
        if bound is None or not isinstance(bound[0], ast.expr):
            return None
        return bound[0], bound[1]

    def default(self, node: ast.expr, scope: Scope) -> tuple[ast.expr, Scope] | None:
        """What a parameter is when a call of its function does not give it."""
        found = self._parameter(node, scope)
        if found is None:
            return None
        function, owner, name = found
        value = all_defaults(function).get(name)
        return (value, owner.parent or owner) if value is not None else None

    def annotation(self, node: ast.expr, scope: Scope) -> tuple[ast.expr, Scope] | None:
        """The type that a function writes at one of its parameters."""
        found = self._parameter(node, scope)
        if found is None:
            return None
        function, owner, name = found
        args = function.args
        for arg in (*args.posonlyargs, *args.args, *args.kwonlyargs):
            if arg.arg == name and arg.annotation is not None:
                return arg.annotation, owner.parent or owner
        return None

    def _parameter(self, node: ast.expr, scope: Scope) -> tuple[FunctionNode, Scope, str] | None:
        """The function that a name is a parameter of, its scope, and the parameter.

        ``self.router`` is one too, when ``__init__`` says ``self.router = router``.
        """
        if isinstance(node, ast.Attribute) and _is_self(node.value, scope):
            owner = scope.enclosing_class()
            values = owner.names.get(node.attr, []) if owner is not None else []
            maker = owner.names.get("__init__", []) if owner is not None else []
            if len(values) != 1 or len(maker) != 1 or not isinstance(maker[0][1], ast.FunctionDef):
                return None
            given, scope = values[0][1], self.inner_scope(maker[0][1], scope)
            return self._parameter(given, scope) if isinstance(given, ast.Name) else None
        bound = self._lookup(node, scope) if isinstance(node, ast.Name) else None
        if bound is None or not isinstance(node, ast.Name) or not isinstance(bound[0], Parameter):
            return None
        function = bound[1].node
        if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            return None
        return function, bound[1], node.id

    def function(self, call: ast.Call, scope: Scope) -> tuple[FunctionNode, Scope] | None:
        """The function of your own that a call is for."""
        found = self.resolve(call.func, scope)
        if isinstance(found, Bound) and isinstance(
            found.node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)
        ):
            return found.node, found.scope
        return None

    def _calls_of(self, function: ast.AST) -> list[tuple[ast.Call, Scope]]:
        if self._callers is None:
            self._callers = {}
            for file in self.files:
                for call, scope in file.calls:
                    found = self.resolve(call.func, scope)
                    if isinstance(found, Bound):
                        self._callers.setdefault(found.node, []).append((call, scope))
        return self._callers.get(function, [])

    def sdk_name(self, node: ast.expr, scope: Scope) -> str | None:
        """The name of a function or class of this SDK, whatever the code calls it."""
        found = self.resolve(node, scope)
        if isinstance(found, Outside) and found.name.startswith(f"{_SDK}."):
            return found.name.rpartition(".")[2]
        return None

    def names(self, node: ast.expr | None, scope: Scope, steps: int = 0) -> Names | None:
        """The texts an expression may be, or ``None`` when that cannot be read."""
        if node is None or steps > _MAX_STEPS:
            return None
        if isinstance(node, ast.Constant):
            return Names((node.value,), sure=True) if isinstance(node.value, str) else None
        if node not in self._names:
            self._names[node] = None
            self._names[node] = self._read_names(node, scope, steps)
        return self._names[node]

    def _read_names(self, node: ast.expr, scope: Scope, steps: int) -> Names | None:
        if isinstance(node, ast.Await):
            return self.names(node.value, scope, steps + 1)
        if isinstance(node, ast.IfExp):
            return either([self.names(part, scope, steps + 1) for part in (node.body, node.orelse)])
        if isinstance(node, ast.Name):
            bound = self._bindings(node.id, scope)
            if bound is not None and len(bound[0]) > 1:
                parts = [
                    self.names(value, bound[1], steps + 1) if isinstance(value, ast.expr) else None
                    for _line, value in bound[0]
                ]
                together = either(parts)
                return together and Names(together.values, sure=False)
        elif isinstance(node, (ast.Subscript, ast.Call)):
            return self._from_a_table(node, scope, steps + 1) or self._returned(
                node, scope, steps + 1
            )
        elif not isinstance(node, ast.Attribute):
            return None
        found = self.resolve(node, scope, steps + 1)
        if isinstance(found, Bound) and isinstance(found.node, ast.expr) and found.node is not node:
            return self.names(found.node, found.scope, steps + 1)
        if isinstance(node, ast.Attribute) and node.attr == "value":
            return self.names(node.value, scope, steps + 1)
        return None

    def _from_a_table(
        self, node: ast.Subscript | ast.Call, scope: Scope, steps: int
    ) -> Names | None:
        """The texts of ``NEXT["paid"]`` and ``NEXT.get(key, "ship")``. A table may be changed."""
        found = self.entries(node, scope, steps)
        if found is None:
            return None
        together = either([self.names(value, where, steps) for value, where in found])
        return together and Names(together.values, sure=False)

    def entries(
        self, node: ast.Subscript | ast.Call, scope: Scope, steps: int = 0
    ) -> list[tuple[ast.expr, Scope]] | None:
        """What ``NEXT["paid"]`` and ``NEXT.get(key, "ship")`` may be. ``None`` for no table."""
        others: list[ast.expr] = []
        if isinstance(node, ast.Subscript):
            table, key = node.value, node.slice
        elif isinstance(node.func, ast.Attribute) and node.func.attr == "get" and node.args:
            table, key, others = node.func.value, node.args[0], node.args[1:]
        else:
            return None
        found = self.resolve(table, scope, steps)
        if not isinstance(found, Bound):
            return None
        if isinstance(found.node, ast.Dict):
            keys: list[ast.expr | None] = found.node.keys
            values = found.node.values
        elif isinstance(found.node, (ast.List, ast.Tuple)):
            values = found.node.elts
            keys = [ast.Constant(index) for index in range(len(values))]
        else:
            return None
        if isinstance(key, ast.Constant) and all(isinstance(each, ast.Constant) for each in keys):
            values = [
                value
                for each, value in zip(keys, values, strict=True)
                if isinstance(each, ast.Constant) and each.value == key.value
            ]
        return [*((value, found.scope) for value in values), *((other, scope) for other in others)]

    def _returned(self, node: ast.expr, scope: Scope, steps: int) -> Names | None:
        """The texts that a function of your own returns."""
        found = self.resolve(node.func, scope, steps) if isinstance(node, ast.Call) else None
        if (
            not isinstance(found, Bound)
            or not isinstance(found.node, (ast.FunctionDef, ast.AsyncFunctionDef))
            or found.node.decorator_list
        ):
            return None
        inner = self.inner_scope(found.node, found.scope)
        answers = sorted(returned_values(found.node), key=lambda answer: answer.lineno)
        return either([self.names(answer, inner, steps) for answer in answers])

    def name_list(self, node: ast.expr | None, scope: Scope) -> Names | None:
        """The texts in a list, tuple or set, or the one text that is given in place of one."""
        held = self._held(node, scope)
        return self.names(node, scope) if held is None else either(held)

    def _held(
        self, node: ast.expr | None, scope: Scope, steps: int = 0
    ) -> list[Names | None] | None:
        """The texts in ``[*OPEN, "paid"]`` or ``list(OPEN)``. ``None`` when it is no list."""
        if steps > _MAX_STEPS:
            return None
        if isinstance(node, (ast.List, ast.Tuple, ast.Set)):
            texts: list[Names | None] = []
            for part in node.elts:
                if isinstance(part, ast.Starred):
                    texts += self._held(part.value, scope, steps + 1) or [None]
                else:
                    texts.append(self.names(part, scope))
            return texts
        found = self.resolve(node, scope) if node is not None else None
        if isinstance(node, (ast.Name, ast.Attribute)) and isinstance(found, Bound):
            if isinstance(found.node, ast.expr) and found.node is not node:
                return self._held(found.node, found.scope, steps + 1)
        elif isinstance(node, ast.Call) and len(node.args) == 1 and not node.keywords:
            maker = self.resolve(node.func, scope)
            if isinstance(maker, Outside) and maker.name in _COPIES:
                return self._held(node.args[0], scope, steps + 1)
        return None

    def mentions(self, text: str) -> list[ast.Constant]:
        """Every place where the code has exactly this text in quotes."""
        if self._texts is None:
            self._texts = {}
            for file in self.files:
                for node in ast.walk(file.tree):
                    if isinstance(node, ast.Constant) and isinstance(node.value, str):
                        self._texts.setdefault(node.value, []).append(node)
        return self._texts.get(text, [])

    def inner_scope(self, node: ast.AST, scope: Scope) -> Scope:
        """The scope that a function or class makes."""
        return scope.file.scopes[node]

    def lineage(self, class_: Bound) -> tuple[list[Bound], set[str], list[Unread]]:
        """A class with the classes it inherits from, nearest first.

        Returns:
            The classes that are among the files, the names of those of the SDK, and the base
            classes that cannot be read.
        """
        classes: list[Bound] = []
        from_sdk: set[str] = set()
        unread: list[Unread] = []
        waiting = [class_]
        while waiting:
            current = waiting.pop(0)
            if any(current.node is known.node for known in classes):
                continue
            classes.append(current)
            for base in current.node.bases if isinstance(current.node, ast.ClassDef) else ():
                named = base.value if isinstance(base, ast.Subscript) else base
                found = self.resolve(named, current.scope)
                if isinstance(found, Bound) and isinstance(found.node, ast.ClassDef):
                    waiting.append(found)
                elif isinstance(found, Outside) and found.name.startswith(f"{_SDK}."):
                    from_sdk.add(found.name.rpartition(".")[2])
                elif not is_standard(found):
                    file = current.scope.file
                    unread.append(Unread(base, file, "the class it inherits from"))
        return classes, from_sdk, unread

    def _lookup(self, node: ast.Name, scope: Scope) -> tuple[Binding, Scope] | None:
        """The value a name has at this place: the last one it got before."""
        bound = self._bindings(node.id, scope)
        if bound is None:
            return None
        values, owner = bound
        before = [value for line, value in values if owner is not scope or line <= node.lineno]
        return (before or [values[0][1]])[-1], owner

    def _bindings(self, name: str, scope: Scope) -> tuple[list[tuple[int, Binding]], Scope] | None:
        current: Scope | None = scope
        while current is not None:
            # As in Python, a function does not see the names of the class it is in.
            if name in current.names and (
                current is scope or not isinstance(current.node, ast.ClassDef)
            ):
                return current.names[name], current
            current = current.parent
        return None

    def _unbound(self, name: str, file: SourceFile, steps: int) -> Found | None:
        for star in file.star_imports:
            found = self._import(star._replace(name=name), file, steps + 1)
            if found is not None:
                return found
        return Outside(f"builtins.{name}", file) if hasattr(builtins, name) else None

    def _follow(self, value: Binding, scope: Scope, steps: int) -> Found | None:
        if isinstance(value, Imported):
            return self._import(value, scope.file, steps + 1)
        if isinstance(value, (Parameter, Unreadable)):
            return None
        if isinstance(value, (ast.Name, ast.Attribute)):
            return self.resolve(value, scope, steps + 1)
        return Bound(value, scope)

    def _attribute(self, base: Bound, name: str, steps: int) -> Found | None:
        if isinstance(base.node, ast.ClassDef):
            return self._member(self.inner_scope(base.node, base.scope), name, steps)
        if isinstance(base.node, ast.Call):
            made = self.resolve(base.node.func, base.scope, steps + 1)
            if isinstance(made, Bound) and isinstance(made.node, ast.ClassDef):
                return self._member(self.inner_scope(made.node, made.scope), name, steps)
        return None

    def _member(self, class_scope: Scope, name: str, steps: int) -> Found | None:
        if class_scope.parent is None or not isinstance(class_scope.node, ast.ClassDef):
            return None
        for class_ in self.lineage(Bound(class_scope.node, class_scope.parent))[0]:
            scope = self.inner_scope(class_.node, class_.scope)
            if name in scope.names:
                return self._follow(scope.names[name][-1][1], scope, steps)
        return None

    def _import(self, imported: Imported, importer: SourceFile, steps: int) -> Found | None:
        key = (imported, importer.path)
        if key not in self._imports:
            self._imports[key] = None
            self._imports[key] = self._read_import(imported, importer, steps)
        return self._imports[key]

    def _read_import(self, imported: Imported, importer: SourceFile, steps: int) -> Found | None:
        module, name, level = imported
        full = f"{module}.{name}" if module and name else module or name or ""
        # This SDK is known by name, also when its own code is among the files.
        if steps > _MAX_STEPS or (level == 0 and full.partition(".")[0] == _SDK):
            return Outside(full, importer) if steps <= _MAX_STEPS else None
        file = self._locate(module, level, importer)
        if name is not None and file is not None:
            if name in file.scope.names:
                return self._follow(file.scope.names[name][-1][1], file.scope, steps)
            if file.star_imports:
                return self._unbound(name, file, steps)
            if self._locate(full, level, importer) is None:
                return None
        return Outside(full, importer) if level == 0 else self._relative(imported, importer)

    def _relative(self, imported: Imported, importer: SourceFile) -> Found | None:
        """``from . import module``: go on with the module's name as seen from its folder."""
        full = ".".join(part for part in (imported.module, imported.name) if part)
        file = self._locate(full, imported.level, importer)
        if file is None:
            return None
        is_package = file.path.stem == "__init__"
        return Outside(file.path.parent.name if is_package else file.path.stem, file)

    def _locate(self, module: str, level: int, importer: SourceFile) -> SourceFile | None:
        if module and module.rpartition(".")[2] not in self._modules:
            return None
        key = (importer.path.parent, level, module)
        if key not in self._located:
            self._located[key] = self._search(module.split(".") if module else [], level, importer)
        return self._located[key]

    def _search(self, parts: list[str], level: int, importer: SourceFile) -> SourceFile | None:
        folders = importer.path.parents
        if level:
            bases = [folders[level - 1]] if level <= len(folders) else []
        else:
            bases = [base for folder in folders for base in (folder, folder / "src")]
        for base in bases:
            place = base.joinpath(*parts)
            for path in (place.parent / f"{place.name}.py", place / "__init__.py"):
                if path in self._by_path:
                    return self._by_path[path]
        return None


def is_standard(found: Found | None) -> bool:
    """Whether this is a part of Python itself, which knows nothing of workflows."""
    root = found.name.partition(".")[0] if isinstance(found, Outside) else ""
    return root in sys.stdlib_module_names or root == "builtins"


def either(parts: Sequence[Names | None]) -> Names | None:
    """The texts of several expressions, of which the code uses one."""
    values: dict[str, None] = {}
    sure = True
    for part in parts:
        if part is None:
            return None
        values.update(dict.fromkeys(part.values))
        sure = sure and part.sure
    return Names(tuple(values), sure)


def _python_files(root: Path) -> Iterator[Path]:
    """The Python files of a folder, without those of installed packages."""
    for path in sorted(root.iterdir()):
        if path.is_dir():
            skipped = path.name.startswith(".") or path.name in _SKIPPED_FOLDERS
            if not skipped and not (path / "pyvenv.cfg").exists():
                yield from _python_files(path)
        elif path.suffix == ".py":
            yield path


def _parse(path: Path, full: Path) -> SourceFile:
    with tokenize.open(path) as opened:
        text = opened.read()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        tree = ast.parse(text, str(path))
    return SourceFile(full, str(path), text, tree, _comments(text))


def _comments(text: str) -> dict[int, str]:
    """The comments for this checker, by line."""
    if "flow:" not in text:
        return {}
    found: dict[int, str] = {}
    for token in tokenize.generate_tokens(io.StringIO(text).readline):
        if token.type == tokenize.COMMENT and (match := _COMMENT.search(token.string)):
            found[token.start[0]] = match[1].strip()
    return found
