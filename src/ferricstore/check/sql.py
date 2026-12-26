"""SQL texts in the code: what each statement changes, and whether a second time changes more.

This is no SQL parser. It finds the few forms that matter here, and says nothing about the rest.
"""

from __future__ import annotations

import re
from collections.abc import Iterator, Sequence
from typing import NamedTuple

_TOKEN = re.compile(
    r"""
    (?P<space> \s+ | --[^\n]* | /\*.*?\*/ )
  | (?P<text> '(?:[^']|'')*' )
  | (?P<quoted> "(?:[^"]|"")*" | `[^`]*` | \[[A-Za-z_]\w*\] )
  | (?P<name> [^\W\d]\w* )
  | (?P<number> \d+(?:\.\d+)? )
  | (?P<sign> :: | \|\| | <> | != | <= | >= )
  | (?P<given> %\(\w+\)s | %s | [:$@]\w+ | \? )
  | (?P<other> . )
    """,
    re.VERBOSE | re.DOTALL,
)
_VERBS = frozenset({"delete", "insert", "merge", "replace", "select", "update"})
# What ends the list of changes after SET.
_AFTER_SET = frozenset({"from", "limit", "order", "output", "returning", "where"})
_BY_AN_AMOUNT = frozenset({"*", "+", "-", "/", "||"})
_OR_ZERO = frozenset({"coalesce", "ifnull", "isnull", "nvl"})


class Statement(NamedTuple):
    """One statement: what it does, and to which table."""

    verb: str
    table: str
    # ``balance = balance - 100``, when it changes a value by an amount.
    change: str | None = None
    # A second time adds no second row. ``saves_a_key`` when it also tells whether it was new.
    keeps_one_row: bool = False
    saves_a_key: bool = False


class _Token(NamedTuple):
    kind: str
    text: str
    start: int
    end: int
    depth: int

    def is_word(self, *words: str) -> bool:
        return self.kind == "name" and self.text in words

    @property
    def is_name(self) -> bool:
        return self.kind in ("name", "quoted")


_Tokens = Sequence[_Token]


def statements(sql: str) -> tuple[Statement, ...]:
    """Read the statements of a text. A text that is no SQL gives none."""
    found = (_statement(sql, tokens) for tokens in _split(list(_tokens(sql)), ";"))
    return tuple(statement for statement in found if statement is not None)


def _tokens(sql: str) -> Iterator[_Token]:
    depth = 0
    for match in _TOKEN.finditer(sql):
        kind, text = str(match.lastgroup), match[0]
        if kind == "space":
            continue
        if text == ")":
            depth = max(depth - 1, 0)
        clean = text[1:-1] if kind == "quoted" else text
        yield _Token(kind, clean.lower(), match.start(), match.end(), depth)
        if text == "(":
            depth += 1


def _split(tokens: _Tokens, sign: str) -> Iterator[_Tokens]:
    """The parts between these signs, without those in brackets."""
    part: list[_Token] = []
    for token in tokens:
        if token.text == sign and token.kind == "other" and token.depth == 0:
            yield part
            part = []
        else:
            part.append(token)
    yield part


def _statement(sql: str, tokens: _Tokens) -> Statement | None:
    if not tokens or not tokens[0].is_word("with", *_VERBS):
        return None
    first = _find(tokens, *_VERBS)
    if first is None:
        return None
    verb, rest = tokens[first].text, tokens[first + 1 :]
    if verb in ("insert", "replace"):
        found = _insert(sql, verb, rest)
    elif verb == "update":
        found = _update(sql, rest)
    elif verb == "select":
        found = _select(rest)
    else:
        return None
    if found is not None and _has(tokens[:first], "do", "nothing"):
        # ``WITH new AS (INSERT ... DO NOTHING RETURNING key) UPDATE ...`` checks by itself.
        return Statement(verb, found.table, keeps_one_row=True)
    return found


def _insert(sql: str, verb: str, rest: _Tokens) -> Statement | None:
    into = _find(rest, "into")
    # Between them: OR IGNORE, IGNORE, LOW_PRIORITY.
    if into is None or into > 2 or not all(token.is_name for token in rest[:into]):
        return None
    table, after = _name(rest, into + 1)
    if not table:
        return None
    tail = rest[after:]
    ignores = _find(rest[:into], "ignore") is not None or _has(tail, "do", "nothing")
    ignores = ignores or _has(tail, "where", "not", "exists")
    keeps = ignores or verb == "replace" or _find(rest[:into], "replace") is not None
    if _has(tail, "on", "conflict", depth=0) or _has(tail, "on", "duplicate", "key", depth=0):
        update = _find(tail, "update")
        changes = tail[update + 1 :] if update is not None else ()
        if changes and changes[0].is_word("set"):
            changes = changes[1:]
        return Statement("insert", table, _change(sql, changes), True, ignores)
    return Statement("insert", table, None, keeps, ignores)


def _update(sql: str, rest: _Tokens) -> Statement | None:
    begin = 0
    while begin < len(rest) and rest[begin].is_word("ignore", "low_priority", "only"):
        begin += 1
    table, _after = _name(rest, begin)
    changes = _find(rest, "set")
    if not table or changes is None:
        return None
    return Statement("update", table, _change(sql, rest[changes + 1 :]))


def _select(rest: _Tokens) -> Statement | None:
    source = next((index for index, token in enumerate(rest) if token.is_word("from")), None)
    table = _name(rest, source + 1)[0] if source is not None else ""
    return Statement("select", table) if table else None


def _change(sql: str, tokens: _Tokens) -> str | None:
    """The first change by an amount in what comes after SET, as it is written."""
    end = _find(tokens, *_AFTER_SET)
    condition = tokens[end:] if end is not None else ()
    by_amount: list[str] = []
    fixed: set[str] = set()
    for part in _split(tokens[:end], ","):
        equals = next((index for index, token in enumerate(part) if token.text == "="), None)
        if not equals or not part[equals - 1].is_name:
            continue
        column = part[equals - 1].text
        if _uses_itself(column, part[equals + 1 :]):
            by_amount.append(" ".join(sql[part[0].start : part[-1].end].split()))
        else:
            fixed.add(column)
    # ``SET state = 'paid', ... WHERE state = 'open'`` finds nothing the second time.
    if any(token.is_name and token.text in fixed for token in condition):
        return None
    return by_amount[0] if by_amount else None


def _uses_itself(column: str, value: _Tokens) -> bool:
    """Whether a value is the column with something added to it, or taken from it."""
    for index, token in enumerate(value):
        if not token.is_name or token.text != column:
            continue
        first, last = index, index
        while first >= 2 and value[first - 1].text == ".":
            first -= 2
        while first > 0 and value[first - 1].text == "(":
            close = _closing(value, first - 1)
            is_call = first > 1 and value[first - 2].is_name
            is_alone = close == last + 1
            if is_call and not value[first - 2].is_word(*_OR_ZERO):
                break
            if not is_call and not is_alone:
                break
            first, last = first - (2 if is_call else 1), close
        before = value[first - 1].text if first > 0 else ""
        after = value[last + 1].text if last + 1 < len(value) else ""
        if before in _BY_AN_AMOUNT or after in _BY_AN_AMOUNT:
            return True
    return False


def _closing(tokens: _Tokens, opening: int) -> int:
    depth = tokens[opening].depth
    for index in range(opening + 1, len(tokens)):
        if tokens[index].text == ")" and tokens[index].depth == depth:
            return index
    return len(tokens)


def _name(tokens: _Tokens, begin: int) -> tuple[str, int]:
    """The last part of ``shop.payments``, and where the text goes on."""
    name = ""
    while begin < len(tokens) and tokens[begin].is_name:
        name = tokens[begin].text
        begin += 1
        if begin < len(tokens) and tokens[begin].text == ".":
            begin += 1
        else:
            break
    return name, begin


def _find(tokens: _Tokens, *words: str) -> int | None:
    """Where the first of these words is, outside of brackets."""
    for index, token in enumerate(tokens):
        if token.depth == 0 and token.is_word(*words):
            return index
    return None


def _has(tokens: _Tokens, *words: str, depth: int | None = None) -> bool:
    """Whether these words come one after the other."""
    for index in range(len(tokens) - len(words) + 1):
        part = tokens[index : index + len(words)]
        if (depth is None or part[0].depth == depth) and all(
            token.is_word(word) for token, word in zip(part, words, strict=True)
        ):
            return True
    return False
