"""Calls to other systems that do something each time they are made.

The list is short on purpose. A call that is not in it is not told about, unless it is for a
function of your own that makes such a call and offers an ``idempotency_key``.
"""

from __future__ import annotations

import ast
import re
from typing import NamedTuple

from ferricstore.check.keys import Keys, names_a_key
from ferricstore.check.source import (
    Bound,
    FunctionNode,
    Project,
    Scope,
    arguments,
    defaults,
    gets_self,
    is_none,
    keyword,
)

_HTTP = frozenset(
    {
        "aiohttp",
        "aiohttp.ClientSession()",
        "httpx",
        "httpx.AsyncClient()",
        "httpx.Client()",
        "requests",
        "requests.Session()",
        "requests.session()",
    }
)
# A second PUT or DELETE leaves everything as the first one did.
_CHANGES_AGAIN = frozenset({"PATCH", "POST"})
_SAFE_TO_REPEAT = frozenset({"DELETE", "GET", "HEAD", "OPTIONS", "PUT"})
_STRIPE = re.compile(r"stripe\.(.+\.)?\w+\.create(_async)?")
_RESEND = re.compile(r"resend\.(Emails|Batch)\.send(_async)?")
_MAIL = re.compile(
    r"smtplib\.(SMTP|SMTP_SSL|LMTP)\(\)\.(send_message|sendmail)"
    r"|aiosmtplib\.send"
    r"|boto3\.client\('(ses|sesv2)'\)\.send(_raw|_templated)?_email"
    r"|sendgrid\.SendGridAPIClient\(\)\.send"
    r"|django\.core\.mail\.send_mail"
)
_MESSAGE = re.compile(
    r"twilio\.rest\.Client\(\)\.(messages|calls)\.create"
    r"|slack_sdk\.(web\.async_client\.Async)?WebClient\(\)\.chat_postMessage"
)
_HEADER = 'headers={{"Idempotency-Key": {}}}'
_OPTION = 'options={{"idempotency_key": {}}}'


class Service(NamedTuple):
    """A call that does something each time."""

    # Where a key would be: for ``urlopen(Request(...))`` that is the ``Request``.
    call: ast.Call
    # How to give it a key, with ``{}`` in place of the key. ``None`` when it takes none.
    takes: str | None
    again: str
    # The arguments without a name that may hold a key: their places, and what they are.
    places: tuple[tuple[int, str], ...] = ()


class Services:
    """Knows the calls, and whether they get a key."""

    def __init__(self, project: Project, keys: Keys) -> None:
        """Take the files."""
        self._project = project
        self._keys = keys
        # Functions of your own, and whether they make a call of the list.
        self._makers: dict[ast.AST, bool] = {}

    def without_a_key(self, call: ast.Call, scope: Scope) -> Service | None:
        """The service that a call is for, when it gets no key. ``None`` when nobody can tell."""
        service = self._known(call, scope) or self._own(call, scope)
        if service is None or self._keys.may_be_given(service.call, scope, dict(service.places)):
            return None
        return service

    def _known(self, call: ast.Call, scope: Scope) -> Service | None:
        name = self._keys.full_name(call.func, scope)
        if name is None:
            return None
        owner, _dot, method = name.rpartition(".")
        if owner in _HTTP:
            if method in ("request", "stream"):
                method = self._text(call.args[0] if call.args else keyword(call, "method"), scope)
            if method.upper() in _CHANGES_AGAIN:
                return Service(call, _HEADER, "sends the request a second time")
        elif name == "urllib.request.urlopen":
            asked = self._request(call, scope)
            if asked is not None:
                return Service(asked, _HEADER, "sends the request a second time", ((2, "headers"),))
        elif _STRIPE.fullmatch(name):
            again = "makes a second one, because Stripe's library sends a new key with each call"
            if "()" in name:
                return Service(call, _OPTION, again, ((1, "options"),))
            return Service(call, "idempotency_key={}", again)
        elif _RESEND.fullmatch(name):
            return Service(call, _OPTION, "sends the mail a second time", ((1, "options"),))
        elif _MAIL.fullmatch(name):
            return Service(call, None, "sends the mail a second time")
        elif _MESSAGE.fullmatch(name):
            return Service(call, None, "sends the message a second time")
        return None

    def _request(self, call: ast.Call, scope: Scope) -> ast.Call | None:
        """The call that says what ``urlopen`` sends, when a second time changes more."""
        asked = call.args[0] if call.args else keyword(call, "url")
        found = self._project.resolve(asked, scope) if asked is not None else None
        data = _second(call, "data")
        method = ""
        if (
            isinstance(found, Bound)
            and isinstance(found.node, ast.Call)
            and self._keys.full_name(found.node.func, found.scope) == "urllib.request.Request"
        ):
            call = found.node
            data = data or _second(call, "data")
            method = self._text(keyword(call, "method"), found.scope)
        is_post = method.upper() in _CHANGES_AGAIN if method else not is_none(data)
        return call if is_post else None

    def _own(self, call: ast.Call, scope: Scope) -> Service | None:
        """A function of your own that could be given a key for its call, and is not."""
        found = self._project.function(call, scope)
        if found is None or self._asks_to_read(call, scope):
            return None
        given = arguments(call, found[0], gets_self(*found))
        for name, value in defaults(call, found[0]).items():
            if names_a_key(name) and is_none(value) and name not in given:
                is_maker = self._makes_a_known_call(*found)
                again = "does the work a second time"
                return Service(call, f"{name}={{}}", again) if is_maker else None
        return None

    def _asks_to_read(self, call: ast.Call, scope: Scope) -> bool:
        """Whether this is ``ask("GET", ...)``, for a function that also makes other requests."""
        given = (*call.args, *(item.value for item in call.keywords))
        return any(self._text(value, scope).upper() in _SAFE_TO_REPEAT for value in given)

    def _makes_a_known_call(self, function: FunctionNode, scope: Scope) -> bool:
        if function not in self._makers:
            self._makers[function] = False  # The answer while it is looked for.
            file = scope.file
            self._makers[function] = any(
                self._leads_to_a_known_call(part, file.scope_of(part))
                for part in ast.walk(function)
                if isinstance(part, ast.Call)
            )
        return self._makers[function]

    def _leads_to_a_known_call(self, call: ast.Call, scope: Scope) -> bool:
        if self._known(call, scope) is not None:
            return True
        found = self._project.function(call, scope)
        return found is not None and self._makes_a_known_call(*found)

    def _text(self, node: ast.expr | None, scope: Scope) -> str:
        names = self._project.names(node, scope)
        return names.values[0] if names is not None and len(names.values) == 1 else ""


def _second(call: ast.Call, name: str) -> ast.expr | None:
    return call.args[1] if len(call.args) > 1 else keyword(call, name)
