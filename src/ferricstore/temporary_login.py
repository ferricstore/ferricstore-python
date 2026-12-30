"""Temporary ACL logins issued by a controller and renewed by workers.

Requires ``ferricstore2`` 0.2.17 or newer.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from ferricstore.errors import FerricStoreError

#: Shortest allowed temporary login TTL or maximum lifetime, in seconds (1 second).
MIN_TEMPORARY_LOGIN_TTL_SECONDS = 1

#: Longest allowed temporary login TTL or maximum lifetime, in seconds (7 days).
MAX_TEMPORARY_LOGIN_TTL_SECONDS = 604_800

_NAME_PATTERN = re.compile(r"^[A-Za-z0-9._-]{1,64}$", re.ASCII)
_MAX_TYPE_UTF8_BYTES = 128
_REDACTED_PASSWORD = "[REDACTED]"  # nosec B105


@dataclass(frozen=True, slots=True)
class TemporaryLogin:
    """Credentials returned by ``issue_temporary_login`` (``ACL ISSUE``).

    The password is shown only once at issuance. ``repr`` and ``str`` always replace
    ``password`` with ``"[REDACTED]"`` so credentials do not leak into logs or tracebacks.

    Attributes:
        username: Generated login username, such as ``"mailer.8f3a..."``.
        password: Generated password token. Pass it when opening a client connection; do not
            log it.
        expires_at_ms: Server epoch timestamp in milliseconds when the login expires unless
            renewed.
        max_expires_at_ms: Server epoch timestamp in milliseconds beyond which the login can
            no longer be renewed, or ``None`` when issued without ``max_seconds``.

    Example:
        >>> login = client.issue_temporary_login(
        ...     ttl_seconds=60,
        ...     max_seconds=300,
        ...     name="mailer",
        ...     types=("mail",),
        ...     rules=("~acme:*", "+@worker"),
        ... )
        >>> login.can_self_renew
        True
        >>> "[REDACTED]" in repr(login)
        True
        >>> client.revoke_temporary_logins(login.username)
        1
    """

    username: str
    password: str
    expires_at_ms: int
    max_expires_at_ms: int | None = None

    @property
    def can_self_renew(self) -> bool:
        """Whether this login was issued with a ``max_seconds`` self-renewal cap."""
        return self.max_expires_at_ms is not None

    def __repr__(self) -> str:
        """Return a redacted representation that never includes the raw password."""
        return (
            f"TemporaryLogin(username={self.username!r}, "
            f"password={_REDACTED_PASSWORD!r}, "
            f"expires_at_ms={self.expires_at_ms!r}, "
            f"max_expires_at_ms={self.max_expires_at_ms!r})"
        )

    def __str__(self) -> str:
        """Return the same password-redacted representation as ``repr``."""
        return repr(self)

    @classmethod
    def from_resp(cls, raw: Any) -> TemporaryLogin:
        """Parse a server ``ACL ISSUE`` response into a :class:`TemporaryLogin`.

        Any error raised while parsing redacts ``password`` before formatting messages or
        attaching ``raw``.

        Args:
            raw: Map returned by the server for ``ACL ISSUE``.

        Returns:
            Parsed :class:`TemporaryLogin`.

        Raises:
            FerricStoreError: The server response is missing required fields or has wrong
                types.

        Example:
            >>> from ferricstore import TemporaryLogin
            >>> login = TemporaryLogin.from_resp(
            ...     {
            ...         b"username": b"mailer.1",
            ...         b"password": b"example-token",
            ...         b"expires_at_ms": 1_700_000_060_000,
            ...         b"max_expires_at_ms": 1_700_000_300_000,
            ...     }
            ... )
            >>> login.username, login.can_self_renew
            ('mailer.1', True)
        """
        redacted = _redact_login_raw(raw)
        mapping = _parse_map(raw, command="ACL ISSUE", safe_raw=redacted)
        username = _required_text(mapping, "username", command="ACL ISSUE", safe_raw=redacted)
        password = _required_text(mapping, "password", command="ACL ISSUE", safe_raw=redacted)
        expires_at_ms = _required_int(
            mapping, "expires_at_ms", command="ACL ISSUE", safe_raw=redacted
        )
        max_expires_at_ms = _optional_int(
            mapping, "max_expires_at_ms", command="ACL ISSUE", safe_raw=redacted
        )
        return cls(
            username=username,
            password=password,
            expires_at_ms=expires_at_ms,
            max_expires_at_ms=max_expires_at_ms,
        )


@dataclass(frozen=True, slots=True)
class TemporaryLoginRenewal:
    """Updated deadlines returned by ``renew_temporary_login`` (``ACL RENEW``).

    Attributes:
        username: Renewed temporary login username.
        expires_at_ms: New server epoch expiry timestamp in milliseconds.
        max_expires_at_ms: Hard lifetime cap in server epoch milliseconds, or ``None`` for a
            login issued without ``max_seconds``.
        server_now_ms: Optional server epoch timestamp in milliseconds, when supplied by the
            server.
        ttl_ms: Optional granted TTL in milliseconds, when supplied by the server.
        remaining_ms: Optional remaining lifetime in milliseconds, when supplied by the
            server.

    Example:
        >>> login = client.issue_temporary_login(
        ...     ttl_seconds=30, max_seconds=120, rules=("~acme:*", "+@worker")
        ... )
        >>> renewal = client.renew_temporary_login(login.username, ttl_seconds=60)
        >>> renewal.username == login.username and renewal.expires_at_ms >= login.expires_at_ms
        True
        >>> client.revoke_temporary_logins(login.username)
        1
    """

    username: str
    expires_at_ms: int
    max_expires_at_ms: int | None = None
    server_now_ms: int | None = None
    ttl_ms: int | None = None
    remaining_ms: int | None = None

    @classmethod
    def from_resp(cls, raw: Any) -> TemporaryLoginRenewal:
        """Parse a server ``ACL RENEW`` response into a :class:`TemporaryLoginRenewal`.

        Args:
            raw: Map returned by the server for ``ACL RENEW``.

        Returns:
            Parsed :class:`TemporaryLoginRenewal`.

        Raises:
            FerricStoreError: The server response is missing required fields or has wrong
                types.

        Example:
            >>> from ferricstore import TemporaryLoginRenewal
            >>> renewal = TemporaryLoginRenewal.from_resp(
            ...     {
            ...         b"username": b"mailer.1",
            ...         b"expires_at_ms": 1_700_000_060_000,
            ...         b"max_expires_at_ms": 1_700_000_300_000,
            ...     }
            ... )
            >>> renewal.username, renewal.expires_at_ms
            ('mailer.1', 1700000060000)
        """
        mapping = _parse_map(raw, command="ACL RENEW", safe_raw=raw)
        return cls(
            username=_required_text(mapping, "username", command="ACL RENEW", safe_raw=raw),
            expires_at_ms=_required_int(
                mapping, "expires_at_ms", command="ACL RENEW", safe_raw=raw
            ),
            max_expires_at_ms=_optional_int(
                mapping, "max_expires_at_ms", command="ACL RENEW", safe_raw=raw
            ),
            server_now_ms=_optional_int(
                mapping, "server_now_ms", command="ACL RENEW", safe_raw=raw
            ),
            ttl_ms=_optional_int(mapping, "ttl_ms", command="ACL RENEW", safe_raw=raw),
            remaining_ms=_optional_int(mapping, "remaining_ms", command="ACL RENEW", safe_raw=raw),
        )


@dataclass(frozen=True, slots=True)
class IssuedTemporaryLogin:
    """Summary of one live temporary login returned by ``list_temporary_logins`` (``ACL ISSUED``).

    Attributes:
        username: Temporary login username.
        issuer: Username of the static account that issued this login.
        expires_at_ms: Current expiry timestamp in server epoch milliseconds.
        max_expires_at_ms: Hard lifetime cap in server epoch milliseconds, or ``None``.
        rules: Effective ACL rules string reported by the server.

    Example:
        >>> login = client.issue_temporary_login(
        ...     ttl_seconds=60, name="mailer", rules=("~acme:*", "+@worker")
        ... )
        >>> listed = client.list_temporary_logins()
        >>> any(entry.username == login.username for entry in listed)
        True
        >>> client.revoke_temporary_logins(login.username)
        1
    """

    username: str
    issuer: str
    expires_at_ms: int
    max_expires_at_ms: int | None
    rules: str

    @property
    def can_self_renew(self) -> bool:
        """Whether this login was issued with a ``max_seconds`` self-renewal cap."""
        return self.max_expires_at_ms is not None

    @classmethod
    def from_resp(cls, raw: Any) -> IssuedTemporaryLogin:
        """Parse one entry from a server ``ACL ISSUED`` list.

        Args:
            raw: Map returned by the server for one issued login.

        Returns:
            Parsed :class:`IssuedTemporaryLogin`.

        Raises:
            FerricStoreError: The entry is missing required fields or has wrong types.

        Example:
            >>> from ferricstore import IssuedTemporaryLogin
            >>> item = IssuedTemporaryLogin.from_resp(
            ...     {
            ...         b"username": b"mailer.1",
            ...         b"issuer": b"default",
            ...         b"expires_at_ms": 1_700_000_060_000,
            ...         b"max_expires_at_ms": None,
            ...         b"rules": b"~acme:* +@worker",
            ...     }
            ... )
            >>> item.username, item.issuer
            ('mailer.1', 'default')
        """
        mapping = _parse_map(raw, command="ACL ISSUED", safe_raw=raw)
        rules_raw = _get_field(mapping, "rules")
        if rules_raw is None:
            rules = ""
        elif isinstance(rules_raw, (bytes, bytearray)):
            rules = bytes(rules_raw).decode("utf-8", errors="replace")
        elif isinstance(rules_raw, str):
            rules = rules_raw
        elif isinstance(rules_raw, (list, tuple)):
            parts: list[str] = []
            for part in rules_raw:
                if isinstance(part, (bytes, bytearray)):
                    parts.append(bytes(part).decode("utf-8", errors="replace"))
                elif isinstance(part, str):
                    parts.append(part)
                else:
                    raise FerricStoreError("unexpected ACL ISSUED rules entry", raw=raw)
            rules = " ".join(parts)
        else:
            raise FerricStoreError("unexpected ACL ISSUED rules field", raw=raw)
        return cls(
            username=_required_text(mapping, "username", command="ACL ISSUED", safe_raw=raw),
            issuer=_required_text(mapping, "issuer", command="ACL ISSUED", safe_raw=raw),
            expires_at_ms=_required_int(
                mapping, "expires_at_ms", command="ACL ISSUED", safe_raw=raw
            ),
            max_expires_at_ms=_optional_int(
                mapping, "max_expires_at_ms", command="ACL ISSUED", safe_raw=raw
            ),
            rules=rules,
        )

    @classmethod
    def list_from_resp(cls, raw: Any) -> list[IssuedTemporaryLogin]:
        """Parse a full ``ACL ISSUED`` response sequence.

        Args:
            raw: Sequence of issued login maps returned by the server.

        Returns:
            List of :class:`IssuedTemporaryLogin` entries.

        Raises:
            FerricStoreError: The response is not a sequence of valid login maps.

        Example:
            >>> from ferricstore import IssuedTemporaryLogin
            >>> IssuedTemporaryLogin.list_from_resp([])
            []
        """
        if not isinstance(raw, (list, tuple)):
            raise FerricStoreError("unexpected ACL ISSUED response", raw=raw)
        return [cls.from_resp(item) for item in raw]


@dataclass(frozen=True, slots=True)
class LoginExpiringEvent:
    """Notification delivered to ``on_login_expiring`` when a worker begins draining.

    Never carries a password. Fired when a self-renewing temporary login reaches its
    ``max_expires_at_ms`` cap (``reason="max_lifetime_reached"``) or when an active login is
    revoked or expires on the server (``reason="revoked_or_expired"``).

    Attributes:
        username: Temporary login username used by the worker.
        expires_at_ms: Last known server epoch expiry timestamp in milliseconds.
        max_expires_at_ms: Hard lifetime cap in server epoch milliseconds, or ``None``.
        reason: Why renewal stopped: ``"max_lifetime_reached"`` or ``"revoked_or_expired"``.

    Example:
        >>> from ferricstore import LoginExpiringEvent
        >>> event = LoginExpiringEvent(
        ...     username="mailer.1",
        ...     expires_at_ms=1_700_000_300_000,
        ...     max_expires_at_ms=1_700_000_300_000,
        ...     reason="max_lifetime_reached",
        ... )
        >>> event.reason
        'max_lifetime_reached'
    """

    username: str
    expires_at_ms: int
    max_expires_at_ms: int | None
    reason: str


#: Callback invoked when a worker's temporary login can no longer be renewed.
LoginExpiringCallback = Callable[[LoginExpiringEvent], Any]


def _validate_optional_login_expiring_callback(
    value: LoginExpiringCallback | None,
) -> LoginExpiringCallback | None:
    if value is not None and not callable(value):
        raise ValueError("on_login_expiring must be callable")
    return value


def _validate_ttl_seconds(value: int, *, name: str) -> int:
    if type(value) is not int or not (
        MIN_TEMPORARY_LOGIN_TTL_SECONDS <= value <= MAX_TEMPORARY_LOGIN_TTL_SECONDS
    ):
        raise ValueError(
            f"{name} must be an integer between {MIN_TEMPORARY_LOGIN_TTL_SECONDS} "
            f"and {MAX_TEMPORARY_LOGIN_TTL_SECONDS}"
        )
    return value


def _validate_nonempty_str(value: Any, *, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value


def _build_issue_temporary_login_args(
    *,
    ttl_seconds: int,
    rules: Sequence[str],
    max_seconds: int | None = None,
    name: str | None = None,
    types: Sequence[str] = (),
) -> list[str]:
    ttl = _validate_ttl_seconds(ttl_seconds, name="ttl_seconds")
    args: list[str] = ["ACL", "ISSUE", "TTL", str(ttl)]
    if max_seconds is not None:
        maximum = _validate_ttl_seconds(max_seconds, name="max_seconds")
        if maximum < ttl:
            raise ValueError("max_seconds must be greater than or equal to ttl_seconds")
        args.extend(["MAX", str(maximum)])
    if name is not None:
        if not isinstance(name, str) or not _NAME_PATTERN.fullmatch(name):
            raise ValueError("name must be 1..64 ASCII characters matching [A-Za-z0-9._-]+")
        args.extend(["NAME", name])
    if isinstance(types, (str, bytes, bytearray)) or not isinstance(types, Sequence):
        raise ValueError("types must be a sequence of non-empty strings")
    for item in types:
        if (
            not isinstance(item, str)
            or not item
            or len(item.encode("utf-8")) > _MAX_TYPE_UTF8_BYTES
        ):
            raise ValueError(
                "each type must be a non-empty string of at most "
                f"{_MAX_TYPE_UTF8_BYTES} UTF-8 bytes"
            )
        args.extend(["TYPE", item])
    if isinstance(rules, (str, bytes, bytearray)) or not isinstance(rules, Sequence) or not rules:
        raise ValueError("rules must be a non-empty sequence of non-empty strings")
    args.extend(_validate_nonempty_str(rule, name="each rule") for rule in rules)
    return args


def _build_renew_temporary_login_args(username: str, *, ttl_seconds: int) -> list[str]:
    resolved_username = _validate_nonempty_str(username, name="username")
    ttl = _validate_ttl_seconds(ttl_seconds, name="ttl_seconds")
    return ["ACL", "RENEW", resolved_username, "TTL", str(ttl)]


def _build_revoke_temporary_logins_args(
    usernames: Sequence[str] | str | None = None,
    *,
    all_logins: bool = False,
    issued_by: str | None = None,
) -> list[str]:
    if not isinstance(all_logins, bool):
        raise ValueError("all_logins must be a boolean")
    if issued_by is not None:
        issued_by = _validate_nonempty_str(issued_by, name="issued_by")
    if usernames is not None:
        if all_logins or issued_by is not None:
            raise ValueError("usernames cannot be combined with all_logins or issued_by")
        if isinstance(usernames, (bytes, bytearray)):
            raise ValueError("usernames must be a string or a sequence of strings")
        if isinstance(usernames, str):
            resolved = [_validate_nonempty_str(usernames, name="username")]
        elif isinstance(usernames, Sequence):
            if not usernames:
                raise ValueError("usernames must not be empty")
            resolved = [_validate_nonempty_str(item, name="each username") for item in usernames]
        else:
            raise ValueError("usernames must be a string or a sequence of strings")
        return ["ACL", "REVOKE", *resolved]
    if issued_by is not None:
        return ["ACL", "REVOKE", "ALL", "BY", issued_by]
    if all_logins:
        return ["ACL", "REVOKE", "ALL"]
    raise ValueError("specify usernames, all_logins=True, or issued_by")


def _build_list_temporary_logins_args(
    *,
    all_logins: bool = False,
    issued_by: str | None = None,
) -> list[str]:
    if not isinstance(all_logins, bool):
        raise ValueError("all_logins must be a boolean")
    if issued_by is not None:
        issued_by = _validate_nonempty_str(issued_by, name="issued_by")
    if all_logins and issued_by is not None:
        raise ValueError("all_logins and issued_by are mutually exclusive")
    if issued_by is not None:
        return ["ACL", "ISSUED", "BY", issued_by]
    if all_logins:
        return ["ACL", "ISSUED", "ALL"]
    return ["ACL", "ISSUED"]


def _translate_temporary_login_error(exc: Exception) -> Exception:
    if not isinstance(exc, FerricStoreError):
        return exc
    message = str(exc)
    lower = message.lower()
    if "unknown subcommand" in lower and any(
        token in lower for token in ("issue", "renew", "revoke", "issued")
    ):
        return FerricStoreError(
            f"temporary logins require ferricstore2 0.2.17 or newer (server returned: {message})",
            raw=exc.raw,
            retryable=False,
            safe_to_retry=False,
        )
    if "format level" in lower or "cluster.upgrade finalize" in lower:
        return FerricStoreError(
            "temporary logins require cluster format level 4; "
            f"send CLUSTER.UPGRADE FINALIZE (server returned: {message})",
            raw=exc.raw,
            retryable=False,
            safe_to_retry=False,
        )
    return exc


def _redact_login_raw(raw: Any) -> Any:
    if isinstance(raw, Mapping):
        sanitized: dict[Any, Any] = {}
        for key, value in raw.items():
            key_text = (
                bytes(key).decode("utf-8", errors="replace")
                if isinstance(key, (bytes, bytearray))
                else str(key)
            )
            sanitized[key] = _REDACTED_PASSWORD if key_text.lower() == "password" else value
        return sanitized
    return None


def _parse_map(raw: Any, *, command: str, safe_raw: Any) -> dict[str, Any]:
    if isinstance(raw, Mapping):
        items = raw.items()
    elif isinstance(raw, (list, tuple)) and len(raw) % 2 == 0:
        items = zip(raw[::2], raw[1::2], strict=True)  # type: ignore[assignment]
    else:
        raise FerricStoreError(f"unexpected {command} response", raw=safe_raw)
    result: dict[str, Any] = {}
    for key, value in items:
        if isinstance(key, (bytes, bytearray)):
            result[bytes(key).decode("utf-8", errors="replace")] = value
        elif isinstance(key, str):
            result[key] = value
        else:
            result[str(key)] = value
    return result


def _get_field(mapping: Mapping[str, Any], name: str) -> Any:
    return mapping.get(name)


def _required_text(mapping: Mapping[str, Any], name: str, *, command: str, safe_raw: Any) -> str:
    value = _get_field(mapping, name)
    if isinstance(value, (bytes, bytearray)):
        text = bytes(value).decode("utf-8", errors="replace")
    elif isinstance(value, str):
        text = value
    else:
        raise FerricStoreError(f"unexpected {command} response: missing {name}", raw=safe_raw)
    if not text:
        raise FerricStoreError(f"unexpected {command} response: empty {name}", raw=safe_raw)
    return text


def _required_int(mapping: Mapping[str, Any], name: str, *, command: str, safe_raw: Any) -> int:
    value = _get_field(mapping, name)
    if type(value) is not int:
        raise FerricStoreError(f"unexpected {command} response: invalid {name}", raw=safe_raw)
    return value


def _optional_int(
    mapping: Mapping[str, Any], name: str, *, command: str, safe_raw: Any
) -> int | None:
    value = _get_field(mapping, name)
    if value is None:
        return None
    if type(value) is not int:
        raise FerricStoreError(f"unexpected {command} response: invalid {name}", raw=safe_raw)
    return value


__all__ = [
    "MAX_TEMPORARY_LOGIN_TTL_SECONDS",
    "MIN_TEMPORARY_LOGIN_TTL_SECONDS",
    "IssuedTemporaryLogin",
    "LoginExpiringCallback",
    "LoginExpiringEvent",
    "TemporaryLogin",
    "TemporaryLoginRenewal",
]
