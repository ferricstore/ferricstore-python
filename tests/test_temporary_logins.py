"""Unit tests for typed temporary login API, validation, redaction, and error handling."""

from __future__ import annotations

import asyncio
import dataclasses
import importlib
from typing import Any

import pytest

from ferricstore import (
    AsyncFlowClient,
    AsyncHttpAdapter,
    AsyncQueueClient,
    AsyncWorkflowClient,
    FerricStoreError,
    FlowClient,
    HttpAdapter,
    IssuedTemporaryLogin,
    LoginExpiringEvent,
    QueueClient,
    TemporaryLogin,
    TemporaryLoginRenewal,
    WorkflowClient,
)
from ferricstore.protocol_async_topology import AsyncTopologyProtocolAdapterPool
from ferricstore.protocol_sync_topology import TopologyProtocolAdapterPool


class _RecordingExecutor:
    def __init__(self, reply: Any = None, *, error: Exception | None = None) -> None:
        self.commands: list[tuple[Any, ...]] = []
        self._reply = reply
        self._error = error

    def execute_command(self, *args: Any) -> Any:
        self.commands.append(args)
        if self._error is not None:
            raise self._error
        return self._reply


class _AsyncRecordingExecutor(_RecordingExecutor):
    async def execute_command(self, *args: Any) -> Any:
        return super().execute_command(*args)


def test_temporary_login_types_are_exported_and_immutable() -> None:
    ferricstore_pkg = importlib.import_module("ferricstore")
    for name in (
        "TemporaryLogin",
        "TemporaryLoginRenewal",
        "IssuedTemporaryLogin",
        "LoginExpiringEvent",
    ):
        assert name in ferricstore_pkg.__all__
        assert hasattr(ferricstore_pkg, name)

    login = TemporaryLogin(
        username="mailer.abc",
        password="super-secret-password-123",
        expires_at_ms=10_000,
        max_expires_at_ms=60_000,
    )
    assert login.can_self_renew is True
    with pytest.raises(dataclasses.FrozenInstanceError):
        login.username = "other"  # type: ignore[misc]

    non_renewable = TemporaryLogin(
        username="once.abc",
        password="another-secret-password",
        expires_at_ms=10_000,
    )
    assert non_renewable.max_expires_at_ms is None
    assert non_renewable.can_self_renew is False

    renewal = TemporaryLoginRenewal(username="mailer.abc", expires_at_ms=20_000)
    assert renewal.max_expires_at_ms is None
    with pytest.raises(dataclasses.FrozenInstanceError):
        renewal.expires_at_ms = 0  # type: ignore[misc]

    issued = IssuedTemporaryLogin(
        username="mailer.abc",
        issuer="scaler",
        expires_at_ms=10_000,
        max_expires_at_ms=60_000,
        rules="type mail ~acme:* +@worker",
    )
    with pytest.raises(dataclasses.FrozenInstanceError):
        issued.rules = ""  # type: ignore[misc]

    event = LoginExpiringEvent(
        username="mailer.abc",
        expires_at_ms=60_000,
        max_expires_at_ms=60_000,
        reason="max_lifetime_reached",
    )
    assert not hasattr(event, "password")
    with pytest.raises(dataclasses.FrozenInstanceError):
        event.reason = "changed"  # type: ignore[misc]


def test_temporary_login_redacts_password_in_repr_str_and_parse_errors() -> None:
    secret = "p4ssw0rd-never-print-me-98765"
    login = TemporaryLogin(
        username="mailer.xyz",
        password=secret,
        expires_at_ms=1_700_000_000_000,
        max_expires_at_ms=1_700_000_600_000,
    )

    assert secret not in repr(login)
    assert secret not in str(login)
    assert secret not in f"{login}"
    assert secret not in f"{login!r}"
    assert "[REDACTED]" in repr(login)
    assert "[REDACTED]" in str(login)
    assert "mailer.xyz" in repr(login)
    assert login.password == secret

    # Malformed response carrying a password must NEVER echo the password in the exception.
    with pytest.raises(FerricStoreError) as exc_info:
        TemporaryLogin.from_resp({b"username": b"mailer.xyz", b"password": secret.encode()})
    assert secret not in str(exc_info.value)
    assert secret not in repr(exc_info.value.raw)


def test_issue_temporary_login_wire_format_sync_and_async() -> None:
    raw_reply = {
        b"username": b"mailer.1234",
        b"password": b"tok-secret-value",
        b"expires_at_ms": 1_700_000_060_000,
        b"max_expires_at_ms": 1_700_003_600_000,
    }
    sync_exec = _RecordingExecutor(raw_reply)
    client = FlowClient(sync_exec)

    login = client.issue_temporary_login(
        ttl_seconds=60,
        max_seconds=3600,
        name="mailer",
        types=("mail", "sms", "trip"),
        rules=["~acme:*", "+@worker"],
    )

    assert sync_exec.commands == [
        (
            "ACL",
            "ISSUE",
            "TTL",
            "60",
            "MAX",
            "3600",
            "NAME",
            "mailer",
            "TYPE",
            "mail",
            "TYPE",
            "sms",
            "TYPE",
            "trip",
            "~acme:*",
            "+@worker",
        )
    ]
    assert login == TemporaryLogin(
        username="mailer.1234",
        password="tok-secret-value",
        expires_at_ms=1_700_000_060_000,
        max_expires_at_ms=1_700_003_600_000,
    )
    assert login.can_self_renew is True

    # Minimal form without MAX, NAME, TYPE; also test QueueClient & WorkflowClient delegation.
    minimal_reply = {
        "username": "tmp.9999",
        "password": "tok-minimal",
        "expires_at_ms": 1_700_000_120_000,
        "max_expires_at_ms": None,
    }
    minimal_exec = _RecordingExecutor(minimal_reply)
    q_client = QueueClient(FlowClient(minimal_exec))
    w_client = WorkflowClient(FlowClient(minimal_exec))
    q_login = q_client.issue_temporary_login(ttl_seconds=120, rules=("~acme:*", "+@worker"))
    w_login = w_client.issue_temporary_login(ttl_seconds=120, rules=("~acme:*", "+@worker"))
    assert q_login.can_self_renew is False
    assert w_login.can_self_renew is False
    assert minimal_exec.commands == [
        ("ACL", "ISSUE", "TTL", "120", "~acme:*", "+@worker"),
        ("ACL", "ISSUE", "TTL", "120", "~acme:*", "+@worker"),
    ]

    async def exercise_async() -> None:
        async_exec = _AsyncRecordingExecutor(raw_reply)
        async_client = AsyncFlowClient(async_exec)
        async_login = await async_client.issue_temporary_login(
            ttl_seconds=60,
            max_seconds=3600,
            name="mailer",
            types=["mail", "sms"],
            rules=["~acme:*", "+@worker"],
        )
        assert async_login == login
        assert async_exec.commands == [
            (
                "ACL",
                "ISSUE",
                "TTL",
                "60",
                "MAX",
                "3600",
                "NAME",
                "mailer",
                "TYPE",
                "mail",
                "TYPE",
                "sms",
                "~acme:*",
                "+@worker",
            )
        ]

        # AsyncQueueClient & AsyncWorkflowClient delegate cleanly.
        aq = AsyncQueueClient(async_client)
        aw = AsyncWorkflowClient(async_client)
        assert (await aq.issue_temporary_login(ttl_seconds=60, rules=["+@worker"])).username == (
            "mailer.1234"
        )
        assert (await aw.issue_temporary_login(ttl_seconds=60, rules=["+@worker"])).username == (
            "mailer.1234"
        )

    asyncio.run(exercise_async())


@pytest.mark.parametrize(
    "kwargs",
    [
        {"ttl_seconds": 0, "rules": ["+@worker"]},
        {"ttl_seconds": -5, "rules": ["+@worker"]},
        {"ttl_seconds": 604_801, "rules": ["+@worker"]},
        {"ttl_seconds": True, "rules": ["+@worker"]},
        {"ttl_seconds": 10.5, "rules": ["+@worker"]},
        {"ttl_seconds": "60", "rules": ["+@worker"]},
        {"ttl_seconds": 60, "max_seconds": 59, "rules": ["+@worker"]},
        {"ttl_seconds": 60, "max_seconds": 604_801, "rules": ["+@worker"]},
        {"ttl_seconds": 60, "max_seconds": True, "rules": ["+@worker"]},
        {"ttl_seconds": 60, "name": "", "rules": ["+@worker"]},
        {"ttl_seconds": 60, "name": "a" * 65, "rules": ["+@worker"]},
        {"ttl_seconds": 60, "name": "bad name", "rules": ["+@worker"]},
        {"ttl_seconds": 60, "name": "bad/name", "rules": ["+@worker"]},
        {"ttl_seconds": 60, "name": "café", "rules": ["+@worker"]},
        {"ttl_seconds": 60, "types": "mail", "rules": ["+@worker"]},
        {"ttl_seconds": 60, "types": [""], "rules": ["+@worker"]},
        {"ttl_seconds": 60, "types": ["x" * 129], "rules": ["+@worker"]},
        {"ttl_seconds": 60, "types": ["é" * 65], "rules": ["+@worker"]},
        {"ttl_seconds": 60, "rules": []},
        {"ttl_seconds": 60, "rules": "+@worker"},
        {"ttl_seconds": 60, "rules": [""]},
        {"ttl_seconds": 60, "rules": ["   "]},
    ],
)
def test_issue_temporary_login_rejects_invalid_arguments_before_sending(
    kwargs: dict[str, Any],
) -> None:
    executor = _RecordingExecutor({})
    client = FlowClient(executor)
    with pytest.raises(ValueError):
        client.issue_temporary_login(**kwargs)
    assert executor.commands == []


def test_issue_temporary_login_accepts_boundary_values() -> None:
    reply = {
        b"username": b"ok.1",
        b"password": b"pw",
        b"expires_at_ms": 1_000,
        b"max_expires_at_ms": 2_000,
    }
    executor = _RecordingExecutor(reply)
    client = FlowClient(executor)

    client.issue_temporary_login(
        ttl_seconds=1,
        max_seconds=604_800,
        name="A_z-0.9" + "x" * 57,
        types=["é" * 64],  # exactly 128 UTF-8 bytes
        rules=["~acme:*"],
    )
    assert len(executor.commands) == 1
    assert executor.commands[0][:6] == ("ACL", "ISSUE", "TTL", "1", "MAX", "604800")


def test_renew_temporary_login_wire_format_and_optional_clock_fields() -> None:
    reply = {
        b"username": b"mailer.1",
        b"expires_at_ms": 1_700_000_030_000,
        b"max_expires_at_ms": 1_700_000_060_000,
        b"server_now_ms": 1_700_000_000_000,
        b"ttl_ms": 30_000,
        b"remaining_ms": 30_000,
    }
    sync_exec = _RecordingExecutor(reply)
    client = FlowClient(sync_exec)

    renewed = client.renew_temporary_login("mailer.1", ttl_seconds=604_800)
    assert sync_exec.commands == [("ACL", "RENEW", "mailer.1", "TTL", "604800")]
    assert renewed == TemporaryLoginRenewal(
        username="mailer.1",
        expires_at_ms=1_700_000_030_000,
        max_expires_at_ms=1_700_000_060_000,
        server_now_ms=1_700_000_000_000,
        ttl_ms=30_000,
        remaining_ms=30_000,
    )

    with pytest.raises(ValueError):
        client.renew_temporary_login("", ttl_seconds=60)
    with pytest.raises(ValueError):
        client.renew_temporary_login("mailer.1", ttl_seconds=0)
    with pytest.raises(ValueError):
        client.renew_temporary_login("mailer.1", ttl_seconds=604_801)
    with pytest.raises(ValueError):
        client.renew_temporary_login("mailer.1", ttl_seconds=True)

    async def exercise_async() -> None:
        async_exec = _AsyncRecordingExecutor(reply)
        async_client = AsyncFlowClient(async_exec)
        got = await async_client.renew_temporary_login("mailer.1", ttl_seconds=30)
        assert got == renewed
        assert async_exec.commands == [("ACL", "RENEW", "mailer.1", "TTL", "30")]

    asyncio.run(exercise_async())


def test_revoke_temporary_logins_wire_format_and_ambiguity_rejection() -> None:
    sync_exec = _RecordingExecutor(2)
    client = FlowClient(sync_exec)

    assert client.revoke_temporary_logins("u.1") == 2
    assert client.revoke_temporary_logins(["u.1", "u.2"]) == 2
    assert client.revoke_temporary_logins(all_logins=True) == 2
    assert client.revoke_temporary_logins(all_logins=True, issued_by="scaler") == 2
    assert client.revoke_temporary_logins(issued_by="scaler") == 2

    assert sync_exec.commands == [
        ("ACL", "REVOKE", "u.1"),
        ("ACL", "REVOKE", "u.1", "u.2"),
        ("ACL", "REVOKE", "ALL"),
        ("ACL", "REVOKE", "ALL", "BY", "scaler"),
        ("ACL", "REVOKE", "ALL", "BY", "scaler"),
    ]

    bad_calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = [
        ((), {}),
        (("u.1",), {"all_logins": True}),
        ((["u.1"],), {"issued_by": "scaler"}),
        (([],), {}),
        (([""],), {}),
        (("",), {}),
        ((b"u.1",), {}),
        ((), {"issued_by": ""}),
        ((), {"all_logins": "yes"}),
    ]
    before = len(sync_exec.commands)
    for args, kwargs in bad_calls:
        with pytest.raises(ValueError):
            client.revoke_temporary_logins(*args, **kwargs)
    assert len(sync_exec.commands) == before

    async def exercise_async() -> None:
        async_exec = _AsyncRecordingExecutor(3)
        async_client = AsyncFlowClient(async_exec)
        assert await async_client.revoke_temporary_logins(["u.1", "u.2", "u.3"]) == 3
        assert await async_client.revoke_temporary_logins(all_logins=True) == 3
        assert await async_client.revoke_temporary_logins(issued_by="scaler") == 3
        assert async_exec.commands == [
            ("ACL", "REVOKE", "u.1", "u.2", "u.3"),
            ("ACL", "REVOKE", "ALL"),
            ("ACL", "REVOKE", "ALL", "BY", "scaler"),
        ]

    asyncio.run(exercise_async())


def test_list_temporary_logins_wire_format_and_validation() -> None:
    reply = [
        {
            b"username": b"mailer.1",
            b"issuer": b"scaler",
            b"expires_at_ms": 1_700_000_060_000,
            b"max_expires_at_ms": 1_700_003_600_000,
            b"rules": b"type mail ~acme:* +@worker",
        },
        {
            "username": "once.2",
            "issuer": "admin",
            "expires_at_ms": 1_700_000_030_000,
            "max_expires_at_ms": None,
            "rules": "~acme:* +ping",
        },
    ]
    sync_exec = _RecordingExecutor(reply)
    client = FlowClient(sync_exec)

    items = client.list_temporary_logins()
    assert len(items) == 2
    assert items[0] == IssuedTemporaryLogin(
        username="mailer.1",
        issuer="scaler",
        expires_at_ms=1_700_000_060_000,
        max_expires_at_ms=1_700_003_600_000,
        rules="type mail ~acme:* +@worker",
    )
    assert items[1].max_expires_at_ms is None

    client.list_temporary_logins(all_logins=True)
    client.list_temporary_logins(issued_by="scaler")
    assert sync_exec.commands == [
        ("ACL", "ISSUED"),
        ("ACL", "ISSUED", "ALL"),
        ("ACL", "ISSUED", "BY", "scaler"),
    ]

    with pytest.raises(ValueError):
        client.list_temporary_logins(all_logins=True, issued_by="scaler")
    with pytest.raises(ValueError):
        client.list_temporary_logins(issued_by="")
    with pytest.raises(ValueError):
        client.list_temporary_logins(all_logins="true")  # type: ignore[arg-type]

    async def exercise_async() -> None:
        async_exec = _AsyncRecordingExecutor(reply)
        async_client = AsyncFlowClient(async_exec)
        got = await async_client.list_temporary_logins(issued_by="scaler")
        assert got == items
        assert async_exec.commands == [("ACL", "ISSUED", "BY", "scaler")]

    asyncio.run(exercise_async())


@pytest.mark.parametrize(
    ("server_error", "expected_fragment"),
    [
        (
            "ERR unknown subcommand 'issue'",
            "0.2.17",
        ),
        (
            "ERR unknown subcommand 'renew'",
            "0.2.17",
        ),
        (
            "ERR unknown subcommand 'revoke'",
            "0.2.17",
        ),
        (
            "ERR unknown subcommand 'issued'",
            "0.2.17",
        ),
        (
            "ERR ACL ISSUE needs format level 4 (cluster is at 3); send CLUSTER.UPGRADE FINALIZE",
            "CLUSTER.UPGRADE FINALIZE",
        ),
    ],
)
def test_older_server_and_unfinalized_upgrade_raise_clear_non_retryable_errors(
    server_error: str,
    expected_fragment: str,
) -> None:
    err = FerricStoreError(server_error)
    sync_client = FlowClient(_RecordingExecutor(error=err))
    async_client = AsyncFlowClient(_AsyncRecordingExecutor(error=err))

    sync_calls = [
        lambda: sync_client.issue_temporary_login(ttl_seconds=60, rules=["+@worker"]),
        lambda: sync_client.renew_temporary_login("m.1", ttl_seconds=60),
        lambda: sync_client.revoke_temporary_logins("m.1"),
        lambda: sync_client.list_temporary_logins(),
    ]
    for call in sync_calls:
        with pytest.raises(FerricStoreError) as exc_info:
            call()
        assert expected_fragment in str(exc_info.value)
        assert exc_info.value.retryable is False

    async def exercise_async() -> None:
        async_calls = [
            lambda: async_client.issue_temporary_login(ttl_seconds=60, rules=["+@worker"]),
            lambda: async_client.renew_temporary_login("m.1", ttl_seconds=60),
            lambda: async_client.revoke_temporary_logins("m.1"),
            lambda: async_client.list_temporary_logins(),
        ]
        for call in async_calls:
            with pytest.raises(FerricStoreError) as exc_info:
                await call()
            assert expected_fragment in str(exc_info.value)
            assert exc_info.value.retryable is False

    asyncio.run(exercise_async())


def test_http_adapters_expose_username_and_topology_backpressure_redacts_password() -> None:
    secret = "super-secret-http-pw"
    http = HttpAdapter("https://flows.example.com", username="mailer.abc", password=secret)
    try:
        assert http.username == "mailer.abc"
        assert secret not in repr(http)
    finally:
        http.close()

    async def check_async_http() -> None:
        ahttp = AsyncHttpAdapter(
            "https://flows.example.com", username="mailer.abc", password=secret
        )
        try:
            assert ahttp.username == "mailer.abc"
            assert secret not in repr(ahttp)
        finally:
            await ahttp.close()

    asyncio.run(check_async_http())

    # Topology pools must not expose raw URL passwords in backpressure_scope.
    pool = object.__new__(TopologyProtocolAdapterPool)
    pool.seed_urls = ["ferric://mailer.abc:top-secret-pw@127.0.0.1:6388"]
    assert "top-secret-pw" not in repr(pool.backpressure_scope)

    apool = object.__new__(AsyncTopologyProtocolAdapterPool)
    apool.seed_urls = ["ferric://mailer.abc:top-secret-pw@127.0.0.1:6388"]
    assert "top-secret-pw" not in repr(apool.backpressure_scope)
