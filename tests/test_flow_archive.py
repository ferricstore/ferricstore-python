"""Unit tests for ADR-068 S3 Flow Archive (ferricstore2 v0.2.18+)."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from ferricstore import (
    ArchivedFlow,
    ArchivedFlowSummary,
    ArchiveEraseResult,
    ArchiveListPage,
    ArchiveLocation,
    ArchiveStatus,
    AsyncFlowClient,
    AsyncQueueClient,
    AsyncWorkflowClient,
    FerricStoreError,
    FlowAlreadyExistsError,
    FlowClient,
    FlowNotFoundError,
    JsonCodec,
    OverloadedError,
    PolicySnapshot,
    QueueClient,
    UnreadablePack,
    WorkflowClient,
)
from ferricstore.archive_types import DEFAULT_ARCHIVE_ERASE_TIMEOUT_S
from ferricstore.command_waits import current_command_timeout_override
from ferricstore.flow_routing import flow_command_route_keys
from ferricstore.protocol_commands import build_protocol_command
from ferricstore.protocol_constants import (
    _OP_COMMAND_EXEC,
    _OP_FLOW_ARCHIVE_ERASE,
    _OP_FLOW_ARCHIVE_GET,
    _OP_FLOW_ARCHIVE_LIST,
    _OP_FLOW_ARCHIVE_RESTORE,
    _OP_FLOW_ARCHIVE_STATUS,
    _OP_FLOW_POLICY_SET,
    _OP_PIPELINE,
)
from ferricstore.protocol_negotiation import (
    _FLOW_QUERY_CAPABILITIES,
    _FLOW_QUERY_SHAPES,
    parse_hello_capabilities,
)
from ferricstore.protocol_retry import _NON_MUTATING_COMMANDS
from ferricstore.protocol_transport_commands import validate_v0218_capabilities


class _MockArchiveExecutor:
    def __init__(self, handler: Any) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.timeouts: list[float | None] = []
        self._handler = handler

    def execute_command(self, *args: Any) -> Any:
        self.calls.append(args)
        self.timeouts.append(current_command_timeout_override())
        return self._handler(args)


class _AsyncMockArchiveExecutor:
    def __init__(self, handler: Any) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.timeouts: list[float | None] = []
        self._handler = handler

    async def execute_command(self, *args: Any) -> Any:
        self.calls.append(args)
        self.timeouts.append(current_command_timeout_override())
        result = self._handler(args)
        if asyncio.iscoroutine(result):
            return await result
        return result


def test_policy_archive_validation_unset_clear_and_all_facades() -> None:
    def _ok_policy(args: tuple[Any, ...]) -> dict[str, Any]:
        archive_val: str | None = None
        if "ARCHIVE" in args:
            raw = args[args.index("ARCHIVE") + 1]
            archive_val = None if raw == "NONE" else raw
        return {"type": args[1], "generation": 1, "archive": archive_val}

    sync_exec = _MockArchiveExecutor(_ok_policy)
    client = FlowClient(sync_exec)

    # Validation: 1..32 [a-z0-9-], never "none".
    for bad in ("", "Audit", "bad_name", "none", "NONE", "a" * 33, "has space"):
        with pytest.raises(ValueError):
            client.install_policy("invoice", archive=bad)

    # Omitted archive does NOT send ARCHIVE (preserves existing policy).
    client.install_policy("invoice", max_releases=50)
    assert "ARCHIVE" not in sync_exec.calls[-1]

    # Explicit class sends ARCHIVE <class> and decodes PolicySnapshot.archive.
    snap = client.install_policy("invoice", archive="audit-1")
    assert "ARCHIVE" in sync_exec.calls[-1]
    assert sync_exec.calls[-1][sync_exec.calls[-1].index("ARCHIVE") + 1] == "audit-1"
    assert snap.archive == "audit-1"

    # Explicit None sends ARCHIVE NONE.
    cleared = client.install_policy("invoice", archive=None)
    assert sync_exec.calls[-1][sync_exec.calls[-1].index("ARCHIVE") + 1] == "NONE"
    assert cleared.archive is None

    # Sync facades forward archive cleanly and omit when unset.
    qc = QueueClient(client)
    qc.install_policy("invoice", archive="audit")
    assert "ARCHIVE" in sync_exec.calls[-1]
    qc.queue(type="invoice").install_policy(max_releases=10)
    assert "ARCHIVE" not in sync_exec.calls[-1]
    qc.queue(type="invoice").install_policy(archive=None)
    assert sync_exec.calls[-1][sync_exec.calls[-1].index("ARCHIVE") + 1] == "NONE"

    wc = WorkflowClient(client)
    wc.install_policy("invoice", archive="audit")
    assert "ARCHIVE" in sync_exec.calls[-1]
    wc.workflow(type="invoice").install_policy(archive="audit")
    assert "ARCHIVE" in sync_exec.calls[-1]

    # Async facades forward archive cleanly and omit when unset.
    async def _run_async_facades() -> None:
        async_exec = _AsyncMockArchiveExecutor(_ok_policy)
        aclient = AsyncFlowClient(async_exec)
        await aclient.install_policy("invoice", max_releases=20)
        assert "ARCHIVE" not in async_exec.calls[-1]
        asnap = await aclient.install_policy("invoice", archive="audit")
        assert asnap.archive == "audit"
        await aclient.install_policy("invoice", archive=None)
        assert async_exec.calls[-1][async_exec.calls[-1].index("ARCHIVE") + 1] == "NONE"

        aqc = AsyncQueueClient(aclient)
        await aqc.install_policy("invoice", archive="audit")
        await aqc.queue(type="invoice").install_policy(archive=None)
        awc = AsyncWorkflowClient(aclient)
        await awc.install_policy("invoice", archive="audit")
        awf = awc.workflow(type="invoice")
        await awf.install_policy(archive="audit")
        await awf.close()

    asyncio.run(_run_async_facades())

    # PolicySnapshot.from_resp decodes archive field cleanly.
    parsed = PolicySnapshot.from_resp({"type": "invoice", "generation": 4, "archive": b"audit"})
    assert parsed.archive == "audit"


def _hello_map(**caps: Any) -> dict[str, Any]:
    return {
        "protocol": "ferricstore-native",
        "version": 1,
        "capabilities": {
            "limits": {"max_response_bytes": 64 * 1024 * 1024},
            "response_codecs": {"compact_response_opcodes": {}},
            "flow_query": {
                "request_contract": "ferric.flow.query.request/v1",
                "result_contract": "ferric.flow.query.result/v1",
                "explain_contract": "ferric.flow.explain/v1",
                "index_status_contract": "ferric.flow.query.indexes/v1",
                "capabilities": sorted(_FLOW_QUERY_CAPABILITIES),
                "language_versions": ["FQL1"],
                "shapes": sorted(_FLOW_QUERY_SHAPES),
            },
            "schemas": {
                "FLOW.POLICY.SET": {"fields": ["expected_generation", "replace"]},
                "FLOW.QUERY": {
                    "fields": ["version", "query", "params", "deadline_ms"],
                    "required": ["version", "query"],
                },
            },
            **caps,
        },
    }


def test_archive_opcodes_routing_retryability_and_capability_gating() -> None:
    assert parse_hello_capabilities(_hello_map(flow_archive=True)).flow_archive is True
    assert parse_hello_capabilities(_hello_map()).flow_archive is False

    # Opcodes & payloads
    cmd_status = build_protocol_command("FLOW.ARCHIVE.STATUS", "OBJECTS", "true")
    assert cmd_status.opcode == _OP_FLOW_ARCHIVE_STATUS
    assert cmd_status.payload == {"objects": True}

    cmd_get = build_protocol_command(
        "FLOW.ARCHIVE.GET",
        "inv-1",
        "PARTITION",
        "acme",
        "FROM",
        10,
        "TO",
        20,
        "HISTORY",
        5,
        "MAXBYTES",
        4096,
    )
    assert cmd_get.opcode == _OP_FLOW_ARCHIVE_GET
    assert cmd_get.payload == {
        "id": "inv-1",
        "partition_key": "acme",
        "from_ms": 10,
        "to_ms": 20,
        "history": 5,
        "max_bytes": 4096,
    }

    cmd_list = build_protocol_command(
        "FLOW.ARCHIVE.LIST",
        "invoice",
        "PARTITION",
        "acme",
        "STATE",
        "completed",
        "LIMIT",
        50,
        "CURSOR",
        "p1:3",
    )
    assert cmd_list.opcode == _OP_FLOW_ARCHIVE_LIST
    assert cmd_list.payload == {
        "type": "invoice",
        "partition_key": "acme",
        "state": "completed",
        "limit": 50,
        "cursor": "p1:3",
    }

    cmd_restore = build_protocol_command(
        "FLOW.ARCHIVE.RESTORE", "inv-1", "PARTITION", "acme", "RETENTION_TTL_MS", 86_400_000
    )
    assert cmd_restore.opcode == _OP_FLOW_ARCHIVE_RESTORE
    assert cmd_restore.payload == {
        "id": "inv-1",
        "partition_key": "acme",
        "retention_ttl_ms": 86_400_000,
    }

    cmd_erase = build_protocol_command("FLOW.ARCHIVE.ERASE", "inv-1", "PARTITION", "acme")
    assert cmd_erase.opcode == _OP_FLOW_ARCHIVE_ERASE
    assert cmd_erase.payload == {"id": "inv-1", "partition_key": "acme"}

    # Policy with archive -> typed 0x021E maps ARCHIVE NONE -> None, ARCHIVE audit -> "audit".
    cmd_pol_set = build_protocol_command("FLOW.POLICY.SET", "invoice", "ARCHIVE", "audit")
    assert cmd_pol_set.opcode == _OP_FLOW_POLICY_SET
    assert cmd_pol_set.payload == {"type": "invoice", "archive": "audit"}

    cmd_pol_clear = build_protocol_command("FLOW.POLICY.SET", "invoice", "ARCHIVE", "NONE")
    assert cmd_pol_clear.opcode == _OP_FLOW_POLICY_SET
    assert cmd_pol_clear.payload == {"type": "invoice", "archive": None}

    # Policy with retention_ttl_ms + archive -> COMMAND_EXEC text form.
    cmd_pol_text = build_protocol_command(
        "FLOW.POLICY.SET", "invoice", "ARCHIVE", "audit", "RETENTION_TTL_MS", 100
    )
    assert cmd_pol_text.opcode == _OP_COMMAND_EXEC

    # Routing: 0-arg FLOW.ARCHIVE.STATUS MUST route to leader!
    assert flow_command_route_keys("FLOW.ARCHIVE.STATUS", ())
    assert flow_command_route_keys("FLOW.ARCHIVE.RESTORE", ("inv-1", "PARTITION", "acme"))
    assert flow_command_route_keys("FLOW.ARCHIVE.ERASE", ("inv-1", "PARTITION", "acme"))
    # Read-only archive commands may hit any member.
    assert flow_command_route_keys("FLOW.ARCHIVE.GET", ("inv-1", "PARTITION", "acme")) == ()
    assert flow_command_route_keys("FLOW.ARCHIVE.LIST", ("invoice",)) == ()

    # Retryability: ERASE and RESTORE are mutating (NEVER auto-retried).
    assert "FLOW.ARCHIVE.STATUS" in _NON_MUTATING_COMMANDS
    assert "FLOW.ARCHIVE.GET" in _NON_MUTATING_COMMANDS
    assert "FLOW.ARCHIVE.LIST" in _NON_MUTATING_COMMANDS
    assert "FLOW.ARCHIVE.RESTORE" not in _NON_MUTATING_COMMANDS
    assert "FLOW.ARCHIVE.ERASE" not in _NON_MUTATING_COMMANDS

    # Capability gating on older servers (flow_archive = False).
    class _OldAdapter:
        _flow_archive = False
        _worker_heartbeat = False
        _claim_state_preference = False

    old = _OldAdapter()
    for op in (
        _OP_FLOW_ARCHIVE_STATUS,
        _OP_FLOW_ARCHIVE_GET,
        _OP_FLOW_ARCHIVE_LIST,
        _OP_FLOW_ARCHIVE_RESTORE,
        _OP_FLOW_ARCHIVE_ERASE,
    ):
        with pytest.raises(FerricStoreError, match=r"needs ferricstore2 0\.2\.18 or newer") as exc:
            validate_v0218_capabilities(old, op, {})
        assert exc.value.retryable is False

    # FLOW.POLICY.SET with archive fails on older server (typed & COMMAND_EXEC text & pipeline).
    with pytest.raises(FerricStoreError, match=r"needs ferricstore2 0\.2\.18 or newer"):
        validate_v0218_capabilities(old, _OP_FLOW_POLICY_SET, {"type": "inv", "archive": "audit"})
    with pytest.raises(FerricStoreError, match=r"needs ferricstore2 0\.2\.18 or newer"):
        validate_v0218_capabilities(old, _OP_FLOW_POLICY_SET, {"type": "inv", "archive": None})
    with pytest.raises(FerricStoreError, match=r"needs ferricstore2 0\.2\.18 or newer"):
        validate_v0218_capabilities(
            old,
            _OP_COMMAND_EXEC,
            {"command": "FLOW.POLICY.SET", "args": ["inv", "ARCHIVE", "audit"]},
        )
    with pytest.raises(FerricStoreError, match=r"needs ferricstore2 0\.2\.18 or newer"):
        validate_v0218_capabilities(
            old,
            _OP_PIPELINE,
            {"commands": [{"opcode": _OP_FLOW_ARCHIVE_STATUS, "body": {}}]},
        )
    # FLOW.POLICY.SET WITHOUT archive still passes on older servers!
    validate_v0218_capabilities(old, _OP_FLOW_POLICY_SET, {"type": "inv", "max_releases": 10})
    validate_v0218_capabilities(
        old,
        _OP_COMMAND_EXEC,
        {"command": "FLOW.POLICY.SET", "args": ["inv", "RETENTION_TTL_MS", "10"]},
    )


def test_archive_get_codec_errors_never_none_and_get_never_falls_back() -> None:
    codec = JsonCodec()
    raw_flow = {
        b"id": b"inv-7",
        b"partition_key": b"acme",
        b"type": b"invoice",
        b"state": b"completed",
        b"version": 3,
        b"payload": codec.encode({"books": 3}),
        b"result": codec.encode({"paid": True}),
        b"values": {b"note": codec.encode("vip")},
        b"history": [[b"1000-1", {b"event": b"completed"}]],
        b"archive": {
            b"class": b"audit",
            b"pack": b"pack-uuid-1",
            b"unreadable": [{b"pack": b"pack-bad", b"why": b"checksum"}],
        },
    }

    def _dispatch(args: tuple[Any, ...]) -> Any:
        if args[0] == "FLOW.GET":
            return None
        if args[0] == "FLOW.ARCHIVE.GET":
            if args[1] == "missing":
                return None
            if args[1] == "broken":
                raise FerricStoreError("ERR the archive cannot be read now: bucket down")
            return raw_flow
        return None

    sync_exec = _MockArchiveExecutor(_dispatch)
    client = FlowClient(sync_exec, codec=codec)

    # FLOW.GET MUST NEVER auto-fall-back to FLOW.ARCHIVE.GET!
    assert client.get("inv-7", partition_key="acme") is None
    assert [c[0] for c in sync_exec.calls] == ["FLOW.GET"]

    # archive_get decodes payload/result/values with codec + archive location + history.
    archived = client.archive_get("inv-7", partition_key="acme", history=10, timeout=15.0)
    assert isinstance(archived, ArchivedFlow)
    assert archived.payload == {"books": 3}
    assert archived.result == {"paid": True}
    assert archived.values == {"note": "vip"}
    assert archived.archive == ArchiveLocation(
        archive_class="audit",
        pack="pack-uuid-1",
        unreadable=(UnreadablePack("pack-bad", "checksum"),),
    )
    assert archived.history == [[b"1000-1", {b"event": b"completed"}]]
    assert sync_exec.timeouts[-1] == 15.0

    # Missing returns None; errors MUST NEVER be converted to None!
    assert client.archive_get("missing", partition_key="acme") is None
    with pytest.raises(FerricStoreError, match="bucket down"):
        client.archive_get("broken", partition_key="acme")

    # Async parity
    async def _run_async_get() -> None:
        aclient = AsyncFlowClient(_AsyncMockArchiveExecutor(_dispatch), codec=codec)
        assert await aclient.get("inv-7", partition_key="acme") is None
        aarch = await aclient.archive_get("inv-7", partition_key="acme", history=10)
        assert aarch is not None and aarch.payload == {"books": 3}
        assert await aclient.archive_get("missing") is None
        with pytest.raises(FerricStoreError, match="bucket down"):
            await aclient.archive_get("broken")

    asyncio.run(_run_async_get())


def test_archive_list_and_iterators_handle_empty_pages_and_deduplicate() -> None:
    pages = {
        None: {
            "flows": [
                {
                    "id": "f1",
                    "partition_key": "acme",
                    "type": "invoice",
                    "state": "completed",
                    "created_at_ms": 1,
                    "finished_at_ms": 10,
                    "version": 2,
                    "class": "audit",
                    "pack": "p2",
                }
            ],
            "cursor": "p2:1",
            "unreadable": [],
        },
        "p2:1": {
            # Empty intermediate page with non-null cursor MUST keep paging!
            "flows": [],
            "cursor": "p1:0",
            "unreadable": [{"pack": "p-dmg", "why": "corrupt"}],
        },
        "p1:0": {
            "flows": [
                # Duplicate (partition_key, id, version) MUST be skipped!
                {
                    "id": "f1",
                    "partition_key": "acme",
                    "type": "invoice",
                    "state": "completed",
                    "created_at_ms": 1,
                    "finished_at_ms": 10,
                    "version": 2,
                    "class": "audit",
                    "pack": "p1",
                },
                # Same id, different version (reused id) MUST be kept!
                {
                    "id": "f1",
                    "partition_key": "acme",
                    "type": "invoice",
                    "state": "completed",
                    "created_at_ms": 0,
                    "finished_at_ms": 5,
                    "version": 1,
                    "class": "audit",
                    "pack": "p1",
                },
                # Distinct Flow
                {
                    "id": "f2",
                    "partition_key": "acme",
                    "type": "invoice",
                    "state": "failed",
                    "created_at_ms": 2,
                    "finished_at_ms": 8,
                    "version": 3,
                    "class": "audit",
                    "pack": "p1",
                },
            ],
            "cursor": None,
            "unreadable": [],
        },
    }

    def _dispatch(args: tuple[Any, ...]) -> Any:
        cursor = args[args.index("CURSOR") + 1] if "CURSOR" in args else None
        return pages[cursor]

    client = FlowClient(_MockArchiveExecutor(_dispatch))
    first_page = client.archive_list("invoice", partition_key="acme", limit=10)
    assert isinstance(first_page, ArchiveListPage)
    assert first_page.cursor == "p2:1"

    items = list(client.iter_archive_list("invoice", partition_key="acme", limit=10))
    assert [(i.id, i.version) for i in items] == [("f1", 2), ("f1", 1), ("f2", 3)]
    assert all(isinstance(i, ArchivedFlowSummary) for i in items)

    async def _run_async_iter() -> None:
        aclient = AsyncFlowClient(_AsyncMockArchiveExecutor(_dispatch))
        aitems = [
            item async for item in aclient.aiter_archive_list("invoice", partition_key="acme")
        ]
        assert [(i.id, i.version) for i in aitems] == [("f1", 2), ("f1", 1), ("f2", 3)]

    asyncio.run(_run_async_iter())


def test_archive_restore_error_classification_and_erase_timeout_safety() -> None:
    def _restore_dispatch(args: tuple[Any, ...]) -> Any:
        fid = args[1]
        if fid == "exists":
            raise FerricStoreError("ERR flow already exists")
        if fid == "missing":
            raise FerricStoreError("ERR flow not found")
        if fid == "busy":
            raise FerricStoreError("ERR busy: node short of memory")
        if fid == "damaged":
            raise FerricStoreError(
                "ERR a later Flow of the id may be in a pack that cannot be read, p1"
            )
        if fid == "refconflict":
            raise FerricStoreError(
                "ERR the Flow refers to other-1, which names another value by now"
            )
        if fid == "toolarge":
            raise FerricStoreError("ERR flow is too large: 40 MiB")
        return {
            "id": fid,
            "type": "invoice",
            "state": "completed",
            "archive": {"class": "audit", "pack": "p-1", "unreadable": []},
        }

    client = FlowClient(_MockArchiveExecutor(_restore_dispatch))
    restored = client.archive_restore("ok-1", retention_ttl_ms=60_000)
    assert restored.id == "ok-1" and restored.archive.archive_class == "audit"

    with pytest.raises(FlowAlreadyExistsError):
        client.archive_restore("exists")
    with pytest.raises(FlowNotFoundError):
        client.archive_restore("missing")
    with pytest.raises(OverloadedError) as busy_exc:
        client.archive_restore("busy")
    assert busy_exc.value.retryable is True and busy_exc.value.safe_to_retry is True

    for fid in ("damaged", "refconflict", "toolarge"):
        with pytest.raises(FerricStoreError) as err_exc:
            client.archive_restore(fid)
        assert err_exc.value.retryable is False

    # Erase: default timeout 60s, node states (None, "finished", "running"), NEVER retries on error.
    erase_calls = 0

    def _erase_dispatch(args: tuple[Any, ...]) -> Any:
        nonlocal erase_calls
        erase_calls += 1
        fid = args[1]
        if fid == "fail-once":
            raise FerricStoreError("ERR not all is erased: pack-1 damaged")
        node = None if fid == "gone" else ("finished" if fid == "fin" else "running")
        return {"flows": 1, "packs": 1, "node": node}

    erase_exec = _MockArchiveExecutor(_erase_dispatch)
    eclient = FlowClient(erase_exec)
    res_none = eclient.archive_erase("gone", partition_key="acme")
    assert res_none == ArchiveEraseResult(
        flows=1, packs=1, node=None, raw={"flows": 1, "packs": 1, "node": None}
    )
    assert erase_exec.timeouts[-1] == DEFAULT_ARCHIVE_ERASE_TIMEOUT_S == 60.0

    assert eclient.archive_erase("fin", timeout=120.0).node == "finished"
    assert erase_exec.timeouts[-1] == 120.0
    assert eclient.archive_erase("run").node == "running"

    before = erase_calls
    with pytest.raises(FerricStoreError, match="not all is erased"):
        eclient.archive_erase("fail-once")
    assert erase_calls == before + 1  # NEVER retried!

    # ArchiveStatus parsing with/without objects
    status = ArchiveStatus.from_resp(
        {
            "configured": True,
            "last_error": None,
            "last_error_at_ms": None,
            "classes": [
                {
                    "class": "audit",
                    "packs": 2,
                    "flows": 10,
                    "bytes": 1024,
                    "raw_bytes": 4096,
                    "finished_from_ms": 100,
                    "finished_to_ms": 200,
                    "begun": 0,
                    "waiting": 1,
                    "waiting_bytes": 512,
                    "waiting_since_ms": 150,
                    "unreadable": 0,
                }
            ],
            "objects": ["audit/p1.pack", "audit/p1.idx"],
        }
    )
    assert status.configured is True
    assert status.classes[0].archive_class == "audit"
    assert status.objects == ("audit/p1.pack", "audit/p1.idx")

    # Async archive_status & archive_erase timeout parity
    async def _run_async_erase() -> None:
        aexec = _AsyncMockArchiveExecutor(_erase_dispatch)
        aeclient = AsyncFlowClient(aexec)
        ares = await aeclient.archive_erase("fin")
        assert ares.node == "finished"
        assert aexec.timeouts[-1] == 60.0

    asyncio.run(_run_async_erase())
