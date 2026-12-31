"""Prepares a command for one connection or for a cluster pool."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, Protocol, TypeVar
from urllib.parse import unquote, urlparse

from ferricstore.errors import FerricStoreError
from ferricstore.protocol_commands import _build_transport_protocol_command
from ferricstore.protocol_common import (
    _command_token,
    _map_get,
    _normalize_protocol_url_kwargs,
    _protocol_url_port,
)
from ferricstore.protocol_compact_budget import transport_compact_encoding_policy
from ferricstore.protocol_constants import (
    _FLAG_CUSTOM_PAYLOAD,
    _OP_COMMAND_EXEC,
    _OP_FLOW_ARCHIVE_ERASE,
    _OP_FLOW_ARCHIVE_GET,
    _OP_FLOW_ARCHIVE_LIST,
    _OP_FLOW_ARCHIVE_RESTORE,
    _OP_FLOW_ARCHIVE_STATUS,
    _OP_FLOW_CLAIM_DUE,
    _OP_FLOW_POLICY_SET,
    _OP_FLOW_WORKER_HEARTBEAT,
    _OP_FLOW_WORKER_LEAVE,
    _OP_FLOW_WORKERS,
    _OP_PIPELINE,
    _SUPPORTED_SCHEMES,
    _TLS_SCHEMES,
    ProtocolCommand,
)
from ferricstore.protocol_flow_codec import _compact_flow_claim_due_payload
from ferricstore.protocol_lifecycle import (
    DEFAULT_MAX_PENDING_REQUEST_BYTES,
    PendingRequestCapacityError,
)
from ferricstore.protocol_planning import PreparedCommand, prepare_protocol_command

_FlowManyBuilder = Callable[..., list[tuple[int, bytes, int]] | None]
_Adapter = TypeVar("_Adapter")


class _AdapterCommandConfig(Protocol):
    compression: str
    max_pending_request_bytes: int | None


class _TopologyCommandConfig(Protocol):
    _adapter_kwargs: dict[str, Any]


def _transport_config(adapter: Any) -> tuple[int | None, str]:
    return (
        getattr(adapter, "max_pending_request_bytes", DEFAULT_MAX_PENDING_REQUEST_BYTES),
        getattr(adapter, "compression", "none") or "none",
    )


def adapter_from_url(
    adapter_type: Callable[..., _Adapter],
    url: str,
    kwargs: dict[str, Any],
) -> _Adapter:
    parsed = urlparse(url)
    scheme = parsed.scheme.lower()
    tls = scheme in _TLS_SCHEMES
    if scheme not in _SUPPORTED_SCHEMES:
        raise ValueError(f"unsupported FerricStore URL scheme: {parsed.scheme}")
    host = parsed.hostname or "127.0.0.1"
    port = _protocol_url_port(parsed, tls=tls)
    username = unquote(parsed.username) if parsed.username else None
    password = unquote(parsed.password) if parsed.password else None
    _normalize_protocol_url_kwargs(kwargs, tls_from_scheme=tls)
    kwargs.setdefault("username", username)
    kwargs.setdefault("password", password)
    return adapter_type(host, port, **kwargs)


def build_adapter_protocol_command(
    adapter: _AdapterCommandConfig,
    args: tuple[Any, ...],
) -> ProtocolCommand:
    pending_limit, compression = _transport_config(adapter)
    return _build_transport_protocol_command(
        *args,
        max_pending_request_bytes=pending_limit,
        compression=compression,
    )


def prepare_adapter_protocol_command(
    adapter: _AdapterCommandConfig,
    args: tuple[Any, ...],
) -> PreparedCommand:
    return prepare_protocol_command(
        args,
        builder=lambda *values: build_adapter_protocol_command(adapter, values),
    )


_WORKER_HEARTBEAT_OPCODES = frozenset(
    {_OP_FLOW_WORKER_HEARTBEAT, _OP_FLOW_WORKER_LEAVE, _OP_FLOW_WORKERS}
)
_ARCHIVE_OPCODES = frozenset(
    {
        _OP_FLOW_ARCHIVE_STATUS,
        _OP_FLOW_ARCHIVE_GET,
        _OP_FLOW_ARCHIVE_LIST,
        _OP_FLOW_ARCHIVE_RESTORE,
        _OP_FLOW_ARCHIVE_ERASE,
    }
)
_WORKER_HEARTBEAT_COMMANDS = frozenset(
    {"FLOW.WORKER_HEARTBEAT", "FLOW.WORKER_LEAVE", "FLOW.WORKERS"}
)
_ARCHIVE_COMMANDS = frozenset(
    {
        "FLOW.ARCHIVE.STATUS",
        "FLOW.ARCHIVE.GET",
        "FLOW.ARCHIVE.LIST",
        "FLOW.ARCHIVE.RESTORE",
        "FLOW.ARCHIVE.ERASE",
    }
)


def _needs_v0218(feature: str) -> FerricStoreError:
    return FerricStoreError(
        f"this server does not support {feature}; it needs ferricstore2 0.2.18 or newer",
        retryable=False,
        safe_to_retry=False,
    )


def validate_v0218_capabilities(
    adapter: Any,
    opcode: int,
    payload: Mapping[Any, Any] | bytes,
    *,
    depth: int = 0,
) -> None:
    """Refuse v0.2.18 features locally when the server handshake did not advertise them."""
    if opcode in _WORKER_HEARTBEAT_OPCODES:
        if not getattr(adapter, "_worker_heartbeat", False):
            raise _needs_v0218("worker heartbeats")
        return
    if opcode in _ARCHIVE_OPCODES:
        if not getattr(adapter, "_flow_archive", False):
            raise _needs_v0218("flow archive")
        return
    if opcode == _OP_FLOW_POLICY_SET and isinstance(payload, Mapping):
        if ("archive" in payload or b"archive" in payload) and not getattr(
            adapter, "_flow_archive", False
        ):
            raise _needs_v0218("flow archive policy")
        return
    if opcode == _OP_FLOW_CLAIM_DUE and isinstance(payload, Mapping):
        if ("prefer_states" in payload or b"prefer_states" in payload) and not getattr(
            adapter, "_claim_state_preference", False
        ):
            raise _needs_v0218("prefer_states")
        return
    if opcode == _OP_COMMAND_EXEC and isinstance(payload, Mapping):
        raw_command = _map_get(payload, "command")
        command = _command_token(raw_command) if isinstance(raw_command, (str, bytes)) else ""
        raw_args = _map_get(payload, "args")
        args = raw_args if isinstance(raw_args, (list, tuple)) else ()
        if command in _WORKER_HEARTBEAT_COMMANDS and not getattr(
            adapter, "_worker_heartbeat", False
        ):
            raise _needs_v0218("worker heartbeats")
        if command in _ARCHIVE_COMMANDS and not getattr(adapter, "_flow_archive", False):
            raise _needs_v0218("flow archive")
        if (
            command == "FLOW.POLICY.SET"
            and not getattr(adapter, "_flow_archive", False)
            and _policy_text_args_set_archive(args)
        ):
            raise _needs_v0218("flow archive policy")
        if (
            command == "FLOW.CLAIM_DUE"
            and not getattr(adapter, "_claim_state_preference", False)
            and any(
                isinstance(arg, (str, bytes)) and _command_token(arg) == "PREFER_STATES"
                for arg in args
            )
        ):
            raise _needs_v0218("prefer_states")
        return
    if opcode == _OP_PIPELINE and isinstance(payload, Mapping) and depth < 4:
        commands = _map_get(payload, "commands")
        if isinstance(commands, (list, tuple)):
            for item in commands:
                if not isinstance(item, Mapping):
                    continue
                inner_opcode = _map_get(item, "opcode")
                inner_body = _map_get(item, "body")
                if type(inner_opcode) is int and isinstance(inner_body, (Mapping, bytes)):
                    validate_v0218_capabilities(adapter, inner_opcode, inner_body, depth=depth + 1)


def _policy_text_args_set_archive(args: list[Any] | tuple[Any, ...]) -> bool:
    for idx in range(1, len(args), 2):
        token = args[idx]
        if isinstance(token, (str, bytes)) and _command_token(token) == "ARCHIVE":
            return True
    return False


def compact_preferred_claim_request(
    adapter: Any,
    opcode: int,
    payload: dict[str, Any] | bytes,
    flags: int,
) -> tuple[dict[str, Any] | bytes, int]:
    """Validate v0.2.18 capabilities and upgrade preferred FLOW.CLAIM_DUE to compact 0x91."""
    validate_v0218_capabilities(adapter, opcode, payload)
    if opcode != _OP_FLOW_CLAIM_DUE or not isinstance(payload, dict):
        return payload, flags
    has_partitions = "prefer_partitions" in payload
    has_states = "prefer_states" in payload
    if not has_partitions and not has_states:
        return payload, flags
    supports_partitions = bool(getattr(adapter, "_claim_preference", False))
    supports_states = bool(getattr(adapter, "_claim_state_preference", False))
    if (has_partitions and not supports_partitions) or (has_states and not supports_states):
        return payload, flags
    pending_limit, compression = _transport_config(adapter)
    try:
        with transport_compact_encoding_policy(pending_limit, compression):
            compact = _compact_flow_claim_due_payload(
                payload,
                preference=supports_partitions,
                state_preference=supports_states,
            )
    except PendingRequestCapacityError as exc:
        raise FerricStoreError(str(exc)) from exc
    if compact is None:
        return payload, flags
    return compact, flags | _FLAG_CUSTOM_PAYLOAD


def compact_flow_many_for_adapter(
    adapter: _AdapterCommandConfig,
    builder: _FlowManyBuilder,
    commands: list[tuple[Any, ...]],
    protocol_commands: list[ProtocolCommand] | None,
) -> list[tuple[int, bytes, int]] | None:
    pending_limit, compression = _transport_config(adapter)
    with transport_compact_encoding_policy(pending_limit, compression):
        if protocol_commands is None:
            payloads = builder(commands)
        else:
            payloads = builder(commands, protocol_commands=protocol_commands)
    if (
        payloads is not None
        and not getattr(adapter, "_compact_pipeline", True)
        and any(opcode == _OP_PIPELINE for opcode, _payload, _count in payloads)
    ):
        return None
    return payloads


def build_topology_protocol_command(
    host: _TopologyCommandConfig,
    args: tuple[Any, ...],
) -> ProtocolCommand:
    return _build_transport_protocol_command(
        *args,
        max_pending_request_bytes=host._adapter_kwargs.get(
            "max_pending_request_bytes",
            DEFAULT_MAX_PENDING_REQUEST_BYTES,
        ),
        compression=host._adapter_kwargs.get("compression", "none") or "none",
    )


class TopologyCommandPlanningMixin:
    _adapter_kwargs: dict[str, Any]

    def _build_protocol_command(self, *args: Any) -> ProtocolCommand:
        return build_topology_protocol_command(self, args)

    def _prepare_routed_command(self, args: tuple[Any, ...]) -> PreparedCommand:
        return prepare_protocol_command(args, builder=self._build_protocol_command)


__all__ = [
    "TopologyCommandPlanningMixin",
    "adapter_from_url",
    "build_adapter_protocol_command",
    "build_topology_protocol_command",
    "compact_flow_many_for_adapter",
    "compact_preferred_claim_request",
    "prepare_adapter_protocol_command",
    "validate_v0218_capabilities",
]
