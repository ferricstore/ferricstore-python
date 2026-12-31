"""The rules of a Flow type, as the server returns them."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from ferricstore.config_validation import MAX_POLICY_GENERATION
from ferricstore.errors import FerricStoreError
from ferricstore.model_core import (
    _MappingResult,
    _optional_str,
    _optional_str_or_int,
    _raw_map,
    _str,
    _str_key_map,
)
from ferricstore.policy_args import _ARCHIVE_UNSET, _ArchiveUnset
from ferricstore.types import FlowStateMode


@dataclass(frozen=True, slots=True)
class PolicySnapshot(_MappingResult):
    """The rules of a Flow type. Returned by ``install_policy`` and ``policy_get``.

    It reads like an object (``result.status``) and like the dict the server sent
    (``result["status"]``).

    Attributes:
        type: The type the rules are for.
        generation: How often the policy was changed. Give it to ``install_policy`` as
            ``expected_generation`` to change only what you read.
        state: The state, when you asked for one.
        mode: How that state hands out its Flows, when you asked for one.
        version: Your own version of the policy, when one was given.
        max_active_ms: Give up on a Flow this long after it was created.
        max_releases: How often in a row a Flow may be released.
        retry: The retry rules: ``max_retries``, ``backoff`` and ``exhausted_to``.
        retention: How long ended Flows and their history are kept.
        archive: Archive class name for finished Flows when their retention ends, or
            ``None`` when Flows of this type are not archived (ferricstore2 0.2.18+).
        indexed_attributes: The attributes that ``attributes`` and ``stats`` can count.
        indexed_state_meta: One state fact to keep with the policy. ``search`` needs none.
        governance: The rules for effects, when there are any.
        states: The rules of single states, by state.
        raw: The server's whole answer.

    Example:
        >>> from ferricstore import RetryPolicy
        >>> policy = client.install_policy("order", retry=RetryPolicy(max_retries=5))
        >>> policy.retry["max_retries"], policy.retention["ttl_ms"]
        (5, 604800000)
    """

    type: str
    generation: int
    state: str | None = None
    mode: FlowStateMode | None = None
    version: str | int | None = None
    max_active_ms: int | str | None = None
    max_releases: int | None = None
    retry: dict[str, Any] | None = None
    retention: dict[str, Any] | None = None
    archive: str | None = None
    indexed_attributes: tuple[str, ...] = ()
    indexed_state_meta: str | None = None
    governance: dict[str, Any] | None = None
    states: dict[str, dict[str, Any]] | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_resp(cls, value: Any) -> PolicySnapshot:
        """Build a snapshot from the server's answer. The client does this; only tests need it.

        Args:
            value: The answer.

        Raises:
            FerricStoreError: The answer is not a policy.

        Example:
            >>> from ferricstore import PolicySnapshot
            >>> PolicySnapshot.from_resp({"type": "order", "generation": 2}).generation
            2
        """
        if not isinstance(value, dict):
            raise FerricStoreError("FLOW.POLICY returned an invalid snapshot", raw=value)

        raw = _raw_map(value)
        generation = raw.get("generation")
        if type(generation) is not int or generation < 0 or generation > MAX_POLICY_GENERATION:
            raise FerricStoreError(
                "FLOW.POLICY returned an invalid generation",
                raw=value,
            )

        type_name = raw.get("type")
        if not isinstance(type_name, str) or not type_name:
            raise FerricStoreError("FLOW.POLICY returned an invalid type", raw=value)

        raw_mode = _optional_str(raw.get("mode"))
        try:
            mode = FlowStateMode(raw_mode.lower()) if raw_mode is not None else None
        except ValueError:
            raise FerricStoreError(
                "FLOW.POLICY returned an invalid state mode",
                raw=value,
            ) from None

        raw_indexed_attributes = raw.get("indexed_attributes")
        if raw_indexed_attributes is None:
            indexed_attributes: tuple[str, ...] = ()
        elif isinstance(raw_indexed_attributes, (list, tuple)):
            indexed_attributes = tuple(_str(item) for item in raw_indexed_attributes)
        else:
            raise FerricStoreError(
                "FLOW.POLICY returned invalid indexed_attributes",
                raw=value,
            )

        raw_states = raw.get("states")
        states: dict[str, dict[str, Any]] | None = None
        if raw_states is not None:
            if not isinstance(raw_states, dict):
                raise FerricStoreError("FLOW.POLICY returned invalid states", raw=value)
            states = {}
            for state_name, state_policy in raw_states.items():
                if not isinstance(state_policy, dict):
                    raise FerricStoreError("FLOW.POLICY returned invalid states", raw=value)
                states[_str(state_name)] = _str_key_map(state_policy)

        return cls(
            type=type_name,
            generation=generation,
            state=_optional_str(raw.get("state")),
            mode=mode,
            version=_optional_str_or_int(raw.get("version")),
            max_active_ms=_policy_max_active_ms(raw.get("max_active_ms"), value),
            max_releases=_policy_max_releases(raw.get("max_releases"), value),
            retry=_optional_map(raw.get("retry"), value, "retry"),
            retention=_optional_map(raw.get("retention"), value, "retention"),
            archive=_optional_str(raw.get("archive")),
            indexed_attributes=indexed_attributes,
            indexed_state_meta=_optional_str(raw.get("indexed_state_meta")),
            governance=_optional_map(raw.get("governance"), value, "governance"),
            states=states,
            raw=raw,
        )


def _optional_map(value: Any, raw: Any, field: str) -> dict[str, Any] | None:
    if value is None:
        return None
    if not isinstance(value, dict):
        raise FerricStoreError(f"FLOW.POLICY returned invalid {field}", raw=raw)
    return _str_key_map(value)


def _policy_max_active_ms(value: Any, raw: Any) -> int | str | None:
    if value is None or type(value) is int or isinstance(value, str):
        return value
    raise FerricStoreError("FLOW.POLICY returned invalid max_active_ms", raw=raw)


def _policy_max_releases(value: Any, raw: Any) -> int | None:
    if value is None or type(value) is int:
        return value
    raise FerricStoreError("FLOW.POLICY returned invalid max_releases", raw=raw)


def build_install_policy_kwargs(
    *,
    retry_policy: Any = None,
    retry: Any = None,
    default_retry: Any = None,
    states: Any = None,
    include_states: bool = False,
    retention_ttl_ms: int | None = None,
    history_max_events: int | None = None,
    indexed_attributes: Sequence[str] | None = None,
    indexed_state_meta: str | None = None,
    max_active_ms: int | float | str | None = None,
    max_releases: int | None = None,
    archive: str | _ArchiveUnset | None = _ARCHIVE_UNSET,
    replace: bool = False,
    expected_generation: int | None = None,
) -> dict[str, Any]:
    """Gather the policy arguments that the queue and workflow helpers share."""
    if retry_policy is not None and retry is not None:
        raise ValueError("retry_policy and retry are mutually exclusive")
    resolved_retry = (
        retry_policy if retry_policy is not None else retry if retry is not None else default_retry
    )
    kwargs: dict[str, Any] = {
        "retry": resolved_retry,
        "replace": replace,
        "expected_generation": expected_generation,
    }
    if include_states:
        kwargs["states"] = states
    if not isinstance(archive, _ArchiveUnset):
        kwargs["archive"] = archive
    optional = {
        "retention_ttl_ms": retention_ttl_ms,
        "history_max_events": history_max_events,
        "indexed_attributes": indexed_attributes,
        "indexed_state_meta": indexed_state_meta,
        "max_active_ms": max_active_ms,
        "max_releases": max_releases,
    }
    kwargs.update({name: value for name, value in optional.items() if value is not None})
    return kwargs


__all__ = ["MAX_POLICY_GENERATION", "PolicySnapshot", "build_install_policy_kwargs"]
