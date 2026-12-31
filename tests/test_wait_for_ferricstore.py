from __future__ import annotations

import importlib.util
import re
import sys
from pathlib import Path

FERRICSTORE2_VERSION = "0.2.18"
SHA256_PATTERN = re.compile(r'"[0-9a-f]{64}"')


def _load_wait_module():
    path = Path(__file__).resolve().parents[1] / "scripts" / "wait_for_ferricstore.py"
    spec = importlib.util.spec_from_file_location("wait_for_ferricstore", path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_native_readiness_uses_protocol_ping(monkeypatch):
    wait = _load_wait_module()
    calls = []

    def fake_native_ready(url: str) -> bool:
        calls.append(url)
        return True

    monkeypatch.setenv("FERRICSTORE_URL", "ferric://127.0.0.1:6388")
    monkeypatch.setattr(wait, "native_is_ready", fake_native_ready)

    assert wait.is_ready("127.0.0.1", 6388) is True
    assert calls == ["ferric://127.0.0.1:6388"]


def test_non_native_readiness_uses_tcp(monkeypatch):
    wait = _load_wait_module()
    calls = []

    def fake_tcp_ready(host: str, port: int) -> bool:
        calls.append((host, port))
        return True

    monkeypatch.setenv("FERRICSTORE_URL", "tcp://127.0.0.1:6388")
    monkeypatch.setattr(wait, "tcp_is_ready", fake_tcp_ready)

    assert wait.is_ready("127.0.0.1", 6388) is True
    assert calls == [("127.0.0.1", 6388)]


def test_main_waits_for_continuous_configured_readiness(monkeypatch):
    wait = _load_wait_module()
    readiness = iter([True, True, False, True, True, True])
    clock = iter([0.0, 0.0, 0.5, 1.0, 1.5, 2.0, 2.5])
    calls = []

    def fake_is_ready(host: str, port: int) -> bool:
        calls.append((host, port))
        return next(readiness)

    sleeps = []
    monkeypatch.setenv("FERRICSTORE_WAIT_SECONDS", "10")
    monkeypatch.setenv("FERRICSTORE_WAIT_STABLE_SECONDS", "1")
    monkeypatch.setattr(wait, "is_ready", fake_is_ready)
    monkeypatch.setattr(wait.time, "monotonic", lambda: next(clock))
    monkeypatch.setattr(wait.time, "sleep", sleeps.append)

    wait.main()

    assert calls == [("127.0.0.1", 6388)] * 6
    assert sleeps == [0.5] * 5


def test_ferricstore2_bootstrap_script_pins_release_and_checksums():
    root = Path(__file__).resolve().parents[1]
    script = (root / "scripts" / "ensure_ferricstore2.sh").read_text()

    assert f'VERSION="{FERRICSTORE2_VERSION}"' in script
    for platform in ("linux-x64", "linux-arm64", "darwin-arm64", "darwin-x64"):
        assert f"{platform})" in script
    assert len(SHA256_PATTERN.findall(script)) == 4


def test_ci_and_scripts_target_ferricstore2_exclusively():
    root = Path(__file__).resolve().parents[1]
    for legacy_compose in (
        "docker-compose.yml",
        "docker-compose.cluster.yml",
        "docker-compose.security.yml",
    ):
        assert not (root / legacy_compose).exists()

    for name in (
        ".env.example",
        ".github/workflows/ci.yml",
        ".github/workflows/publish.yml",
        ".github/workflows/extended-validation.yml",
        "scripts/run_native_integration.sh",
        "scripts/run_http_integration.sh",
    ):
        text = (root / name).read_text()
        assert "quay.io/ferricstore/ferricstore" not in text
        assert "ghcr.io/ferricstore/ferricstore" not in text
        if name != ".env.example":
            assert "scripts/ensure_ferricstore2.sh" in text


def test_security_integration_grants_native_bootstrap_and_query_permissions():
    root = Path(__file__).resolve().parents[1]
    fixture = (root / "tests/integration/test_security_integration.py").read_text()

    for command in ("shards", "subscribe_events", "flow.query", "flow.query.explain"):
        assert f'"+{command}"' in fixture
