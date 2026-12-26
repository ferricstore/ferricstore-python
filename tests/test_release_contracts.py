from __future__ import annotations

import ast
import json
import re
import runpy
from pathlib import Path

import pytest

try:
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - exercised on Python 3.10 CI
    import tomli as tomllib

from ferricstore import __version__
from ferricstore.protocol_negotiation import MINIMUM_SERVER_VERSION

REPOSITORY = Path(__file__).resolve().parents[1]


def test_compact_query_storage_release_versions_are_current() -> None:
    assert __version__ == "0.21.1"
    assert MINIMUM_SERVER_VERSION == "0.11.4"

    status = (REPOSITORY / "docs" / "status.md").read_text()
    assert f"Current version:\n\n```text\n{__version__}\n```" in status

    changelog = (REPOSITORY / "CHANGELOG.md").read_text()
    assert "## 0.21.1 - 2026-12-26" in changelog


def test_package_version_has_one_build_metadata_source() -> None:
    config = tomllib.loads((REPOSITORY / "pyproject.toml").read_text())

    assert "version" not in config["project"]
    assert "version" in config["project"]["dynamic"]
    assert config["tool"]["hatch"]["version"]["path"] == "src/ferricstore/__init__.py"


def test_release_version_checker_matches_tag_to_runtime_version() -> None:
    checker = runpy.run_path(str(REPOSITORY / "scripts" / "check_release_version.py"))

    assert checker["package_version"]() == __version__
    checker["check_release_tag"](f"v{__version__}")
    with pytest.raises(ValueError, match="does not match"):
        checker["check_release_tag"]("v999.0.0")


def test_publish_requires_tag_validation_and_live_integration() -> None:
    workflow = (REPOSITORY / ".github" / "workflows" / "publish.yml").read_text()

    assert "workflow_dispatch:" not in workflow
    assert "scripts/check_release_version.py" in workflow
    assert "integration:" in workflow
    assert "scripts/run_native_integration.sh" in workflow
    assert "needs: [build, integration]" in workflow
    assert "skip-existing: true" in workflow


def test_rewind_reason_requires_oss_0119_without_changing_compatibility_smoke() -> None:
    history = (REPOSITORY / "docs" / "history.md").read_text()
    assert "Rewind reason persistence requires FerricStore OSS 0.11.19 or newer" in history

    workflow = (REPOSITORY / ".github" / "workflows" / "extended-validation.yml").read_text()
    compatibility_job = workflow.split("  compatibility:", 1)[1].split("\n  tls-auth:", 1)[0]
    assert "tests/compatibility" in compatibility_job
    assert "test_policy_rewind_contract_regressions.py" not in compatibility_job


def test_native_integration_runner_uses_an_isolated_docker_network() -> None:
    runner = (REPOSITORY / "scripts" / "run_native_integration.sh").read_text()

    assert "FERRICSTORE_NATIVE_ADVERTISE_HOST:-ferricstore" in runner
    assert "FERRICSTORE_NATIVE_ADVERTISE_PORT:-6388" in runner
    assert '--network "$network_name"' in runner
    assert "FERRICSTORE_INTEGRATION=1" in runner
    assert "FERRICSTORE_URL=ferric://ferricstore:6388" in runner

    for workflow_name in ("ci.yml", "publish.yml"):
        workflow = (REPOSITORY / ".github" / "workflows" / workflow_name).read_text()
        assert "scripts/run_native_integration.sh" in workflow
        assert 'FERRICSTORE_URL: "ferric://127.0.0.1:6388"' not in workflow


def test_tls_http_integration_is_required_by_ci_and_publish() -> None:
    runner = (REPOSITORY / "scripts" / "run_http_integration.sh").read_text()
    assert all(
        "@sha256:" in line
        for line in runner.splitlines()
        if "quay.io/ferricstore/ferricstore:" in line
    )
    for required in (
        "FERRICSTORE_HTTP_TLS_ENABLED=true",
        "FERRICSTORE_USERNAME",
        "FERRICSTORE_PASSWORD",
        "FERRICSTORE_CA_FILE",
        "@sha256:",
        "chmod 700",
        "chmod 600",
        "basicConstraints=critical,CA:TRUE",
        "keyUsage=critical,keyCertSign,cRLSign",
        "basicConstraints=critical,CA:FALSE",
        "keyUsage=critical,digitalSignature,keyEncipherment",
        'rm -f "$tls_dir/ca.key"',
        "source=$tls_dir/server.key,target=/tls/server.key,readonly",
        "sdk-http-denied",
        "ACL authorization probe unexpectedly allowed SET",
        "unauthenticated HTTP request returned",
        "tests/integration/test_ferricstore_integration.py",
        "tests/integration/test_claim_due_contract_regressions.py",
        "tests/integration/test_policy_rewind_contract_regressions.py",
    ):
        assert required in runner

    for workflow_name in ("ci.yml", "publish.yml"):
        workflow = (REPOSITORY / ".github" / "workflows" / workflow_name).read_text()
        assert "scripts/run_http_integration.sh" in workflow
        assert "@sha256:" in workflow
        assert all(
            "@sha256:" in line
            for line in workflow.splitlines()
            if "quay.io/ferricstore/ferricstore:" in line
        )
        integration_job = workflow.split("\n  integration:", 1)[1]
        if "\n  publish:" in integration_job:
            integration_job = integration_job.split("\n  publish:", 1)[0]
        assert re.search(
            r"^\s*uses:\s+actions/setup-python@v\d+\s*$",
            integration_job,
            re.MULTILINE,
        )
        assert 'python -m pip install -e ".[dev]"' in integration_job

    development = (REPOSITORY / "docs" / "local-development.md").read_text()
    assert "run_http_integration.sh" in development
    assert "FERRICSTORE_CA_FILE" in development


def test_http_redirect_responsibility_is_documented_without_disabling_redirects() -> None:
    adapters = (REPOSITORY / "docs" / "adapters.md").read_text()
    security = (REPOSITORY / "docs" / "security.md").read_text()

    assert "Standard HTTP redirects remain enabled" in adapters
    assert "authorization headers" in adapters
    assert "Standard HTTP redirects remain enabled" in security
    assert "every redirect destination" in security


def test_native_integration_coverage_is_observation_based() -> None:
    source = (REPOSITORY / "tests" / "integration" / "test_ferricstore_integration.py").read_text()
    tree = ast.parse(source)

    assert "_NATIVE_PROTOCOL_INTEGRATION_EXERCISED" not in source
    assert "_NATIVE_PROTOCOL_INTEGRATION_OBSERVED" in source
    assert any(
        isinstance(node, ast.BinOp)
        and isinstance(node.op, ast.Sub)
        and isinstance(node.left, ast.Name)
        and node.left.id == "catalog_names"
        and isinstance(node.right, ast.Name)
        and node.right.id == "_NATIVE_PROTOCOL_INTEGRATION_OBSERVED"
        for node in ast.walk(tree)
    )


def test_native_integration_observer_preserves_executor_capabilities() -> None:
    integration = runpy.run_path(
        str(REPOSITORY / "tests" / "integration" / "test_ferricstore_integration.py")
    )
    observed_executor = integration["_ObservedExecutor"]

    class BasicExecutor:
        def execute_command(self, *args: object) -> object:
            return args

    basic = observed_executor(BasicExecutor())
    assert getattr(basic, "acquire_session_for_keys", None) is None

    session = BasicExecutor()

    class SessionExecutor(BasicExecutor):
        def acquire_session_for_keys(self, *_args: object) -> BasicExecutor:
            return session

    capable = observed_executor(SessionExecutor())
    assert isinstance(capable.acquire_session_for_keys(("key",)), observed_executor)

    observed = integration["_NATIVE_PROTOCOL_INTEGRATION_OBSERVED"]
    observed.clear()
    integration["_observe_command"](("CLIENT.SETNAME", "sdk-test"))
    assert "CLIENT" in observed


def test_http_integration_catalog_coverage_excludes_only_native_session_commands() -> None:
    integration = runpy.run_path(
        str(REPOSITORY / "tests" / "integration" / "test_ferricstore_integration.py")
    )
    select = integration["_catalog_commands_for_transport"]
    catalog = {"CLIENT", "FETCH_OR_COMPUTE", "FLOW.QUERY", "GET"}

    assert select(catalog, http=False) == catalog
    assert select(catalog, http=True) == {"FLOW.QUERY", "GET"}


def test_critical_coverage_checker_rejects_per_module_regressions(tmp_path: Path) -> None:
    checker = runpy.run_path(str(REPOSITORY / "scripts" / "check_critical_coverage.py"))
    report = tmp_path / "coverage.json"
    report.write_text(
        json.dumps(
            {
                "files": {
                    "src/ferricstore/protocol_framing.py": {"summary": {"percent_covered": 91.25}},
                    "src/ferricstore/protocol_lifecycle.py": {
                        "summary": {"percent_covered": 87.99}
                    },
                }
            }
        )
    )
    thresholds = {
        "src/ferricstore/protocol_framing.py": 90.0,
        "src/ferricstore/protocol_lifecycle.py": 88.0,
    }

    with pytest.raises(ValueError, match=r"protocol_lifecycle\.py.*87\.99.*88\.00"):
        checker["check_critical_coverage"](report, thresholds=thresholds)

    thresholds["src/ferricstore/protocol_lifecycle.py"] = 87.0
    assert checker["check_critical_coverage"](report, thresholds=thresholds) == {
        "src/ferricstore/protocol_framing.py": 91.25,
        "src/ferricstore/protocol_lifecycle.py": 87.99,
    }


def test_ci_and_publish_enforce_critical_module_coverage() -> None:
    config = tomllib.loads((REPOSITORY / "pyproject.toml").read_text())
    thresholds = config["tool"]["ferricstore"]["critical_coverage"]
    assert thresholds["src/ferricstore/protocol_framing.py"] >= 88
    assert thresholds["src/ferricstore/protocol_response_contracts.py"] >= 93

    for workflow_name in ("ci.yml", "publish.yml"):
        workflow = (REPOSITORY / ".github" / "workflows" / workflow_name).read_text()
        assert "--cov-report=json:coverage.json" in workflow
        assert "scripts/check_critical_coverage.py coverage.json" in workflow


def test_every_query_contract_module_has_a_critical_coverage_floor() -> None:
    config = tomllib.loads((REPOSITORY / "pyproject.toml").read_text())
    thresholds = config["tool"]["ferricstore"]["critical_coverage"]
    query_modules = {
        str(path.relative_to(REPOSITORY))
        for path in (REPOSITORY / "src" / "ferricstore").glob("flow_query_*.py")
    }
    query_modules.add("src/ferricstore/protocol_flow_query_result.py")

    assert query_modules <= thresholds.keys()
