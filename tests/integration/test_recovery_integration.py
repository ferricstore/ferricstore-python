from __future__ import annotations

import os
import socket
import subprocess
import time
import uuid
from pathlib import Path

import pytest

from ferricstore import FerricStoreError, FlowClient, RawCodec

pytestmark = pytest.mark.skipif(
    os.environ.get("FERRICSTORE_RECOVERY_INTEGRATION") != "1",
    reason="set FERRICSTORE_RECOVERY_INTEGRATION=1 to run restart recovery tests",
)

_ROOT = Path(__file__).resolve().parents[2]


def _binary() -> str:
    explicit = os.environ.get("FERRICSTORE_BINARY")
    if explicit:
        return explicit
    result = subprocess.run(
        [str(_ROOT / "scripts" / "ensure_ferricstore2.sh")],
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _start_node(binary: str, data_dir: Path, port: int) -> subprocess.Popen[str]:
    proc = subprocess.Popen(
        [
            binary,
            "--data-dir",
            str(data_dir),
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--shards",
            "4",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert proc.stdout is not None
    ready = proc.stdout.readline().strip()
    if not ready.startswith("READY "):
        stderr = proc.stderr.read() if proc.stderr is not None else ""
        proc.kill()
        proc.wait(timeout=10)
        raise AssertionError(f"ferricstore2 failed to start: stdout={ready!r} stderr={stderr!r}")
    return proc


def _stop_node(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=10)


def test_existing_client_recovers_after_prolonged_server_outage(tmp_path: Path) -> None:
    binary = _binary()
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    port = _free_port()
    url = f"ferric://127.0.0.1:{port}"
    outage_seconds = float(os.environ.get("FERRICSTORE_OUTAGE_SECONDS", "3"))

    suffix = uuid.uuid4().hex
    flow_type = f"py-sdk-recovery-{suffix}"
    partition = f"py-sdk-recovery-part-{suffix}"
    before_id = f"py-sdk-recovery-before-{suffix}"
    after_id = f"py-sdk-recovery-after-{suffix}"

    proc = _start_node(binary, data_dir, port)
    client = FlowClient.from_url(url, codec=RawCodec(), timeout=0.4, max_connections=2)
    try:
        assert client.create(
            before_id,
            type=flow_type,
            state="queued",
            partition_key=partition,
            payload=b"before",
            idempotent=True,
        ) in {b"OK", "OK", True}
        initial = client.get(before_id, partition_key=partition, payload=True)
        assert initial is not None
        assert initial.payload == b"before"

        _stop_node(proc)

        failures = 0
        deadline = time.monotonic() + outage_seconds
        while time.monotonic() < deadline:
            started = time.monotonic()
            with pytest.raises((FerricStoreError, OSError, TimeoutError, ConnectionError)):
                client.get(before_id, partition_key=partition)
            assert time.monotonic() - started < 2.0
            failures += 1
            time.sleep(0.05)
        assert failures >= 2

        proc = _start_node(binary, data_dir, port)
        recovery_deadline = time.monotonic() + 60
        last_error: BaseException | None = None
        while time.monotonic() < recovery_deadline:
            try:
                recovered = client.get(before_id, partition_key=partition, payload=True)
                if recovered is not None and recovered.payload == b"before":
                    break
            except (FerricStoreError, OSError, TimeoutError, ConnectionError) as exc:
                last_error = exc
            time.sleep(0.1)
        else:
            raise AssertionError(f"existing client did not recover: {last_error!r}")

        assert client.create(
            after_id,
            type=flow_type,
            state="queued",
            partition_key=partition,
            payload=b"after",
            idempotent=True,
        ) in {b"OK", "OK", True}
        after = client.get(after_id, partition_key=partition, payload=True)
        assert after is not None
        assert after.payload == b"after"
    finally:
        client.close()
        _stop_node(proc)
