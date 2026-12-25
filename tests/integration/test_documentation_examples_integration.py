"""The examples of the comments and the guides do on a real server what they say.

A server may refuse an example that is made for the other one, or for a newer one, when the
comment says which server it needs.

On FerricStore: the server is emptied before each one, so this runs only
when ``FERRICSTORE_DISPOSABLE=1`` says that nobody needs its data. ``run_native_integration.sh``
sets it for the server it starts.

On ferricstore2: the same, each on a new node with a directory of its own. The key-value examples
are the ones it refuses. This runs when ``FERRICSTORE_BINARY`` names the program.
"""

from __future__ import annotations

import contextlib
import os
import re
import shutil
import subprocess
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pytest

from ferricstore import FlowClient
from tests.documentation_examples import Example, comment_examples, guide_examples, guide_server
from tests.documentation_runner import (
    DOCUMENTED_HTTP_URL,
    NotOnThisServerError,
    empty,
    run_guide,
    run_session,
)

_URL = os.environ.get("FERRICSTORE_URL", "ferric://127.0.0.1:6388")
_BINARY = os.environ.get("FERRICSTORE_BINARY", "")

_on_ferricstore = pytest.mark.skipif(
    os.environ.get("FERRICSTORE_INTEGRATION") != "1"
    or os.environ.get("FERRICSTORE_DISPOSABLE") != "1",
    reason="set FERRICSTORE_INTEGRATION=1 and FERRICSTORE_DISPOSABLE=1 (empties the server)",
)
_on_ferricstore2 = pytest.mark.skipif(
    not _BINARY, reason="set FERRICSTORE_BINARY to the ferricstore2 program"
)

_NAMES_ITS_SERVER = re.compile(r"[Nn]eeds?\s+(?:the\s+)?(?:FerricStore|ferricstore2|a\s+server)")

_SESSIONS: dict[str, list[Example]] = {}
for _example in comment_examples():
    if _example.kind == "session":
        _SESSIONS.setdefault(_example.module, []).append(_example)
_GUIDES = {
    path: examples
    for path, examples in guide_examples().items()
    if any(example.runs for example in examples)
}


@_on_ferricstore
@pytest.mark.parametrize("module", _SESSIONS)
def test_comments_on_ferricstore(module: str) -> None:
    mistakes = [
        mistake
        for example in _SESSIONS[module]
        if DOCUMENTED_HTTP_URL not in example.code
        if (mistake := _on_an_empty_server(example))
    ]

    assert not mistakes, "\n\n" + "\n\n".join(mistakes)


def _on_an_empty_server(example: Example) -> str | None:
    """Run an example, and once more with time for the server to catch up if it goes wrong."""
    mistake = None
    for pause in (0, 1.5):
        empty(_URL)
        mistake = _run(example, _URL, pause=pause)
        if mistake is None:
            break
    return mistake


def _run(example: Example, url: str, *, http_url: str = "", pause: float = 0) -> str | None:
    try:
        return run_session(example, url, http_url=http_url, pause=pause)
    except NotOnThisServerError as refusal:
        if _NAMES_ITS_SERVER.search(example.comments):
            return None
        return f"{example.where}\n  say which server this needs: {refusal}"


@_on_ferricstore
@pytest.mark.parametrize("path", _GUIDES, ids=lambda path: path.name)
def test_guides_on_ferricstore(path: Path) -> None:
    if guide_server(path) == "ferricstore2":
        return
    empty(_URL)

    assert run_guide(_GUIDES[path], _URL, pause=0.5) is None


@_on_ferricstore2
def test_comments_on_ferricstore2(tmp_path: Path) -> None:
    examples = [example for examples in _SESSIONS.values() for example in examples]
    certificate = _certificate(tmp_path)
    with ProcessPoolExecutor(max_workers=max(2, (os.cpu_count() or 2) // 2)) as pool:
        results = pool.map(_on_a_new_node, examples, [certificate] * len(examples), chunksize=4)
        mistakes = [mistake for mistake in results if mistake]

    assert not mistakes, "\n\n" + "\n\n".join(mistakes)


@_on_ferricstore2
@pytest.mark.parametrize("path", _GUIDES, ids=lambda path: path.name)
def test_guides_on_ferricstore2(
    path: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if guide_server(path) == "ferricstore":
        return
    https = any(DOCUMENTED_HTTP_URL in example.code for example in _GUIDES[path] if example.runs)
    with _node(_certificate(tmp_path) if https else None) as (url, http_url):
        # Programs of the guides read the address from here. It may name another server.
        monkeypatch.setenv("FERRICSTORE_URL", url)
        assert run_guide(_GUIDES[path], url, http_url=http_url) is None


def _on_a_new_node(example: Example, certificate: Path) -> str | None:
    with _node(certificate if DOCUMENTED_HTTP_URL in example.code else None) as (url, http_url):
        return _run(example, url, http_url=http_url)


@contextlib.contextmanager
def _node(certificate: Path | None) -> Iterator[tuple[str, str]]:
    """Start ferricstore2, with HTTPS for the user ``app`` when there is a certificate."""
    command = [_BINARY, "--host", "127.0.0.1", "--port", "0", "--stop-with-stdin", "true"]
    directory = (
        Path(os.environ.get("TMPDIR", "/tmp")) / f"ferricstore-examples-{os.urandom(8).hex()}"
    )
    command += ["--data-dir", str(directory)]
    if certificate is not None:
        command += ["--http-enabled", "true", "--http-port", "0", "--http-tls-enabled", "true"]
        command += ["--http-tls-cert-file", str(certificate)]
        command += ["--http-tls-key-file", str(certificate.with_suffix(".key"))]
        os.environ["SSL_CERT_FILE"] = str(certificate)
    node = subprocess.Popen(
        command,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    )
    assert node.stdin is not None and node.stdout is not None
    try:
        ready = dict(item.split("=") for item in node.stdout.readline().split()[1:])
        assert "port" in ready, "ferricstore2 did not start"
        url = f"ferric://127.0.0.1:{ready['port']}"
        if certificate is not None:
            client = FlowClient.from_url(url)
            client.acl_set_user("app", ["on", ">change-me", "+@all", "~*"])
            client.close()
            # Everybody has to sign in once a user has a password.
            url = f"ferric://default:any@127.0.0.1:{ready['port']}"
        yield url, f"https://127.0.0.1:{ready.get('http_port', 0)}"
    finally:
        node.stdin.close()
        node.wait(timeout=30)
        shutil.rmtree(directory, ignore_errors=True)


def _certificate(directory: Path) -> Path:
    certificate = directory / "localhost.pem"
    subprocess.run(
        [
            *("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1"),
            *("-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"),
            *("-keyout", str(certificate.with_suffix(".key")), "-out", str(certificate)),
        ],
        check=True,
        capture_output=True,
    )
    return certificate
