# Local development

For work on the SDK itself: a checkout, a `ferricstore2` server on your machine, and the
tests. To use the SDK in your own program, read the [Quickstart](quickstart.md).

## SDK setup

```bash
git clone https://github.com/ferricstore/ferricstore-python.git
cd ferricstore-python

python3 -m venv .venv
. .venv/bin/activate
pip install -e ".[dev]"
```

## Start ferricstore2

Download (or reuse) the pinned `ferricstore2 v0.2.18` binary and start a local node:

```bash
FERRICSTORE_BINARY="$(scripts/ensure_ferricstore2.sh)"
"$FERRICSTORE_BINARY" --data-dir ./flows --host 127.0.0.1 --port 6388
```

This starts one local `ferricstore2` server on:

```text
ferric://127.0.0.1:6388
```

If you built `ferricstore2` from source locally, point `FERRICSTORE_BINARY` at your binary:

```bash
export FERRICSTORE_BINARY=/path/to/ferricstore2
"$FERRICSTORE_BINARY" --data-dir ./flows --host 127.0.0.1 --port 6388
```

## Run examples

```bash
python examples/order_workflow.py
python examples/queue_worker.py
python examples/fanout_workflow.py
```

## Run tests

```bash
pytest
```

Unit tests need no server. Among them are the checks of the documentation: every public item
has a comment, and every example in the comments and in `docs/` fits the SDK.

What CI runs besides them:

```bash
ruff check .
ruff format --check .
mypy src/ferricstore
python -m bandit -q -c pyproject.toml -r src/ferricstore
```

To run the documentation examples themselves on `ferricstore2`, name the program. Each
comment and guide gets a fresh `ferricstore2` node with a temporary directory:

```bash
FERRICSTORE_BINARY="$(scripts/ensure_ferricstore2.sh)" \
  pytest tests/integration/test_documentation_examples_integration.py
```

Run the native TCP integration suite against the pinned `ferricstore2 v0.2.18` binary:

```bash
scripts/run_native_integration.sh
```

The runner downloads (or reuses cached) `ferricstore2 v0.2.18`, verifies its SHA-256
checksum, starts a fresh server with a temporary data directory, runs the integration tests
(including the documentation examples), and stops the server afterward. Pass a test path or
normal pytest selectors to narrow a run:

```bash
scripts/run_native_integration.sh tests/integration/test_ferricstore_integration.py -k topology
```

Run the same workflow integration suite over authenticated TLS HTTP/1.1 (JSON and
MessagePack):

```bash
FERRICSTORE_HTTP_COMPACT=0 scripts/run_http_integration.sh
FERRICSTORE_HTTP_COMPACT=1 scripts/run_http_integration.sh
```

This runner makes an ephemeral certificate authority, starts `ferricstore2` with HTTPS
enabled, bootstraps ACL users, checks that the server refuses an unauthenticated request
(HTTP 401) and a `FLOW.CREATE` from a restricted user (`noperm`), and passes
`FERRICSTORE_USERNAME`, `FERRICSTORE_PASSWORD`, `FERRICSTORE_CA_FILE`, and
`FERRICSTORE_HTTP_COMPACT` to pytest. Features that require a persistent native connection
(such as push subscriptions and topology routing) run in `scripts/run_native_integration.sh`.

## Stop local services

Stop a foreground `ferricstore2` process with `Ctrl-C`, and remove its local data directory
when you want a clean slate:

```bash
rm -rf ./flows
```
