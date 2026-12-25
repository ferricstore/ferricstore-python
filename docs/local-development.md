# Local development

For work on the SDK itself: a checkout, a server on your machine, and the tests. To use the
SDK in your own program, read the [Quickstart](quickstart.md).

## SDK setup

```bash
git clone https://github.com/ferricstore/ferricstore-python.git
cd ferricstore-python

python3 -m venv .venv
. .venv/bin/activate
pip install -e ".[dev]"
```

## Start FerricStore with Docker

Using Docker Compose from this repo:

```bash
docker compose up -d ferricstore
python scripts/wait_for_ferricstore.py
```

Or with a direct Docker command:

```bash
docker run --name ferricstore-dev \
  -p 6388:6388 \
  -e FERRICSTORE_PROTECTED_MODE=false \
  -v ferricstore-dev-data:/data \
  quay.io/ferricstore/ferricstore:0.12.19@sha256:91364b8a9f1e20fc530154068c9a0dedbf11b2d134b92692b258feeb784eff7d
```

This starts one local FerricStore server on:

```text
ferric://127.0.0.1:6388
```

If you built the server image locally, replace the image name:

```bash
docker run --name ferricstore-dev \
  -p 6388:6388 \
  -e FERRICSTORE_PROTECTED_MODE=false \
  -v ferricstore-dev-data:/data \
  your-local-image:tag
```

## Run examples

```bash
python examples/order_workflow.py
python examples/queue_worker.py
python examples/protocol_commands.py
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
```

To run the examples themselves on ferricstore2, name the program. Each comment gets a new
server with a temporary directory:

```bash
FERRICSTORE_BINARY=/path/to/ferricstore2 \
  pytest tests/integration/test_documentation_examples_integration.py
```

Run the native integration suite with its isolated Docker network:

```bash
scripts/run_native_integration.sh
```

The runner starts the pinned FerricStore image, executes the Python SDK tests in
the same Compose network, and removes the stack afterward. This also avoids
Docker Desktop host-port forwarding issues with native protocol frames. Pass a
test path or normal pytest selectors to narrow a run:

```bash
scripts/run_native_integration.sh tests/integration/test_ferricstore_integration.py -k topology
```

It runs the examples of the documentation too, and empties the server before each. On a
server of your own that happens only with `FERRICSTORE_DISPOSABLE=1`.

The same tests over HTTPS, with users and rights:

```bash
scripts/run_http_integration.sh
```

This runner makes a certificate authority of its own, checks that the server refuses a
request without a user and a `SET` of a user who may not write, and gives the tests
`FERRICSTORE_USERNAME`, `FERRICSTORE_PASSWORD` and `FERRICSTORE_CA_FILE`. Sessions that need
a native connection run in `scripts/run_native_integration.sh`.

## Stop local services

For the Compose server:

```bash
docker compose down -v
```

For the direct `docker run` server:

```bash
docker stop ferricstore-dev
docker rm ferricstore-dev
```

Delete local data:

```bash
docker volume rm ferricstore-dev-data
```
