#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BINARY="$("$ROOT_DIR/scripts/ensure_ferricstore2.sh")"

if [[ -n "${PYTHON:-}" ]]; then
  PYTHON_BIN="$PYTHON"
elif [[ -n "${VIRTUAL_ENV:-}" && -x "$VIRTUAL_ENV/bin/python" ]]; then
  PYTHON_BIN="$VIRTUAL_ENV/bin/python"
elif [[ -x "$ROOT_DIR/.venv/bin/python" ]]; then
  PYTHON_BIN="$ROOT_DIR/.venv/bin/python"
else
  PYTHON_BIN="$(command -v python || command -v python3)"
fi

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/ferricstore-python-native-integration.XXXXXX")"
DATA_DIR="$WORK_DIR/data"
READY_LOG="$WORK_DIR/ferricstore2.out"
STDERR_LOG="$WORK_DIR/ferricstore2.err"
SERVER_PID=""

cleanup() {
  local exit_status=$?

  if [[ "$exit_status" -ne 0 ]]; then
    if [[ -f "$READY_LOG" ]]; then
      echo "=== ferricstore2 stdout ===" >&2
      tail -n 200 "$READY_LOG" >&2 || true
    fi
    if [[ -f "$STDERR_LOG" ]]; then
      echo "=== ferricstore2 stderr ===" >&2
      tail -n 200 "$STDERR_LOG" >&2 || true
    fi
  fi

  if [[ -n "$SERVER_PID" ]] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill "$SERVER_PID" 2>/dev/null || true
    for _ in {1..50}; do
      if ! kill -0 "$SERVER_PID" 2>/dev/null; then
        break
      fi
      sleep 0.1
    done
    if kill -0 "$SERVER_PID" 2>/dev/null; then
      kill -9 "$SERVER_PID" 2>/dev/null || true
    fi
    wait "$SERVER_PID" 2>/dev/null || true
  fi

  case "$WORK_DIR" in
    *ferricstore-python-native-integration.*) rm -rf "$WORK_DIR" ;;
  esac
}

trap cleanup EXIT

mkdir -p "$DATA_DIR"
env -u FERRICSTORE_BINARY -u FERRICSTORE_HTTP_COMPACT "$BINARY" \
  --data-dir "$DATA_DIR" \
  --host 127.0.0.1 \
  --port "${FERRICSTORE_PORT:-0}" \
  --shards "${FERRICSTORE_SHARDS:-4}" \
  --client-clock true \
  >"$READY_LOG" 2>"$STDERR_LOG" &
SERVER_PID=$!

PORT=""
for _ in {1..200}; do
  if ! kill -0 "$SERVER_PID" 2>/dev/null; then
    echo "ferricstore2 exited before reporting READY" >&2
    exit 1
  fi
  if grep -q '^READY ' "$READY_LOG" 2>/dev/null; then
    PORT="$(sed -n 's/^READY .*port=\([0-9][0-9]*\).*/\1/p' "$READY_LOG" | head -n 1)"
    if [[ -n "$PORT" ]]; then
      break
    fi
  fi
  sleep 0.1
done

if [[ -z "$PORT" ]]; then
  echo "Timed out waiting for ferricstore2 READY line" >&2
  exit 1
fi

URL="ferric://127.0.0.1:${PORT}"

env \
  PYTHONPATH="$ROOT_DIR/src${PYTHONPATH:+:$PYTHONPATH}" \
  FERRICSTORE_URL="$URL" \
  FERRICSTORE_HOST="127.0.0.1" \
  FERRICSTORE_PORT="$PORT" \
  FERRICSTORE_WAIT_SECONDS="${FERRICSTORE_WAIT_SECONDS:-60}" \
  FERRICSTORE_WAIT_STABLE_SECONDS="${FERRICSTORE_WAIT_STABLE_SECONDS:-0}" \
  "$PYTHON_BIN" "$ROOT_DIR/scripts/wait_for_ferricstore.py"

if [[ "$#" -eq 0 ]]; then
  set -- tests/integration
fi

env \
  PYTHONPATH="$ROOT_DIR/src${PYTHONPATH:+:$PYTHONPATH}" \
  PYTHONDONTWRITEBYTECODE=1 \
  FERRICSTORE_BINARY="$BINARY" \
  FERRICSTORE_INTEGRATION=1 \
  FERRICSTORE_URL="$URL" \
  FERRICSTORE_HOST="127.0.0.1" \
  FERRICSTORE_PORT="$PORT" \
  "$PYTHON_BIN" -m pytest -p no:cacheprovider "$@"
