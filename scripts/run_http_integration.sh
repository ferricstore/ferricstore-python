#!/usr/bin/env bash
set -euo pipefail

root_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
binary="$("$root_dir/scripts/ensure_ferricstore2.sh")"

if [[ -n "${PYTHON:-}" ]]; then
  python_bin="$PYTHON"
elif [[ -n "${VIRTUAL_ENV:-}" && -x "$VIRTUAL_ENV/bin/python" ]]; then
  python_bin="$VIRTUAL_ENV/bin/python"
elif [[ -x "$root_dir/.venv/bin/python" ]]; then
  python_bin="$root_dir/.venv/bin/python"
else
  python_bin="$(command -v python || command -v python3)"
fi

work_dir="$(mktemp -d "${TMPDIR:-/tmp}/ferricstore-python-http-integration.XXXXXX")"
tls_dir="$work_dir/tls"
data_dir="$work_dir/data"
ready_log="$work_dir/ferricstore2.out"
stderr_log="$work_dir/ferricstore2.err"
server_pid=""
username="sdk-http"
password="sdk-http-secret"
denied_username="sdk-http-denied"
denied_password="sdk-http-denied-secret"

cleanup() {
  local status=$?
  if [ "$status" -ne 0 ]; then
    if [ -f "$ready_log" ]; then
      echo "=== ferricstore2 stdout ===" >&2
      tail -n 200 "$ready_log" >&2 || true
    fi
    if [ -f "$stderr_log" ]; then
      echo "=== ferricstore2 stderr ===" >&2
      tail -n 200 "$stderr_log" >&2 || true
    fi
  fi
  if [ -n "$server_pid" ] && kill -0 "$server_pid" 2>/dev/null; then
    kill "$server_pid" 2>/dev/null || true
    for _ in {1..50}; do
      if ! kill -0 "$server_pid" 2>/dev/null; then
        break
      fi
      sleep 0.1
    done
    if kill -0 "$server_pid" 2>/dev/null; then
      kill -9 "$server_pid" 2>/dev/null || true
    fi
    wait "$server_pid" 2>/dev/null || true
  fi
  case "$work_dir" in
    *ferricstore-python-http-integration.*) rm -rf "$work_dir" ;;
  esac
}
trap cleanup EXIT

for command in openssl curl grep; do
  command -v "$command" >/dev/null || {
    echo "$command is required" >&2
    exit 1
  }
done

mkdir -p "$tls_dir" "$data_dir"
chmod 700 "$work_dir" "$tls_dir"

openssl req -x509 -newkey rsa:2048 -nodes -days 1 \
  -subj "/CN=FerricStore SDK Test CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" \
  -addext "subjectKeyIdentifier=hash" \
  -keyout "$tls_dir/ca.key" \
  -out "$tls_dir/ca.pem" >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes \
  -subj "/CN=localhost" \
  -keyout "$tls_dir/server.key" \
  -out "$tls_dir/server.csr" >/dev/null 2>&1
printf '%s\n' \
  "basicConstraints=critical,CA:FALSE" \
  "keyUsage=critical,digitalSignature,keyEncipherment" \
  "subjectAltName=DNS:localhost,IP:127.0.0.1" \
  "extendedKeyUsage=serverAuth" >"$tls_dir/extensions.cnf"
openssl x509 -req \
  -in "$tls_dir/server.csr" \
  -CA "$tls_dir/ca.pem" \
  -CAkey "$tls_dir/ca.key" \
  -CAcreateserial \
  -days 1 \
  -out "$tls_dir/server.pem" \
  -extfile "$tls_dir/extensions.cnf" >/dev/null 2>&1
chmod 600 "$tls_dir/ca.key" "$tls_dir/server.key"
chmod 644 "$tls_dir/ca.pem" "$tls_dir/server.pem"
rm -f "$tls_dir/ca.key" "$tls_dir/ca.srl" "$tls_dir/server.csr" "$tls_dir/extensions.cnf"

env -u FERRICSTORE_BINARY -u FERRICSTORE_HTTP_COMPACT "$binary" \
  --data-dir "$data_dir" \
  --host 127.0.0.1 \
  --port 0 \
  --shards "${FERRICSTORE_SHARDS:-4}" \
  --client-clock true \
  --http-enabled true \
  --http-bind 127.0.0.1 \
  --http-port 0 \
  --http-tls-enabled true \
  --http-tls-cert-file "$tls_dir/server.pem" \
  --http-tls-key-file "$tls_dir/server.key" \
  --http-max-body-bytes "${FERRICSTORE_HTTP_MAX_BODY_BYTES:-4194304}" \
  >"$ready_log" 2>"$stderr_log" &
server_pid=$!

port=""
for _ in {1..200}; do
  if ! kill -0 "$server_pid" 2>/dev/null; then
    echo "ferricstore2 exited before reporting READY" >&2
    exit 1
  fi
  if grep -q '^READY ' "$ready_log" 2>/dev/null; then
    port="$(sed -n 's/^READY .*http_port=\([0-9][0-9]*\).*/\1/p' "$ready_log" | head -n 1)"
    if [ -n "$port" ]; then
      break
    fi
  fi
  sleep 0.1
done

if [ -z "$port" ]; then
  echo "Timed out waiting for ferricstore2 HTTPS port" >&2
  exit 1
fi

ready=false
for _ in {1..120}; do
  if curl --silent --show-error --fail --cacert "$tls_dir/ca.pem" "https://127.0.0.1:$port/health" >/dev/null 2>&1; then
    ready=true
    break
  fi
  sleep 0.2
done
[ "$ready" = true ] || {
  echo "FerricStore HTTPS listener did not become ready" >&2
  exit 1
}

curl --silent --show-error --fail \
  --cacert "$tls_dir/ca.pem" \
  -u default: \
  "https://127.0.0.1:$port/v1/commands" \
  -H 'content-type: application/json' \
  -d "{\"commands\":[[\"ACL\",\"SETUSER\",\"$username\",\"on\",\">$password\",\"+@all\",\"~*\"],[\"ACL\",\"SETUSER\",\"$denied_username\",\"on\",\">$denied_password\",\"-@all\",\"+ping\",\"~*\"]]}" >/dev/null

body='{"commands":[["PING"]]}'
unauthenticated="$(curl --silent --show-error --output /dev/null --write-out '%{http_code}' --cacert "$tls_dir/ca.pem" -H 'content-type: application/json' --data "$body" "https://127.0.0.1:$port/v1/commands")"
[ "$unauthenticated" = 401 ] || {
  echo "unauthenticated HTTP request returned $unauthenticated, expected 401" >&2
  exit 1
}
denied_response="$(curl --silent --show-error --cacert "$tls_dir/ca.pem" --user "$denied_username:$denied_password" -H 'content-type: application/json' --data '{"commands":[["FLOW.CREATE","sdk:http:acl","TYPE","acl-test","STATE","queued"]]}' "https://127.0.0.1:$port/v1/commands")"
printf '%s' "$denied_response" | grep -Eq '"status"[[:space:]]*:[[:space:]]*"error"' || {
  echo "ACL authorization probe unexpectedly allowed FLOW.CREATE" >&2
  exit 1
}
printf '%s' "$denied_response" | grep -Eiq '"code"[[:space:]]*:[[:space:]]*"noperm"' || {
  echo "ACL authorization probe did not return noperm: $denied_response" >&2
  exit 1
}
authenticated="$(curl --silent --show-error --output /dev/null --write-out '%{http_code}' --cacert "$tls_dir/ca.pem" --user "$username:$password" -H 'content-type: application/json' --data "$body" "https://127.0.0.1:$port/v1/commands")"
[ "$authenticated" = 200 ] || {
  echo "authenticated HTTP request returned $authenticated, expected 200" >&2
  exit 1
}

if [ "$#" -eq 0 ]; then
  set -- \
    tests/integration/test_ferricstore_integration.py \
    tests/integration/test_big_payloads_integration.py \
    tests/integration/test_durable_step_recovery_integration.py \
    tests/integration/test_claim_due_contract_regressions.py \
    tests/integration/test_claim_preference_integration.py \
    tests/integration/test_flow_release_integration.py \
    tests/integration/test_policy_rewind_contract_regressions.py \
    tests/integration/test_child_groups_integration.py \
    tests/integration/test_workflow_crashed_state_integration.py \
    tests/integration/test_temporary_logins_integration.py \
    tests/integration/test_v0218_features_integration.py
fi

env \
  PYTHONPATH="$root_dir/src${PYTHONPATH:+:$PYTHONPATH}" \
  PYTHONDONTWRITEBYTECODE=1 \
  FERRICSTORE_INTEGRATION=1 \
  FERRICSTORE_URL="https://127.0.0.1:$port" \
  FERRICSTORE_USERNAME="$username" \
  FERRICSTORE_PASSWORD="$password" \
  FERRICSTORE_CA_FILE="$tls_dir/ca.pem" \
  FERRICSTORE_HTTP_COMPACT="${FERRICSTORE_HTTP_COMPACT:-0}" \
  FERRICSTORE_HTTP_COMMAND_COVERAGE=1 \
  "$python_bin" -m pytest -q "$@"
