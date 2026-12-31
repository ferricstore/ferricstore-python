#!/usr/bin/env bash
set -euo pipefail

VERSION="0.2.18"

if [[ -n "${FERRICSTORE_BINARY:-}" ]]; then
  if [[ ! -x "$FERRICSTORE_BINARY" ]]; then
    echo "FERRICSTORE_BINARY is not executable: $FERRICSTORE_BINARY" >&2
    exit 1
  fi
  printf '%s\n' "$FERRICSTORE_BINARY"
  exit 0
fi

os="$(uname -s)"
arch="$(uname -m)"

case "$os" in
  Linux) os_part="linux" ;;
  Darwin) os_part="darwin" ;;
  *)
    echo "Unsupported operating system for ferricstore2 v${VERSION}: $os" >&2
    exit 1
    ;;
esac

case "$arch" in
  x86_64|amd64) arch_part="x64" ;;
  aarch64|arm64) arch_part="arm64" ;;
  *)
    echo "Unsupported architecture for ferricstore2 v${VERSION}: $arch" >&2
    exit 1
    ;;
esac

platform="${os_part}-${arch_part}"

case "$platform" in
  linux-x64)
    expected_sha256="1f449163c59319009c25c954e3423054a566e8f7dda78babc8de8909a4e04c8f"
    ;;
  linux-arm64)
    expected_sha256="086a38b4b6a617616622cc5a0e29df852d7de63277d9c4199b7637f6b612b4f6"
    ;;
  darwin-arm64)
    expected_sha256="8f6d7c9275af33820c7b7114ee5f01e990eb3c36a37e7f568ebf6cd5e53524aa"
    ;;
  darwin-x64)
    expected_sha256="807edc74bd1a634d4aa0c3ac1ace9e0cff81513aa2ae1108861305c1c7fdbe6c"
    ;;
  *)
    echo "No pinned ferricstore2 v${VERSION} release for platform: $platform" >&2
    exit 1
    ;;
esac

cache_root="${FERRICSTORE_CACHE_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/ferricstore2}"
cache_dir="${cache_root}/v${VERSION}-${platform}"
binary_path="${cache_dir}/ferricstore2"

if [[ -x "$binary_path" ]]; then
  printf '%s\n' "$binary_path"
  exit 0
fi

for required in curl tar; do
  command -v "$required" >/dev/null || {
    echo "$required is required to download ferricstore2" >&2
    exit 1
  }
done

mkdir -p "$cache_dir"
tmp_dir="$(mktemp -d "${cache_dir}/.download.XXXXXX")"
cleanup() {
  rm -rf "$tmp_dir"
}
trap cleanup EXIT

archive_name="ferricstore2-v${VERSION}-${platform}.tar.gz"
url="https://github.com/ferricstore/ferricstore2/releases/download/v${VERSION}/${archive_name}"
archive_path="${tmp_dir}/${archive_name}"

curl --fail --silent --show-error --location --retry 3 --retry-delay 2 \
  -o "$archive_path" "$url"

if command -v sha256sum >/dev/null 2>&1; then
  actual_sha256="$(sha256sum "$archive_path" | awk '{print $1}')"
elif command -v shasum >/dev/null 2>&1; then
  actual_sha256="$(shasum -a 256 "$archive_path" | awk '{print $1}')"
else
  echo "sha256sum or shasum is required to verify ferricstore2" >&2
  exit 1
fi

if [[ "$actual_sha256" != "$expected_sha256" ]]; then
  echo "SHA-256 mismatch for ${archive_name}: expected ${expected_sha256}, got ${actual_sha256}" >&2
  exit 1
fi

tar -xzf "$archive_path" -C "$tmp_dir"
extracted="$(find "$tmp_dir" -maxdepth 3 -type f -name ferricstore2 | head -n 1)"
if [[ -z "$extracted" ]]; then
  echo "Could not locate ferricstore2 binary inside ${archive_name}" >&2
  exit 1
fi

chmod +x "$extracted"
mv -f "$extracted" "$binary_path"
printf '%s\n' "$binary_path"
