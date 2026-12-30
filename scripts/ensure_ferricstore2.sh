#!/usr/bin/env bash
set -euo pipefail

VERSION="0.2.17"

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
    expected_sha256="44d339b9c078e80094b7c913dd74d457ba94ef4b19f0607218b28d474d3351b0"
    ;;
  linux-arm64)
    expected_sha256="ff10e8c7c29c35ff45ce2760dbe4ab33f70991533d6970c02f02119c80bce3fb"
    ;;
  darwin-arm64)
    expected_sha256="9aa4dda45d706ce1f0cf7cc487d08b529b9eb5017b1b521f6f2a144377789746"
    ;;
  darwin-x64)
    expected_sha256="82923f77740c5f6aa7a13191b7559825867390bcb6ce4857880547914438bf72"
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
