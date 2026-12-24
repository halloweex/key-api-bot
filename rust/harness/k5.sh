#!/usr/bin/env bash
# К5's harness on one machine: the Rust worker's KeyCRM client beside
# core/keycrm.py, both against one fake KeyCRM, through every question of the
# load and every failure (tests/integration/test_rust_k5_keycrm.py), with the
# contract's Python half.
#
#   rust/harness/k5.sh                              build and run
#   K5_TESTS='tests/…::test_x' rust/harness/k5.sh   only those
#
# No store and no network: the tests run in a container that has neither, so
# nothing here can reach KeyCRM. Docker only, no cargo or Python on the host.
# The Rust build reuses К1's cargo cache volumes, each of which may be a
# directory instead; RUSTUP_VOLUME= with RUSTUP_TOOLCHAIN set builds with the
# image's own toolchain. The Python side runs in PY_IMAGE, which must be
# python:3.14-slim with requirements-dev.lock installed (what CI installs).
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
out=${OUT:-${TMPDIR:-/tmp}/ks-k5-harness}
name=${NAME:-ks-k5}
PY_IMAGE=${PY_IMAGE:-ks-pilot-py:ga4}
RUST_IMAGE=${RUST_IMAGE:-rust:1-slim-bookworm}
REGISTRY=${CARGO_REGISTRY_VOLUME:-ks-pilot-cargo-registry}
RUSTUP=${RUSTUP_VOLUME-ks-pilot-rustup}
TARGET=${CARGO_TARGET_VOLUME:-ks-k1-cargo-target}

mkdir -p "$out/bin"

echo "== build: ks-worker (release)"
docker run --rm --name "$name-build" -v "$REGISTRY:/usr/local/cargo/registry" \
    ${RUSTUP:+-v "$RUSTUP:/usr/local/rustup"} -e RUSTUP_TOOLCHAIN \
    -v "$TARGET:/target" -e CARGO_TARGET_DIR=/target -v "$root/rust:/src" -v "$out/bin:/out" \
    -w /src -e CARGO_TERM_COLOR=never "$RUST_IMAGE" \
    sh -c 'cargo build --release --locked -p ks-worker && cp /target/release/ks-worker /out/'

echo "== the harness"
docker run --rm --init --name "$name-tests" --network none --tmpfs /tmp:rw,exec \
    -e TZ=UTC -e PYTHONDONTWRITEBYTECODE=1 -e KS_RUST_WORKER_BIN=/rust/ks-worker \
    -v "$root:/app:ro" -v "$out/bin:/rust:ro" -w /app "$PY_IMAGE" \
    sh -c "python -m pytest -q -p no:cacheprovider ${K5_TESTS:-tests/integration/test_rust_k5_keycrm.py tests/unit/test_rust_load_contract.py}"
