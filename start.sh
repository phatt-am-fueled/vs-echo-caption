#!/usr/bin/env bash
# VS Echo Caption — start the native Rust server (falls back to the Node/WASM server when cargo is missing).
set -euo pipefail
cd "$(dirname "$0")"

if [ ! -s public/models/ja.tzf ] || [ ! -s public/models/silero_vad.onnx ]; then
  bash scripts/setup-assets.sh
fi

OPEN_FLAG="--open"
if [ "${NO_OPEN:-}" = "1" ]; then OPEN_FLAG=""; fi

if command -v cargo >/dev/null 2>&1; then
  BIN=native/target/release/vs-echo-caption-server
  NEED_BUILD=0
  if [ ! -x "$BIN" ]; then
    NEED_BUILD=1
  elif [ -n "$(find native/src native/Cargo.toml native/Cargo.lock -newer "$BIN" 2>/dev/null)" ]; then
    NEED_BUILD=1
  fi
  if [ "$NEED_BUILD" = "1" ]; then
    echo "🔧 Building the Rust server (the first build takes a moment)…"
    cargo build --release --manifest-path native/Cargo.toml
  fi
  exec "$BIN" $OPEN_FLAG "$@"
fi

echo "⚠ cargo not found — falling back to WASM (Node) mode, which is slower than Rust"
bash scripts/setup-assets.sh
exec node server.mjs --open "$@"
