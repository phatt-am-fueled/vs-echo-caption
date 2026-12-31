#!/usr/bin/env bash
# Download the tinyasr WebAssembly runtime + Japanese & English models + Silero VAD from the pinned upstream commit.
# Everything lands in public/vendor and public/models (safe to re-run — existing files are kept).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
REF="${TINYASR_REF:-c2e03f26442ab2e4b9e14c3919a85eede2f86d84}"
RAW="https://raw.githubusercontent.com/dkaraush/tinyasr/$REF"
V="$ROOT/public/vendor"
M="$ROOT/public/models"
mkdir -p "$V" "$M"

get() { # url dest
  if [ -s "$2" ]; then echo "✓ มีอยู่แล้ว $(basename "$2")"; return 0; fi
  echo "↓ กำลังดาวน์โหลด $(basename "$2") …"
  curl -fsSL --retry 3 -o "$2.part" "$1"
  mv "$2.part" "$2"
}

get "$RAW/web/tinyasr.wasm" "$V/tinyasr.wasm"
get "$RAW/web/tinyasr-relaxed.wasm" "$V/tinyasr-relaxed.wasm"
get "$RAW/LICENSE" "$ROOT/public/LICENSE-tinyasr.txt"

if [ ! -s "$M/ja.tzf" ]; then
  get "$RAW/models/ja.tzf.gz" "$M/ja.tzf.gz"
  gunzip -f "$M/ja.tzf.gz"
fi
# multilingual English/Spanish/Italian/Portuguese model (one .tzf holds all four languages)
if [ ! -s "$M/en-es-it-pt.tzf" ]; then
  get "$RAW/models/en-es-it-pt.tzf.gz" "$M/en-es-it-pt.tzf.gz"
  gunzip -f "$M/en-es-it-pt.tzf.gz"
fi
if [ ! -s "$M/silero_vad.onnx" ]; then
  get "$RAW/models/silero_vad.onnx.gz" "$M/silero_vad.onnx.gz"
  gunzip -f "$M/silero_vad.onnx.gz"
fi
# spoken language identification for source = auto (Rust backend)
if [ ! -s "$M/tinylid.bin" ]; then
  get "$RAW/models/tinylid.bin.gz" "$M/tinylid.bin.gz"
  gunzip -f "$M/tinylid.bin.gz"
fi

echo ""
echo "พร้อมแล้ว ✓  รัน: npm start   (หรือ ./start.sh) แล้วเปิด http://localhost:8787"
