#!/usr/bin/env bash
# Download a CTranslate2 NLLB-200 model for the local NMT service (nmt/nmt_server.py).
# Usage: ./scripts/setup-nmt.sh [600M|1.3B]   (default: 600M, faster)
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
MODEL="${1:-600M}"
case "$MODEL" in
  600M) REPO="JustFrederik/nllb-200-distilled-600M-ct2-int8"; DIR="nllb-200-distilled-600M-ct2-int8" ;;
  1.3B) REPO="JustFrederik/nllb-200-distilled-1.3B-ct2-int8"; DIR="nllb-200-distilled-1.3B-ct2-int8" ;;
  *) echo "Usage: $0 [600M|1.3B]" >&2; exit 1 ;;
esac
DEST="$ROOT/nmt-models/$DIR"
mkdir -p "$DEST"
for f in config.json model.bin sentencepiece.bpe.model shared_vocabulary.txt tokenizer.json; do
  if [ ! -f "$DEST/$f" ]; then
    echo "Downloading $REPO/$f ..."
    curl -L --fail --retry 3 --progress-bar -o "$DEST/$f.part" "https://huggingface.co/$REPO/resolve/main/$f"
    mv "$DEST/$f.part" "$DEST/$f"
  fi
done
echo "Ready: $DEST"
if [ "$MODEL" = "1.3B" ]; then
  echo "Set VS_NMT_MODEL_DIR=/models/$DIR for the nmt service in compose.yaml."
fi
