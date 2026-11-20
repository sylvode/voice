#!/bin/bash
# Download the models that the local servers load by default.
#
#   asr_server.py     -> models/sherpa-onnx-streaming-zipformer-zh-14M-2023-02-23
#   tts_server.py     -> models/vits-zh-hf-theresa
#   tts_server_en.py  -> models/sherpa-tts-en/vits-piper-en_US-lessac-medium
#
# Also fetched: the English streaming ASR model (models/sherpa-asr-en, used by
# the optional sherpa feature build) and the Silero VAD model.
set -e
echo "=== PRX Voice Engine: model download ==="

MODELS_DIR="$(cd "$(dirname "$0")" && pwd)"
BASE="https://github.com/k2-fsa/sherpa-onnx/releases/download"

# fetch_archive <label> <url> <archive top-level dir> <final dir>
# Extracts into a temporary directory and moves the result into place only on
# success, so an interrupted download never leaves a half-filled directory.
fetch_archive() {
    local label="$1" url="$2" top="$3" dest="$4"
    if [ -d "$dest" ]; then
        echo "  OK: $label already present at $dest"
        return
    fi
    local tmp
    tmp="$(mktemp -d "$MODELS_DIR/.download.XXXXXX")"
    if curl -fSL "$url" | tar xj -C "$tmp"; then
        mkdir -p "$(dirname "$dest")"
        mv "$tmp/$top" "$dest"
        rmdir "$tmp"
        echo "  OK: $label downloaded to $dest"
    else
        rm -rf "$tmp"
        echo "  FAILED: $label ($url)" >&2
        exit 1
    fi
}

echo ""
echo "[1/5] Sherpa ASR, Chinese streaming zipformer 14M (default of asr_server.py, ~74 MB)"
fetch_archive "zh ASR model" \
    "$BASE/asr-models/sherpa-onnx-streaming-zipformer-zh-14M-2023-02-23.tar.bz2" \
    "sherpa-onnx-streaming-zipformer-zh-14M-2023-02-23" \
    "$MODELS_DIR/sherpa-onnx-streaming-zipformer-zh-14M-2023-02-23"

echo ""
echo "[2/5] Sherpa TTS, Chinese VITS theresa (default of tts_server.py, ~121 MB)"
fetch_archive "zh TTS model" \
    "$BASE/tts-models/vits-zh-hf-theresa.tar.bz2" \
    "vits-zh-hf-theresa" \
    "$MODELS_DIR/vits-zh-hf-theresa"

echo ""
echo "[3/5] Sherpa TTS, English Piper lessac (default of tts_server_en.py, ~67 MB)"
fetch_archive "en TTS model" \
    "$BASE/tts-models/vits-piper-en_US-lessac-medium.tar.bz2" \
    "vits-piper-en_US-lessac-medium" \
    "$MODELS_DIR/sherpa-tts-en/vits-piper-en_US-lessac-medium"

echo ""
echo "[4/5] Sherpa ASR, English streaming zipformer 20M (optional, ~128 MB)"
fetch_archive "en ASR model" \
    "$BASE/asr-models/sherpa-onnx-streaming-zipformer-en-20M-2023-02-17.tar.bz2" \
    "sherpa-onnx-streaming-zipformer-en-20M-2023-02-17" \
    "$MODELS_DIR/sherpa-asr-en"

echo ""
echo "[5/5] Silero VAD (~0.6 MB)"
VAD_FILE="$MODELS_DIR/silero_vad.onnx"
if [ ! -f "$VAD_FILE" ]; then
    curl -fSL "$BASE/asr-models/silero_vad.onnx" -o "$VAD_FILE.part"
    mv "$VAD_FILE.part" "$VAD_FILE"
    echo "  OK: VAD model downloaded to $VAD_FILE"
else
    echo "  OK: VAD model already present"
fi

echo ""
echo "=== All models ready ==="
echo ""
echo "Next: see 'Running the real voice path locally' in README.md"
