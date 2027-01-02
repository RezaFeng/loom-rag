#!/usr/bin/env bash
# Start the official PaddleOCR-VL-1.8 serving pipeline with DocPreprocessor initialized.
#
# loom-rag's production PaddleOCRProvider sends useDocUnwarping=True whenever the CPU skew
# probe sets needs_deskew=True. Default PaddleOCR-VL-1.8.yaml ships with
# use_doc_preprocessor: False, which causes PaddleX /layout-parsing to return HTTP 500
# ("Set use_doc_preprocessor, but the models for doc preprocessor are not initialized.").
# This script exports the official pipeline config, enables use_doc_preprocessor: True
# (initializing PP-LCNet_x1_0_doc_ori + UVDoc), launches paddlex --serve, and waits for ready.
set -euo pipefail

PADDLE_VENV="${PADDLE_VENV:-/content/paddle_venv}"
PIPELINE_NAME="${PIPELINE_NAME:-PaddleOCR-VL-1.8}"
CFG_DIR="${CFG_DIR:-/content/paddle_cfgs}"
HOST="${HOST:-127.0.0.1}"
PORT="${PORT:-8118}"
DEVICE="${DEVICE:-gpu:0}"
LOG_FILE="${LOG_FILE:-/content/logs/paddle_serve.log}"
PID_FILE="${PID_FILE:-/content/logs/paddle_serve.pid}"
WAIT_SECONDS="${WAIT_SECONDS:-600}"

PADDLEX_BIN="$PADDLE_VENV/bin/paddlex"
if [ ! -x "$PADDLEX_BIN" ]; then
  echo "ERROR: paddlex binary not found at $PADDLEX_BIN" >&2
  exit 1
fi

mkdir -p "$CFG_DIR" "$(dirname "$LOG_FILE")" "$(dirname "$PID_FILE")"

"$PADDLEX_BIN" --get_pipeline_config "$PIPELINE_NAME" --save_path "$CFG_DIR" >/dev/null
CFG_PATH="$CFG_DIR/${PIPELINE_NAME}.yaml"
if [ ! -f "$CFG_PATH" ]; then
  echo "ERROR: failed to export pipeline config to $CFG_PATH" >&2
  exit 1
fi

"$PADDLE_VENV/bin/python" - "$CFG_PATH" <<'PY'
import pathlib, sys

cfg_path = pathlib.Path(sys.argv[1])
text = cfg_path.read_text(encoding="utf-8")
if "use_doc_preprocessor: False" in text:
    text = text.replace("use_doc_preprocessor: False", "use_doc_preprocessor: True", 1)
    cfg_path.write_text(text, encoding="utf-8")
if "use_doc_preprocessor: True" not in cfg_path.read_text(encoding="utf-8"):
    raise SystemExit(f"ERROR: use_doc_preprocessor: True missing in {cfg_path}")
PY

pkill -f 'paddlex.*--serve' || true
nohup "$PADDLEX_BIN" --serve \
  --pipeline "$CFG_PATH" \
  --host "$HOST" \
  --port "$PORT" \
  --device "$DEVICE" \
  > "$LOG_FILE" 2>&1 < /dev/null &
echo $! > "$PID_FILE"

ITERATIONS=$(( (WAIT_SECONDS + 1) / 2 ))
for i in $(seq 1 "$ITERATIONS"); do
  if curl -fsS "http://${HOST}:${PORT}/health" >/dev/null 2>&1 \
    || curl -fsS "http://${HOST}:${PORT}/docs" >/dev/null 2>&1 \
    || curl -fsS "http://${HOST}:${PORT}/openapi.json" >/dev/null 2>&1; then
    echo "PaddleOCR-VL serving READY at http://${HOST}:${PORT} after $((i * 2))s (cfg=$CFG_PATH)"
    exit 0
  fi
  if ! kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
    echo "ERROR: paddlex --serve exited prematurely; tail of $LOG_FILE:" >&2
    tail -n 80 "$LOG_FILE" >&2 || true
    exit 1
  fi
  sleep 2
done

echo "ERROR: paddlex --serve did not become ready within ${WAIT_SECONDS}s" >&2
tail -n 80 "$LOG_FILE" >&2 || true
exit 1
