#!/usr/bin/env bash
# End-to-end Colab orchestrator for loom-rag flagship benchmarks.
#
# Usage:
#   MODE=vertical bash scripts/benchmarks/colab_flagship/run_all_colab.sh
#   MODE=horizontal bash scripts/benchmarks/colab_flagship/run_all_colab.sh
#
# Environment overrides:
#   RESULTS_DIR   Output JSON directory (default: /content/results)
#   CACHE_DIR     Embedding cache directory (default: /content)
#   LOOM_ROOT     Path to loom-rag checkout (default: /content/loom-rag)
#   LOOM_PYTHON   Python binary in loom-rag venv (default: /content/loom-rag/.venv/bin/python)
#   GPU_URL       Shared BGE-M3 + reranker endpoint (default: http://127.0.0.1:8090)
#   QDRANT_URL    Qdrant HTTP endpoint (default: http://127.0.0.1:6333)
#   RF_MULTIHOP_DS Optional pre-ingested RAGFlow dataset ID to reuse for Suite 1
#   SKIP_VLM      Set to 1 to skip GPU VLM SPI ablation (PaddleOCR-VL + MinerU)
#   VLM_MODELS    Comma-separated SPI providers to run (default: paddleocr,mineru)
#   PADDLE_URL    PaddleOCR-VL /layout-parsing endpoint (default: http://127.0.0.1:8118)
#   MINERU_URL    MinerU OpenAI /v1 endpoint (default: http://127.0.0.1:8119)
set -euo pipefail

MODE="${MODE:-vertical}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RESULTS_DIR="${RESULTS_DIR:-/content/results}"
CACHE_DIR="${CACHE_DIR:-/content}"
LOOM_ROOT="${LOOM_ROOT:-/content/loom-rag}"
LOOM_PYTHON="${LOOM_PYTHON:-/content/loom-rag/.venv/bin/python}"
GPU_URL="${GPU_URL:-http://127.0.0.1:8090}"
QDRANT_URL="${QDRANT_URL:-http://127.0.0.1:6333}"
LOG_DIR="${LOG_DIR:-/content/logs}"
RF_MULTIHOP_DS="${RF_MULTIHOP_DS:-}"
SKIP_VLM="${SKIP_VLM:-0}"

mkdir -p "$RESULTS_DIR" "$LOG_DIR"
LOG="$LOG_DIR/flagship_chain.log"

case "$MODE" in
  horizontal)
    SYSTEMS="loom"
    ;;
  vertical)
    SYSTEMS="loom,ragflow,fastgpt"
    ;;
  *)
    echo "ERROR: MODE must be 'horizontal' or 'vertical' (got: $MODE)" >&2
    exit 2
    ;;
esac

echo "[$(date -u +%H:%M:%S)] FLAGSHIP CHAIN STARTED (MODE=$MODE SYSTEMS=$SYSTEMS)" > "$LOG"
rm -f \
  "$RESULTS_DIR/FLAGSHIP_STATUS" \
  "$RESULTS_DIR/FLAGSHIP_ALL_DONE" \
  "$RESULTS_DIR/FLAGSHIP_ALL_DONE.failed" \
  "$RESULTS_DIR/ALL_WITH_VLM_DONE" \
  "$RESULTS_DIR/ALL_WITH_VLM_DONE.failed"

CORE_FAILED=0
VLM_FAILED=0

run_step() {
  local label="$1"
  shift
  echo "[$(date -u +%H:%M:%S)] >>> START $label" >> "$LOG"
  set +e
  "$@" > "$LOG_DIR/flagship_${label}.log" 2>&1
  local rc=$?
  set -e
  if [ "$rc" -eq 0 ]; then
    echo "[$(date -u +%H:%M:%S)] <<< DONE $label exit=0" >> "$LOG"
  else
    echo "[$(date -u +%H:%M:%S)] <<< FAILED $label exit=$rc" >> "$LOG"
  fi
  echo "${label}_rc=$rc" >> "$RESULTS_DIR/FLAGSHIP_STATUS"
  return "$rc"
}

COMMON_RET=(
  --systems "$SYSTEMS"
  --results-dir "$RESULTS_DIR"
  --cache-dir "$CACHE_DIR"
  --gpu-url "$GPU_URL"
  --qdrant-url "$QDRANT_URL"
  --loom-root "$LOOM_ROOT"
  --skip-existing
)

S1_EXTRA=()
if [ -n "$RF_MULTIHOP_DS" ]; then
  S1_EXTRA=(--rf-multihop-ds "$RF_MULTIHOP_DS")
fi

run_step s1_multihop "$LOOM_PYTHON" -u "$SCRIPT_DIR/run_retrieval_3way.py" --suites multihop "${COMMON_RET[@]}" "${S1_EXTRA[@]}" || CORE_FAILED=1
run_step s2_bright "$LOOM_PYTHON" -u "$SCRIPT_DIR/run_retrieval_3way.py" --suites bright "${COMMON_RET[@]}" || CORE_FAILED=1
run_step s3_lecard "$LOOM_PYTHON" -u "$SCRIPT_DIR/run_retrieval_3way.py" --suites lecard "${COMMON_RET[@]}" || CORE_FAILED=1
run_step s456_zh_ragbench "$LOOM_PYTHON" -u "$SCRIPT_DIR/run_retrieval_3way.py" --suites duretrieval,cmedqa,ragbench "${COMMON_RET[@]}" || CORE_FAILED=1
run_step s789_ocr_vision "$LOOM_PYTHON" -u "$SCRIPT_DIR/run_ocr_vision_3way.py" \
  --systems "$SYSTEMS" \
  --results-dir "$RESULTS_DIR" \
  --gpu-url "$GPU_URL" \
  --qdrant-url "$QDRANT_URL" \
  --loom-root "$LOOM_ROOT" || CORE_FAILED=1

if [ "$CORE_FAILED" -eq 0 ]; then
  {
    echo "finished_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    cat "$RESULTS_DIR/FLAGSHIP_STATUS"
  } > "$RESULTS_DIR/FLAGSHIP_ALL_DONE"
  echo "[$(date -u +%H:%M:%S)] FLAGSHIP ALL DONE" >> "$LOG"
else
  rm -f "$RESULTS_DIR/FLAGSHIP_ALL_DONE"
  {
    echo "failed_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    cat "$RESULTS_DIR/FLAGSHIP_STATUS"
  } > "$RESULTS_DIR/FLAGSHIP_ALL_DONE.failed"
  echo "[$(date -u +%H:%M:%S)] FLAGSHIP CORE FAILED (no DONE written)" >> "$LOG"
fi

if [ "$SKIP_VLM" != "1" ]; then
  run_step vlm_ablation "$LOOM_PYTHON" -u "$SCRIPT_DIR/run_loom_vlm_ablation.py" \
    --models "${VLM_MODELS:-paddleocr,mineru}" \
    --paddle-url "${PADDLE_URL:-http://127.0.0.1:8118}" \
    --mineru-url "${MINERU_URL:-http://127.0.0.1:8119}" \
    --results-dir "$RESULTS_DIR" \
    --loom-root "$LOOM_ROOT" \
    --loom-python "$LOOM_PYTHON" \
    --gpu-url "$GPU_URL" \
    --qdrant-url "$QDRANT_URL" || VLM_FAILED=1
  if [ "$CORE_FAILED" -eq 0 ] && [ "$VLM_FAILED" -eq 0 ]; then
    {
      echo "finished_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
      cat "$RESULTS_DIR/FLAGSHIP_STATUS"
    } > "$RESULTS_DIR/ALL_WITH_VLM_DONE"
    echo "[$(date -u +%H:%M:%S)] ALL WITH VLM DONE" >> "$LOG"
  else
    rm -f "$RESULTS_DIR/ALL_WITH_VLM_DONE"
    {
      echo "failed_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
      cat "$RESULTS_DIR/FLAGSHIP_STATUS"
    } > "$RESULTS_DIR/ALL_WITH_VLM_DONE.failed"
    echo "[$(date -u +%H:%M:%S)] ALL WITH VLM FAILED (no DONE written)" >> "$LOG"
  fi
fi

if [ "$CORE_FAILED" -ne 0 ] || [ "$VLM_FAILED" -ne 0 ]; then
  exit 1
fi
