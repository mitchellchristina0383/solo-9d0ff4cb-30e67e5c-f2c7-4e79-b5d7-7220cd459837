#!/usr/bin/env bash
# 不依赖 Docker 的本地复现脚本：启动 origin + gateway（uvicorn），运行并发自测。
#
# 用法：
#   PYTHON=/path/to/python-with-fastapi tests/run_local.sh
# 若不指定 PYTHON，默认使用 /tmp/pyvenv/bin/python（本沙箱引导的 venv）或 python3。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="${PYTHON:-}"
if [[ -z "$PY" ]]; then
  if [[ -x /tmp/pyvenv/bin/python ]]; then PY=/tmp/pyvenv/bin/python; else PY=python3; fi
fi

export ORIGIN_BASE_URL="${ORIGIN_BASE_URL:-http://127.0.0.1:8001}"
export GATEWAY_BASE_URL="${GATEWAY_BASE_URL:-http://127.0.0.1:8000}"
ORIGIN_PORT="${ORIGIN_PORT:-8001}"
GATEWAY_PORT="${GATEWAY_PORT:-8000}"
LOG_DIR="${LOG_DIR:-/tmp/label-gateway-logs}"
mkdir -p "$LOG_DIR"

echo ">> 使用 Python: $PY"
"$PY" -c "import fastapi, uvicorn, httpx; print('   deps ok:', fastapi.__version__, uvicorn.__version__, httpx.__version__)"

cleanup() {
  echo ">> 停止服务…"
  [[ -n "${GW_PID:-}" ]] && kill "$GW_PID" 2>/dev/null || true
  [[ -n "${ORIGIN_PID:-}" ]] && kill "$ORIGIN_PID" 2>/dev/null || true
  sleep 1
  [[ -n "${GW_PID:-}" ]] && kill -9 "$GW_PID" 2>/dev/null || true
  [[ -n "${ORIGIN_PID:-}" ]] && kill -9 "$ORIGIN_PID" 2>/dev/null || true
}
trap cleanup EXIT

echo ">> 启动 origin on :$ORIGIN_PORT (log: $LOG_DIR/origin.log)"
( cd "$ROOT/origin" && exec "$PY" -m uvicorn app.main:app --host 127.0.0.1 --port "$ORIGIN_PORT" ) \
  >"$LOG_DIR/origin.log" 2>&1 &
ORIGIN_PID=$!

echo ">> 启动 gateway on :$GATEWAY_PORT (log: $LOG_DIR/gateway.log)"
( cd "$ROOT/gateway" && ORIGIN_BASE_URL="$ORIGIN_BASE_URL" exec "$PY" -m uvicorn app.main:app --host 127.0.0.1 --port "$GATEWAY_PORT" --workers 1 ) \
  >"$LOG_DIR/gateway.log" 2>&1 &
GW_PID=$!

echo ">> 等待健康检查…"
for i in $(seq 1 60); do
  if "$PY" - <<'PYCHECK'
import urllib.request, sys
try:
    urllib.request.urlopen("http://127.0.0.1:8000/api/health", timeout=2)
    urllib.request.urlopen("http://127.0.0.1:8001/admin/health", timeout=2)
    sys.exit(0)
except Exception:
    sys.exit(1)
PYCHECK
  then echo "   services ready after ${i} tries"; break; fi
  sleep 0.5
  if [[ $i -eq 60 ]]; then echo "!! 服务启动超时，见 $LOG_DIR"; tail -50 "$LOG_DIR/origin.log" "$LOG_DIR/gateway.log"; exit 1; fi
done

echo ">> 运行并发自测"
set +e
GATEWAY_BASE_URL="$GATEWAY_BASE_URL" ORIGIN_BASE_URL="$ORIGIN_BASE_URL" \
  "$PY" "$ROOT/tests/concurrency_check.py" 2>&1 | tee "$ROOT/tests/results/self-test-output.txt"
RC=${PIPESTATUS[0]}
set -e

echo ">> 自测退出码: $RC（完整日志: tests/results/self-test-output.txt；服务日志: $LOG_DIR）"
exit "$RC"
