#!/usr/bin/env bash
# 一键演示：若 BASE_URL 上已有服务则直接跑演示；否则在本地用 uvicorn 拉起服务后演示。
# 想直接用 Docker Compose 演示：
#   docker compose up --build        # 另一个终端执行 ./scripts/demo.sh
# 本脚本也会在没有 Docker 时自动使用本机 Python 环境试跑。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

PORT="${PORT:-8000}"
BASE_URL="${BASE_URL:-http://127.0.0.1:${PORT}}"
export BASE_URL

if python3 - "${BASE_URL}/healthz" <<'PY'
import sys, urllib.request
try:
    with urllib.request.urlopen(sys.argv[1], timeout=2) as r:
        sys.exit(0 if r.status == 200 else 1)
except Exception:
    sys.exit(1)
PY
then
    SERVER_UP=0
else
    SERVER_UP=1
fi

SERVER_PID=""
cleanup() {
    if [[ -n "${SERVER_PID}" ]]; then
        # 优雅停止本脚本拉起的 uvicorn；有界等待，避免在信号受限环境中永久阻塞。
        kill "${SERVER_PID}" 2>/dev/null || true
        for _ in 1 2 3 4 5 6 7 8 9 10; do
            if ! kill -0 "${SERVER_PID}" 2>/dev/null; then
                break
            fi
            sleep 0.5
        done
        kill -KILL "${SERVER_PID}" 2>/dev/null || true
    fi
}
trap cleanup EXIT

if [[ ${SERVER_UP} -ne 0 ]]; then
    echo "[demo.sh] 未发现 ${BASE_URL} 上的服务，使用本机 uvicorn 启动（日志：/tmp/lag-drill-uvicorn.log）"
    cd "${ROOT_DIR}"
    PYTHONPATH="${ROOT_DIR}:${PYTHONPATH:-}" \
        python3 -m uvicorn app.main:app --host 127.0.0.1 --port "${PORT}" \
        > /tmp/lag-drill-uvicorn.log 2>&1 &
    SERVER_PID=$!
else
    echo "[demo.sh] 复用已在运行的服务：${BASE_URL}"
fi

# demo.py 内部会轮询 /healthz 等待服务就绪，这里直接运行。
python3 "${SCRIPT_DIR}/demo.py" "${BASE_URL}"
