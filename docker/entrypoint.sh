#!/bin/bash
# ==============================================================================
# 컨테이너 진입점
# ==============================================================================
# `docker run <image> <CLI 인자...>` 를 그대로 CLI 로 전달합니다.
#
#   docker run img run                    # 설정의 runtime.mode 대로
#   docker run img once --task collector  # 1회 실행 (cron/Job)
#   docker run img validate-config        # 설정만 검증
#   docker run img health                 # 건강 상태 → 종료 코드
#
# ------------------------------------------------------------------------------
# 이 스크립트가 하는 일
# ------------------------------------------------------------------------------
# 1. 기동 전 설정 검증 — 잘못된 설정으로 뜬 컨테이너는 조용히 아무 일도
#    안 하다가 재시작 루프에 빠집니다. 먼저 걸러서 명확히 실패시킵니다.
# 2. `exec` 로 CLI 를 띄웁니다 — 셸이 중간에 남으면 SIGTERM 이 파이썬까지
#    전달되지 않아 graceful shutdown 이 동작하지 않습니다.
# 3. 종료 유예 시간이 컨테이너 stop timeout 보다 긴지 경고합니다.

set -euo pipefail

PYTHON="${PYTHON:-python}"

# --- 도움말 / 원시 명령 통과 ---------------------------------------------
case "${1:-}" in
    bash|sh|/bin/bash|/bin/sh)
        exec "$@"
        ;;
esac

# --- 데이터 디렉토리 준비 -------------------------------------------------
# 볼륨을 마운트하면 소유자가 호스트 UID 일 수 있습니다.
# 쓸 수 없으면 여기서 명확히 알려줍니다 (나중에 로그 기록 실패로 헤매지 않도록).
DATA_DIR="${APP_DATA_DIR:-/data}"
for sub in logs pid state; do
    mkdir -p "$DATA_DIR/$sub" 2>/dev/null || true
    if [ ! -w "$DATA_DIR/$sub" ]; then
        echo "[entrypoint] ❌ $DATA_DIR/$sub 에 쓸 수 없습니다." >&2
        echo "[entrypoint]    볼륨 소유자를 확인하세요:" >&2
        echo "[entrypoint]      docker run --user \$(id -u):\$(id -g) ..." >&2
        echo "[entrypoint]    또는 호스트에서: chown -R 10001:10001 <볼륨 경로>" >&2
        exit 2
    fi
done

# --- 설정 검증 -----------------------------------------------------------
# health/status/validate-config 자체는 검증 없이 통과시킵니다
# (설정이 깨졌을 때 진단하려고 부르는 명령이므로).
case "${1:-run}" in
    validate-config|health|status|list-tasks|export|reset)
        exec "$PYTHON" -m src.cli "$@"
        ;;
esac

echo "[entrypoint] 설정 검증 중..."
if ! "$PYTHON" -m src.cli validate-config; then
    echo "[entrypoint] ❌ 설정 검증 실패 — 기동하지 않습니다." >&2
    exit 2
fi

# --- 종료 유예 시간 확인 ---------------------------------------------------
# docker stop 기본 타임아웃은 10초입니다. 프레임워크의 shutdown_grace_sec 가
# 그보다 크면, graceful shutdown 이 끝나기 전에 SIGKILL 되어
# 쓰기 도중이던 상태가 파손됩니다.
GRACE=$("$PYTHON" - <<'PYEOF' 2>/dev/null || echo ""
from src.core.config import get_value, load_config

load_config()
print(int(get_value("runtime.shutdown_grace_sec", 20)))
PYEOF
)
if [ -n "$GRACE" ]; then
    echo "[entrypoint] 종료 유예 시간: ${GRACE}초"
    echo "[entrypoint] → docker stop --time 또는 compose 의 stop_grace_period 를"
    echo "[entrypoint]   이보다 크게 잡으세요 (기본 10초면 강제 종료됩니다)."
fi

echo "[entrypoint] 실행: src.cli $*"

# exec 로 교체 — 셸이 남으면 SIGTERM 이 파이썬에 전달되지 않습니다.
exec "$PYTHON" -m src.cli "$@"
