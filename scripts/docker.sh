#!/bin/bash
# ==============================================================================
# Docker 운영 래퍼
# ==============================================================================
#   ./scripts/docker.sh build [extras]     이미지 빌드 (예: build http,db)
#   ./scripts/docker.sh up                 상주 실행 (백그라운드)
#   ./scripts/docker.sh once [태스크]       1회 실행 (종료 코드 전달)
#   ./scripts/docker.sh logs               로그 따라가기
#   ./scripts/docker.sh status             워커 상태
#   ./scripts/docker.sh health             건강 상태 → 종료 코드
#   ./scripts/docker.sh shell              컨테이너 셸
#   ./scripts/docker.sh down               정지·정리
#   ./scripts/docker.sh check              설정 검증 (컨테이너 안에서)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
COMPOSE_FILE="$PROJECT_DIR/docker/docker-compose.yml"
SERVICE="${SERVICE:-app}"

cd "$PROJECT_DIR"

if docker compose version >/dev/null 2>&1; then
    DC="docker compose"
elif command -v docker-compose >/dev/null 2>&1; then
    DC="docker-compose"
else
    echo "❌ docker compose 를 찾을 수 없습니다." >&2
    exit 1
fi

compose() { $DC -f "$COMPOSE_FILE" "$@"; }

case "${1:-}" in
    build)
        # .dockerignore 를 먼저 갱신한다 — 손으로 관리하면 export 목록과
        # 갈라져 시크릿이 이미지에 굽힐 수 있다.
        python -m src.cli dockerignore >/dev/null 2>&1 || true
        EXTRAS="${2:-}" compose build
        ;;
    up)
        compose up -d "$SERVICE"
        echo "기동했습니다. 로그: $0 logs"
        ;;
    down)
        compose down
        ;;
    logs)
        compose logs -f --tail=100 "$SERVICE"
        ;;
    once)
        shift
        # --rm 으로 일회성 컨테이너. 종료 코드가 그대로 전달되므로
        # cron 이나 CI 가 실패를 감지할 수 있다.
        if [ $# -gt 0 ]; then
            compose run --rm batch once --task "$@"
        else
            compose run --rm batch once
        fi
        ;;
    status)
        compose exec "$SERVICE" python -m src.cli status
        ;;
    health)
        compose exec -T "$SERVICE" python -m src.cli health
        ;;
    check)
        compose run --rm --no-deps "$SERVICE" validate-config
        ;;
    shell)
        compose exec "$SERVICE" bash
        ;;
    ps)
        compose ps
        ;;
    *)
        sed -n '3,15p' "$0" | sed 's/^# \{0,1\}//'
        exit 1
        ;;
esac
