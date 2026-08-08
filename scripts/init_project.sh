#!/bin/bash
# ===========================================
# 신규 프로젝트 생성 / 깨끗한 사본 배포
# ===========================================
# 사용법:
#   ./init_project.sh <project_name> [target_dir]     신규 프로젝트 생성
#   ./init_project.sh --deploy <target_dir>           같은 이름으로 배포
#   ./init_project.sh --check <target_dir>            무엇이 빠지는지 미리보기
#
# 예시:
#   ./init_project.sh my_crawler /home/user/projects/my_crawler
#   ./init_project.sh --deploy /mnt/prod/my_service
#   ./init_project.sh --check /tmp/preview
#
# 무엇이 복사되지 않는가 (`python -m src.cli export` 가 판단):
#   - 시크릿          secrets/ .env api_keys.json *.pem *.key …
#   - 런타임 산출물    설정의 paths.logs / paths.health / paths.state
#   - 캐시·빌드       __pycache__ .pytest_cache build/ dist/ *.egg-info …
#   - 분석 산출물      graphify-out/ repomix-output.*
#   - 가상환경        venv/ .venv/ node_modules/
#
# 제외 목록을 이 스크립트에 하드코딩하지 않는 이유:
#   설정에서 paths.state 를 바꾸면 고정 목록은 어긋나 **상태 파일이 딸려갑니다.**
#   CLI 가 설정을 읽어 판단하므로 경로를 바꿔도 따라갑니다.

set -u

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
PYTHON="${PYTHON:-python3}"

Usage() {
    echo "Usage:"
    echo "  $0 <project_name> [target_dir]    신규 프로젝트 생성 (이름 변경)"
    echo "  $0 --deploy <target_dir>          같은 이름으로 깨끗한 사본 배포"
    echo "  $0 --check <target_dir>           복사·제외 대상 미리보기"
    exit 1
}

[ $# -lt 1 ] && Usage

MODE="init"
NEW_NAME=""
TARGET_DIR=""

case "$1" in
    --deploy)
        [ $# -lt 2 ] && Usage
        MODE="deploy"; TARGET_DIR="$2"
        ;;
    --check)
        [ $# -lt 2 ] && Usage
        MODE="check"; TARGET_DIR="$2"
        ;;
    -h|--help)
        Usage
        ;;
    *)
        NEW_NAME="$1"
        TARGET_DIR="${2:-$(dirname "$PROJECT_DIR")/$NEW_NAME}"
        ;;
esac

cd "$PROJECT_DIR" || exit 1

echo "============================================"
case "$MODE" in
    init)   echo "신규 프로젝트 생성";  echo "  이름: $NEW_NAME" ;;
    deploy) echo "깨끗한 사본 배포" ;;
    check)  echo "미리보기 (복사하지 않음)" ;;
esac
echo "  원본: $PROJECT_DIR"
echo "  대상: $TARGET_DIR"
echo "============================================"

# --- 미리보기 -----------------------------------------------------------
if [ "$MODE" = "check" ]; then
    "$PYTHON" -m src.cli export "$TARGET_DIR" --dry-run
    exit $?
fi

# --- 복사 ---------------------------------------------------------------
if [ "$MODE" = "init" ]; then
    "$PYTHON" -m src.cli export "$TARGET_DIR" --name "$NEW_NAME" || exit $?
else
    "$PYTHON" -m src.cli export "$TARGET_DIR" || exit $?
fi

# --- 신규 프로젝트 마무리 -------------------------------------------------
if [ "$MODE" = "init" ]; then
    cd "$TARGET_DIR" || exit 1

    # 샘플 태스크는 참고용이므로 신규 프로젝트에서는 비활성화한다.
    # (__template__.py 는 복사 시작점으로 남긴다)
    "$PYTHON" - <<'PYEOF'
import pathlib
import re

path = pathlib.Path("config/config.yaml")
text = path.read_text(encoding="utf-8")
# active_tasks 안의 enabled: true 를 모두 false 로
text = re.sub(r"^(\s*)enabled: true\s*$", r"\1enabled: false", text, flags=re.M)
path.write_text(text, encoding="utf-8")
print("샘플 태스크를 비활성화했습니다 (config.yaml).")
PYEOF

    rm -f src/tasks/sample_task.py \
          src/tasks/sample_batch_task.py \
          src/tasks/sample_consumer_task.py

    # 베이스 이력이 아니라 새 프로젝트의 이력으로 시작한다
    if command -v git > /dev/null 2>&1; then
        git init -q
        git config core.hooksPath .githooks
        git add -A
        git commit -q -m "초기 프로젝트 생성: $NEW_NAME (base_project_python 에서 생성)"
        echo "Git 저장소를 초기화했습니다."
    fi
fi

echo
echo "============================================"
echo "완료"
echo
echo "다음 단계:"
echo "  cd $TARGET_DIR"
echo "  pip install -e .                    # 또는 -e \".[http,db]\""
if [ "$MODE" = "init" ]; then
    echo "  cp src/tasks/__template__.py src/tasks/my_task.py"
    echo "  # config/config.yaml 의 active_tasks 에 등록한 뒤"
fi
echo "  python -m src.cli validate-config"
echo "============================================"
