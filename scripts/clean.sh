#!/bin/bash
# ===========================================
# 프로젝트 정리 스크립트
# ===========================================
# 사용법:
#   ./clean.sh         — 캐시, 로그, 빌드 산출물 정리
#   ./clean.sh all     — 위 + pid, tags 정리

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

echo "============================================"
echo "Project Dir  : $PROJECT_DIR"
echo "============================================"

echo "--- 캐시 정리 ---"
find "$PROJECT_DIR" -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null
find "$PROJECT_DIR" -name "*.pyc" -delete 2>/dev/null
echo "완료"

echo "--- 로그 정리 ---"
rm -f "$PROJECT_DIR/logs/"*.log
rm -f "$PROJECT_DIR/logs/"*.log.*
echo "완료"

echo "--- 빌드 산출물 정리 ---"
rm -rf "$PROJECT_DIR/build"
rm -rf "$PROJECT_DIR/dist"
rm -rf "$PROJECT_DIR/build_package"
rm -f "$PROJECT_DIR/build_package.tar.gz"
rm -f "$PROJECT_DIR/main.spec"
echo "완료"

if [ "$1" = "all" ]; then
    echo "--- PID 파일 정리 ---"
    rm -f "$PROJECT_DIR/pid/"*.pid
    rm -f "$PROJECT_DIR/pid/"*.pgid
    echo "완료"

    echo "--- Tags 정리 ---"
    rm -f "$PROJECT_DIR/tags"
    echo "완료"

    echo "--- Health Check 파일 정리 ---"
    rm -f /tmp/*_health.json
    echo "완료"
fi

echo "============================================"
echo "정리 완료"
echo "============================================"
