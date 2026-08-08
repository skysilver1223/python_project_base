#!/bin/bash
# ===========================================
# AI 컨텍스트 묶음 생성용 Repomix 스크립트 (타겟팅 지원)
# ===========================================

# 1. 스크립트 실행 위치 및 프로젝트 루트 확인
ORIGINAL_DIR="$(pwd)"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
BASE_PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

OUTPUT_FILE="repomix-output.xml"

show_help() {
    cat << 'EOF'
======================================================================
 🎯 Repomix AI 컨텍스트 생성기 (Targeted Context Builder)
======================================================================

 [💡 핵심 철학: "가비지 인, 가비지 아웃 (GIGO)"]
  무지성으로 전체 프로젝트를 덤프하면 토큰 낭비와 AI 환각(Hallucination)이 발생합니다.
  이 스크립트는 AI가 현재 작업에 딱 집중할 수 있도록 '선택적 스냅샷'을 XML로 추출합니다.

 [🚀 실전 활용 워크플로우 예시]
  1️⃣ 신규 기능(PoC) 통합 개발 시 (가장 추천!)
     : 새로 짠 스크립트와, 이 스크립트가 붙을 기존 프로젝트의 '뼈대'만 묶어서 전달
     $ ./scripts/make_repomix.sh scripts/new_feature.py src/core/base.py

  2️⃣ 기존 기능 버그 수정 및 TDD (테스트 주도 개발)
     : 에러가 발생한 원본 파일과 그에 해당하는 테스트 코드만 타겟팅
     $ ./scripts/make_repomix.sh src/utils/parser.py tests/test_parser.py

  3️⃣ AI 모델 맞춤형 프롬프트 주입 (Vibe Coding)
     : 비즈니스 로직과 함께 사전에 정의해둔 AI 지시문(Markdown)을 함께 주입
     $ ./scripts/make_repomix.sh src/api/ CLAUDE.md

 [⚠️ 이럴 때는 Graphify 또는 Aider(에이전트)를 띄우세요!]
  - 특정 파일을 수정했을 때 다른 모듈에 미치는 '사이드 이펙트' 추적이 필요할 때
  - 프로젝트 전반의 아키텍처를 뒤엎는 대규모 리팩터링을 진행할 때
  (Repomix는 단방향 '스냅샷' 도구이며, 거미줄을 추적하는 자율 탐색 도구가 아닙니다.)

 [💻 사용 방법]
  $ ./scripts/make_repomix.sh [분석할_경로1] [경로2] ...
  (프로젝트 내 어디서 실행하든, 상대경로와 절대경로를 자동으로 올바르게 계산합니다!)

======================================================================
EOF
}

if [[ "$1" == "-h" || "$1" == "--help" ]]; then
    show_help
    exit 0
fi

echo "============================================"
echo "🎯 Repomix AI 컨텍스트 생성 스크립트"
echo "============================================"

if ! command -v repomix &> /dev/null; then
    echo "❌ 오류: 'repomix' 명령어를 찾을 수 없습니다."
    exit 1
fi

INCLUDE_PATTERN=""

# 2. 인자 파싱 (디렉토리 이동 전, ORIGINAL_DIR 기준에서 해석)
if [ "$#" -eq 0 ]; then
    show_help
    echo ""
    echo "⚠️ 경고: 대상 경로가 지정되지 않았습니다!"
    read -p "전체 프로젝트를 덤프하시겠습니까? (AI 성능 저하 우려) [y/N]: " confirm
    if [[ "$confirm" != [yY]* ]]; then
        echo "✅ 취소되었습니다. 필요한 경로를 인자로 넣어 다시 실행해주세요."
        exit 0
    fi
    echo "INFO: 전체 프로젝트 덤프를 진행합니다..."
else
    for target in "$@"; do
        # 사용자가 입력한 경로를 절대 경로로 변환 (realpath 사용)
        ABS_TARGET=$(realpath "$target" 2>/dev/null || echo "$ORIGINAL_DIR/$target")
        
        # 절대 경로에서 프로젝트 루트 부분을 잘라내어 '프로젝트 루트 기준 상대경로'로 변환
        REL_TARGET="${ABS_TARGET#$BASE_PROJECT_DIR/}"
        clean_target="${REL_TARGET%/}" # 후행 슬래시 제거
        
        # 실제 디렉토리 여부는 '절대 경로'를 기준으로 정확히 검사
        if [ -d "$ABS_TARGET" ]; then
            INCLUDE_PATTERN="${INCLUDE_PATTERN}${clean_target}/**/*,"
        else
            INCLUDE_PATTERN="${INCLUDE_PATTERN}${clean_target},"
        fi
    done
    INCLUDE_PATTERN=${INCLUDE_PATTERN%,}
    echo "INFO: 다음 타겟을 기반으로 컨텍스트를 추출합니다: $INCLUDE_PATTERN"
fi

# 3. 프로젝트 루트로 이동하여 Repomix 실행
cd "$BASE_PROJECT_DIR" || exit 1

if [ -f "$OUTPUT_FILE" ]; then
    echo "INFO: 기존 $OUTPUT_FILE 덮어쓰기를 진행합니다..."
fi

if [ -z "$INCLUDE_PATTERN" ]; then
    repomix --style xml --output "$OUTPUT_FILE"
else
    repomix --include "$INCLUDE_PATTERN" --style xml --output "$OUTPUT_FILE"
fi

if [ $? -eq 0 ]; then
    echo ""
    echo "============================================"
    echo "✅ $OUTPUT_FILE 파일이 성공적으로 생성되었습니다!"
    echo "============================================"
else
    echo "❌ repomix 실행 중 오류가 발생했습니다."
    exit 1
fi