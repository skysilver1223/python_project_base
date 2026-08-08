#!/bin/bash
# ===========================================
# 🕸️ Graphify AI 지식 그래프 통합 관리 도구
# ===========================================

# 경로 설정
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
BASE_PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
GRAPH_JSON="graphify-out/graph.json"

show_help() {
    cat << 'EOF'
======================================================================
 🕸️ Graphify 통합 매니저 (v2.0)
======================================================================
 [🛠️ 기본 관리]
  update              : 코드를 재스캔하여 지식 그래프(graph.json) 갱신
  watch               : 실시간 코드 감시 및 그래프 자동 업데이트
  benchmark           : 단순 전체 덤프 대비 토큰 절감 효율 측정

 [🔍 분석 및 추적]
  query "질문"        : 그래프 기반으로 코드 구조에 대해 질문 (예: "DB 처리 로직은?")
  explain "모듈명"    : 특정 클래스나 함수와 그 주변 관계를 심층 분석/설명
  path "A" "B"        : 두 코드 모듈(A와 B) 사이의 최단 의존성 경로 추적
  add-url "URL"       : 외부 문서(API 가이드 등)를 수집하여 지식 베이스에 추가

 [🤖 에이전트 및 자동화]
  hook install        : Git Commit/Checkout 시 그래프 자동 갱신 훅 설치
  hook status         : Git 훅 설치 상태 확인
  link [도구명]       : 특정 AI 에이전트(antigravity, aider 등) 스킬 재설치

 [❓ 기타]
  help, -h            : 이 가이드 출력
======================================================================
EOF
}

# 유효성 검사
if ! command -v graphify &> /dev/null; then
    echo "❌ 오류: 'graphify'가 설치되지 않았습니다. (pipx install graphifyy)"
    exit 1
fi

# 인자가 없거나 help 요청 시 가이드 출력
if [[ "$#" -eq 0 || "$1" == "-h" || "$1" == "--help" || "$1" == "help" ]]; then
    show_help
    exit 0
fi

COMMAND=$1
shift # 첫 번째 인자 제거 후 나머지 인자들을 "$@"로 사용

echo "============================================"
echo "🕸️ Graphify 실행: $COMMAND"
echo "============================================"

# 항상 프로젝트 루트 디렉토리로 이동
cd "$BASE_PROJECT_DIR" || exit 1

case "$COMMAND" in
    update)
        graphify update .
        ;;
    watch)
        echo "💡 종료하려면 Ctrl+C를 누르세요."
        graphify watch .
        ;;
    benchmark)
        graphify benchmark "$GRAPH_JSON"
        ;;
    query)
        if [ -z "$1" ]; then echo "⚠️ 질문 내용을 입력하세요."; exit 1; fi
        graphify query "$1" --graph "$GRAPH_JSON"
        ;;
    explain)
        if [ -z "$1" ]; then echo "⚠️ 분석할 노드(클래스/함수명)를 입력하세요."; exit 1; fi
        graphify explain "$1" --graph "$GRAPH_JSON"
        ;;
    path)
        if [ -z "$1" ] || [ -z "$2" ]; then echo "⚠️ 시작점과 끝점 두 개를 입력하세요."; exit 1; fi
        graphify path "$1" "$2" --graph "$GRAPH_JSON"
        ;;
    add-url)
        if [ -z "$1" ]; then echo "⚠️ 추가할 문서 URL을 입력하세요."; exit 1; fi
        graphify add "$1"
        ;;
    hook)
        case "$1" in
            install) graphify hook install ;;
            uninstall) graphify hook uninstall ;;
            status) graphify hook status ;;
            *) echo "⚠️ 사용법: $0 hook [install|uninstall|status]" ;;
        esac
        ;;
    link)
        if [ -z "$1" ]; then echo "⚠️ 에이전트 명을 입력하세요. (예: antigravity)"; exit 1; fi
        graphify "$1" install
        ;;
    *)
        echo "❌ 알 수 없는 명령어입니다: $COMMAND"
        show_help
        exit 1
        ;;
esac

echo "============================================"
echo "✅ 작업 완료!"
