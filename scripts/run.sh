#!/bin/bash
# ===========================================
# 프로젝트 실행/종료 스크립트
# ===========================================
# 사용법:
#   ./run.sh start    — 백그라운드 시작
#   ./run.sh stop     — Graceful 종료
#   ./run.sh status   — 상태 확인
#   ./run.sh restart  — 재시작
#   ./run.sh once [태스크]  — 1회 실행 (포그라운드, 종료 코드 반환)
#   ./run.sh check    — 설정 검증
#
# 프로세스 그룹(PGID) 기반으로 관리하여 워커를 포함한 모든 자식 프로세스를
# 확실히 정리합니다.
#
# 종료 코드 (once/check):
#   0 정상 / 1 실행 오류 / 2 설정 오류 / 3 일부 실패 / 130 중단

set -u

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
PID_DIR="$PROJECT_DIR/pid"
PID_FILE="$PID_DIR/run.pid"
PGID_FILE="$PID_DIR/run.pgid"
# health 파일은 프로젝트 안에 둔다 (config 의 paths.health 기본값과 일치).
# 과거에는 /tmp/*_health.json 을 글롭해서 같은 호스트의 **다른 프로젝트**
# 상태까지 출력했다.
HEALTH_FILE="$PID_DIR/health.json"

# 파이썬 실행기: PYTHON 환경변수로 덮어쓸 수 있다 (conda/venv 대응)
PYTHON="${PYTHON:-python3}"

export PYTHONPATH="${PYTHONPATH:-}:$PROJECT_DIR"

Usage() {
    echo "Usage: $0 [ start | stop | status | restart | once [태스크] | check ]"
}

if [ $# -lt 1 ]; then
    Usage
    exit 1
fi

# --- 유틸리티 ---

# 프로세스 그룹에 속한 모든 PID 조회
get_group_pids() {
    local PGID=$1
    ps -e -o pid=,pgid= | awk -v pgid="$PGID" '$2 == pgid {print $1}'
}

resolve_pgid() {
    local PID=$1
    if [ -f "$PGID_FILE" ]; then
        cat "$PGID_FILE"
    else
        ps -o pgid= -p "$PID" 2>/dev/null | tr -d ' '
    fi
}

case "$1" in
    start)
        if [ -f "$PID_FILE" ]; then
            PID=$(cat "$PID_FILE")
            if kill -0 "$PID" 2>/dev/null; then
                echo "이미 실행 중입니다 (PID=$PID)"
                exit 1
            fi
            echo "오래된 PID 파일을 정리합니다."
            rm -f "$PID_FILE" "$PGID_FILE"
        fi

        # 기동 전에 설정을 검증한다 — 잘못된 설정으로 백그라운드에 띄우면
        # 실패를 알아채기 어렵다.
        cd "$PROJECT_DIR" || exit 1
        if ! "$PYTHON" -m src.cli validate-config; then
            echo "설정 검증에 실패해 기동하지 않습니다."
            exit 2
        fi

        mkdir -p "$PID_DIR"

        # setsid 로 새 프로세스 그룹(세션)을 만들어 시작
        setsid "$PYTHON" -m src.cli run > /dev/null 2>&1 &
        BG_PID=$!

        # setsid 로 시작하면 PID == PGID
        echo "$BG_PID" > "$PID_FILE"
        echo "$BG_PID" > "$PGID_FILE"
        echo "프로세스를 시작했습니다 (PID=$BG_PID, PGID=$BG_PID)"
        ;;

    stop)
        if [ ! -f "$PID_FILE" ]; then
            echo "실행 중인 프로세스가 없습니다."
            exit 1
        fi

        PID=$(cat "$PID_FILE")
        PGID=$(resolve_pgid "$PID")
        echo "프로세스를 종료합니다... (PID=$PID, PGID=$PGID)"

        # 1단계: 메인에 SIGTERM → Graceful Shutdown 시작
        #   워커들이 진행 중인 작업을 마무리하고 상태를 저장한다.
        kill -15 "$PID" 2>/dev/null

        # 2단계: 종료 대기.
        #   config 의 runtime.shutdown_grace_sec 보다 넉넉히 잡는다.
        WAIT_SEC="${STOP_WAIT_SEC:-40}"
        for i in $(seq 1 "$WAIT_SEC"); do
            if ! kill -0 "$PID" 2>/dev/null; then
                echo "메인 프로세스가 정상 종료되었습니다 (${i}초)"
                break
            fi
            sleep 1
        done

        # 3단계: 잔여 자식 프로세스 정리
        if [ -n "$PGID" ]; then
            REMAINING=$(get_group_pids "$PGID")
            if [ -n "$REMAINING" ]; then
                echo "잔여 프로세스: $REMAINING"
                kill -15 $REMAINING 2>/dev/null
                sleep 3
                REMAINING=$(get_group_pids "$PGID")
                if [ -n "$REMAINING" ]; then
                    echo "강제 종료 (SIGKILL): $REMAINING"
                    kill -9 $REMAINING 2>/dev/null
                    sleep 1
                fi
            fi
        fi

        rm -f "$PID_FILE" "$PGID_FILE"
        echo "종료 완료"
        ;;

    status)
        cd "$PROJECT_DIR" || exit 1

        if [ -f "$PID_FILE" ]; then
            PID=$(cat "$PID_FILE")
            if kill -0 "$PID" 2>/dev/null; then
                PGID=$(resolve_pgid "$PID")
                echo "실행 중 (PID=$PID, PGID=$PGID)"
                echo "--- 프로세스 목록 ---"
                ps -e -o pid=,pgid=,ppid=,stat=,etime=,args= \
                    | awk -v pgid="$PGID" '$2 == pgid'
                echo
            else
                echo "프로세스가 종료되었습니다 (PID=$PID). PID 파일을 정리합니다."
                rm -f "$PID_FILE" "$PGID_FILE"
            fi
        else
            echo "실행 중인 프로세스가 없습니다."
        fi

        # 워커 상태는 CLI 가 health 파일을 읽어 사람이 읽기 좋게 출력한다.
        echo "--- 워커 상태 ---"
        "$PYTHON" -m src.cli status
        ;;

    restart)
        "$0" stop
        sleep 2
        "$0" start
        ;;

    once)
        # cron 에서 쓰는 1회 실행. 종료 코드를 그대로 전달한다.
        cd "$PROJECT_DIR" || exit 1
        shift
        if [ $# -gt 0 ]; then
            "$PYTHON" -m src.cli once --task "$@"
        else
            "$PYTHON" -m src.cli once
        fi
        exit $?
        ;;

    check)
        cd "$PROJECT_DIR" || exit 1
        "$PYTHON" -m src.cli validate-config
        exit $?
        ;;

    *)
        Usage
        exit 1
        ;;
esac
