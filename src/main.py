"""
메인 진입점

    python -m src.main
    APP_ENV=prod python -m src.main

`config.yaml` 의 `runtime.mode` 에 따라 실행 형태가 정해집니다
(daemon / oneshot / schedule).

더 많은 기능(1회 실행, 상태 조회, 설정 검증)은 CLI 를 쓰십시오:

    python -m src.cli run
    python -m src.cli once --task <name>
    python -m src.cli status
    python -m src.cli validate-config

이 파일은 CLI 의 `run` 명령으로 위임하는 얇은 래퍼입니다.
실행 로직은 `src/modes/` 에 있으므로 이 파일을 고칠 일은 없습니다.
"""

import sys

from src.cli import main as cli_main


def main() -> int:
    """`python -m src.main` 진입점. 종료 코드를 반환한다."""
    return cli_main(["run"] + sys.argv[1:])


if __name__ == "__main__":
    sys.exit(main())
