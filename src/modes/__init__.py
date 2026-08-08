"""
실행 모드

같은 태스크 코드를 **여러 실행 형태**로 돌릴 수 있게 합니다.
백엔드 작업은 상주 데몬만 있는 게 아니라 cron 배치, 주기 실행 등 형태가 다양한데,
실행 형태마다 태스크를 새로 짜야 한다면 베이스로서 쓸모가 없습니다.

| 모드       | 용도                          | 종료 조건                |
|-----------|------------------------------|-------------------------|
| `daemon`  | 장기 상주 워커 (기본값)         | 중단 신호               |
| `oneshot` | cron 배치, ETL, CI 잡          | 모든 태스크 1회 완료      |
| `schedule`| 프로세스 내 주기 실행           | 중단 신호               |

설정:
    runtime:
      mode: daemon              # 전역 기본
    active_tasks:
      - name: etl
        mode: oneshot           # 태스크별 오버라이드
        schedule: "0 7 * * *"   # mode: schedule 일 때
        every: 300              # 또는 초 단위 주기

새 모드는 `src.core.registry.register_mode` 로 추가할 수 있습니다
(코어 수정 불필요).
"""

from __future__ import annotations

from src.modes import consumer, daemon, oneshot, schedule  # noqa: F401  등록 부수효과

# service 모드는 uvicorn(선택 의존성)을 씁니다. 미설치 환경에서도
# 나머지 모드가 동작해야 하므로, 등록 실패를 기동 실패로 만들지 않습니다.
# (service 모드를 실제로 고르면 그때 명확한 메시지로 실패합니다.)
try:
    from src.modes import service  # noqa: F401
except Exception:  # pragma: no cover - 선택 의존성 부재
    service = None  # type: ignore[assignment]

__all__ = ["daemon", "oneshot", "schedule", "consumer", "service"]
