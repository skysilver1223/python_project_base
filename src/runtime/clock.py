"""
시간 측정 — 리스·타임아웃에 쓰는 단조 시계

**해결하는 문제**

`time.time()` 은 **벽시계**입니다. NTP 동기화, VM 일시정지/재개, 가상화 환경의
시계 보정으로 **뒤로 갈 수도 앞으로 튈 수도** 있습니다.
(실제로 WSL2 에서 1초 이상 뒤로 가는 것이 관측됩니다.)

리스 만료를 벽시계로 재면 그 순간 이런 일이 벌어집니다.

| 시계 변화 | 결과 |
|---|---|
| 뒤로 감 | 리스가 만료되지 않는다 → 죽은 워커의 항목이 회수되지 않아 **작업이 멈춘다** |
| 앞으로 튐 | 리스가 일찍 만료된다 → 처리 중인 항목을 다른 워커가 가져가 **중복 처리** |

둘 다 로그에 아무것도 남지 않습니다.

**해법 — `time.monotonic()`**

리눅스의 `CLOCK_MONOTONIC` 은 **시스템 전역**이라 같은 호스트의 프로세스끼리
값을 비교할 수 있고, NTP 가 뒤로 되돌리지 않습니다.
(SQLite 파일을 공유하는 범위 = 같은 호스트이므로 이 전제로 충분합니다.)

**재부팅 대비**

단조 시계는 부팅 시 0 근처에서 다시 시작합니다. 그래서 재부팅 전에 저장된
`expires_at`(큰 값)이 남아 있으면 "아주 먼 미래"로 보여 **리스가 영원히
만료되지 않습니다.** 이를 막기 위해 "지금 + 리스 길이"보다 먼 만료 시각은
시계 불연속으로 보고 만료 처리합니다.

사용법:
    from src.runtime.clock import monotonic, is_expired

    expires_at = monotonic() + lease_sec
    ...
    if is_expired(expires_at, lease_sec):
        reclaim()
"""

from __future__ import annotations

import time

#: 부동소수 오차와 짧은 지연을 흡수할 여유 (초)
CLOCK_SKEW_MARGIN = 1.0


def monotonic() -> float:
    """리스·타임아웃 측정용 시각.

    같은 호스트의 프로세스 간에 비교 가능하며 뒤로 가지 않습니다.
    """
    return time.monotonic()


def wall() -> float:
    """사람이 읽는 기록용 시각 (로그·타임스탬프).

    지속 시간 계산에는 쓰지 마세요.
    """
    return time.time()


def is_expired(expires_at: float, lease_sec: float, now: float | None = None) -> bool:
    """리스가 만료되었는가.

    Args:
        expires_at: `monotonic()` 기준 만료 시각
        lease_sec: 리스 길이. 시계 불연속 판정에 쓴다.
        now: 현재 시각 (기본 `monotonic()`)

    Returns:
        True — 만료됨(회수 가능).
        정상 만료뿐 아니라 **시계 불연속으로 판정 불가능한 경우**도 포함합니다.
        (재부팅으로 단조 시계가 리셋되면 옛 만료 시각이 먼 미래로 보이는데,
         그대로 두면 리스가 영원히 풀리지 않아 작업이 멈춥니다.)
    """
    current = monotonic() if now is None else now
    if expires_at < current:
        return True
    # "지금 + 리스 길이"보다 먼 만료 시각은 나올 수 없다 → 시계가 바뀌었다.
    return expires_at > current + lease_sec + CLOCK_SKEW_MARGIN


def elapsed_since(start: float, now: float | None = None) -> float:
    """경과 시간. 시계 불연속으로 음수가 되지 않도록 0 이하를 잘라낸다."""
    current = monotonic() if now is None else now
    return max(0.0, current - start)
