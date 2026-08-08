"""
워크로드 형태 판별과 워커 수 산정

무거운 작업이라고 다 같은 방식으로 나누면 안 됩니다.
형태에 따라 병렬 단위도, 상한을 정하는 요소도 다릅니다.

| 형태 | 병목 | 병렬 단위 | 상한 결정자 |
|---|---|---|---|
| CPU 바운드 | CPU·RAM | 프로세스 | `nproc`, 가용RAM ÷ 워커당 사용량 |
| I/O 바운드 | 네트워크·디스크 대기 | 스레드/async | 커넥션 풀, 상대 서버 허용치 |
| 쿼터 바운드 | 외부 일일·분당 상한 | — | **총 쿼터** |

**쿼터 바운드는 병렬화의 대상이 아닙니다.**

외부 API 에 일일 상한이 있다면 워커를 4배로 늘려도 하루 처리량은 늘지 않습니다.
늘어나는 것은 429 발생률과 키 소진 속도뿐입니다.
"느리니까 워커를 늘리자"가 가장 하기 쉬운 오판이므로,
설정 검증 단계에서 경고합니다.

**워커당 메모리를 반드시 고려하세요.**

CPU 코어 수만 보고 워커를 띄우면, 메모리를 많이 쓰는 워크로드(브라우저,
대용량 DataFrame)에서 스왑에 빠져 오히려 느려집니다.

사용법:
    from src.parallel.shape import WorkloadShape, suggest_workers

    n = suggest_workers(WorkloadShape.CPU_BOUND, max_workers=8, per_worker_mem_gb=1.5)
"""

from __future__ import annotations

import logging
import os
from enum import Enum

logger = logging.getLogger(__name__)


class WorkloadShape(str, Enum):
    """작업의 병목이 무엇인가."""

    CPU_BOUND = "cpu"
    IO_BOUND = "io"
    QUOTA_BOUND = "quota"

    @classmethod
    def parse(cls, value: str) -> WorkloadShape:
        try:
            return cls(str(value).strip().lower())
        except ValueError:
            valid = ", ".join(s.value for s in cls)
            raise ValueError(f"알 수 없는 워크로드 형태: {value!r} (가능: {valid})") from None


def cpu_count() -> int:
    """사용 가능한 CPU 수.

    컨테이너에서는 호스트 코어 수가 아니라 **이 프로세스에 허용된** 수를
    봐야 합니다. `os.sched_getaffinity` 가 그것을 알려줍니다.
    """
    try:
        return len(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        return os.cpu_count() or 1


def available_memory_gb() -> float | None:
    """가용 메모리(GB). 알 수 없으면 None.

    `MemAvailable` 은 캐시 회수 가능분을 포함한 실질 가용량입니다
    (`MemFree` 보다 정확합니다).
    """
    try:
        with open("/proc/meminfo", encoding="utf-8") as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) / (1024 * 1024)
    except (OSError, ValueError, IndexError):
        pass
    return None


def suggest_workers(
    shape: WorkloadShape,
    *,
    max_workers: int | None = None,
    per_worker_mem_gb: float | None = None,
    io_pool_size: int | None = None,
    warn: bool = True,
) -> int:
    """워크로드 형태에 맞는 워커 수를 산정한다.

    Args:
        shape: 워크로드 형태
        max_workers: 상한
        per_worker_mem_gb: 워커당 예상 메모리 (CPU 바운드에서 실질 상한)
        io_pool_size: I/O 바운드에서 커넥션 풀 크기
        warn: 쿼터 바운드일 때 경고 로그를 남길지

    Returns:
        권장 워커 수 (항상 1 이상)
    """
    if shape is WorkloadShape.QUOTA_BOUND:
        if warn and max_workers and max_workers > 1:
            logger.warning(
                "쿼터 바운드 작업은 병렬도를 올려도 처리량이 늘지 않습니다. "
                "늘어나는 것은 429 발생률과 키 소진 속도뿐입니다. "
                "워커를 늘리는 대신 쿼터를 늘리거나 실행을 분산하세요."
            )
        return 1

    if shape is WorkloadShape.IO_BOUND:
        # 네트워크 대기가 병목이므로 코어 수보다 많아도 된다.
        # 다만 커넥션 풀을 넘어서면 커넥션이 버려지고 재수립된다.
        suggested = io_pool_size or (cpu_count() * 4)
        return _clamp(suggested, max_workers)

    # CPU 바운드
    suggested = cpu_count()
    if per_worker_mem_gb and per_worker_mem_gb > 0:
        available = available_memory_gb()
        if available is not None:
            by_memory = max(1, int(available / per_worker_mem_gb))
            if by_memory < suggested:
                logger.info(
                    "메모리 기준으로 워커 수를 %d → %d 로 낮춥니다 (가용 %.1fGB, 워커당 %.1fGB)",
                    suggested,
                    by_memory,
                    available,
                    per_worker_mem_gb,
                )
            suggested = min(suggested, by_memory)
    return _clamp(suggested, max_workers)


def check_memory_budget(workers: int, per_worker_mem_gb: float | None) -> tuple[bool, str]:
    """워커 수 × 워커당 메모리가 가용 메모리를 넘는지 검사한다.

    Returns:
        `(문제없음, 메시지)`
    """
    if not per_worker_mem_gb or per_worker_mem_gb <= 0:
        return True, ""
    available = available_memory_gb()
    if available is None:
        return True, ""

    needed = workers * per_worker_mem_gb
    if needed > available:
        return False, (
            f"워커 {workers}개 × {per_worker_mem_gb}GB = {needed:.1f}GB 가 "
            f"가용 메모리 {available:.1f}GB 를 넘습니다. "
            f"스왑에 빠져 오히려 느려집니다. "
            f"workers 를 {max(1, int(available / per_worker_mem_gb))} 이하로 낮추세요."
        )
    return True, ""


def describe_host() -> str:
    """호스트 자원 요약 (기동 로그용)."""
    mem = available_memory_gb()
    mem_text = f"{mem:.1f}GB 가용" if mem is not None else "메모리 정보 없음"
    return f"CPU {cpu_count()}개, {mem_text}"


def _clamp(value: int, max_workers: int | None) -> int:
    value = max(1, value)
    if max_workers:
        value = min(value, max(1, max_workers))
    return value
