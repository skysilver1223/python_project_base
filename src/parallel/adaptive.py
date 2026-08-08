"""
적응형 병렬도 조절 (AIMD)

**고정 병렬도는 항상 틀립니다.** 너무 낮으면 자원이 놀고, 너무 높으면
상대 서버에 차단당하거나 메모리가 모자랍니다. 게다가 적정값은 시간대·
상대 상태·데이터 크기에 따라 계속 변합니다.

AIMD(가산 증가·승산 감소)로 수렴시킵니다. TCP 혼잡 제어와 같은 원리로,
"천천히 올리고 문제가 보이면 빠르게 내린다"가 핵심입니다.

    관측 창 에러율 > 임계        →  동시성 ÷ 2   (즉시 감속)
    에러 없는 창이 N회 연속      →  동시성 + 1   (완만 증가)
    가용 메모리 < 임계           →  동시성 - 1   (OOM 방어)
                                    하한 1, 상한 max_workers

429·타임아웃·연결 리셋을 감속 신호로 봅니다.

사용법:
    from src.parallel.adaptive import AdaptiveConcurrency

    ctl = AdaptiveConcurrency(initial=4, max_workers=16)

    for item in items:
        try:
            process(item)
            ctl.record_success()
        except RateLimited:
            ctl.record_error(throttled=True)     # 강한 감속 신호

        if ctl.should_adjust():
            new_n = ctl.adjust()                 # 워커 수 재조정
"""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass

from src.parallel.shape import available_memory_gb

logger = logging.getLogger(__name__)


@dataclass
class ConcurrencyChange:
    """조절 결과."""

    previous: int
    current: int
    reason: str

    @property
    def changed(self) -> bool:
        return self.previous != self.current

    def __str__(self) -> str:
        arrow = "↓" if self.current < self.previous else "↑"
        return f"{self.previous} {arrow} {self.current} ({self.reason})"


class AdaptiveConcurrency:
    """에러율과 메모리를 보고 동시성을 자동 조절한다.

    Args:
        initial: 시작 동시성
        max_workers: 상한
        min_workers: 하한
        window_sec: 관측 창 길이(초)
        error_rate_threshold: 이 비율을 넘으면 감속 (0~1)
        increase_after: 무사고 창이 이만큼 연속되면 증가
        min_samples: 창에 이만큼 표본이 있어야 판정
        memory_floor_gb: 가용 메모리가 이 아래면 감속. None 이면 확인 안 함.
    """

    def __init__(
        self,
        initial: int = 4,
        *,
        max_workers: int = 16,
        min_workers: int = 1,
        window_sec: float = 60.0,
        error_rate_threshold: float = 0.2,
        increase_after: int = 3,
        min_samples: int = 5,
        memory_floor_gb: float | None = None,
    ):
        if min_workers < 1:
            raise ValueError(f"min_workers 는 1 이상이어야 합니다: {min_workers}")
        if max_workers < min_workers:
            raise ValueError(
                f"max_workers({max_workers}) 가 min_workers({min_workers}) 보다 작습니다."
            )

        self.min_workers = min_workers
        self.max_workers = max_workers
        self.window_sec = window_sec
        self.error_rate_threshold = error_rate_threshold
        self.increase_after = increase_after
        self.min_samples = min_samples
        self.memory_floor_gb = memory_floor_gb

        self._current = max(min_workers, min(initial, max_workers))
        self._lock = threading.Lock()
        self._window_start = time.monotonic()
        self._successes = 0
        self._errors = 0
        self._throttles = 0
        self._clean_windows = 0
        self._history: list[ConcurrencyChange] = []

    # ── 관측 ────────────────────────────────────────────────────────
    @property
    def current(self) -> int:
        """현재 동시성."""
        return self._current

    def record_success(self, n: int = 1) -> None:
        with self._lock:
            self._successes += n

    def record_error(self, n: int = 1, throttled: bool = False) -> None:
        """실패를 기록한다.

        Args:
            throttled: 429/레이트리밋이면 True. 일반 오류보다 강한 신호로 본다.
        """
        with self._lock:
            self._errors += n
            if throttled:
                self._throttles += n

    def should_adjust(self) -> bool:
        """관측 창이 끝났는가."""
        return (time.monotonic() - self._window_start) >= self.window_sec

    # ── 조절 ────────────────────────────────────────────────────────
    def adjust(self, force: bool = False) -> ConcurrencyChange:
        """관측 결과로 동시성을 조절하고 창을 리셋한다."""
        with self._lock:
            if not force and (time.monotonic() - self._window_start) < self.window_sec:
                return ConcurrencyChange(self._current, self._current, "창 미완료")

            total = self._successes + self._errors
            error_rate = (self._errors / total) if total else 0.0
            previous = self._current
            reason = "유지"

            if self._throttles > 0:
                # 레이트리밋은 명확한 신호다 — 표본 수와 무관하게 즉시 감속한다.
                self._current = max(self.min_workers, self._current // 2)
                reason = f"레이트리밋 {self._throttles}회"
                self._clean_windows = 0
            elif total >= self.min_samples and error_rate > self.error_rate_threshold:
                self._current = max(self.min_workers, self._current // 2)
                reason = f"에러율 {error_rate:.0%}"
                self._clean_windows = 0
            elif self._low_memory():
                self._current = max(self.min_workers, self._current - 1)
                reason = "메모리 부족"
                self._clean_windows = 0
            elif total >= self.min_samples and self._errors == 0:
                self._clean_windows += 1
                if self._clean_windows >= self.increase_after:
                    self._current = min(self.max_workers, self._current + 1)
                    reason = f"무사고 {self._clean_windows}창"
                    self._clean_windows = 0
            else:
                self._clean_windows = 0

            change = ConcurrencyChange(previous, self._current, reason)
            self._reset_window()

        if change.changed:
            logger.info("동시성 조절: %s", change)
            self._history.append(change)
        return change

    def _low_memory(self) -> bool:
        if self.memory_floor_gb is None:
            return False
        available = available_memory_gb()
        return available is not None and available < self.memory_floor_gb

    def _reset_window(self) -> None:
        self._window_start = time.monotonic()
        self._successes = 0
        self._errors = 0
        self._throttles = 0

    # ── 조회 ────────────────────────────────────────────────────────
    def snapshot(self) -> dict:
        """현재 상태 (모니터링용)."""
        with self._lock:
            total = self._successes + self._errors
            return {
                "current": self._current,
                "min": self.min_workers,
                "max": self.max_workers,
                "window_successes": self._successes,
                "window_errors": self._errors,
                "window_throttles": self._throttles,
                "window_error_rate": round(self._errors / total, 3) if total else 0.0,
                "clean_windows": self._clean_windows,
                "adjustments": len(self._history),
            }

    def __repr__(self) -> str:
        return f"<AdaptiveConcurrency {self._current} [{self.min_workers}..{self.max_workers}]>"
