"""
실행 메트릭 — 무슨 일이 있었는지 남긴다

배치 작업이 "끝났다"는 것만으로는 부족합니다. 몇 건을 처리했고, 몇 건이
실패했고, 왜 실패했고, 어디에 시간을 썼는지가 남아야 문제를 조기에 발견합니다.

`RunMetrics` 는 실행 요약을 로그와 JSON 양쪽에 남깁니다.
JSON 은 모니터링 도구가 읽고, 로그는 사람이 읽습니다.

사용법:
    from src.runtime.metrics import RunMetrics

    metrics = RunMetrics("collector", output_dir="./state/metrics")

    with metrics.stage("fetch"):
        items = fetch_all()

    for item in items:
        try:
            process(item)
            metrics.success()
        except SkipThis:
            metrics.skip("이미 처리됨")
        except Exception as e:
            metrics.failure(reason=type(e).__name__)

    metrics.finish()      # 로그 요약 + JSON 기록
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

from src.utils.atomic_io import write_json_atomic

logger = logging.getLogger(__name__)

PathLike = str | Path


class RunMetrics:
    """한 번의 실행에 대한 집계.

    Args:
        name: 실행 이름 (보통 태스크 이름)
        output_dir: 요약 JSON 을 남길 디렉토리. None 이면 로그만 남깁니다.
        run_id: 실행 식별자. None 이면 타임스탬프로 만듭니다.
        keep: 보관할 요약 파일 수 (오래된 것부터 삭제). 0 이면 삭제하지 않음.
    """

    def __init__(
        self,
        name: str,
        output_dir: PathLike | None = None,
        run_id: str | None = None,
        keep: int = 30,
    ):
        self.name = name
        self.run_id = run_id or datetime.now().strftime("%Y%m%d-%H%M%S")
        self.output_dir = Path(output_dir) if output_dir else None
        self.keep = keep

        self.started_at = time.time()
        self.finished_at: float | None = None
        self.processed = 0
        self.succeeded = 0
        self.failed = 0
        self.skipped = 0
        self.retried = 0
        self.failure_reasons: dict[str, int] = {}
        self.skip_reasons: dict[str, int] = {}
        self.stages: dict[str, float] = {}
        self.extra: dict[str, Any] = {}
        self._stage_starts: dict[str, float] = {}

    # ── 집계 ────────────────────────────────────────────────────────
    def success(self, n: int = 1) -> None:
        self.processed += n
        self.succeeded += n

    def failure(self, reason: str = "미상", n: int = 1) -> None:
        self.processed += n
        self.failed += n
        key = str(reason)[:80]
        self.failure_reasons[key] = self.failure_reasons.get(key, 0) + n

    def skip(self, reason: str = "미상", n: int = 1) -> None:
        self.skipped += n
        key = str(reason)[:80]
        self.skip_reasons[key] = self.skip_reasons.get(key, 0) + n

    def retry(self, n: int = 1) -> None:
        self.retried += n

    def set(self, **fields: Any) -> None:
        """임의 필드를 요약에 추가한다."""
        self.extra.update(fields)

    # ── 구간 측정 ────────────────────────────────────────────────────
    @contextmanager
    def stage(self, name: str) -> Iterator[RunMetrics]:
        """구간 소요 시간을 측정한다.

        with metrics.stage("fetch"):
            ...
        """
        start = time.time()
        try:
            yield self
        finally:
            self.stages[name] = round(self.stages.get(name, 0.0) + (time.time() - start), 3)

    def start_stage(self, name: str) -> None:
        """컨텍스트 매니저를 쓸 수 없을 때의 수동 시작."""
        self._stage_starts[name] = time.time()

    def end_stage(self, name: str) -> None:
        """수동 종료."""
        start = self._stage_starts.pop(name, None)
        if start is not None:
            self.stages[name] = round(self.stages.get(name, 0.0) + (time.time() - start), 3)

    # ── 결과 ────────────────────────────────────────────────────────
    @property
    def duration(self) -> float:
        end = self.finished_at or time.time()
        return end - self.started_at

    @property
    def success_rate(self) -> float | None:
        if not self.processed:
            return None
        return round(self.succeeded / self.processed * 100, 1)

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "name": self.name,
            "run_id": self.run_id,
            "started_at": datetime.fromtimestamp(self.started_at).isoformat(timespec="seconds"),
            "duration_sec": round(self.duration, 2),
            "processed": self.processed,
            "succeeded": self.succeeded,
            "failed": self.failed,
            "skipped": self.skipped,
            "retried": self.retried,
            "success_rate": self.success_rate,
        }
        if self.failure_reasons:
            data["failure_reasons"] = dict(
                sorted(self.failure_reasons.items(), key=lambda kv: kv[1], reverse=True)
            )
        if self.skip_reasons:
            data["skip_reasons"] = dict(
                sorted(self.skip_reasons.items(), key=lambda kv: kv[1], reverse=True)
            )
        if self.stages:
            data["stages"] = self.stages
        if self.extra:
            data["extra"] = self.extra
        return data

    def finish(self, log: bool = True) -> dict[str, Any]:
        """실행을 마감하고 요약을 남긴다."""
        self.finished_at = time.time()
        data = self.to_dict()

        if log:
            self.log_summary()
        if self.output_dir:
            self._write(data)
        return data

    def log_summary(self) -> None:
        """사람이 읽는 요약을 로그로 남긴다."""
        logger.info("─" * 58)
        logger.info("실행 요약: %s (%s)", self.name, self.run_id)
        logger.info(
            "  처리 %d건 — 성공 %d / 실패 %d / 스킵 %d%s",
            self.processed,
            self.succeeded,
            self.failed,
            self.skipped,
            f" / 재시도 {self.retried}" if self.retried else "",
        )
        if self.success_rate is not None:
            logger.info("  성공률 %.1f%%", self.success_rate)
        logger.info("  소요 %.1f초", self.duration)

        if self.stages:
            parts = ", ".join(f"{k} {v:.1f}s" for k, v in self.stages.items())
            logger.info("  구간별: %s", parts)

        if self.failure_reasons:
            logger.warning("  실패 사유:")
            for reason, count in sorted(
                self.failure_reasons.items(), key=lambda kv: kv[1], reverse=True
            )[:5]:
                logger.warning("    %4d회  %s", count, reason)
        if self.skip_reasons:
            for reason, count in sorted(
                self.skip_reasons.items(), key=lambda kv: kv[1], reverse=True
            )[:3]:
                logger.info("  스킵 %d회: %s", count, reason)
        logger.info("─" * 58)

    def _write(self, data: dict[str, Any]) -> None:
        try:
            out_dir = Path(self.output_dir)
            path = out_dir / f"{self.name}-{self.run_id}.json"
            write_json_atomic(path, data)
            # 최신 실행을 가리키는 고정 이름 파일도 남긴다 (모니터링이 읽기 쉽게).
            write_json_atomic(out_dir / f"{self.name}-latest.json", data)
            self._prune(out_dir)
        except Exception:
            # 메트릭 기록 실패가 작업 결과를 바꾸면 안 된다.
            logger.warning("실행 요약 기록에 실패했습니다.", exc_info=True)

    def _prune(self, out_dir: Path) -> None:
        if not self.keep:
            return
        files = sorted(
            (p for p in out_dir.glob(f"{self.name}-*.json") if "latest" not in p.name),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )
        for stale in files[self.keep :]:
            try:
                stale.unlink()
            except OSError:
                pass

    def __enter__(self) -> RunMetrics:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        if exc_type is not None:
            self.set(error=f"{exc_type.__name__}: {exc_val}")
        self.finish()
        return False

    def __repr__(self) -> str:
        return (
            f"<RunMetrics {self.name} processed={self.processed} "
            f"failed={self.failed} {self.duration:.1f}s>"
        )
