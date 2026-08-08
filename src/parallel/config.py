"""
병렬 설정 해석과 검증

`parallel.*` 설정을 읽어 검증된 객체로 만듭니다.

**모순 조합은 기동 전에 거부합니다.** 병렬 설정의 실수는 조용한 데이터
손실로 이어지므로, 돌려 보고 알게 되면 이미 늦습니다.

    workers > 1 + output.mode: single    → 에러 (결과 상호 삭제)
    shape: quota + workers > 1           → 경고 (처리량이 늘지 않음)
    workers × per_worker_mem_gb > 가용   → 에러 (스왑)
    strategy: shard + adaptive: true     → 경고 (정적 샤딩은 조절 불가)

설정 예:

    parallel:
      enabled: false            # ★ 기본값. 켜지 않으면 아무것도 달라지지 않는다
      strategy: queue           # none | shard | queue
      shape: cpu                # cpu | io | quota
      workers: auto             # auto | 정수
      max_workers: 8
      per_worker_mem_gb: 1.5
      queue:
        path: ./state/work.db
        lease_sec: 900
        max_attempts: 3
        batch_claim: 1
      isolate: [tmpdir, output, state]
      adaptive:
        enabled: true
        window_sec: 60
        error_rate_threshold: 0.2
      output:
        mode: shard_append      # shard_append | single
        reduce: true
        dedupe_key: null
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from src.parallel.shape import WorkloadShape, check_memory_budget, suggest_workers

logger = logging.getLogger(__name__)

STRATEGIES = ("none", "shard", "queue")
OUTPUT_MODES = ("shard_append", "single")


@dataclass
class QueueConfig:
    """작업 큐 설정."""

    path: str = "./state/work.db"
    lease_sec: float = 900.0
    max_attempts: int = 3
    batch_claim: int = 1


@dataclass
class AdaptiveConfig:
    """적응형 병렬도 설정."""

    enabled: bool = False
    window_sec: float = 60.0
    error_rate_threshold: float = 0.2
    increase_after: int = 3
    memory_floor_gb: float | None = None


@dataclass
class OutputConfig:
    """출력 설정."""

    mode: str = "shard_append"
    reduce: bool = True
    dedupe_key: str | None = None


@dataclass
class ParallelConfig:
    """검증된 병렬 설정."""

    enabled: bool = False
    strategy: str = "none"
    shape: WorkloadShape = WorkloadShape.CPU_BOUND
    workers: int = 1
    max_workers: int = 8
    per_worker_mem_gb: float | None = None
    isolate: list[str] = field(default_factory=lambda: ["tmpdir", "output", "state"])
    queue: QueueConfig = field(default_factory=QueueConfig)
    adaptive: AdaptiveConfig = field(default_factory=AdaptiveConfig)
    output: OutputConfig = field(default_factory=OutputConfig)

    @property
    def is_active(self) -> bool:
        """실제로 병렬 처리를 하는가."""
        return self.enabled and self.workers > 1

    def describe(self) -> str:
        if not self.enabled:
            return "병렬 처리 비활성"
        return (
            f"병렬 처리: strategy={self.strategy} shape={self.shape.value} "
            f"workers={self.workers} output={self.output.mode}"
        )


def load_parallel_config(
    config: Mapping[str, Any],
    *,
    overrides: Mapping[str, Any] | None = None,
) -> ParallelConfig:
    """설정에서 병렬 구성을 읽는다.

    Args:
        config: 전체 설정 (또는 `parallel` 하위만)
        overrides: 태스크 options 등의 덮어쓰기 값

    Raises:
        ValueError: 값이 잘못된 경우
    """
    from src.core.config import dig

    raw = config.get("parallel") if "parallel" in config else config
    raw = dict(raw or {})
    if overrides:
        raw.update({k: v for k, v in overrides.items() if v is not None})

    enabled = bool(raw.get("enabled", False))
    strategy = str(raw.get("strategy", "queue" if enabled else "none")).lower()
    if strategy not in STRATEGIES:
        raise ValueError(
            f"parallel.strategy 가 올바르지 않습니다: {strategy!r} (가능: {', '.join(STRATEGIES)})"
        )

    shape = WorkloadShape.parse(raw.get("shape", "cpu"))
    max_workers = int(raw.get("max_workers", 8))
    per_worker_mem_gb = raw.get("per_worker_mem_gb")
    per_worker_mem_gb = float(per_worker_mem_gb) if per_worker_mem_gb else None

    workers_raw = raw.get("workers", "auto")
    if isinstance(workers_raw, str) and workers_raw.strip().lower() == "auto":
        workers = suggest_workers(
            shape, max_workers=max_workers, per_worker_mem_gb=per_worker_mem_gb
        )
    else:
        workers = max(1, int(workers_raw))

    if not enabled:
        workers = 1

    queue_raw = dict(raw.get("queue") or {})
    queue = QueueConfig(
        path=str(queue_raw.get("path", dig(config, "paths.state", "./state") + "/work.db")),
        lease_sec=float(queue_raw.get("lease_sec", 900)),
        max_attempts=int(queue_raw.get("max_attempts", 3)),
        batch_claim=max(1, int(queue_raw.get("batch_claim", 1))),
    )

    adaptive_raw = dict(raw.get("adaptive") or {})
    adaptive = AdaptiveConfig(
        enabled=bool(adaptive_raw.get("enabled", False)),
        window_sec=float(adaptive_raw.get("window_sec", 60)),
        error_rate_threshold=float(adaptive_raw.get("error_rate_threshold", 0.2)),
        increase_after=int(adaptive_raw.get("increase_after", 3)),
        memory_floor_gb=(
            float(adaptive_raw["memory_floor_gb"]) if adaptive_raw.get("memory_floor_gb") else None
        ),
    )

    output_raw = dict(raw.get("output") or {})
    output_mode = str(output_raw.get("mode", "shard_append")).lower()
    if output_mode not in OUTPUT_MODES:
        raise ValueError(
            f"parallel.output.mode 가 올바르지 않습니다: {output_mode!r} "
            f"(가능: {', '.join(OUTPUT_MODES)})"
        )
    output = OutputConfig(
        mode=output_mode,
        reduce=bool(output_raw.get("reduce", True)),
        dedupe_key=output_raw.get("dedupe_key"),
    )

    return ParallelConfig(
        enabled=enabled,
        strategy=strategy,
        shape=shape,
        workers=workers,
        max_workers=max_workers,
        per_worker_mem_gb=per_worker_mem_gb,
        isolate=list(raw.get("isolate") or ["tmpdir", "output", "state"]),
        queue=queue,
        adaptive=adaptive,
        output=output,
    )


def validate_parallel(config: Mapping[str, Any]) -> list[tuple[str, str]]:
    """병렬 설정의 모순을 찾는다.

    Returns:
        `[("error"|"warning", 메시지), ...]`
    """
    problems: list[tuple[str, str]] = []

    raw = config.get("parallel")
    if not raw:
        return problems

    try:
        parallel = load_parallel_config(config)
    except ValueError as e:
        return [("error", str(e))]

    if not parallel.enabled:
        return problems

    # 워커 여러 개 + 단일 출력 = 결과 상호 삭제
    if parallel.workers > 1 and parallel.output.mode == "single":
        problems.append(
            (
                "error",
                "parallel.workers > 1 인데 output.mode 가 'single' 입니다. "
                "각 워커가 전체 결과 파일을 덮어써 서로를 지웁니다. "
                "'shard_append' 를 쓰세요.",
            )
        )

    # 쿼터 바운드는 병렬화해도 처리량이 늘지 않는다
    if parallel.shape is WorkloadShape.QUOTA_BOUND and parallel.workers > 1:
        problems.append(
            (
                "warning",
                "shape 가 'quota' 인데 workers > 1 입니다. "
                "쿼터 바운드 작업은 병렬도를 올려도 처리량이 늘지 않고 "
                "429 발생률과 키 소진 속도만 올라갑니다.",
            )
        )

    # 메모리 예산 초과
    ok, message = check_memory_budget(parallel.workers, parallel.per_worker_mem_gb)
    if not ok:
        problems.append(("error", message))

    if parallel.workers > parallel.max_workers:
        problems.append(
            (
                "error",
                f"parallel.workers({parallel.workers}) 가 "
                f"max_workers({parallel.max_workers}) 를 넘습니다.",
            )
        )

    # 정적 샤딩은 실행 중 병렬도를 바꿀 수 없다
    if parallel.strategy == "shard" and parallel.adaptive.enabled:
        problems.append(
            (
                "warning",
                "strategy 가 'shard' 인데 adaptive 가 켜져 있습니다. "
                "정적 샤딩은 실행 중 분배를 바꿀 수 없어 적응 제어가 동작하지 않습니다. "
                "'queue' 를 쓰세요.",
            )
        )

    # 리스가 너무 짧으면 처리 중인 항목을 다른 워커가 가져가 중복 처리된다
    if parallel.strategy == "queue" and parallel.queue.lease_sec < 30:
        problems.append(
            (
                "warning",
                f"queue.lease_sec 이 {parallel.queue.lease_sec}초로 짧습니다. "
                "항목 하나의 최대 처리 시간보다 짧으면 아직 처리 중인 항목을 "
                "다른 워커가 회수해 중복 처리됩니다.",
            )
        )

    if parallel.strategy == "none" and parallel.workers > 1:
        problems.append(
            (
                "error",
                "parallel.strategy 가 'none' 인데 workers > 1 입니다. "
                "분배 수단이 없어 모든 워커가 같은 항목을 처리합니다.",
            )
        )

    return problems
