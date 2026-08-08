"""
샘플 배치 태스크

`BatchTask` 의 동작을 보여주는 예시입니다 — 재개, 실패 원장, 재시도,
동시 처리, 진행률, 실행 요약이 어떻게 맞물리는지 확인할 수 있습니다.

실행:
    # 순차 처리
    python -m src.cli once --task sample_batch

    # 동시 처리 4워커
    python -m src.cli once --task sample_batch --set active_tasks.1.options.concurrency=4

    # 일부러 실패시켜 원장·종료 코드 확인 (exit=3)
    python -m src.cli once --task sample_batch --set active_tasks.1.options.fail_every=5

이 태스크는 `config.yaml` 에서 기본 비활성(`enabled: false`)입니다.
"""

from __future__ import annotations

import time
from collections.abc import Iterable
from typing import Any

from src.core.errors import PermanentFailure, RetryableError
from src.tasks.batch_task import BatchTask


class SampleBatchTask(BatchTask):
    """숫자 목록을 처리하는 시연용 배치 태스크."""

    #: 이 문자열이 실패 사유에 있으면 회복 불가로 보고 영구 제외한다.
    UNRECOVERABLE_MARKERS = ("삭제됨", "not found")

    def setup(self) -> None:
        self.count = int(self.option("count", 20))
        self.work_delay = float(self.option("work_delay", 0.01))
        # N번째마다 일시적 실패를 만든다 (0 = 실패 없음)
        self.fail_every = int(self.option("fail_every", 0))
        # N번째마다 회복 불가 실패를 만든다
        self.gone_every = int(self.option("gone_every", 0))
        self.logger.info(
            "배치 준비 (항목 %d개, 동시성 %d, 재시도 %d회)",
            self.count,
            self.concurrency,
            self.retry_attempts,
        )

    def load_items(self) -> Iterable[dict[str, Any]]:
        """처리할 항목 목록. 실제로는 DB 조회나 API 호출이 들어갑니다."""
        return [{"id": i, "payload": f"item-{i}"} for i in range(1, self.count + 1)]

    def item_id(self, item: dict[str, Any]) -> Any:
        """체크포인트·원장이 쓸 안정적인 식별자."""
        return item["id"]

    def process(self, item: dict[str, Any]) -> str:
        """항목 하나를 처리한다.

        예외 타입으로 프레임워크에 의사를 전달합니다:
            RetryableError   → 재시도한다
            PermanentFailure → 원장에 영구 실패로 남기고 넘어간다
        """
        n = item["id"]
        time.sleep(self.work_delay)

        if self.gone_every and n % self.gone_every == 0:
            raise PermanentFailure(f"항목 {n} 은(는) 삭제됨", item_id=n)

        if self.fail_every and n % self.fail_every == 0:
            raise RetryableError(f"항목 {n} 처리 중 일시적 오류")

        return f"processed-{n}"

    def on_batch_end(self, metrics) -> None:
        """요약을 남기기 전 호출됩니다. 후처리·알림 등에 씁니다."""
        if self.ledger is not None:
            summary = self.ledger.summary()
            if summary["total"]:
                self.logger.info(
                    "원장 상태: 영구 실패 %d건 / 재시도 대기 %d건",
                    summary["permanent"],
                    summary["retryable"],
                )

    @classmethod
    def add_arguments(cls, parser) -> None:
        """이 태스크 전용 CLI 인자 (코어는 도메인을 모릅니다)."""
        parser.add_argument(
            "--count", type=int, help="처리할 항목 수 (config 의 options.count 를 덮어씀)"
        )
