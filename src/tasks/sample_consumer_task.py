"""
샘플 컨슈머 태스크

`ConsumerTask` 의 동작을 보여주는 예시입니다 —
ack/nack, DLQ, 재시도 상한이 어떻게 맞물리는지 확인할 수 있습니다.

먼저 메시지를 넣고:

    python -c "
    from src.parallel.workqueue import WorkQueue
    q = WorkQueue('./state/events.db')
    q.enqueue_many([{'key': str(i), 'payload': {'n': i}} for i in range(20)])
    "

소비합니다 (Ctrl+C 로 종료):

    python -m src.cli run --mode consumer --task sample_consumer

한 번만 비우고 끝내려면 (cron 용):

    python -m src.cli once --task sample_consumer \\
      --set active_tasks.2.options.max_messages=20

이 태스크는 `config.yaml` 에서 기본 비활성입니다.
"""

from __future__ import annotations

from typing import Any

from src.core.errors import PermanentFailure, RetryableError
from src.parallel.workqueue import WorkItem
from src.tasks.consumer_task import ConsumerTask


class SampleConsumerTask(ConsumerTask):
    """숫자 메시지를 처리하는 시연용 컨슈머."""

    def setup(self) -> None:
        super().setup()  # 소스와 DLQ 를 연다 (반드시 호출)
        # N의 배수마다 일시적/영구 실패를 만든다 (0 = 실패 없음)
        self.fail_every = int(self.option("fail_every", 0))
        self.poison_every = int(self.option("poison_every", 0))

    def handle(self, message: WorkItem) -> Any:
        """메시지 하나를 처리한다.

        **멱등해야 합니다** — at-least-once 전달이므로 같은 메시지가
        두 번 올 수 있습니다.
        """
        payload = message.payload or {}
        n = int(payload.get("n", 0))

        if self.poison_every and n % self.poison_every == 0:
            # 회복 불가 — 되돌려도 계속 실패하므로 즉시 DLQ 로 보낸다.
            raise PermanentFailure(f"메시지 {n} 은(는) 처리할 수 없는 형식")

        if self.fail_every and n % self.fail_every == 0:
            # 일시적 — 되돌려 재시도한다. 상한을 넘으면 DLQ 로 간다.
            raise RetryableError(f"메시지 {n} 처리 중 일시적 오류")

        self.logger.info("메시지 처리: n=%d (시도 %d회차)", n, message.attempts)
        return n

    def on_dead_letter(self, message: WorkItem, reason: str) -> None:
        """DLQ 로 갈 때 호출됩니다. 실제로는 알림을 보내세요."""
        self.logger.warning("DLQ 격리: %s — %s", message.key, reason[:100])
