"""
샘플 태스크

베이스의 태스크 생명주기를 보여주는 예시입니다.
새 프로젝트에서는 `__template__.py` 를 복사해 시작하세요.

세 가지 실행 모드에서 모두 동작합니다:

    python -m src.cli run                       # daemon — 계속 반복
    python -m src.cli once --task sample_task   # oneshot — 1회 실행 후 종료
    # config 에서 mode: schedule + schedule: "*/5 * * * *" → 5분마다 실행
"""

from __future__ import annotations

import time

from src.tasks.base_task import BaseTask


class SampleTask(BaseTask):
    """주기적으로 로그를 남기는 샘플 태스크."""

    def setup(self) -> None:
        """1회 초기화. 실제 프로젝트에서는 DB 연결 등을 여기서 합니다."""
        self.interval = float(self.option("interval", 10))
        # oneshot 모드에서는 한 번만 돌고 끝나야 한다.
        self.iterations = int(self.option("iterations", 0))  # 0 = 무한
        self.logger.info(
            "초기화 완료 (interval=%.1fs, iterations=%s)",
            self.interval,
            self.iterations or "무한",
        )

    def task_start(self) -> None:
        """태스크 본체.

        중단 신호가 오면 `self.sleep()` 이 즉시 깨어나므로,
        `while` 조건과 반환값만 확인하면 안전하게 빠져나갑니다.
        """
        count = 0
        while not self.stopping:
            count += 1
            self._do_work(count)

            if self.iterations and count >= self.iterations:
                self.logger.info("지정된 %d회를 모두 실행했습니다.", self.iterations)
                break

            # time.sleep 대신 self.sleep — 종료 요청 시 기다리지 않고 깨어난다.
            if not self.sleep(self.interval):
                self.logger.info("대기 중 중단 신호를 받았습니다.")
                break

    def _do_work(self, count: int) -> None:
        """실제 로직. 예외는 프레임워크가 잡아 태스크 실패로 처리합니다."""
        self.logger.info("작업 실행 중... (count=%d)", count)

        # 진행 상태 보고 — 슈퍼바이저가 응답 없는 워커를 감지하는 근거가 된다.
        self.health.progress(done=count, stage="working")

        if self.shared_data:
            self.shared_data.put(
                f"{self.name}_status",
                {"count": count, "last_run": time.strftime("%Y-%m-%d %H:%M:%S")},
            )

    def teardown(self) -> None:
        """정리. 성공/실패/중단 어느 경우에도 호출됩니다."""
        self.logger.info("정리 완료")
