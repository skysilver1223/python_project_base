"""
테스트용 태스크 모음

통합 테스트가 `config.active_tasks` 로 로드해 쓰는 태스크들입니다.
워커 프로세스에서 임포트되어야 하므로 **모듈 최상위에** 정의합니다
(중첩 클래스는 pickle/spawn 에서 임포트할 수 없습니다).
"""

from __future__ import annotations

import time

from src.core.errors import FatalError, PermanentFailure, RetryableError
from src.tasks.base_task import BaseTask
from src.tasks.batch_task import BatchTask


class OkTask(BaseTask):
    """즉시 성공하고 끝난다."""

    def task_start(self) -> None:
        self.logger.info("정상 실행")


class FailTask(BaseTask):
    """예외를 던지고 끝난다."""

    def task_start(self) -> None:
        raise RuntimeError("의도된 실패")


class ConfigErrorTask(BaseTask):
    """설정 오류로 실패한다 (종료 코드 2 확인용)."""

    def task_start(self) -> None:
        from src.core.errors import ConfigError

        raise ConfigError("의도된 설정 오류")


class LifecycleTask(BaseTask):
    """생명주기 훅 호출 순서를 파일에 기록한다."""

    def _record(self, event: str) -> None:
        path = self.option("trace_path")
        if path:
            with open(path, "a", encoding="utf-8") as f:
                f.write(event + "\n")

    def setup(self) -> None:
        self._record("setup")

    def task_start(self) -> None:
        self._record("task_start")
        if self.option("raise_error"):
            raise RuntimeError("의도된 실패")

    def on_error(self, exc: BaseException) -> None:
        self._record("on_error")

    def teardown(self) -> None:
        self._record("teardown")


class SlowWriterTask(BaseTask):
    """중단 신호를 받아도 쓰기를 완결한다 (graceful shutdown 무결성 확인용).

    한 줄을 '시작 → 대기 → 완료' 로 나눠 쓰므로, 중간에 강제로 끊기면
    파일에 미완성 줄이 남습니다. 협조적 중단이 동작하면 항상 완성된 줄만 남습니다.
    """

    def task_start(self) -> None:
        path = self.option("out_path")
        n = 0
        while not self.stopping:
            n += 1
            with open(path, "a", encoding="utf-8") as f:
                f.write(f"BEGIN-{n} ")
                time.sleep(0.05)  # 이 구간에 SIGTERM 이 오는 것을 노린다
                f.write(f"END-{n}\n")
            self.health.beat()
            if not self.sleep(0.05):
                break


class HangTask(BaseTask):
    """heartbeat 를 몇 번 보낸 뒤 멈춘다 (stale 감지 확인용)."""

    def task_start(self) -> None:
        beats = int(self.option("beats", 2))
        for _ in range(beats):
            self.health.beat(force=True)
            time.sleep(0.2)
        # 이후로는 heartbeat 없이 살아만 있는다 = hang 상태
        while not self.stopping:
            time.sleep(0.2)


class CrashLoopTask(BaseTask):
    """즉시 크래시한다 (재시작 백오프 확인용)."""

    def task_start(self) -> None:
        path = self.option("count_path")
        if path:
            with open(path, "a", encoding="utf-8") as f:
                f.write(f"{time.time()}\n")
        raise RuntimeError("의도된 크래시")


class CountingBatchTask(BatchTask):
    """N개 항목을 처리하며, 지정한 항목만 실패시킨다."""

    UNRECOVERABLE_MARKERS = ("gone",)

    def setup(self) -> None:
        self.count = int(self.option("count", 10))
        self.fail_ids = set(self.option("fail_ids") or [])
        self.gone_ids = set(self.option("gone_ids") or [])
        self.out_path = self.option("out_path")

    def load_items(self):
        return [{"id": i} for i in range(1, self.count + 1)]

    def process(self, item):
        n = item["id"]
        if n in self.gone_ids:
            raise PermanentFailure(f"item {n} is gone", item_id=n)
        if n in self.fail_ids:
            raise RetryableError(f"item {n} temporary failure")
        if self.out_path:
            # 워커별 파일에 append — 여러 워커가 서로를 덮어쓰지 않는다.
            with open(f"{self.out_path}.{self.worker_index}", "a", encoding="utf-8") as f:
                f.write(f"{n}\n")
        return n


class FatalBatchTask(BatchTask):
    """세 번째 항목에서 배치 전체를 중단시킨다."""

    def load_items(self):
        return list(range(1, 11))

    def process(self, item):
        if item == 3:
            raise FatalError("인증 실패 — 계속해도 소용없음")
        return item
