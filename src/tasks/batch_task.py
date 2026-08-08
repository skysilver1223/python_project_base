"""
배치 태스크 — 항목 리스트를 처리하는 작업의 표준형

수집기, ETL, 일괄 변환처럼 **"항목 목록을 가져와 하나씩 처리한다"**는
형태의 작업이라면 `BaseTask` 대신 이 클래스를 상속하세요.

두 메서드만 구현하면 나머지는 프레임워크가 처리합니다:

    def load_items(self) -> list       # 무엇을 처리할지
    def process(self, item) -> Any     # 하나를 어떻게 처리할지

**프레임워크가 제공하는 것**

| 기능 | 설명 |
|---|---|
| 재개 | 중단됐던 지점부터 이어서 (`checkpoint`) |
| 실패 원장 | 재시도 상한, 회복 불가 항목 영구 제외 (`ledger`) |
| 재시도 | 항목별 지수 백오프 (`RetryableError` 만) |
| 동시 처리 | `concurrency > 1` 이면 스레드 풀 |
| 진행률 | health 보고 → 슈퍼바이저가 멈춤을 감지 |
| 실행 요약 | 처리/실패/스킵/소요 → 로그 + JSON |
| 협조적 중단 | SIGTERM 시 진행 중 항목을 끝내고 상태를 남긴 뒤 종료 |
| 종료 코드 | 전부 실패 → 1, 일부 실패 → 3, 성공 → 0 |

**예외로 의사를 표현하세요**

    raise RetryableError("일시적 오류")   # 재시도한다
    raise PermanentFailure("삭제된 항목")  # 원장에 영구 실패로 남기고 넘어간다
    raise FatalError("인증 실패")         # 배치 전체를 중단한다

설정 (`options`):

    options:
      concurrency: 4          # 동시 처리 수 (기본 1 = 순차)
      retry_attempts: 3       # 항목별 시도 횟수
      retry_base_delay: 1.0
      max_failures: 0         # 이 수만큼 실패하면 중단 (0 = 끝까지)
      resume: true            # 체크포인트 재개 사용
      ledger: true            # 실패 원장 사용
      ledger_max_retries: 3
      item_timeout_sec: 0     # 항목별 결과 대기 상한 (0 = 없음)

사용법:
    from src.tasks.batch_task import BatchTask
    from src.core.errors import RetryableError, PermanentFailure

    class CollectorTask(BatchTask):
        def load_items(self):
            return self.api.list_ids()

        def process(self, item):
            resp = self.api.fetch(item)
            if resp.status == 503:
                raise RetryableError("일시적 장애")
            if resp.status == 404:
                raise PermanentFailure("존재하지 않음", item_id=item)
            self.save(resp.data)
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

from src.core.errors import FatalError, GracefulExit, PermanentFailure
from src.core.lifecycle import ExitCode
from src.runtime.checkpoint import Checkpoint
from src.runtime.ledger import FailureLedger
from src.runtime.metrics import RunMetrics
from src.runtime.pool import map_concurrent
from src.runtime.retry import retry_call
from src.tasks.base_task import BaseTask

logger = logging.getLogger(__name__)


class BatchTask(BaseTask):
    """항목 리스트를 처리하는 배치 태스크의 기반 클래스."""

    #: 실패 사유에 이 문자열이 있으면 회복 불가로 보고 영구 제외한다.
    #: 서브클래스에서 도메인에 맞게 덮어쓰세요.
    UNRECOVERABLE_MARKERS: Sequence[str] = ()

    # ──────────────────────────────────────────────────────────────────
    # 구현 지점
    # ──────────────────────────────────────────────────────────────────

    def load_items(self) -> Iterable[Any]:
        """처리할 항목 목록을 반환한다. **반드시 구현.**"""
        raise NotImplementedError("load_items() 를 구현하세요.")

    def process(self, item: Any) -> Any:
        """항목 하나를 처리한다. **반드시 구현.**

        - 성공하면 아무 값이나 반환 (체크포인트에 기록됨)
        - `RetryableError` → 재시도
        - `PermanentFailure` → 원장에 영구 실패로 기록하고 다음 항목
        - `FatalError` → 배치 전체 중단
        """
        raise NotImplementedError("process() 를 구현하세요.")

    def item_id(self, item: Any) -> Any:
        """항목의 고유 식별자. 기본은 항목 자신.

        항목이 dict 나 객체라면 여기서 안정적인 ID 를 뽑아 주세요.
        체크포인트와 원장이 이 값을 키로 씁니다.
        """
        if isinstance(item, dict):
            for field in ("id", "key", "name"):
                if field in item:
                    return item[field]
        return item

    def on_batch_start(self, items: list[Any]) -> None:
        """처리 시작 직전 훅 (필터링 후의 최종 목록을 받는다)."""

    def on_batch_end(self, metrics: RunMetrics) -> None:
        """처리 종료 후 훅 (요약을 남기기 전)."""

    # ──────────────────────────────────────────────────────────────────
    # 프레임워크
    # ──────────────────────────────────────────────────────────────────

    def _pre_setup(self) -> None:
        """setup() 보다 먼저 실행되어 옵션과 상태 저장소를 준비한다.

        서브클래스의 `setup()` 에서 `self.concurrency` 등을 읽을 수 있게
        하려면 이 순서여야 합니다.
        """
        self._init_runtime()

    def task_start(self) -> None:
        """배치 실행 흐름. 오버라이드하지 마세요."""
        with self.metrics.stage("load"):
            all_items = list(self.load_items())
        self.logger.info("항목 %d건을 불러왔습니다.", len(all_items))

        todo = self._filter_items(all_items)
        if not todo:
            self.logger.info("처리할 항목이 없습니다.")
            self._finish(all_items)
            return

        self.health.progress(done=0, total=len(todo), stage="processing")
        self.on_batch_start(todo)

        with self.metrics.stage("process"):
            if self.concurrency > 1:
                self._run_concurrent(todo)
            else:
                self._run_sequential(todo)

        self._finish(all_items)

    # ── 준비 ────────────────────────────────────────────────────────
    def _init_runtime(self) -> None:
        """옵션을 읽고 체크포인트·원장·메트릭을 준비한다."""
        self.concurrency = max(1, int(self.option("concurrency", 1)))
        self.retry_attempts = max(1, int(self.option("retry_attempts", 1)))
        self.retry_base_delay = float(self.option("retry_base_delay", 1.0))
        self.max_failures = int(self.option("max_failures", 0))
        self.item_timeout = float(self.option("item_timeout_sec", 0)) or None

        state_dir = Path(self._state_dir())
        run_id = self.option("run_id")

        self.checkpoint: Checkpoint | None = None
        if self.option("resume", True):
            self.checkpoint = Checkpoint(
                state_dir / f"{self._base_name()}.checkpoint.db", run_id=run_id
            )

        self.ledger: FailureLedger | None = None
        if self.option("ledger", True):
            self.ledger = FailureLedger(
                state_dir / f"{self._base_name()}.ledger.db",
                max_retries=int(self.option("ledger_max_retries", 3)),
                unrecoverable_markers=self.UNRECOVERABLE_MARKERS,
            )

        self.metrics = RunMetrics(
            self._base_name(), output_dir=state_dir / "metrics", run_id=run_id
        )
        self._fatal: BaseException | None = None

    def _base_name(self) -> str:
        """워커 인덱스를 뗀 이름 (`etl#2` → `etl`).

        같은 태스크의 워커들이 상태를 공유해야 하므로, 상태 파일 이름은
        워커별이 아니라 태스크별이어야 합니다.
        """
        return self.name.split("#", 1)[0]

    def _state_dir(self) -> str:
        from src.core.config import dig

        return str(dig(self.config, "paths.state", "./state"))

    def _filter_items(self, all_items: list[Any]) -> list[Any]:
        """이미 처리했거나 영구 실패한 항목을 제외한다."""
        todo = all_items
        before = len(todo)

        if self.checkpoint is not None:
            todo = [i for i in todo if not self.checkpoint.done(self.item_id(i))]
            done = before - len(todo)
            if done:
                self.logger.info("이미 처리된 %d건을 건너뜁니다 (재개).", done)
                self.metrics.skip("이미 처리됨", n=done)

        if self.ledger is not None:
            before = len(todo)
            todo = [i for i in todo if not self.ledger.should_skip(self.item_id(i))]
            excluded = before - len(todo)
            if excluded:
                self.logger.info("영구 실패로 마킹된 %d건을 제외합니다.", excluded)
                self.metrics.skip("영구 실패", n=excluded)

        # 워커 그룹이면 자기 몫만 가져간다 (같은 항목을 두 워커가 처리하지 않도록).
        if self.worker_count > 1:
            todo = [
                i
                for i in todo
                if _stable_shard(self.item_id(i), self.worker_count) == self.worker_index
            ]
            self.logger.info(
                "워커 %d/%d 몫: %d건",
                self.worker_index,
                self.worker_count,
                len(todo),
            )
        return todo

    # ── 실행 ────────────────────────────────────────────────────────
    def _run_sequential(self, todo: list[Any]) -> None:
        total = len(todo)
        for index, item in enumerate(todo, 1):
            if self.stopping:
                remaining = total - index + 1
                self.logger.info("중단 요청 — 남은 %d건은 다음 실행에서 이어집니다.", remaining)
                self.metrics.skip("중단", n=remaining)
                break
            self._process_one(item)
            self.health.progress(done=index, total=total)
            if self._should_abort():
                break

    def _run_concurrent(self, todo: list[Any]) -> None:
        total = len(todo)
        self.logger.info("동시 처리 시작 (워커 %d개)", self.concurrency)

        result = map_concurrent(
            self._process_and_record,
            todo,
            workers=self.concurrency,
            key=self.item_id,
            retry_attempts=self.retry_attempts,
            retry_base_delay=self.retry_base_delay,
            per_item_timeout=self.item_timeout,
            on_progress=lambda done, tot: self.health.progress(done=done, total=tot),
            stop=self.stop,
            stop_on_error=False,
        )

        if result.skipped:
            self.metrics.skip("중단", n=len(result.skipped))
        if result.stopped_early:
            self.logger.info(
                "중단으로 %d건을 처리하지 않았습니다 (다음 실행에서 이어집니다).",
                len(result.skipped),
            )
        _ = total

    def _process_and_record(self, item: Any) -> Any:
        """동시 처리 경로 — 재시도는 map_concurrent 가 담당한다."""
        item_key = self.item_id(item)
        try:
            value = self.process(item)
        except GracefulExit:
            raise
        except FatalError as e:
            self._fatal = e
            self.stop.request_stop(f"치명적 오류: {e}")
            raise
        except BaseException as e:
            self._record_failure(item_key, e)
            raise
        self._record_success(item_key, value)
        return value

    def _process_one(self, item: Any) -> None:
        """순차 처리 경로 — 재시도를 여기서 건다."""
        item_key = self.item_id(item)
        try:
            if self.retry_attempts > 1:
                value = retry_call(
                    self.process,
                    item,
                    attempts=self.retry_attempts,
                    base_delay=self.retry_base_delay,
                    sleep=self.stop.sleep,
                    on_retry=lambda *_: self.metrics.retry(),
                )
            else:
                value = self.process(item)
        except GracefulExit:
            raise
        except FatalError as e:
            self._fatal = e
            self.logger.error("치명적 오류로 배치를 중단합니다: %s", e)
            self.stop.request_stop(f"치명적 오류: {e}")
        except BaseException as e:  # noqa: BLE001 — 항목 실패가 배치를 죽이면 안 된다
            self._record_failure(item_key, e)
        else:
            self._record_success(item_key, value)

    def _record_success(self, item_key: Any, value: Any = None) -> None:
        if self.checkpoint is not None:
            self.checkpoint.mark(item_key)
        if self.ledger is not None:
            self.ledger.record_success(item_key)
        self.metrics.success()

    def _record_failure(self, item_key: Any, exc: BaseException) -> None:
        reason = f"{type(exc).__name__}: {exc}"
        if self.ledger is not None:
            self.ledger.record_failure(item_key, reason=str(exc), exc=exc)
        self.metrics.failure(reason=type(exc).__name__)
        if isinstance(exc, PermanentFailure):
            self.logger.warning("항목 %s 영구 실패: %s", item_key, exc)
        else:
            self.logger.error("항목 %s 실패: %s", item_key, reason)
        self.health.note(last_error=reason[:200])

    def _should_abort(self) -> bool:
        if self._fatal is not None:
            return True
        if self.max_failures and self.metrics.failed >= self.max_failures:
            self.logger.error("실패가 %d건에 도달해 배치를 중단합니다.", self.metrics.failed)
            return True
        return False

    # ── 마무리 ──────────────────────────────────────────────────────
    def _finish(self, all_items: list[Any]) -> None:
        self.metrics.set(loaded=len(all_items))
        self.on_batch_end(self.metrics)
        self.metrics.finish()

        completed = not self.stopping and self._fatal is None and self.metrics.failed == 0
        if completed and self.checkpoint is not None:
            # 전부 성공했을 때만 체크포인트를 비운다.
            # 중간에 멈췄다면 남겨야 다음 실행이 이어서 한다.
            self.checkpoint.finish()

        if self._fatal is not None:
            raise self._fatal

        if self.metrics.failed:
            if self.metrics.succeeded == 0:
                # 이번 실행에서 **시도한 항목이 전부** 실패했다 = 진전이 없었다.
                # (앞선 실행에서 성공해 스킵된 건이 있어도 마찬가지다.)
                # 조용히 넘어가면 파이프라인이 멈춘 사실을 아무도 모른다.
                raise RuntimeError(
                    f"시도한 항목이 모두 실패했습니다 "
                    f"(실패 {self.metrics.failed}건, 스킵 {self.metrics.skipped}건). "
                    f"로그와 실패 원장을 확인하세요."
                )
            # 부분 실패는 예외가 아니라 종료 코드로 알린다.
            self._exit_code = int(ExitCode.PARTIAL_FAILURE)

    def run(self) -> int:
        """부분 실패를 종료 코드에 반영한다."""
        self._exit_code = int(ExitCode.OK)
        code = super().run()
        if code == int(ExitCode.OK) and getattr(self, "_exit_code", 0):
            return self._exit_code
        return code

    def teardown(self) -> None:
        """상태 저장소를 정리한다."""
        for attr in ("checkpoint", "ledger"):
            obj = getattr(self, attr, None)
            if obj is not None:
                try:
                    obj.close()
                except Exception:
                    self.logger.debug("%s 정리 실패", attr, exc_info=True)


def _stable_shard(value: Any, count: int) -> int:
    """값을 안정적으로 0..count-1 로 사상한다.

    파이썬 `hash()` 는 프로세스마다 시드가 달라(문자열 해시 랜덤화) 쓸 수 없습니다.
    워커들이 **같은 분배 결과**를 봐야 하므로 결정적 해시를 씁니다.
    """
    import hashlib

    digest = hashlib.blake2b(str(value).encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big") % count
