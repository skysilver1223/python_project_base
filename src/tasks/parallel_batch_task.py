"""
병렬 배치 태스크 — produce / process / reduce

`BatchTask` 를 여러 프로세스로 확장한 것입니다.
**태스크 코드는 병렬 여부를 몰라도 됩니다** — 설정만 바꾸면 동작이 바뀝니다.

    parallel:
      enabled: false      # ← 이 상태면 BatchTask 와 동일하게 동작한다

**구조**

    produce()          리더 1회 — 작업 항목을 큐에 적재 (멱등)
      ↓
    process(item)      워커 N개 병렬 — 항목 하나 처리
      ↓
    reduce(shards)     리더 1회 — 샤드 산출물 병합

**출력 규약**

각 워커는 **자기 샤드 파일에 append 만** 합니다.

    out/result-shard-00.jsonl
    out/result-shard-01.jsonl
    out/result.jsonl                ← reduce 에서 병합

서로의 파일을 건드리지 않으므로 락이 필요 없고, 중간에 죽어도
이미 쓴 결과는 남습니다. 전체 파일을 덮어쓰면 워커들이 서로를 지웁니다.

**분배 전략**

| strategy | 동작 | 언제 |
|---|---|---|
| `shard` | 안정 해시로 N등분 | 작업량이 고른 경우. 조정 비용 0 |
| `queue` | SQLite lease 큐 | 작업량 편차가 큰 경우. 크래시 안전 |

사용법:
    from src.tasks.parallel_batch_task import ParallelBatchTask

    class CrawlTask(ParallelBatchTask):
        def load_items(self):
            return [{"id": i, "url": f"..."} for i in range(10000)]

        def process(self, item):
            return {"id": item["id"], "data": fetch(item["url"])}

        # 반환값은 자동으로 샤드 파일에 기록되고 reduce 에서 병합된다
"""

from __future__ import annotations

import logging
import os
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from src.core.errors import FatalError, GracefulExit, PermanentFailure
from src.parallel.config import ParallelConfig, load_parallel_config
from src.parallel.resources import WorkerResources
from src.parallel.shard import ShardSpec, report_balance
from src.parallel.sink import ShardSink, merge_shards, shard_counts
from src.parallel.workqueue import WorkQueue
from src.runtime.retry import retry_call
from src.tasks.batch_task import BatchTask

logger = logging.getLogger(__name__)


class ParallelBatchTask(BatchTask):
    """항목 리스트를 여러 프로세스로 나눠 처리하는 태스크."""

    # ──────────────────────────────────────────────────────────────────
    # 구현 지점 (BatchTask 와 동일 + reduce)
    # ──────────────────────────────────────────────────────────────────

    def produce(self) -> Iterable[Any]:
        """작업 항목 목록을 만든다. 기본은 `load_items()` 를 쓴다.

        큐 전략에서는 **리더가 1회만** 호출합니다 (멱등해야 합니다).
        """
        return self.load_items()

    def reduce(self, output_path: Path, shard_files: list[Path]) -> None:
        """모든 워커가 끝난 뒤 리더가 1회 호출한다.

        기본 구현은 샤드를 병합합니다. 후처리가 필요하면 오버라이드하세요.
        """
        merge_shards(
            output_path,
            dedupe_key=self.parallel.output.dedupe_key,
            cleanup=bool(self.option("cleanup_shards", False)),
        )

    def should_write_output(self, item: Any, result: Any) -> bool:
        """이 결과를 샤드 파일에 기록할지. 기본은 None 이 아니면 기록."""
        return result is not None

    # ──────────────────────────────────────────────────────────────────
    # 프레임워크
    # ──────────────────────────────────────────────────────────────────

    def _pre_setup(self) -> None:
        super()._pre_setup()
        self.parallel: ParallelConfig = self._load_parallel_config()
        self.resources: WorkerResources | None = None
        self.sink: ShardSink | None = None
        self.queue: WorkQueue | None = None
        self._output_base: Path | None = None

        if self.parallel.enabled:
            self._setup_parallel()

    def _load_parallel_config(self) -> ParallelConfig:
        """전역 `parallel` 설정에 태스크 options 를 덮어쓴다."""
        overrides: dict[str, Any] = {}
        for key in ("enabled", "strategy", "shape", "workers", "max_workers"):
            value = self.options.get(f"parallel_{key}")
            if value is not None:
                overrides[key] = value

        # 워커 그룹으로 떠 있으면 replicas 가 곧 워커 수다.
        if self.worker_count > 1:
            overrides.setdefault("enabled", True)
            overrides["workers"] = self.worker_count

        return load_parallel_config(self.config, overrides=overrides)

    def _setup_parallel(self) -> None:
        """워커 자원·출력 싱크·작업 큐를 준비한다."""
        state_dir = Path(self._state_dir())

        self.resources = WorkerResources(
            index=self.worker_index,
            root=state_dir,
            name=self._base_name(),
            isolate=self.parallel.isolate,
        )
        self.resources.apply_env()

        output = self.option("output_path")
        if output:
            self._output_base = Path(output)
            if self.parallel.output.mode == "shard_append":
                self.sink = ShardSink(self._output_base, shard_index=self.worker_index)

        if self.parallel.strategy == "queue":
            self.queue = WorkQueue(
                self.parallel.queue.path,
                lease_sec=self.parallel.queue.lease_sec,
                max_attempts=self.parallel.queue.max_attempts,
                run_id=self.option("run_id"),
            )

        self.logger.info("%s | %s", self.parallel.describe(), self.resources.describe())

    def task_start(self) -> None:
        """분배 전략에 따라 실행 흐름을 고른다."""
        if not self.parallel.enabled:
            # 병렬 비활성 — BatchTask 와 완전히 동일하게 동작한다.
            super().task_start()
            return

        if self.parallel.strategy == "queue":
            self._run_queue_mode()
        else:
            self._run_shard_mode()

    # ── 샤드 전략 ────────────────────────────────────────────────────
    def _run_shard_mode(self) -> None:
        """정적 샤딩 — 각 워커가 안정 해시로 자기 몫만 처리한다."""
        with self.metrics.stage("load"):
            all_items = list(self.produce())

        spec = ShardSpec(index=self.worker_index, count=max(1, self.worker_count))
        if self.worker_index == 0 and spec.count > 1:
            self.logger.info("샤드 분배: %s", report_balance(all_items, spec.count, self.item_id))

        mine = spec.select(all_items, key=self.item_id)
        self.logger.info("항목 %d건 중 내 몫 %d건 (샤드 %s)", len(all_items), len(mine), spec)

        todo = self._filter_items_no_shard(mine)
        if not todo:
            self.logger.info("처리할 항목이 없습니다.")
            self._finish_parallel(all_items)
            return

        self.health.progress(done=0, total=len(todo), stage="processing")
        self.on_batch_start(todo)
        with self.metrics.stage("process"):
            self._process_list(todo)
        self._finish_parallel(all_items)

    def _filter_items_no_shard(self, items: list[Any]) -> list[Any]:
        """체크포인트·원장 필터만 적용한다 (샤딩은 이미 끝났다)."""
        saved_count, self.worker_count = self.worker_count, 1
        try:
            return self._filter_items(items)
        finally:
            self.worker_count = saved_count

    # ── 큐 전략 ──────────────────────────────────────────────────────
    def _run_queue_mode(self) -> None:
        """동적 큐 — 먼저 끝난 워커가 다음 항목을 가져간다."""
        assert self.queue is not None

        # 리더(워커 0)만 적재한다. enqueue 는 멱등이라 중복 실행돼도 안전하다.
        if self.worker_index == 0:
            with self.metrics.stage("produce"):
                items = list(self.produce())
                added = self.queue.enqueue_many(
                    [{"key": str(self.item_id(i)), "payload": i} for i in items]
                )
            self.logger.info("작업 큐 준비 완료 (신규 %d건)", added)

        stats = self.queue.stats()
        self.health.progress(done=stats["done"], total=stats["total"], stage="processing")

        owner = f"{self._base_name()}#{self.worker_index}:{os.getpid()}"
        processed = 0

        with self.metrics.stage("process"):
            while not self.stopping:
                work = self.queue.claim(owner=owner)
                if work is None:
                    break

                try:
                    result = self._process_with_retry(work.payload)
                except GracefulExit:
                    self.queue.release(work)
                    raise
                except FatalError as e:
                    self.queue.fail(work, reason=str(e), permanent=True)
                    self._fatal = e
                    self.logger.error("치명적 오류로 배치를 중단합니다: %s", e)
                    self.stop.request_stop(f"치명적 오류: {e}")
                    break
                except PermanentFailure as e:
                    self.queue.fail(work, reason=str(e), permanent=True)
                    self._record_failure(work.key, e)
                except BaseException as e:  # noqa: BLE001
                    self.queue.fail(work, reason=str(e))
                    self._record_failure(work.key, e)
                else:
                    self.queue.complete(work)
                    self._write_result(work.payload, result)
                    self._record_success(work.key, result)

                processed += 1
                if processed % 10 == 0:
                    stats = self.queue.stats()
                    self.health.progress(done=stats["done"], total=stats["total"])

        remaining = self.queue.remaining()
        if remaining and self.stopping:
            self.logger.info("중단 — 남은 %d건은 다음 실행에서 이어집니다.", remaining)
            self.metrics.skip("중단", n=remaining)

        self._finish_parallel([])

    # ── 공통 처리 ────────────────────────────────────────────────────
    def _process_list(self, todo: list[Any]) -> None:
        total = len(todo)
        for index, item in enumerate(todo, 1):
            if self.stopping:
                self.metrics.skip("중단", n=total - index + 1)
                break
            item_key = self.item_id(item)
            try:
                result = self._process_with_retry(item)
            except GracefulExit:
                raise
            except FatalError as e:
                self._fatal = e
                self.logger.error("치명적 오류로 배치를 중단합니다: %s", e)
                self.stop.request_stop(f"치명적 오류: {e}")
                break
            except BaseException as e:  # noqa: BLE001
                self._record_failure(item_key, e)
            else:
                self._write_result(item, result)
                self._record_success(item_key, result)
            self.health.progress(done=index, total=total)
            if self._should_abort():
                break

    def _process_with_retry(self, item: Any) -> Any:
        if self.retry_attempts > 1:
            return retry_call(
                self.process,
                item,
                attempts=self.retry_attempts,
                base_delay=self.retry_base_delay,
                sleep=self.stop.sleep,
                on_retry=lambda *_: self.metrics.retry(),
            )
        return self.process(item)

    def _write_result(self, item: Any, result: Any) -> None:
        """결과를 워커 자기 샤드 파일에 기록한다."""
        if self.sink is None or not self.should_write_output(item, result):
            return
        self.sink.write(result)

    # ── 마무리 ──────────────────────────────────────────────────────
    def _finish_parallel(self, all_items: list[Any]) -> None:
        if self.sink is not None:
            self.sink.close()
            self.metrics.set(shard_records=self.sink.count)

        self._finish(all_items)

        # 리더만 병합한다. 다른 워커가 아직 쓰고 있으면 병합이 불완전해지므로,
        # 워커 그룹 실행에서는 슈퍼바이저가 전부 끝난 뒤 별도로 호출해야 한다.
        if (
            self.worker_index == 0
            and self.parallel.output.reduce
            and self._output_base is not None
            and self.worker_count == 1
        ):
            with self.metrics.stage("reduce"):
                self.reduce(self._output_base, [])

    def teardown(self) -> None:
        super().teardown()
        for resource in (self.sink, self.queue):
            if resource is not None:
                try:
                    resource.close()
                except Exception:
                    self.logger.debug("자원 정리 실패: %r", resource, exc_info=True)
        if self.resources is not None:
            self.resources.cleanup()

    # ── 유틸 ────────────────────────────────────────────────────────
    def output_shard_counts(self) -> dict[str, int]:
        """샤드별 기록 건수 (분배 균형 확인)."""
        if self._output_base is None:
            return {}
        return shard_counts(self._output_base)
