"""
체크포인트 — 중단된 작업을 이어서 실행

긴 배치가 중간에 멈췄을 때(크래시, 배포, SIGTERM) 처음부터 다시 하지 않고
남은 것부터 이어서 하기 위한 커서입니다.

**멱등성이 핵심입니다.** 처리 직후 완료를 기록해야 재실행 시 중복이 없습니다.
반대로 처리 전에 기록하면 크래시한 항목이 유실됩니다.

    for item in checkpoint.pending(all_items):
        process(item)              # 먼저 처리하고
        checkpoint.mark(item.id)   # 성공한 뒤에 기록한다

사용법:
    from src.runtime.checkpoint import Checkpoint

    cp = Checkpoint("./state/etl.db", run_id="2026-08-08")
    todo = cp.pending(all_ids)
    logger.info("전체 %d건 중 %d건 남음", len(all_ids), len(todo))

    for item_id in todo:
        do_work(item_id)
        cp.mark(item_id)

    cp.finish()   # 이 회차 완료 — 다음 회차는 처음부터 시작
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from src.runtime.state import BaseStateStore, open_state

logger = logging.getLogger(__name__)

_META_RUN = "__run_id__"
_META_STARTED = "__started_at__"


class Checkpoint:
    """완료된 항목을 기록해 재개를 가능하게 한다.

    Args:
        path: 체크포인트 파일 경로
        run_id: 회차 식별자. 값이 바뀌면 이전 회차 기록을 비웁니다
                (예: 날짜를 넣으면 매일 새로 시작).
                None 이면 회차 구분 없이 계속 누적합니다.
        store: 이미 만든 저장소를 재사용할 때
    """

    def __init__(
        self,
        path: str | Path | None = None,
        run_id: str | None = None,
        store: BaseStateStore | None = None,
    ):
        if store is None:
            if path is None:
                raise ValueError("path 또는 store 중 하나는 필요합니다.")
            store = open_state(path, table="checkpoint")
        self._store = store
        self.run_id = run_id
        if run_id is not None:
            self._ensure_run(run_id)

    def _ensure_run(self, run_id: str) -> None:
        previous = self._store.get(_META_RUN)
        if previous == run_id:
            return
        if previous is not None:
            logger.info(
                "체크포인트 회차가 바뀌어 이전 기록을 정리합니다 (%s → %s)",
                previous,
                run_id,
            )
        self._store.clear()
        self._store.set(_META_RUN, run_id)
        self._store.set(_META_STARTED, time.time())

    # ── 기록 ────────────────────────────────────────────────────────
    def mark(self, item_id: Any, value: Any = True) -> None:
        """항목을 완료로 기록한다. **처리에 성공한 뒤에** 호출하세요."""
        self._store.set(str(item_id), value)

    def mark_many(self, item_ids: Iterable[Any]) -> int:
        """여러 항목을 한꺼번에 완료로 기록한다."""
        count = 0
        for item_id in item_ids:
            self._store.set(str(item_id), True)
            count += 1
        return count

    def unmark(self, item_id: Any) -> bool:
        """완료 기록을 취소한다 (다시 처리 대상이 된다)."""
        return self._store.delete(str(item_id))

    # ── 조회 ────────────────────────────────────────────────────────
    def done(self, item_id: Any) -> bool:
        """이미 처리했는가."""
        return str(item_id) in self._store

    def result(self, item_id: Any, default: Any = None) -> Any:
        """`mark(id, value)` 로 저장한 값을 조회한다."""
        return self._store.get(str(item_id), default)

    def pending(self, item_ids: Iterable[Any]) -> list[Any]:
        """아직 처리하지 않은 항목만 골라낸다 (순서 유지)."""
        completed = set(self._store.keys())
        return [i for i in item_ids if str(i) not in completed]

    def completed_ids(self) -> list[str]:
        """완료된 항목 목록."""
        return self._store.keys()

    @property
    def completed_count(self) -> int:
        return len(self._store.keys())

    @property
    def started_at(self) -> float | None:
        return self._store.get(_META_STARTED)

    def progress(self, total: int | None = None) -> dict[str, Any]:
        """진행 상황 요약."""
        done = self.completed_count
        info: dict[str, Any] = {"done": done, "total": total, "run_id": self.run_id}
        if total:
            info["remaining"] = max(0, total - done)
            info["percent"] = round(done / total * 100, 1) if total else 0.0
        started = self.started_at
        if started:
            info["elapsed_sec"] = round(time.time() - started, 1)
        return info

    # ── 회차 관리 ────────────────────────────────────────────────────
    def finish(self) -> None:
        """이 회차를 완료 처리한다 (기록을 비워 다음 회차가 처음부터 시작).

        전체를 성공적으로 끝냈을 때만 호출하세요. 중간에 멈춘 경우에는
        호출하지 않아야 다음 실행이 이어서 합니다.
        """
        self._store.clear()
        if self.run_id is not None:
            self._store.set(_META_RUN, self.run_id)
        logger.debug("체크포인트를 정리했습니다 (회차 완료)")

    def reset(self) -> None:
        """모든 기록을 지운다 (처음부터 다시 실행)."""
        self._store.clear()

    def close(self) -> None:
        self._store.close()

    def __contains__(self, item_id: Any) -> bool:
        return self.done(item_id)

    def __len__(self) -> int:
        return self.completed_count

    def __repr__(self) -> str:
        return f"<Checkpoint run={self.run_id!r} done={self.completed_count}>"
