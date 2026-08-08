"""
실패 원장 — 재시도 상한과 영구 실패 마킹

**해결하는 문제**

실패한 항목을 다루는 방식에는 두 가지 실패 모드가 있습니다.

1. **한 번 실패한 항목을 영원히 건너뛴다** → 일시적 오류로 실패한 항목이
   회복 불가능한 것처럼 굳는다.
2. **실패한 항목을 매번 다시 시도한다** → 삭제된 리소스나 영구적으로
   접근 불가능한 항목까지 매 실행 재시도하면서, 외부 API 쿼터와 실행 시간을
   상시 잠식한다.

원장은 그 사이를 잡습니다. 항목별 연속 실패 횟수를 세고,
상한을 넘거나 **회복 불가능한 사유**로 실패하면 `permanent` 로 마킹해
이후 시도 대상에서 제외합니다. 성공하면 원장에서 지워 상태를 깨끗하게 유지합니다.

**회복 불가능 판정**

    - `PermanentFailure` 예외 → 즉시 permanent
    - `unrecoverable_markers` 에 등록된 문자열이 사유에 포함 → 즉시 permanent
    - 연속 실패가 `max_retries` 이상 → permanent

사용법:
    from src.runtime.ledger import FailureLedger

    ledger = FailureLedger("./state/failures.db", max_retries=3)
    ledger.add_unrecoverable_markers(["not found", "deleted"])

    for item in items:
        if ledger.should_skip(item.id):
            continue
        try:
            process(item)
            ledger.record_success(item.id)
        except Exception as e:
            ledger.record_failure(item.id, reason=str(e))
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

from src.core.errors import PermanentFailure
from src.runtime.state import BaseStateStore, open_state

logger = logging.getLogger(__name__)

DEFAULT_MAX_RETRIES = 3


class FailureLedger:
    """항목별 실패 이력을 기록하고 재시도 여부를 판정한다.

    Args:
        path: 원장 파일 경로 (`.db` → SQLite, `.json` → JSON)
        max_retries: 이 횟수 이상 연속 실패하면 permanent 로 마킹
        unrecoverable_markers: 사유에 이 문자열이 포함되면 즉시 permanent
        store: 이미 만든 저장소를 재사용할 때
    """

    def __init__(
        self,
        path: str | Path | None = None,
        max_retries: int = DEFAULT_MAX_RETRIES,
        unrecoverable_markers: Sequence[str] | None = None,
        store: BaseStateStore | None = None,
    ):
        if store is None:
            if path is None:
                raise ValueError("path 또는 store 중 하나는 필요합니다.")
            store = open_state(path, table="ledger")
        self._store = store
        self.max_retries = max_retries
        self._markers: list[str] = [m.lower() for m in (unrecoverable_markers or [])]

    # ── 설정 ────────────────────────────────────────────────────────
    def add_unrecoverable_markers(self, markers: Iterable[str]) -> None:
        """회복 불가 판정 키워드를 추가한다 (대소문자 무시)."""
        self._markers.extend(m.lower() for m in markers)

    # ── 판정 ────────────────────────────────────────────────────────
    def should_skip(self, item_id: Any) -> bool:
        """이 항목을 이번 실행에서 건너뛰어야 하는가."""
        rec = self._store.get(str(item_id))
        if not rec:
            return False
        return bool(rec.get("permanent"))

    def fail_count(self, item_id: Any) -> int:
        """연속 실패 횟수."""
        rec = self._store.get(str(item_id)) or {}
        return int(rec.get("fail_count", 0))

    def is_permanent(self, item_id: Any) -> bool:
        """영구 실패로 마킹되었는가."""
        return self.should_skip(item_id)

    def reason(self, item_id: Any) -> str | None:
        """마지막 실패 사유."""
        rec = self._store.get(str(item_id)) or {}
        return rec.get("last_reason")

    # ── 기록 ────────────────────────────────────────────────────────
    def record_failure(
        self,
        item_id: Any,
        reason: str = "",
        exc: BaseException | None = None,
    ) -> bool:
        """실패를 기록한다.

        Args:
            item_id: 항목 식별자
            reason: 실패 사유 (회복 불가 판정에 쓰인다)
            exc: 발생한 예외. `PermanentFailure` 면 즉시 permanent 로 마킹한다.

        Returns:
            이 실패로 permanent 가 되었으면 True
        """
        key = str(item_id)
        text = (reason or (str(exc) if exc else "")).strip()
        force_permanent = isinstance(exc, PermanentFailure) or self._is_unrecoverable(text)
        now = datetime.now().isoformat(timespec="seconds")

        def mutate(rec: dict[str, Any] | None) -> dict[str, Any]:
            rec = dict(rec or {})
            rec["fail_count"] = int(rec.get("fail_count", 0)) + 1
            rec.setdefault("first_seen", now)
            rec["last_attempt"] = now
            rec["last_reason"] = text[:500]
            rec["permanent"] = bool(force_permanent or rec["fail_count"] >= self.max_retries)
            return rec

        updated = self._store.update(key, mutate, default=None)

        if updated.get("permanent"):
            logger.warning(
                "항목 %s 을(를) 영구 실패로 마킹합니다 (%d회 실패, 사유: %s)",
                key,
                updated["fail_count"],
                text[:120] or "미상",
            )
        else:
            logger.debug("항목 %s 실패 기록 (%d/%d)", key, updated["fail_count"], self.max_retries)
        return bool(updated.get("permanent"))

    def record_success(self, item_id: Any) -> None:
        """성공을 기록한다 — 원장에서 제거해 상태를 깨끗하게 유지한다."""
        self._store.delete(str(item_id))

    def mark_permanent(self, item_id: Any, reason: str = "") -> None:
        """항목을 즉시 영구 실패로 마킹한다."""
        now = datetime.now().isoformat(timespec="seconds")

        def mutate(rec: dict[str, Any] | None) -> dict[str, Any]:
            rec = dict(rec or {})
            rec.setdefault("first_seen", now)
            rec.setdefault("fail_count", 0)
            rec["last_attempt"] = now
            rec["last_reason"] = (reason or "수동 마킹")[:500]
            rec["permanent"] = True
            return rec

        self._store.update(str(item_id), mutate, default=None)

    def forget(self, item_id: Any) -> bool:
        """항목의 실패 이력을 지운다 (재시도를 다시 허용)."""
        return self._store.delete(str(item_id))

    def reset_permanent(self) -> int:
        """모든 영구 실패 마킹을 해제한다 (원인을 고친 뒤 재시도할 때).

        Returns:
            해제된 항목 수
        """
        count = 0
        for key, rec in self._store.all().items():
            if isinstance(rec, dict) and rec.get("permanent"):
                self._store.delete(key)
                count += 1
        if count:
            logger.info("영구 실패 마킹 %d건을 해제했습니다.", count)
        return count

    # ── 조회 ────────────────────────────────────────────────────────
    def permanent_ids(self) -> list[str]:
        """영구 실패로 마킹된 항목 목록."""
        return [
            k for k, v in self._store.all().items() if isinstance(v, dict) and v.get("permanent")
        ]

    def pending_ids(self) -> list[str]:
        """실패했지만 아직 재시도 가능한 항목 목록."""
        return [
            k
            for k, v in self._store.all().items()
            if isinstance(v, dict) and not v.get("permanent")
        ]

    def summary(self) -> dict[str, Any]:
        """원장 요약 (모니터링·보고용)."""
        permanent = 0
        retryable = 0
        reasons: dict[str, int] = {}
        for rec in self._store.all().values():
            if not isinstance(rec, dict):
                continue
            if rec.get("permanent"):
                permanent += 1
            else:
                retryable += 1
            reason = (rec.get("last_reason") or "미상")[:60]
            reasons[reason] = reasons.get(reason, 0) + 1
        top = sorted(reasons.items(), key=lambda kv: kv[1], reverse=True)[:5]
        return {
            "total": permanent + retryable,
            "permanent": permanent,
            "retryable": retryable,
            "top_reasons": top,
        }

    def filter_pending(self, item_ids: Iterable[Any]) -> list[Any]:
        """영구 실패 항목을 제외한 목록을 돌려준다."""
        return [i for i in item_ids if not self.should_skip(i)]

    # ── 내부 ────────────────────────────────────────────────────────
    def _is_unrecoverable(self, reason: str) -> bool:
        if not reason or not self._markers:
            return False
        low = reason.lower()
        return any(marker in low for marker in self._markers)

    def close(self) -> None:
        self._store.close()

    def __len__(self) -> int:
        return len(self._store)

    def __repr__(self) -> str:
        s = self.summary()
        return (
            f"<FailureLedger total={s['total']} "
            f"permanent={s['permanent']} retryable={s['retryable']}>"
        )
