"""
외부 API 쿼터 관리 — 키 로테이션과 소진 추적

외부 API 를 쓰는 백엔드에는 거의 항상 다음이 필요합니다:

  - 키를 여러 개 두고 돌려 쓴다
  - 소진된 키는 리셋될 때까지 건너뛴다 (매번 시도해서 429 를 받지 않는다)
  - 사용량을 집계해 남은 여유를 안다
  - **프로세스를 몇 개로 나누든 집계가 하나로 유지된다**

마지막 항목이 핵심입니다. 상태를 프로세스 메모리에 두면 워커를 나누는 순간
집계가 갈라지고, 실제 소비량을 알 수 없게 됩니다. 이 모듈은 상태를
`runtime.state` (SQLite) 에 두므로 프로세스 간에 정확합니다.

**키 원문은 절대 로그에 남기지 않습니다.** 항상 마지막 4자리만 남깁니다.

사용법:
    from src.runtime.quota import QuotaManager
    from src.utils.secrets import resolve_secret_list

    quota = QuotaManager(
        "./state/quota.db",
        service="gemini",
        keys=resolve_secret_list("GEMINI_API_KEYS"),
        daily_limit=1000,
    )

    key = quota.acquire()          # 쓸 수 있는 키 (없으면 QuotaExceeded)
    try:
        result = call_api(key)
        quota.record_use(key)
    except RateLimitedByServer:
        quota.mark_exhausted(key)  # 오늘은 이 키를 건너뛴다
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.core.errors import QuotaExceeded
from src.runtime.state import BaseStateStore, open_state
from src.utils.secrets import mask

logger = logging.getLogger(__name__)

PathLike = str | Path

STATUS_OK = "ok"
STATUS_BLOCKED = "blocked"


class QuotaManager:
    """API 키 로테이션 + 일일 사용량 추적 (프로세스 간 안전).

    Args:
        path: 상태 DB 경로
        service: 서비스 이름 (한 파일에 여러 서비스를 담을 때 구분자)
        keys: API 키 목록
        daily_limit: 키당 일일 호출 상한. 0 이면 상한 없음(소진 마킹만 사용).
        tz: 일일 리셋 기준 시간대. None 이면 로컬 시간.
        store: 이미 만든 저장소를 재사용할 때
    """

    def __init__(
        self,
        path: PathLike | None = None,
        service: str = "default",
        keys: Sequence[str] | None = None,
        daily_limit: int = 0,
        tz: timezone | None = None,
        store: BaseStateStore | None = None,
    ):
        if store is None:
            if path is None:
                raise ValueError("path 또는 store 중 하나는 필요합니다.")
            store = open_state(path, table="quota")
        self._store = store
        self.service = service
        self.keys: list[str] = [k for k in (keys or []) if k]
        self.daily_limit = int(daily_limit)
        self.tz = tz
        self._cursor = 0
        self._lock = threading.Lock()
        self._reset_if_new_day()

    # ── 상태 키 ──────────────────────────────────────────────────────
    def _key_of(self, api_key: str) -> str:
        return f"{self.service}:{api_key}"

    def _day_key(self) -> str:
        return f"__day__{self.service}"

    def _today(self) -> str:
        now = datetime.now(self.tz) if self.tz else datetime.now()
        return now.strftime("%Y-%m-%d")

    def _reset_if_new_day(self) -> bool:
        """날짜가 바뀌었으면 이 서비스의 사용량·차단 상태를 초기화한다."""
        today = self._today()
        if self._store.get(self._day_key()) == today:
            return False

        cleared = 0
        prefix = f"{self.service}:"
        for key in self._store.keys():  # noqa: SIM118 — dict 가 아니라 StateStore 메서드
            if key.startswith(prefix):
                self._store.delete(key)
                cleared += 1
        self._store.set(self._day_key(), today)
        if cleared:
            logger.info(
                "[%s] 날짜가 바뀌어 쿼터 상태 %d건을 초기화했습니다 (%s)",
                self.service,
                cleared,
                today,
            )
        return True

    # ── 조회 ────────────────────────────────────────────────────────
    def record_of(self, api_key: str) -> dict[str, Any]:
        """키의 현재 상태."""
        return self._store.get(self._key_of(api_key)) or {}

    def used(self, api_key: str) -> int:
        """오늘 이 키를 몇 번 썼는가."""
        return int(self.record_of(api_key).get("used", 0))

    def is_available(self, api_key: str) -> bool:
        """이 키를 지금 쓸 수 있는가."""
        rec = self.record_of(api_key)
        if rec.get("status") == STATUS_BLOCKED:
            # 차단 해제 시각이 지났으면 다시 쓸 수 있다.
            reset_at = rec.get("reset_at")
            return bool(reset_at) and time.time() >= float(reset_at)
        return not (self.daily_limit and int(rec.get("used", 0)) >= self.daily_limit)

    def available_keys(self) -> list[str]:
        """지금 쓸 수 있는 키 목록."""
        self._reset_if_new_day()
        return [k for k in self.keys if self.is_available(k)]

    def headroom(self) -> int | None:
        """오늘 남은 총 호출 가능 횟수. `daily_limit` 이 0이면 None."""
        if not self.daily_limit:
            return None
        self._reset_if_new_day()
        return sum(
            max(0, self.daily_limit - self.used(k)) for k in self.keys if self.is_available(k)
        )

    # ── 획득 / 기록 ──────────────────────────────────────────────────
    def acquire(self, required: bool = True) -> str | None:
        """쓸 수 있는 키를 하나 고른다 (라운드로빈).

        Args:
            required: True 이고 쓸 키가 없으면 `QuotaExceeded` 를 던진다

        Raises:
            QuotaExceeded: 쓸 수 있는 키가 없는 경우
        """
        self._reset_if_new_day()
        if not self.keys:
            if required:
                raise QuotaExceeded(f"[{self.service}] 등록된 API 키가 없습니다.")
            return None

        with self._lock:
            total = len(self.keys)
            for offset in range(total):
                idx = (self._cursor + offset) % total
                candidate = self.keys[idx]
                if self.is_available(candidate):
                    self._cursor = (idx + 1) % total
                    return candidate

        if required:
            raise QuotaExceeded(
                f"[{self.service}] 사용 가능한 키가 없습니다 "
                f"(전체 {len(self.keys)}개 모두 소진 또는 차단).",
                key_hint=f"{len(self.keys)} keys",
            )
        return None

    def record_use(self, api_key: str, count: int = 1) -> int:
        """사용을 기록한다. 프로세스 간 원자적으로 누적된다.

        Returns:
            오늘 누적 사용 횟수
        """
        now = time.time()

        def mutate(rec: dict[str, Any] | None) -> dict[str, Any]:
            rec = dict(rec or {})
            rec["used"] = int(rec.get("used", 0)) + count
            rec["last_used_at"] = now
            rec.setdefault("status", STATUS_OK)
            return rec

        updated = self._store.update(self._key_of(api_key), mutate, default=None)
        used = int(updated["used"])

        if self.daily_limit and used >= self.daily_limit:
            logger.info(
                "[%s] 키(%s)가 일일 상한 %d회에 도달했습니다.",
                self.service,
                mask(api_key),
                self.daily_limit,
            )
        return used

    def mark_exhausted(
        self,
        api_key: str,
        reset_at: float | None = None,
        reason: str = "",
    ) -> None:
        """키를 소진(차단)으로 마킹한다.

        기존 사용량 카운트는 **보존**합니다. 엔트리를 통째로 덮어쓰면
        "누가 얼마나 썼는지"가 사라져 남은 여유를 판단할 수 없게 됩니다.

        Args:
            reset_at: 차단이 풀리는 시각(epoch). None 이면 날짜가 바뀔 때까지.
            reason: 사유 (429, 결제 문제 등)
        """
        now = time.time()

        def mutate(rec: dict[str, Any] | None) -> dict[str, Any]:
            rec = dict(rec or {})
            rec["status"] = STATUS_BLOCKED
            rec["blocked_at"] = now
            rec["reason"] = (reason or "")[:200]
            if reset_at is not None:
                rec["reset_at"] = reset_at
            rec.setdefault("used", 0)
            return rec

        self._store.update(self._key_of(api_key), mutate, default=None)
        logger.warning(
            "[%s] 키(%s)를 차단으로 마킹했습니다%s%s",
            self.service,
            mask(api_key),
            f" (사유: {reason})" if reason else "",
            f", {reset_at - now:.0f}초 후 해제" if reset_at else " (날짜 변경 시 해제)",
        )

    def release(self, api_key: str) -> None:
        """차단을 수동으로 해제한다."""

        def mutate(rec: dict[str, Any] | None) -> dict[str, Any]:
            rec = dict(rec or {})
            rec["status"] = STATUS_OK
            rec.pop("reset_at", None)
            rec.pop("blocked_at", None)
            return rec

        self._store.update(self._key_of(api_key), mutate, default=None)
        logger.info("[%s] 키(%s) 차단을 해제했습니다.", self.service, mask(api_key))

    # ── 보고 ────────────────────────────────────────────────────────
    def summary(self) -> dict[str, Any]:
        """모니터링용 요약. 키 원문은 포함하지 않는다."""
        self._reset_if_new_day()
        entries = []
        total_used = 0
        blocked = 0
        for k in self.keys:
            rec = self.record_of(k)
            used = int(rec.get("used", 0))
            total_used += used
            status = rec.get("status", STATUS_OK)
            if not self.is_available(k):
                blocked += 1
                status = STATUS_BLOCKED
            entries.append(
                {
                    "key": mask(k),
                    "used": used,
                    "status": status,
                    "reason": rec.get("reason"),
                }
            )
        return {
            "service": self.service,
            "date": self._today(),
            "keys_total": len(self.keys),
            "keys_available": len(self.keys) - blocked,
            "total_used": total_used,
            "daily_limit": self.daily_limit or None,
            "headroom": self.headroom(),
            "entries": entries,
        }

    def close(self) -> None:
        self._store.close()

    def __repr__(self) -> str:
        return (
            f"<QuotaManager {self.service} keys={len(self.keys)} "
            f"available={len(self.available_keys())}>"
        )


class KeyRotator:
    """쿼터 추적 없이 키만 돌려 쓰는 가벼운 버전.

    상태를 저장하지 않으므로 프로세스마다 독립적입니다.
    소진 추적이 필요하면 `QuotaManager` 를 쓰십시오.
    """

    def __init__(self, keys: Sequence[str]):
        self.keys = [k for k in keys if k]
        if not self.keys:
            raise ValueError("키가 하나도 없습니다.")
        self._index = 0
        self._lock = threading.Lock()

    def next(self) -> str:
        """다음 키를 돌려준다."""
        with self._lock:
            key = self.keys[self._index]
            self._index = (self._index + 1) % len(self.keys)
            return key

    def __len__(self) -> int:
        return len(self.keys)

    def __repr__(self) -> str:
        return f"<KeyRotator keys={len(self.keys)}>"
