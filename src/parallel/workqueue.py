"""
동적 작업 큐 — SQLite lease 방식

정적 샤딩의 한계(스트래글러)를 해결합니다. 먼저 끝난 워커가 다음 항목을
바로 가져가므로 작업량 편차가 자동으로 보정됩니다.

**왜 SQLite 인가**

- 데몬이 필요 없습니다 (Redis/RabbitMQ 를 띄우지 않아도 됩니다)
- 파일 하나입니다
- **추가 의존성이 0** 입니다 (`sqlite3` 는 표준 라이브러리)
- 진짜 트랜잭션이 있습니다

단일 호스트에서 워커를 나누는 용도에는 이걸로 충분합니다.
여러 호스트로 확장할 때만 외부 브로커가 필요합니다.

**핵심 쿼리**

    BEGIN IMMEDIATE;
    UPDATE work_items
       SET status='running', lease_owner=?, lease_until=?, attempts=attempts+1
     WHERE id = (SELECT id FROM work_items
                  WHERE status='pending'
                     OR (status='running' AND lease_until < :now)   -- 죽은 워커 회수
                  ORDER BY priority DESC, id LIMIT 1)
    RETURNING id, payload;

이 한 쿼리가 세 가지를 동시에 해결합니다.

1. **원자적 배정** — 두 워커가 같은 항목을 잡을 수 없다
2. **크래시 안전** — 워커가 `kill -9` 로 죽어도 리스 만료 시 자동 회수
3. **동적 부하 분산** — 먼저 끝난 워커가 다음 항목을 즉시 가져간다

부가 효과로 `attempts` 가 실패 원장을, `status` 가 체크포인트를 흡수합니다.

사용법:
    from src.parallel.workqueue import WorkQueue

    queue = WorkQueue("./state/work.db", lease_sec=900, max_attempts=3)

    # 리더: 항목 적재 (멱등 — 같은 key 는 중복 적재되지 않는다)
    queue.enqueue_many([{"key": str(i), "payload": {"id": i}} for i in range(1000)])

    # 워커 N개: 각자 소비
    while True:
        item = queue.claim(owner="worker-0")
        if item is None:
            break
        try:
            process(item.payload)
            queue.complete(item)
        except Exception as e:
            queue.fail(item, reason=str(e))
"""

from __future__ import annotations

import json
import logging
import os
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from src.runtime._sqlite import ConnectionHolder
from src.runtime.clock import is_expired, monotonic, wall

logger = logging.getLogger(__name__)

PathLike = str | Path

STATUS_PENDING = "pending"
STATUS_RUNNING = "running"
STATUS_DONE = "done"
STATUS_FAILED = "failed"


@dataclass
class WorkItem:
    """큐에서 꺼낸 작업 항목."""

    id: int
    key: str
    payload: Any
    attempts: int
    priority: int = 0
    lease_token: str = ""

    def __repr__(self) -> str:
        return f"<WorkItem #{self.id} {self.key!r} attempts={self.attempts}>"


class WorkQueue:
    """SQLite 기반 작업 큐 (프로세스 간 안전).

    Args:
        path: DB 파일 경로
        lease_sec: 항목 최대 점유 시간. 이 시간을 넘으면 다른 워커가 회수한다.
                   **항목 하나의 최대 처리 시간보다 넉넉히** 잡으세요.
                   짧으면 아직 처리 중인 항목을 다른 워커가 가져가 중복 처리됩니다.
        max_attempts: 이 횟수만큼 실패하면 `failed` 로 확정하고 더 주지 않는다.
        run_id: 회차 식별자. 바뀌면 이전 회차 항목을 비운다.
    """

    def __init__(
        self,
        path: PathLike,
        lease_sec: float = 900.0,
        max_attempts: int = 3,
        run_id: str | None = None,
    ):
        self.path = Path(path)
        self.lease_sec = lease_sec
        self.max_attempts = max_attempts
        self.run_id = run_id
        self._holder = ConnectionHolder(self.path)
        self._init_schema()
        if run_id is not None:
            self._ensure_run(run_id)

    @property
    def _conn(self):
        return self._holder.conn

    def _init_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS work_items (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                key         TEXT NOT NULL UNIQUE,
                payload     TEXT NOT NULL,
                status      TEXT NOT NULL DEFAULT 'pending',
                priority    INTEGER NOT NULL DEFAULT 0,
                attempts    INTEGER NOT NULL DEFAULT 0,
                lease_owner TEXT,
                lease_token TEXT,
                lease_until REAL NOT NULL DEFAULT 0,
                last_error  TEXT,
                created_at  REAL NOT NULL,
                updated_at  REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_items_claim
                ON work_items(status, priority DESC, id);
            CREATE TABLE IF NOT EXISTS queue_meta (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            """
        )

    def _ensure_run(self, run_id: str) -> None:
        row = self._conn.execute("SELECT value FROM queue_meta WHERE key = 'run_id'").fetchone()
        previous = row[0] if row else None
        if previous == run_id:
            return
        if previous is not None:
            logger.info("작업 큐 회차가 바뀌어 초기화합니다 (%s → %s)", previous, run_id)
            self._conn.execute("DELETE FROM work_items")
        self._conn.execute(
            "INSERT INTO queue_meta (key, value) VALUES ('run_id', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (run_id,),
        )

    # ── 적재 ────────────────────────────────────────────────────────
    def enqueue(self, key: str, payload: Any = None, priority: int = 0) -> bool:
        """항목 하나를 적재한다.

        같은 `key` 가 이미 있으면 **무시**합니다 (멱등).
        리더가 여러 번 실행되어도 중복 적재되지 않습니다.

        Returns:
            새로 적재되었으면 True
        """
        now = wall()
        cur = self._conn.execute(
            "INSERT INTO work_items (key, payload, priority, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?) ON CONFLICT(key) DO NOTHING",
            (str(key), json.dumps(payload, ensure_ascii=False, default=str), priority, now, now),
        )
        return cur.rowcount > 0

    def enqueue_many(self, items: Iterable[Mapping[str, Any]]) -> int:
        """여러 항목을 한 트랜잭션으로 적재한다.

        Args:
            items: `{"key": ..., "payload": ..., "priority": ...}` 목록

        Returns:
            새로 적재된 수
        """
        rows = []
        now = wall()
        for item in items:
            key = item.get("key")
            if key is None:
                raise ValueError(f"항목에 'key' 가 없습니다: {item!r}")
            rows.append(
                (
                    str(key),
                    json.dumps(item.get("payload"), ensure_ascii=False, default=str),
                    int(item.get("priority", 0)),
                    now,
                    now,
                )
            )
        if not rows:
            return 0

        conn = self._conn
        conn.execute("BEGIN IMMEDIATE")
        try:
            before = conn.execute("SELECT COUNT(*) FROM work_items").fetchone()[0]
            conn.executemany(
                "INSERT INTO work_items (key, payload, priority, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?) ON CONFLICT(key) DO NOTHING",
                rows,
            )
            after = conn.execute("SELECT COUNT(*) FROM work_items").fetchone()[0]
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise

        added = after - before
        logger.info(
            "작업 큐 적재: 신규 %d건 (요청 %d건, 중복 %d건)", added, len(rows), len(rows) - added
        )
        return added

    # ── 소비 ────────────────────────────────────────────────────────
    def claim(self, owner: str | None = None) -> WorkItem | None:
        """처리할 항목 하나를 원자적으로 배정받는다.

        만료된 리스(죽은 워커가 잡고 있던 항목)도 회수 대상입니다.

        Returns:
            배정받은 항목. 남은 항목이 없으면 None.
        """
        owner = owner or f"{os.getpid()}"
        token = uuid.uuid4().hex
        now = monotonic()
        conn = self._conn

        conn.execute("BEGIN IMMEDIATE")
        try:
            # pending 이거나, running 인데 리스가 만료된 것.
            # 만료 판정은 SQL 비교가 아니라 파이썬에서 한다 —
            # 시계 불연속(재부팅 등)까지 함께 판정해야 하기 때문이다.
            candidates = conn.execute(
                """
                SELECT id, key, payload, attempts, priority, status, lease_until
                  FROM work_items
                 WHERE status IN (?, ?) AND attempts < ?
                 ORDER BY priority DESC, id
                """,
                (STATUS_PENDING, STATUS_RUNNING, self.max_attempts),
            ).fetchall()

            row = None
            for candidate in candidates:
                status, lease_until = candidate[5], float(candidate[6] or 0)
                if status == STATUS_PENDING or is_expired(lease_until, self.lease_sec, now):
                    row = candidate
                    break

            if row is None:
                conn.execute("COMMIT")
                return None

            item_id, key, payload_raw, attempts, priority = row[:5]
            conn.execute(
                """
                UPDATE work_items
                   SET status = ?, lease_owner = ?, lease_token = ?,
                       lease_until = ?, attempts = attempts + 1, updated_at = ?
                 WHERE id = ?
                """,
                (STATUS_RUNNING, owner, token, now + self.lease_sec, wall(), item_id),
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise

        return WorkItem(
            id=item_id,
            key=key,
            payload=_decode(payload_raw),
            attempts=attempts + 1,
            priority=priority,
            lease_token=token,
        )

    def claim_batch(self, size: int, owner: str | None = None) -> list[WorkItem]:
        """여러 항목을 한 번에 배정받는다 (항목당 처리가 아주 짧을 때)."""
        items = []
        for _ in range(max(1, size)):
            item = self.claim(owner=owner)
            if item is None:
                break
            items.append(item)
        return items

    def renew(self, item: WorkItem) -> bool:
        """리스를 연장한다 (처리가 예상보다 길어질 때).

        연장하지 않으면 다른 워커가 회수해 **중복 처리**됩니다.
        """
        cur = self._conn.execute(
            "UPDATE work_items SET lease_until = ?, updated_at = ? "
            "WHERE id = ? AND lease_token = ?",
            (monotonic() + self.lease_sec, wall(), item.id, item.lease_token),
        )
        return cur.rowcount > 0

    # ── 완료 / 실패 ──────────────────────────────────────────────────
    def complete(self, item: WorkItem, result: Any = None) -> bool:
        """항목을 완료 처리한다.

        리스 토큰이 다르면(다른 워커가 이미 회수했으면) 무시합니다 —
        중복 완료로 결과를 덮어쓰지 않기 위함입니다.
        """
        cur = self._conn.execute(
            "UPDATE work_items SET status = ?, last_error = NULL, updated_at = ?, "
            "lease_until = 0 WHERE id = ? AND lease_token = ?",
            (STATUS_DONE, wall(), item.id, item.lease_token),
        )
        if cur.rowcount == 0:
            logger.warning(
                "항목 %s 완료 처리가 무시되었습니다 (리스가 이미 회수됨). "
                "lease_sec 이 처리 시간보다 짧지 않은지 확인하세요.",
                item.key,
            )
            return False
        return True

    def fail(self, item: WorkItem, reason: str = "", permanent: bool = False) -> bool:
        """항목을 실패 처리한다.

        `attempts` 가 `max_attempts` 에 도달했거나 `permanent=True` 면
        `failed` 로 확정하고 더 이상 배정하지 않습니다.
        그 전에는 `pending` 으로 되돌려 다른 워커가 재시도합니다.
        """
        exhausted = permanent or item.attempts >= self.max_attempts
        status = STATUS_FAILED if exhausted else STATUS_PENDING
        cur = self._conn.execute(
            "UPDATE work_items SET status = ?, last_error = ?, updated_at = ?, "
            "lease_until = 0 WHERE id = ? AND lease_token = ?",
            (status, str(reason)[:500], wall(), item.id, item.lease_token),
        )
        if cur.rowcount == 0:
            return False
        if exhausted:
            logger.warning(
                "항목 %s 을(를) 영구 실패로 확정합니다 (%d회 시도, 사유: %s)",
                item.key,
                item.attempts,
                (reason or "미상")[:120],
            )
        return True

    def release(self, item: WorkItem) -> bool:
        """처리하지 않고 반납한다 (중단 시). 시도 횟수는 되돌린다."""
        cur = self._conn.execute(
            "UPDATE work_items SET status = ?, lease_until = 0, "
            "attempts = MAX(0, attempts - 1), updated_at = ? "
            "WHERE id = ? AND lease_token = ?",
            (STATUS_PENDING, wall(), item.id, item.lease_token),
        )
        return cur.rowcount > 0

    # ── 조회 / 관리 ──────────────────────────────────────────────────
    def stats(self) -> dict[str, int]:
        """상태별 항목 수."""
        rows = self._conn.execute(
            "SELECT status, COUNT(*) FROM work_items GROUP BY status"
        ).fetchall()
        stats = dict.fromkeys((STATUS_PENDING, STATUS_RUNNING, STATUS_DONE, STATUS_FAILED), 0)
        stats.update({row[0]: row[1] for row in rows})
        stats["total"] = sum(v for k, v in stats.items() if k != "total")
        return stats

    def remaining(self) -> int:
        """아직 처리할 수 있는 항목 수 (만료 리스 포함)."""
        now = monotonic()
        rows = self._conn.execute(
            "SELECT status, lease_until FROM work_items WHERE status IN (?, ?) AND attempts < ?",
            (STATUS_PENDING, STATUS_RUNNING, self.max_attempts),
        ).fetchall()
        return sum(
            1
            for status, lease_until in rows
            if status == STATUS_PENDING or is_expired(float(lease_until or 0), self.lease_sec, now)
        )

    def is_empty(self) -> bool:
        """더 이상 배정할 항목이 없는가."""
        return self.remaining() == 0

    def failed_items(self, limit: int = 100) -> list[dict[str, Any]]:
        """실패로 확정된 항목 목록 (원인 분석용)."""
        rows = self._conn.execute(
            "SELECT key, attempts, last_error FROM work_items "
            "WHERE status = ? ORDER BY updated_at DESC LIMIT ?",
            (STATUS_FAILED, limit),
        ).fetchall()
        return [{"key": r[0], "attempts": r[1], "last_error": r[2]} for r in rows]

    def reset_failed(self) -> int:
        """실패 항목을 다시 시도 대상으로 되돌린다 (원인을 고친 뒤)."""
        cur = self._conn.execute(
            "UPDATE work_items SET status = ?, attempts = 0, last_error = NULL, "
            "updated_at = ? WHERE status = ?",
            (STATUS_PENDING, wall(), STATUS_FAILED),
        )
        if cur.rowcount:
            logger.info("실패 항목 %d건을 재시도 대상으로 되돌렸습니다.", cur.rowcount)
        return cur.rowcount

    def reclaim_expired(self) -> int:
        """만료된 리스를 즉시 회수한다 (보통은 claim 이 알아서 한다)."""
        now = monotonic()
        rows = self._conn.execute(
            "SELECT id, lease_until FROM work_items WHERE status = ?", (STATUS_RUNNING,)
        ).fetchall()
        stale = [r[0] for r in rows if is_expired(float(r[1] or 0), self.lease_sec, now)]
        if not stale:
            return 0
        self._conn.executemany(
            "UPDATE work_items SET status = ?, lease_until = 0, updated_at = ? WHERE id = ?",
            [(STATUS_PENDING, wall(), i) for i in stale],
        )
        return len(stale)

    def clear(self) -> None:
        """모든 항목을 지운다."""
        self._conn.execute("DELETE FROM work_items")

    def close(self) -> None:
        self._holder.close()

    def __len__(self) -> int:
        return self.remaining()

    def __repr__(self) -> str:
        s = self.stats()
        return (
            f"<WorkQueue {self.path.name} pending={s['pending']} "
            f"running={s['running']} done={s['done']} failed={s['failed']}>"
        )


def _decode(raw: str) -> Any:
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return raw
