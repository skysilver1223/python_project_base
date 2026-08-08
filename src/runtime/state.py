"""
영속 상태 저장소

배치·수집 작업은 거의 항상 "어디까지 했는지"를 기억해야 합니다.
그 기억이 없으면 중단 후 재실행이 처음부터 다시 시작하거나, 빠진 구간이
아무도 모르게 남습니다.

**두 가지 백엔드**

| 백엔드 | 파일 | 멀티프로세스 | 용도 |
|--------|------|-------------|------|
| `file` | JSON | ❌ 안전하지 않음 | 단일 프로세스, 사람이 읽어야 하는 상태 |
| `sqlite` | .db | ✅ 안전 | 기본값. 워커 여러 개가 같은 상태를 갱신할 때 |

**왜 JSON 파일이 멀티프로세스에서 위험한가**

`os.replace` 는 *파일 교체*의 원자성만 보장합니다.
"읽고 → 고치고 → 쓰기"의 원자성은 보장하지 않습니다.

    # 프로세스 A, B 가 동시에
    data = load()      # 둘 다 {"count": 5} 를 읽고
    data["count"] += 1 # 둘 다 6 으로 만들고
    save(data)         # 나중에 쓴 쪽이 이김 → 6 (7이어야 함)

예외도 로그도 없이 갱신이 사라집니다. `update()` 를 쓰면 SQLite 백엔드가
`BEGIN IMMEDIATE` 트랜잭션으로 이 구간을 보호합니다.

사용법:
    from src.runtime.state import open_state

    state = open_state("./state/progress.db")

    state.set("last_id", 1200)
    state.get("last_id", 0)

    # 안전한 읽기-수정-쓰기 (멀티프로세스에서도 정확)
    state.update("count", lambda v: (v or 0) + 1)

    # 일 단위로 초기화되는 상태 (쿼터 등)
    if state.reset_if_new_day():
        logger.info("날짜가 바뀌어 상태를 초기화했습니다")
"""

from __future__ import annotations

import json
import logging
import sqlite3
import threading
import time
from collections.abc import Callable, Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from src.runtime._sqlite import ConnectionHolder
from src.utils.atomic_io import read_json_safe, write_json_atomic

logger = logging.getLogger(__name__)

PathLike = str | Path

#: 일 단위 리셋의 기준 시간대. 기본은 로컬 시간.
LOCAL_TZ = None

_RESET_KEY = "__last_reset_date__"


class BaseStateStore:
    """상태 저장소 공통 인터페이스."""

    path: Path

    # ── 필수 구현 ───────────────────────────────────────────────────
    def get(self, key: str, default: Any = None) -> Any:
        raise NotImplementedError

    def set(self, key: str, value: Any) -> None:
        raise NotImplementedError

    def delete(self, key: str) -> bool:
        raise NotImplementedError

    def keys(self) -> list[str]:
        raise NotImplementedError

    def all(self) -> dict[str, Any]:
        raise NotImplementedError

    def clear(self) -> None:
        raise NotImplementedError

    def update(self, key: str, fn: Callable[[Any], Any], default: Any = None) -> Any:
        """읽기-수정-쓰기를 원자적으로 수행하고 새 값을 반환한다."""
        raise NotImplementedError

    def close(self) -> None:
        """자원을 정리한다."""

    # ── 공통 기능 ───────────────────────────────────────────────────
    def increment(self, key: str, amount: int = 1) -> int:
        """카운터를 증가시키고 새 값을 반환한다 (원자적)."""
        return int(self.update(key, lambda v: int(v or 0) + amount, default=0))

    def setdefault(self, key: str, default: Any) -> Any:
        """없으면 기본값을 저장하고, 최종 값을 반환한다 (원자적)."""
        return self.update(key, lambda v: default if v is None else v)

    def today(self, tz: timezone | None = None) -> str:
        """리셋 판정에 쓰는 오늘 날짜 문자열."""
        now = datetime.now(tz) if tz else datetime.now()
        return now.strftime("%Y-%m-%d")

    def reset_if_new_day(self, tz: timezone | None = None) -> bool:
        """날짜가 바뀌었으면 저장소를 비운다.

        일일 쿼터처럼 하루 단위로 초기화되는 상태에 씁니다.

        Returns:
            실제로 초기화했으면 True
        """
        today = self.today(tz)
        if self.get(_RESET_KEY) == today:
            return False
        self.clear()
        self.set(_RESET_KEY, today)
        return True

    def __contains__(self, key: str) -> bool:
        return self.get(key, _MISSING) is not _MISSING

    def __len__(self) -> int:
        return len(self.keys())

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {self.path}>"


class _Missing:
    pass


_MISSING = _Missing()


# ──────────────────────────────────────────────────────────────────────────
# 파일 백엔드
# ──────────────────────────────────────────────────────────────────────────


class FileStateStore(BaseStateStore):
    """JSON 파일 백엔드.

    **단일 프로세스 전용입니다.** 사람이 파일을 직접 열어 확인해야 하거나,
    상태가 아주 작고 갱신이 드문 경우에 씁니다.
    여러 프로세스가 갱신한다면 `SqliteStateStore` 를 쓰십시오.

    프로세스 내 스레드 간에는 락으로 보호됩니다.
    """

    def __init__(self, path: PathLike, autoload: bool = True):
        self.path = Path(path)
        self._lock = threading.RLock()
        self._data: dict[str, Any] = {}
        if autoload:
            self._load()

    def _load(self) -> None:
        data = read_json_safe(self.path, default={})
        self._data = data if isinstance(data, dict) else {}

    def _save(self) -> None:
        write_json_atomic(self.path, self._data)

    def get(self, key: str, default: Any = None) -> Any:
        with self._lock:
            return self._data.get(key, default)

    def set(self, key: str, value: Any) -> None:
        with self._lock:
            self._data[key] = value
            self._save()

    def delete(self, key: str) -> bool:
        with self._lock:
            if key in self._data:
                del self._data[key]
                self._save()
                return True
            return False

    def keys(self) -> list[str]:
        with self._lock:
            return [k for k in self._data if not k.startswith("__")]

    def all(self) -> dict[str, Any]:
        with self._lock:
            return {k: v for k, v in self._data.items() if not k.startswith("__")}

    def clear(self) -> None:
        with self._lock:
            self._data = {}
            self._save()

    def update(self, key: str, fn: Callable[[Any], Any], default: Any = None) -> Any:
        with self._lock:
            current = self._data.get(key, default)
            new = fn(current)
            self._data[key] = new
            self._save()
            return new


# ──────────────────────────────────────────────────────────────────────────
# SQLite 백엔드
# ──────────────────────────────────────────────────────────────────────────


class SqliteStateStore(BaseStateStore):
    """SQLite 백엔드 — 멀티프로세스 안전.

    - WAL 모드로 읽기와 쓰기가 서로를 막지 않습니다.
    - `update()` 는 `BEGIN IMMEDIATE` 트랜잭션이라 읽기-수정-쓰기가 원자적입니다.
    - 데몬이 필요 없고, 파일 하나로 끝나며, 추가 의존성이 없습니다
      (`sqlite3` 는 표준 라이브러리).

    Args:
        path: DB 파일 경로
        table: 테이블 이름 (한 파일에 여러 용도를 나눠 담을 때)
        timeout: 잠금 대기 시간(초)
    """

    def __init__(self, path: PathLike, table: str = "state", timeout: float = 15.0):
        self.path = Path(path)
        self.table = _safe_identifier(table)
        self._holder = ConnectionHolder(self.path, timeout)
        self._init_schema()

    # ── 연결 ────────────────────────────────────────────────────────
    @property
    def _conn(self) -> sqlite3.Connection:
        """스레드·프로세스별 연결 (`ConnectionHolder` 참조)."""
        return self._holder.conn

    def _init_schema(self) -> None:
        self._conn.execute(
            f"CREATE TABLE IF NOT EXISTS {self.table} ("
            "  key TEXT PRIMARY KEY,"
            "  value TEXT NOT NULL,"
            "  updated_at REAL NOT NULL"
            ")"
        )

    # ── 기본 연산 ────────────────────────────────────────────────────
    def get(self, key: str, default: Any = None) -> Any:
        row = self._conn.execute(f"SELECT value FROM {self.table} WHERE key = ?", (key,)).fetchone()
        if row is None:
            return default
        return _decode(row[0], default)

    def set(self, key: str, value: Any) -> None:
        self._conn.execute(
            f"INSERT INTO {self.table} (key, value, updated_at) VALUES (?, ?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value, "
            "updated_at=excluded.updated_at",
            (key, _encode(value), time.time()),
        )

    def delete(self, key: str) -> bool:
        cur = self._conn.execute(f"DELETE FROM {self.table} WHERE key = ?", (key,))
        return cur.rowcount > 0

    def keys(self) -> list[str]:
        rows = self._conn.execute(
            f"SELECT key FROM {self.table} WHERE key NOT LIKE '\\_\\_%' ESCAPE '\\'"
        ).fetchall()
        return [r[0] for r in rows]

    def all(self) -> dict[str, Any]:
        rows = self._conn.execute(
            f"SELECT key, value FROM {self.table} WHERE key NOT LIKE '\\_\\_%' ESCAPE '\\'"
        ).fetchall()
        return {k: _decode(v, None) for k, v in rows}

    def clear(self) -> None:
        self._conn.execute(f"DELETE FROM {self.table}")

    def update(self, key: str, fn: Callable[[Any], Any], default: Any = None) -> Any:
        """읽기-수정-쓰기를 하나의 트랜잭션으로 수행한다.

        `BEGIN IMMEDIATE` 는 즉시 쓰기 락을 잡으므로, 다른 프로세스가
        같은 키를 동시에 갱신해도 갱신이 유실되지 않습니다.
        """
        conn = self._conn
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(f"SELECT value FROM {self.table} WHERE key = ?", (key,)).fetchone()
            current = default if row is None else _decode(row[0], default)
            new = fn(current)
            conn.execute(
                f"INSERT INTO {self.table} (key, value, updated_at) VALUES (?, ?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value, "
                "updated_at=excluded.updated_at",
                (key, _encode(new), time.time()),
            )
            conn.execute("COMMIT")
            return new
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    def items(self) -> Iterator:
        """(key, value, updated_at) 을 순회한다."""
        for k, v, ts in self._conn.execute(
            f"SELECT key, value, updated_at FROM {self.table} "
            "WHERE key NOT LIKE '\\_\\_%' ESCAPE '\\'"
        ):
            yield k, _decode(v, None), ts

    def close(self) -> None:
        self._holder.close()


# ──────────────────────────────────────────────────────────────────────────
# 팩토리
# ──────────────────────────────────────────────────────────────────────────


def open_state(
    path: PathLike,
    backend: str = "auto",
    table: str = "state",
) -> BaseStateStore:
    """상태 저장소를 연다.

    Args:
        path: 파일 경로
        backend: `auto` | `sqlite` | `file`.
                 `auto` 는 확장자로 판단하며, `.json` 이 아니면 sqlite 를 씁니다
                 (멀티프로세스 안전이 기본값이어야 하기 때문입니다).
        table: sqlite 백엔드의 테이블 이름
    """
    p = Path(path)
    if backend == "auto":
        backend = "file" if p.suffix.lower() == ".json" else "sqlite"

    if backend == "file":
        return FileStateStore(p)
    if backend == "sqlite":
        return SqliteStateStore(p, table=table)
    raise ValueError(f"알 수 없는 상태 백엔드: {backend!r} (auto|sqlite|file)")


def state_path(config: Any, filename: str) -> Path:
    """설정의 `paths.state` 아래 경로를 만든다."""
    from src.core.config import dig

    base = dig(config, "paths.state", "./state")
    return Path(base) / filename


# ──────────────────────────────────────────────────────────────────────────
# 내부
# ──────────────────────────────────────────────────────────────────────────


def _encode(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, default=str)


def _decode(raw: str, default: Any) -> Any:
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        logger.warning("상태 값을 해석하지 못했습니다: %r", raw[:80])
        return default


def _safe_identifier(name: str) -> str:
    """SQL 식별자로 안전한지 확인한다 (테이블 이름은 파라미터로 못 넘긴다)."""
    if not name.replace("_", "").isalnum():
        raise ValueError(f"테이블 이름에는 영숫자와 밑줄만 쓸 수 있습니다: {name!r}")
    return name


def kst() -> timezone:
    """한국 표준시 (일 단위 리셋 기준으로 자주 쓰임)."""
    return timezone(timedelta(hours=9))
