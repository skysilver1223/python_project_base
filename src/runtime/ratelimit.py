"""
레이트리밋과 동시성 제어

외부 서비스는 남의 자원입니다. 워커를 늘리면 처리량은 늘지만 상대에게 가하는
부하도 함께 늘어, 결국 429 나 차단으로 돌아옵니다.

이 모듈은 **"워커는 늘리되 외부에 가하는 부하는 늘리지 않는" 수단**을 제공합니다.

| 클래스 | 용도 | 범위 |
|--------|------|------|
| `TokenBucket` | 초당 요청 수 제한 | 프로세스 내 |
| `ConcurrencyLimiter` | 동시 실행 수 제한 | 프로세스 내 |
| `ProcessTokenBucket` | 초당 요청 수 제한 | **프로세스 간** |
| `ProcessConcurrencyLimiter` | 동시 실행 수 제한 | **프로세스 간** |

**프로세스 간 제한이 왜 따로 필요한가**

`threading.Semaphore(2)` 는 프로세스 경계를 넘지 못합니다.
워커를 4개 프로세스로 나누면 실질 동시성이 8이 되어, 상한이 조용히 4배가 됩니다.
프로세스 간 버전은 상태를 파일(SQLite)에 두므로, 워커가 몇 개든
**전체 합**이 상한을 지킵니다.

사용법:
    from src.runtime.ratelimit import TokenBucket, ProcessConcurrencyLimiter

    bucket = TokenBucket(rate=1.5, burst=3)     # 초당 1.5회, 순간 3회까지
    for url in urls:
        bucket.acquire()
        fetch(url)

    # 프로세스 여러 개가 공유하는 상한
    limiter = ProcessConcurrencyLimiter("./state/limits.db", "downloads", limit=2)
    with limiter:
        download(url)
"""

from __future__ import annotations

import logging
import os
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from src.runtime._sqlite import ConnectionHolder
from src.runtime.clock import elapsed_since, is_expired, monotonic

logger = logging.getLogger(__name__)

PathLike = str | Path


class RateLimitTimeout(TimeoutError):
    """제한 시간 안에 허가를 얻지 못했다."""


# ──────────────────────────────────────────────────────────────────────────
# 프로세스 내 (스레드 간)
# ──────────────────────────────────────────────────────────────────────────


class TokenBucket:
    """토큰 버킷 — 평균 속도는 제한하되 짧은 버스트는 허용한다.

    Args:
        rate: 초당 보충되는 토큰 수 (= 평균 허용 속도)
        burst: 버킷 용량 (= 순간 최대 허용량). 기본은 max(1, rate)
    """

    def __init__(self, rate: float, burst: float | None = None):
        if rate <= 0:
            raise ValueError(f"rate 는 0보다 커야 합니다: {rate}")
        self.rate = float(rate)
        self.burst = float(burst if burst is not None else max(1.0, rate))
        self._tokens = self.burst
        self._updated = time.monotonic()
        self._lock = threading.Lock()

    def _refill(self) -> None:
        now = time.monotonic()
        elapsed = now - self._updated
        if elapsed > 0:
            self._tokens = min(self.burst, self._tokens + elapsed * self.rate)
            self._updated = now

    def try_acquire(self, tokens: float = 1.0) -> bool:
        """토큰을 즉시 얻을 수 있으면 얻고 True 를 반환한다 (대기 없음)."""
        with self._lock:
            self._refill()
            if self._tokens >= tokens:
                self._tokens -= tokens
                return True
            return False

    def acquire(
        self,
        tokens: float = 1.0,
        timeout: float | None = None,
        sleep: Callable[[float], Any] | None = None,
    ) -> bool:
        """토큰을 얻을 때까지 대기한다.

        Args:
            tokens: 필요한 토큰 수
            timeout: 최대 대기 시간. None 이면 무한 대기.
            sleep: 대기 함수. 중단 가능하게 하려면 `task.stop.sleep` 을 넘기세요.

        Returns:
            True — 토큰 획득 / False — 타임아웃 또는 중단
        """
        sleeper = sleep or time.sleep
        deadline = None if timeout is None else time.monotonic() + timeout

        while True:
            with self._lock:
                self._refill()
                if self._tokens >= tokens:
                    self._tokens -= tokens
                    return True
                needed = (tokens - self._tokens) / self.rate

            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                needed = min(needed, remaining)

            if sleeper(min(needed, 1.0)) is False:
                return False

    def __enter__(self) -> TokenBucket:
        self.acquire()
        return self

    def __exit__(self, *exc: Any) -> bool:
        return False


class ConcurrencyLimiter:
    """동시 실행 수를 제한한다 (프로세스 내 스레드 간).

    Args:
        limit: 동시 실행 허용 수
    """

    def __init__(self, limit: int):
        if limit < 1:
            raise ValueError(f"limit 는 1 이상이어야 합니다: {limit}")
        self.limit = limit
        self._sem = threading.BoundedSemaphore(limit)

    def acquire(self, timeout: float | None = None) -> bool:
        return self._sem.acquire(timeout=timeout)  # type: ignore[arg-type]

    def release(self) -> None:
        try:
            self._sem.release()
        except ValueError:
            logger.warning("ConcurrencyLimiter 를 획득 없이 해제하려 했습니다.")

    def __enter__(self) -> ConcurrencyLimiter:
        if not self.acquire():
            raise RateLimitTimeout("동시 실행 허가를 얻지 못했습니다.")
        return self

    def __exit__(self, *exc: Any) -> bool:
        self.release()
        return False


# ──────────────────────────────────────────────────────────────────────────
# 프로세스 간
# ──────────────────────────────────────────────────────────────────────────


class _SqliteLimitBackend:
    """프로세스 간 제한의 공통 SQLite 백엔드."""

    def __init__(self, path: PathLike, timeout: float = 15.0):
        self.path = Path(path)
        self._holder = ConnectionHolder(self.path, timeout)
        self._init_schema()

    @property
    def conn(self) -> sqlite3.Connection:
        return self._holder.conn

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS limit_leases (
                name       TEXT NOT NULL,
                token      TEXT NOT NULL,
                owner_pid  INTEGER NOT NULL,
                expires_at REAL NOT NULL,
                PRIMARY KEY (name, token)
            );
            CREATE INDEX IF NOT EXISTS idx_leases_name ON limit_leases(name);
            CREATE TABLE IF NOT EXISTS limit_buckets (
                name       TEXT PRIMARY KEY,
                tokens     REAL NOT NULL,
                updated_at REAL NOT NULL
            );
            """
        )


class ProcessConcurrencyLimiter:
    """프로세스 간 동시 실행 제한.

    워커가 몇 개의 프로세스로 나뉘어도 **전체 합**이 `limit` 을 넘지 않습니다.

    리스(임대) 방식이라 워커가 갑자기 죽어도 슬롯이 영구히 잠기지 않습니다
    (`lease_sec` 이 지나면 자동 회수).

    Args:
        path: 상태 DB 경로 (여러 제한이 한 파일을 공유해도 된다)
        name: 제한 이름 (예: "downloads")
        limit: 동시 실행 허용 수
        lease_sec: 슬롯 최대 점유 시간. 작업 최대 소요 시간보다 넉넉히 잡으세요.
    """

    def __init__(
        self,
        path: PathLike,
        name: str,
        limit: int,
        lease_sec: float = 600.0,
    ):
        if limit < 1:
            raise ValueError(f"limit 는 1 이상이어야 합니다: {limit}")
        self._backend = _SqliteLimitBackend(path)
        self.name = name
        self.limit = limit
        self.lease_sec = lease_sec
        self._held = threading.local()

    def _purge_expired(self, conn: sqlite3.Connection) -> None:
        """만료된 리스를 회수한다.

        벽시계가 아니라 단조 시계를 쓴다 (`runtime.clock` 참조).
        벽시계는 뒤로 갈 수 있어, 그 순간 리스가 영영 만료되지 않는다.
        """
        rows = conn.execute(
            "SELECT token, expires_at FROM limit_leases WHERE name = ?", (self.name,)
        ).fetchall()
        stale = [r[0] for r in rows if is_expired(float(r[1]), self.lease_sec)]
        if stale:
            conn.executemany(
                "DELETE FROM limit_leases WHERE name = ? AND token = ?",
                [(self.name, t) for t in stale],
            )

    def try_acquire(self) -> str | None:
        """슬롯을 즉시 얻으면 토큰을, 못 얻으면 None 을 반환한다."""
        conn = self._backend.conn
        token = uuid.uuid4().hex
        conn.execute("BEGIN IMMEDIATE")
        try:
            self._purge_expired(conn)
            (count,) = conn.execute(
                "SELECT COUNT(*) FROM limit_leases WHERE name = ?", (self.name,)
            ).fetchone()
            if count >= self.limit:
                conn.execute("COMMIT")
                return None
            conn.execute(
                "INSERT INTO limit_leases (name, token, owner_pid, expires_at) VALUES (?, ?, ?, ?)",
                (self.name, token, os.getpid(), monotonic() + self.lease_sec),
            )
            conn.execute("COMMIT")
            return token
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    def acquire(
        self,
        timeout: float | None = None,
        poll_interval: float = 0.2,
        sleep: Callable[[float], Any] | None = None,
    ) -> str | None:
        """슬롯을 얻을 때까지 대기한다.

        Returns:
            토큰 문자열 / 타임아웃·중단이면 None
        """
        sleeper = sleep or time.sleep
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            token = self.try_acquire()
            if token is not None:
                return token
            if deadline is not None and time.monotonic() >= deadline:
                return None
            if sleeper(poll_interval) is False:
                return None

    def release(self, token: str) -> None:
        """슬롯을 반납한다."""
        self._backend.conn.execute(
            "DELETE FROM limit_leases WHERE name = ? AND token = ?", (self.name, token)
        )

    def renew(self, token: str) -> bool:
        """리스를 연장한다 (작업이 예상보다 길어질 때)."""
        cur = self._backend.conn.execute(
            "UPDATE limit_leases SET expires_at = ? WHERE name = ? AND token = ?",
            (monotonic() + self.lease_sec, self.name, token),
        )
        return cur.rowcount > 0

    def in_use(self) -> int:
        """현재 점유 중인 슬롯 수."""
        conn = self._backend.conn
        self._purge_expired(conn)
        (count,) = conn.execute(
            "SELECT COUNT(*) FROM limit_leases WHERE name = ?", (self.name,)
        ).fetchone()
        return int(count)

    def __enter__(self) -> ProcessConcurrencyLimiter:
        token = self.acquire()
        if token is None:
            raise RateLimitTimeout(f"'{self.name}' 슬롯을 얻지 못했습니다.")
        self._held.token = token
        return self

    def __exit__(self, *exc: Any) -> bool:
        token = getattr(self._held, "token", None)
        if token:
            self.release(token)
            self._held.token = None
        return False


class ProcessTokenBucket:
    """프로세스 간 토큰 버킷 — 전체 합으로 초당 속도를 제한한다.

    Args:
        path: 상태 DB 경로
        name: 제한 이름
        rate: 초당 토큰 보충 수
        burst: 버킷 용량
    """

    def __init__(
        self,
        path: PathLike,
        name: str,
        rate: float,
        burst: float | None = None,
    ):
        if rate <= 0:
            raise ValueError(f"rate 는 0보다 커야 합니다: {rate}")
        self._backend = _SqliteLimitBackend(path)
        self.name = name
        self.rate = float(rate)
        self.burst = float(burst if burst is not None else max(1.0, rate))

    def try_acquire(self, tokens: float = 1.0) -> bool:
        """토큰을 즉시 얻을 수 있으면 얻는다."""
        conn = self._backend.conn
        now = monotonic()
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT tokens, updated_at FROM limit_buckets WHERE name = ?",
                (self.name,),
            ).fetchone()
            if row is None:
                available, updated = self.burst, now
            else:
                available, updated = float(row[0]), float(row[1])
                # elapsed_since 로 감싸 시계 불연속에도 음수 보충이 나오지 않게 한다.
                available = min(self.burst, available + elapsed_since(updated, now) * self.rate)

            if available < tokens:
                conn.execute(
                    "INSERT INTO limit_buckets (name, tokens, updated_at) VALUES (?, ?, ?) "
                    "ON CONFLICT(name) DO UPDATE SET tokens=excluded.tokens, "
                    "updated_at=excluded.updated_at",
                    (self.name, available, now),
                )
                conn.execute("COMMIT")
                return False

            conn.execute(
                "INSERT INTO limit_buckets (name, tokens, updated_at) VALUES (?, ?, ?) "
                "ON CONFLICT(name) DO UPDATE SET tokens=excluded.tokens, "
                "updated_at=excluded.updated_at",
                (self.name, available - tokens, now),
            )
            conn.execute("COMMIT")
            return True
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    def acquire(
        self,
        tokens: float = 1.0,
        timeout: float | None = None,
        poll_interval: float = 0.1,
        sleep: Callable[[float], Any] | None = None,
    ) -> bool:
        """토큰을 얻을 때까지 대기한다."""
        sleeper = sleep or time.sleep
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            if self.try_acquire(tokens):
                return True
            if deadline is not None and time.monotonic() >= deadline:
                return False
            if sleeper(poll_interval) is False:
                return False

    def __enter__(self) -> ProcessTokenBucket:
        self.acquire()
        return self

    def __exit__(self, *exc: Any) -> bool:
        return False


def build_limiter(
    config: Any,
    name: str,
    state_dir: PathLike | None = None,
) -> ProcessConcurrencyLimiter | None:
    """설정에서 프로세스 간 동시성 제한을 만든다.

        limits:
          downloads: 2
          outbound: 4

    Returns:
        설정에 해당 이름이 없으면 None
    """
    from src.core.config import dig

    limit = dig(config, f"limits.{name}")
    if not limit:
        return None
    base = state_dir or dig(config, "paths.state", "./state")
    return ProcessConcurrencyLimiter(Path(base) / "limits.db", name, int(limit))
