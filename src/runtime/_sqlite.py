"""
SQLite 연결 헬퍼 (내부용)

상태 저장소와 레이트리밋이 공유하는 연결 준비 로직입니다.

**순서가 중요합니다.**

`PRAGMA journal_mode=WAL` 은 짧게 배타 잠금을 잡습니다. 워커 여러 개가
동시에 기동하면 이 지점에서 서로 부딪히는데, `busy_timeout` 을 그 **뒤에**
설정하면 첫 PRAGMA 에는 대기 시간이 적용되지 않아 곧바로
`sqlite3.OperationalError: database is locked` 로 죽습니다.

그래서 `busy_timeout` 을 **가장 먼저** 겁니다.

또 fork 된 자식이 부모의 연결을 물려받아 쓰면 DB 가 손상됩니다.
연결은 항상 스레드/프로세스 로컬로 만들고, PID 가 바뀌면 새로 엽니다.
"""

from __future__ import annotations

import logging
import os
import sqlite3
import threading
from pathlib import Path

logger = logging.getLogger(__name__)

PathLike = str | Path


def connect(path: PathLike, timeout: float = 15.0) -> sqlite3.Connection:
    """WAL 모드로 SQLite 연결을 연다.

    Args:
        path: DB 파일 경로
        timeout: 잠금 대기 시간(초)
    """
    conn = sqlite3.connect(str(path), timeout=timeout, isolation_level=None)

    # 1) 잠금 대기부터 건다 — 아래 PRAGMA 들이 잠금을 필요로 한다.
    conn.execute(f"PRAGMA busy_timeout={int(timeout * 1000)}")

    # 2) WAL: 읽기와 쓰기가 서로를 막지 않는다.
    #    네트워크 파일시스템 등 WAL 을 지원하지 않는 환경에서는 실패할 수 있으므로
    #    실패해도 동작은 계속한다 (성능만 떨어지고 정확성은 유지된다).
    try:
        conn.execute("PRAGMA journal_mode=WAL")
    except sqlite3.OperationalError as e:
        logger.debug("WAL 모드를 켜지 못했습니다 (%s): %s", path, e)

    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


class ConnectionHolder:
    """스레드·프로세스별 연결을 관리한다.

    SQLite 연결은 스레드 간에 공유하면 안 되고, fork 를 건너 재사용해도
    안 됩니다. PID 를 기억해 두었다가 달라지면 새로 엽니다.
    """

    def __init__(self, path: PathLike, timeout: float = 15.0):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._timeout = timeout
        self._local = threading.local()

    @property
    def conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        pid = getattr(self._local, "pid", None)
        if conn is None or pid != os.getpid():
            if conn is not None and pid == os.getpid():
                try:
                    conn.close()
                except Exception:
                    pass
            conn = connect(self.path, self._timeout)
            self._local.conn = conn
            self._local.pid = os.getpid()
        return conn

    def close(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
            self._local.conn = None
