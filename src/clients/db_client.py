"""
PostgreSQL 클라이언트

**이번 개조에서 해결한 것**

1. **실패를 `[]` / `None` / `False` 로 삼켰다.**
   `fetch_all` 이 실패해도 빈 리스트를 돌려줘서, 호출자가 "결과 없음"과
   "쿼리 실패"를 구분할 수 없었습니다. 조용한 데이터 손실을 만드는 패턴입니다.
   이제 실패를 분류해 예외로 던집니다.

2. **커넥션 풀이 없었다.**
   태스크마다 새 연결을 맺었습니다. 이제 선택적으로 풀을 씁니다.

3. **대량 적재 수단이 없었다.**
   행마다 왕복하면 그 자체가 병목입니다. `execute_values` 기반
   `bulk_insert` / `executemany` 를 제공합니다.

4. **연결이 끊기면 복구하지 못했다.**
   장시간 상주 워커는 첫 유휴 타임아웃에 죽었습니다.
   이제 사용 전에 유효성을 확인하고 필요하면 재연결합니다.

5. **트랜잭션 경계가 없었다.**
   `execute` 마다 커밋해서, 여러 문장을 원자적으로 묶을 수 없었습니다.

사용법:
    from src.clients.db_client import DbClient

    with DbClient({"host": "...", "database": "...", "user": "...", "password": "..."}) as db:
        rows = db.fetch_all("SELECT * FROM users WHERE active = %s", (True,))

        with db.transaction():                  # 전부 성공하거나 전부 롤백
            db.execute("UPDATE a SET n = n + 1")
            db.execute("INSERT INTO log (msg) VALUES (%s)", ("done",))

        db.bulk_insert("events", [{"id": 1, "kind": "x"}, {"id": 2, "kind": "y"}])
"""

from __future__ import annotations

import logging
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from typing import Any

from src.core.errors import FatalError, RetryableError

logger = logging.getLogger(__name__)

try:
    import psycopg2
    import psycopg2.extras
    import psycopg2.pool
except ImportError:  # 선택적 의존성
    psycopg2 = None  # type: ignore[assignment]


class DbClient:
    """PostgreSQL 클라이언트.

    Args:
        db_config: `{"host", "port", "database", "user", "password", ...}`
        pool_size: 0이면 단일 연결, 1 이상이면 그 크기의 커넥션 풀
        autocommit: True(기본)면 문장마다 커밋. `transaction()` 안에서는 무시된다.
        raise_on_error: True(기본)면 실패를 예외로 던진다.
                        False 면 옛 동작(빈 결과 / False)을 유지한다.
    """

    def __init__(
        self,
        db_config: Mapping[str, Any],
        *,
        pool_size: int = 0,
        autocommit: bool = True,
        raise_on_error: bool = True,
    ):
        if psycopg2 is None:
            raise ImportError("psycopg2 가 필요합니다. pip install psycopg2-binary")

        self._db_config = dict(db_config)
        self._pool_size = pool_size
        self._autocommit = autocommit
        self._raise_on_error = raise_on_error

        self._pool: Any = None
        self._connection: Any = None
        self._in_transaction = False

    # ── 연결 ────────────────────────────────────────────────────────
    def connect(self) -> None:
        """DB 에 연결한다 (풀을 쓰면 풀을 만든다)."""
        try:
            if self._pool_size > 0:
                self._pool = psycopg2.pool.ThreadedConnectionPool(
                    minconn=1, maxconn=self._pool_size, **self._db_config
                )
                logger.debug("DB 커넥션 풀 생성 (maxconn=%d)", self._pool_size)
            else:
                self._connection = psycopg2.connect(**self._db_config)
            logger.info("DB 연결 성공: %s", self._db_config.get("host", "unknown"))
        except psycopg2.OperationalError as e:
            # 접속 불가 — 네트워크·기동 지연이면 재시도 가치가 있다.
            self.close()
            raise RetryableError(f"DB 연결 실패: {e}") from e
        except psycopg2.Error as e:
            self.close()
            raise FatalError(f"DB 연결 설정 오류: {e}") from e

    def _acquire(self) -> Any:
        """사용 가능한 연결을 얻는다 (끊겼으면 재연결)."""
        if self._pool is not None:
            return self._pool.getconn()

        if self._connection is None:
            self.connect()
        elif self._connection.closed:
            logger.warning("DB 연결이 끊겨 재연결합니다.")
            self._connection = None
            self.connect()
        return self._connection

    def _release(self, conn: Any) -> None:
        if self._pool is not None and not self._in_transaction:
            self._pool.putconn(conn)

    @contextmanager
    def _cursor(self) -> Iterator[Any]:
        """커서를 빌려 쓴다."""
        conn = self._acquire()
        cursor = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
        try:
            yield cursor
            if self._autocommit and not self._in_transaction:
                conn.commit()
        except BaseException:
            if not self._in_transaction:
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise
        finally:
            try:
                cursor.close()
            except Exception:
                pass
            self._release(conn)

    # ── 트랜잭션 ────────────────────────────────────────────────────
    @contextmanager
    def transaction(self) -> Iterator[DbClient]:
        """여러 문장을 하나의 트랜잭션으로 묶는다.

        블록을 정상적으로 빠져나오면 커밋, 예외가 나면 롤백합니다.
        """
        conn = self._acquire()
        previous = self._in_transaction
        self._in_transaction = True
        try:
            yield self
            conn.commit()
        except BaseException:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._in_transaction = previous
            self._release(conn)

    # ── 조회 ────────────────────────────────────────────────────────
    def fetch_all(self, query: str, params: Sequence | None = None) -> list[dict[str, Any]]:
        """SELECT 결과 전체를 반환한다.

        Raises:
            RetryableError / FatalError: 쿼리 실패 (raise_on_error=True 일 때)
        """
        try:
            with self._cursor() as cursor:
                cursor.execute(query, params)
                return [dict(row) for row in cursor.fetchall()]
        except psycopg2.Error as e:
            return self._fail(query, e, default=[])

    def fetch_one(self, query: str, params: Sequence | None = None) -> dict[str, Any] | None:
        """SELECT 결과 첫 행을 반환한다 (없으면 None)."""
        try:
            with self._cursor() as cursor:
                cursor.execute(query, params)
                row = cursor.fetchone()
                return dict(row) if row else None
        except psycopg2.Error as e:
            return self._fail(query, e, default=None)

    def fetch_iter(
        self, query: str, params: Sequence | None = None, batch_size: int = 1000
    ) -> Iterator[dict[str, Any]]:
        """결과를 배치 단위로 스트리밍한다.

        결과가 큰 쿼리를 `fetch_all` 로 받으면 전부 메모리에 올라갑니다.
        """
        conn = self._acquire()
        # named cursor 를 써야 서버 사이드 커서가 된다.
        cursor = conn.cursor(name=f"stream_{id(self)}", cursor_factory=psycopg2.extras.DictCursor)
        cursor.itersize = batch_size
        try:
            cursor.execute(query, params)
            for row in cursor:
                yield dict(row)
        except psycopg2.Error as e:
            self._fail(query, e, default=None)
        finally:
            try:
                cursor.close()
            except Exception:
                pass
            if not self._in_transaction:
                try:
                    conn.commit()
                except Exception:
                    pass
            self._release(conn)

    # ── 변경 ────────────────────────────────────────────────────────
    def execute(self, query: str, params: Sequence | None = None) -> int:
        """INSERT/UPDATE/DELETE 를 실행하고 영향받은 행 수를 반환한다.

        과거에는 bool 을 반환해 "몇 건이 바뀌었는지" 알 수 없었습니다.
        """
        try:
            with self._cursor() as cursor:
                cursor.execute(query, params)
                return cursor.rowcount
        except psycopg2.Error as e:
            return self._fail(query, e, default=0)

    def execute_many(self, query: str, param_list: Sequence[Sequence]) -> int:
        """같은 쿼리를 여러 파라미터로 실행한다."""
        if not param_list:
            return 0
        try:
            with self._cursor() as cursor:
                psycopg2.extras.execute_batch(cursor, query, param_list)
                return len(param_list)
        except psycopg2.Error as e:
            return self._fail(query, e, default=0)

    def bulk_insert(
        self,
        table: str,
        rows: Sequence[Mapping[str, Any]],
        *,
        on_conflict: str | None = None,
        page_size: int = 1000,
    ) -> int:
        """여러 행을 한 번에 적재한다.

        Args:
            table: 대상 테이블
            rows: 딕셔너리 목록 (첫 행의 키가 컬럼 순서가 된다)
            on_conflict: 예: `"(id) DO UPDATE SET n = EXCLUDED.n"`
            page_size: 한 번에 보낼 행 수

        Returns:
            적재한 행 수
        """
        if not rows:
            return 0

        columns = list(rows[0].keys())
        column_sql = ", ".join(f'"{c}"' for c in columns)
        conflict_sql = f" ON CONFLICT {on_conflict}" if on_conflict else ""
        query = f'INSERT INTO "{table}" ({column_sql}) VALUES %s{conflict_sql}'
        values = [tuple(row.get(c) for c in columns) for row in rows]

        try:
            with self._cursor() as cursor:
                psycopg2.extras.execute_values(cursor, query, values, page_size=page_size)
                return len(values)
        except psycopg2.Error as e:
            return self._fail(query, e, default=0)

    # ── 실패 처리 ────────────────────────────────────────────────────
    def _fail(self, query: str, exc: Exception, default: Any) -> Any:
        """쿼리 실패를 분류한다."""
        snippet = " ".join(query.split())[:160]

        if isinstance(exc, (psycopg2.OperationalError, psycopg2.InterfaceError)):
            error: Exception = RetryableError(f"DB 연결 문제로 쿼리 실패: {snippet} — {exc}")
        elif isinstance(exc, psycopg2.IntegrityError):
            # 제약 위반 — 같은 데이터로 다시 해도 같다.
            error = FatalError(f"무결성 제약 위반: {snippet} — {exc}")
        elif isinstance(exc, psycopg2.ProgrammingError):
            error = FatalError(f"쿼리 오류: {snippet} — {exc}")
        else:
            error = RetryableError(f"쿼리 실패: {snippet} — {exc}")

        if self._raise_on_error:
            raise error from exc
        logger.error("%s", error)
        return default

    # ── 자원 ────────────────────────────────────────────────────────
    def close(self) -> None:
        """연결과 풀을 정리한다."""
        if self._pool is not None:
            try:
                self._pool.closeall()
            except Exception:
                pass
            self._pool = None
        if self._connection is not None:
            try:
                self._connection.close()
            except Exception:
                pass
            self._connection = None

    def __enter__(self) -> DbClient:
        self.connect()
        return self

    def __exit__(self, *exc: Any) -> bool:
        self.close()
        return False

    def __repr__(self) -> str:
        mode = f"pool({self._pool_size})" if self._pool_size else "single"
        return f"<DbClient {self._db_config.get('host', '?')} {mode}>"
