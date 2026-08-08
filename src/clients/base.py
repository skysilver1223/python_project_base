"""
클라이언트 프로토콜

**해결하는 문제**

클라이언트가 구체 구현으로만 존재하면 두 가지가 막힙니다.

1. **교체 불가** — PostgreSQL 을 쓰다 MySQL 로 바꾸려면 태스크 코드를 다 고쳐야 합니다.
2. **테스트 불가** — 실제 DB·API 없이는 태스크를 테스트할 수 없습니다.

여기 정의한 프로토콜을 상대로 코딩하면 구현을 갈아끼울 수 있습니다.
`typing.Protocol` 이므로 상속할 필요 없이 **메서드 시그니처만 맞으면** 됩니다
(구조적 서브타이핑). 기존 클라이언트를 고치지 않아도 그대로 만족합니다.

**에러 정책**

모든 구현은 실패를 `None` 이나 `[]` 로 삼키지 말고
`src.core.errors` 의 예외로 분류해야 합니다.

    RetryableError   5xx, 타임아웃, 연결 실패 — 나중에 다시 하면 될 수 있다
    RateLimited      429 — retry_after 를 실어 보낸다
    FatalError       4xx(인증/권한/잘못된 요청) — 다시 해도 같다

"빈 결과"와 "실패"를 구분할 수 없으면 조용한 데이터 손실이 생깁니다.

사용법:
    from src.clients.base import HttpLike

    class MyTask(BaseTask):
        def __init__(self, *args, http: HttpLike = None, **kwargs):
            super().__init__(*args, **kwargs)
            self.http = http or HttpClient()
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import (
    Any,
    Protocol,
    runtime_checkable,
)


@runtime_checkable
class Closeable(Protocol):
    """자원을 정리할 수 있는 객체."""

    def close(self) -> None: ...


@runtime_checkable
class HttpLike(Protocol):
    """HTTP 클라이언트.

    구현은 실패 시 예외를 던지거나(`raise_on_error=True`)
    None 을 반환할 수 있습니다. 새 코드는 예외 방식을 쓰십시오.
    """

    def get(self, url: str, **kwargs: Any) -> Any: ...

    def post(self, url: str, **kwargs: Any) -> Any: ...

    def put(self, url: str, **kwargs: Any) -> Any: ...

    def delete(self, url: str, **kwargs: Any) -> Any: ...

    def close(self) -> None: ...


@runtime_checkable
class StoreLike(Protocol):
    """레코드 저장소 (RDB, 문서 DB, 검색엔진 등).

    쿼리 문법은 백엔드마다 다르므로 프로토콜은 **동작**만 규정합니다.
    """

    def fetch_all(self, query: Any, params: Any = None) -> list[dict[str, Any]]: ...

    def fetch_one(self, query: Any, params: Any = None) -> dict[str, Any] | None: ...

    def execute(self, query: Any, params: Any = None) -> int: ...

    def close(self) -> None: ...


@runtime_checkable
class BulkStoreLike(StoreLike, Protocol):
    """대량 적재를 지원하는 저장소.

    행마다 왕복하면 대량 처리에서 그 자체가 병목이 됩니다.
    """

    def bulk_insert(self, table: str, rows: Sequence[Mapping[str, Any]]) -> int: ...


@runtime_checkable
class CacheLike(Protocol):
    """키-값 캐시."""

    def get(self, key: str) -> Any | None: ...

    def set(self, key: str, value: Any, ttl: int | None = None) -> None: ...

    def delete(self, key: str) -> bool: ...

    def close(self) -> None: ...


@runtime_checkable
class QueueLike(Protocol):
    """메시지 큐 (consumer 모드가 소비하는 대상).

    `ack`/`nack` 을 분리한 이유: 처리에 실패한 메시지를 되돌려 재처리하거나
    DLQ 로 보낼 수 있어야 합니다. 자동 ack 는 실패한 메시지를 잃습니다.
    """

    def receive(self, max_messages: int = 1, timeout: float = 1.0) -> list[Any]: ...

    def ack(self, message: Any) -> None: ...

    def nack(self, message: Any, requeue: bool = True) -> None: ...

    def close(self) -> None: ...


def close_quietly(*resources: Any) -> None:
    """자원들을 조용히 닫는다 (teardown 에서 쓴다).

    정리 중 예외로 다른 자원 정리가 막히면 안 됩니다.
    """
    import logging

    logger = logging.getLogger(__name__)
    for resource in resources:
        if resource is None:
            continue
        closer = getattr(resource, "close", None)
        if closer is None:
            continue
        try:
            closer()
        except Exception:
            logger.debug("자원 정리 실패: %r", resource, exc_info=True)
