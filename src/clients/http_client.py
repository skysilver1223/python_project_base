"""
HTTP 클라이언트

`requests` 기반 범용 REST 클라이언트입니다.

**이번 개조에서 해결한 것**

1. **429 가 재시도 대상에 없었다.**
   외부 API 를 쓰는 백엔드에서 가장 중요한 상태 코드가 빠져 있었습니다.
   이제 429 를 재시도하고 `Retry-After` 헤더를 존중합니다.

2. **커넥션 풀이 기본값 10 이었다.**
   동시 요청이 10을 넘으면 커넥션이 버려지고 재수립됩니다
   (`Connection pool is full` 경고의 원인). 이제 인자로 조정합니다.

3. **타임아웃이 단일 값이었다.**
   "연결은 3초 안에, 응답은 60초까지"를 표현할 수 없었습니다.
   이제 `(connect, read)` 튜플을 받습니다.

4. **모든 에러에서 `None` 을 반환했다.**
   호출자가 타임아웃·연결실패·4xx 를 구분할 수 없고, 4xx 응답은 그대로
   반환되어 `None` 체크와 `status_code` 체크를 둘 다 해야 했습니다.
   이제 기본적으로 예외를 던지고 실패를 **분류**합니다.

   기존 호출부와의 호환을 위해 `raise_on_error=False` 로 옛 동작을 유지할 수 있습니다.

사용법:
    from src.clients.http_client import HttpClient
    from src.core.errors import RetryableError, FatalError

    client = HttpClient(timeout=(3, 30), pool_maxsize=20)
    try:
        resp = client.get("https://api.example.com/data")
    except RetryableError:
        ...      # 나중에 다시 시도
    except FatalError:
        ...      # 재시도 무의미

    # 옛 방식 (에러 시 None)
    legacy = HttpClient(raise_on_error=False)
"""

from __future__ import annotations

import logging
from typing import Any

from src.core.errors import FatalError, OperationTimeout, RateLimited, RetryableError
from src.runtime.retry import parse_retry_after

logger = logging.getLogger(__name__)

try:
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry
except ImportError:  # 선택적 의존성
    requests = None  # type: ignore[assignment]

#: 재시도 가치가 있는 상태 코드. 429 가 포함되어야 한다.
RETRYABLE_STATUS = (408, 425, 429, 500, 502, 503, 504)

TimeoutType = float | tuple[float, float]


class HttpClient:
    """범용 REST 클라이언트.

    Args:
        timeout: `30.0` 또는 `(connect, read)` 튜플
        max_retries: urllib3 수준 자동 재시도 횟수
        backoff_factor: 재시도 간 대기 계수
        default_headers: 모든 요청에 붙는 헤더
        pool_connections: 호스트별 커넥션 풀 수
        pool_maxsize: 풀당 최대 커넥션. **동시 요청 수 이상으로 잡으세요.**
        raise_on_error: True(기본)면 실패를 예외로 분류해 던진다.
                        False 면 옛 동작(에러 시 None)을 유지한다.
        raise_for_status: True 면 4xx/5xx 응답도 예외로 만든다.
    """

    def __init__(
        self,
        timeout: TimeoutType = 30.0,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        default_headers: dict[str, str] | None = None,
        *,
        pool_connections: int = 10,
        pool_maxsize: int = 20,
        raise_on_error: bool = True,
        raise_for_status: bool = True,
    ):
        if requests is None:
            raise ImportError("requests 가 필요합니다. pip install requests")

        self._timeout = timeout
        self._raise_on_error = raise_on_error
        self._raise_for_status = raise_for_status
        self._closed = False
        self._session = requests.Session()

        if default_headers:
            self._session.headers.update(default_headers)

        retry_strategy = Retry(
            total=max_retries,
            backoff_factor=backoff_factor,
            status_forcelist=list(RETRYABLE_STATUS),
            allowed_methods=["GET", "HEAD", "OPTIONS", "POST", "PUT", "DELETE", "PATCH"],
            # 서버가 Retry-After 를 주면 백오프 대신 그 값을 따른다.
            respect_retry_after_header=True,
            raise_on_status=False,
        )
        adapter = HTTPAdapter(
            max_retries=retry_strategy,
            pool_connections=pool_connections,
            pool_maxsize=pool_maxsize,
        )
        self._session.mount("http://", adapter)
        self._session.mount("https://", adapter)

    # ── 메서드 ──────────────────────────────────────────────────────
    def get(self, url: str, **kwargs: Any) -> Any:
        return self.request("GET", url, **kwargs)

    def post(self, url: str, **kwargs: Any) -> Any:
        return self.request("POST", url, **kwargs)

    def put(self, url: str, **kwargs: Any) -> Any:
        return self.request("PUT", url, **kwargs)

    def patch(self, url: str, **kwargs: Any) -> Any:
        return self.request("PATCH", url, **kwargs)

    def delete(self, url: str, **kwargs: Any) -> Any:
        return self.request("DELETE", url, **kwargs)

    def request(self, method: str, url: str, **kwargs: Any) -> Any:
        """공통 요청. 실패를 분류해 예외로 던진다.

        Raises:
            RateLimited: 429 (`retry_after` 포함)
            RetryableError: 5xx, 타임아웃, 연결 실패
            FatalError: 그 외 4xx (인증·권한·잘못된 요청)
        """
        if self._closed:
            raise RuntimeError("이미 닫힌 HttpClient 입니다.")

        kwargs.setdefault("timeout", self._timeout)
        try:
            response = self._session.request(method, url, **kwargs)
        except requests.exceptions.Timeout as e:
            return self._fail(OperationTimeout(f"{method} {url} 타임아웃 ({self._timeout})"), e)
        except requests.exceptions.ConnectionError as e:
            return self._fail(RetryableError(f"{method} {url} 연결 실패: {e}"), e)
        except requests.exceptions.RequestException as e:
            return self._fail(RetryableError(f"{method} {url} 요청 실패: {e}"), e)

        logger.debug("HTTP %s %s → %s", method, url, response.status_code)

        if self._raise_for_status and response.status_code >= 400:
            return self._fail(self._classify(method, url, response), None, response)
        return response

    # ── 실패 분류 ────────────────────────────────────────────────────
    @staticmethod
    def _classify(method: str, url: str, response: Any) -> Exception:
        """상태 코드를 예외로 분류한다."""
        status = response.status_code
        body = (response.text or "")[:200]

        if status == 429:
            return RateLimited(
                f"{method} {url} 레이트리밋 (429): {body}",
                retry_after=parse_retry_after(response.headers.get("Retry-After")),
            )
        if status in RETRYABLE_STATUS:
            return RetryableError(
                f"{method} {url} 일시적 오류 ({status}): {body}",
                retry_after=parse_retry_after(response.headers.get("Retry-After")),
            )
        if 400 <= status < 500:
            # 인증·권한·잘못된 요청 — 같은 요청을 다시 보내도 결과가 같다.
            return FatalError(f"{method} {url} 요청 오류 ({status}): {body}")
        return RetryableError(f"{method} {url} 서버 오류 ({status}): {body}")

    def _fail(
        self, error: Exception, cause: BaseException | None = None, response: Any = None
    ) -> Any:
        """에러 정책에 따라 예외를 던지거나 None/응답을 반환한다."""
        if self._raise_on_error:
            raise error from cause
        # 옛 동작: 통신 실패는 None, HTTP 오류 응답은 그대로 반환
        logger.warning("%s", error)
        return response

    # ── 자원 ────────────────────────────────────────────────────────
    def close(self) -> None:
        if not self._closed:
            self._session.close()
            self._closed = True

    def __enter__(self) -> HttpClient:
        return self

    def __exit__(self, *exc: Any) -> bool:
        self.close()
        return False

    def __repr__(self) -> str:
        return f"<HttpClient timeout={self._timeout} closed={self._closed}>"
