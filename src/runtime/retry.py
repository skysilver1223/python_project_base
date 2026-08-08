"""
재시도 — 지수 백오프 + 지터

**왜 지터가 필요한가**

워커 N개가 동시에 같은 외부 서비스에 실패하면, 백오프만 있고 지터가 없을 때
모두 정확히 같은 시각에 재시도합니다. 그러면 회복하려는 서비스에 주기적인
부하 파도를 만들어 회복을 방해합니다. 지터는 그 파도를 흩뜨립니다.

**무엇을 재시도할 것인가**

기본은 `RetryableError` 계열만입니다. 모든 예외를 재시도하면
설정 오류나 인증 실패처럼 **다시 해도 똑같은 실패**까지 반복하게 됩니다.
`RateLimited.retry_after` 가 있으면 계산된 백오프 대신 그 값을 존중합니다.

사용법:
    from src.runtime.retry import retry, retry_call
    from src.core.errors import RetryableError

    @retry(attempts=5, base_delay=1.0)
    def fetch(url):
        resp = client.get(url)
        if resp.status_code >= 500:
            raise RetryableError(f"서버 오류 {resp.status_code}")
        return resp

    # 데코레이터 없이
    result = retry_call(fetch, "https://...", attempts=3)
"""

from __future__ import annotations

import functools
import logging
import random
import time
from collections.abc import Callable
from typing import Any, TypeVar

from src.core.errors import GracefulExit, RetryableError

logger = logging.getLogger(__name__)

T = TypeVar("T")

DEFAULT_ATTEMPTS = 3
DEFAULT_BASE_DELAY = 1.0
DEFAULT_MAX_DELAY = 60.0
DEFAULT_JITTER = 0.25  # ±25%


class RetryExhausted(RetryableError):
    """모든 재시도를 소진했다.

    Attributes:
        attempts: 시도 횟수
        last_error: 마지막으로 발생한 예외
    """

    def __init__(self, message: str, attempts: int, last_error: BaseException):
        super().__init__(message)
        self.attempts = attempts
        self.last_error = last_error


def compute_delay(
    attempt: int,
    base_delay: float = DEFAULT_BASE_DELAY,
    max_delay: float = DEFAULT_MAX_DELAY,
    jitter: float = DEFAULT_JITTER,
) -> float:
    """`attempt` 번째 재시도 전 대기 시간을 계산한다 (attempt 는 1부터).

    지수적으로 증가하되 `max_delay` 를 넘지 않고, ±jitter 비율로 흔듭니다.
    """
    delay = min(base_delay * (2 ** max(0, attempt - 1)), max_delay)
    if jitter > 0:
        delay *= random.uniform(1.0 - jitter, 1.0 + jitter)
    return max(0.0, delay)


def retry_call(
    fn: Callable[..., T],
    *args: Any,
    attempts: int = DEFAULT_ATTEMPTS,
    base_delay: float = DEFAULT_BASE_DELAY,
    max_delay: float = DEFAULT_MAX_DELAY,
    jitter: float = DEFAULT_JITTER,
    retry_on: type[BaseException] | tuple[type[BaseException], ...] = RetryableError,
    on_retry: Callable[[int, BaseException, float], None] | None = None,
    sleep: Callable[[float], Any] | None = None,
    **kwargs: Any,
) -> T:
    """함수를 재시도와 함께 호출한다.

    Args:
        fn: 호출할 함수
        attempts: 총 시도 횟수 (1이면 재시도 없음)
        base_delay: 첫 재시도 대기 시간
        max_delay: 대기 시간 상한
        jitter: 지터 비율 (0~1)
        retry_on: 재시도할 예외 타입
        on_retry: `(attempt, exc, delay)` 콜백
        sleep: 대기 함수. 중단 가능하게 하려면 `task.stop.sleep` 을 넘기세요.
               False 를 반환하면 중단 요청으로 보고 재시도를 멈춥니다.

    Raises:
        RetryExhausted: 모든 시도가 실패한 경우
    """
    if attempts < 1:
        raise ValueError(f"attempts 는 1 이상이어야 합니다: {attempts}")

    sleeper = sleep or time.sleep
    last_error: BaseException | None = None

    for attempt in range(1, attempts + 1):
        try:
            return fn(*args, **kwargs)
        except GracefulExit:
            # 중단 신호는 재시도 대상이 아니다 — 즉시 전파한다.
            raise
        except retry_on as e:  # type: ignore[misc]
            last_error = e
            if attempt >= attempts:
                break

            # 서버가 알려준 대기 시간이 있으면 그것을 우선한다.
            retry_after = getattr(e, "retry_after", None)
            if retry_after is not None:
                try:
                    delay = max(0.0, float(retry_after))
                except (TypeError, ValueError):
                    delay = compute_delay(attempt, base_delay, max_delay, jitter)
            else:
                delay = compute_delay(attempt, base_delay, max_delay, jitter)

            logger.warning(
                "%s 실패 (%d/%d): %s — %.1f초 후 재시도",
                getattr(fn, "__name__", repr(fn)),
                attempt,
                attempts,
                e,
                delay,
            )
            if on_retry is not None:
                try:
                    on_retry(attempt, e, delay)
                except Exception:
                    logger.exception("on_retry 콜백 실패")

            result = sleeper(delay)
            if result is False:
                # 중단 가능한 sleep 이 중단을 알렸다.
                logger.info("재시도 대기 중 중단 신호를 받아 재시도를 멈춥니다.")
                break

    name = getattr(fn, "__name__", repr(fn))
    raise RetryExhausted(
        f"{name} 이(가) {attempts}회 시도 후에도 실패했습니다: {last_error}",
        attempts=attempts,
        last_error=last_error,  # type: ignore[arg-type]
    ) from last_error


def retry(
    attempts: int = DEFAULT_ATTEMPTS,
    base_delay: float = DEFAULT_BASE_DELAY,
    max_delay: float = DEFAULT_MAX_DELAY,
    jitter: float = DEFAULT_JITTER,
    retry_on: type[BaseException] | tuple[type[BaseException], ...] = RetryableError,
    on_retry: Callable[[int, BaseException, float], None] | None = None,
) -> Callable[[Callable[..., T]], Callable[..., T]]:
    """재시도 데코레이터.

    @retry(attempts=5, base_delay=2.0)
    def fetch():
        ...
    """

    def decorator(fn: Callable[..., T]) -> Callable[..., T]:
        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> T:
            return retry_call(
                fn,
                *args,
                attempts=attempts,
                base_delay=base_delay,
                max_delay=max_delay,
                jitter=jitter,
                retry_on=retry_on,
                on_retry=on_retry,
                **kwargs,
            )

        return wrapper

    return decorator


def parse_retry_after(value: Any) -> float | None:
    """HTTP `Retry-After` 헤더를 초로 변환한다.

    초 단위 정수와 HTTP-date 형식을 모두 지원합니다.
    """
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        return max(0.0, float(text))
    except ValueError:
        pass
    try:
        from email.utils import parsedate_to_datetime

        target = parsedate_to_datetime(text)
        if target is None:
            return None
        from datetime import datetime, timezone

        now = datetime.now(target.tzinfo or timezone.utc)
        return max(0.0, (target - now).total_seconds())
    except (TypeError, ValueError):
        return None
