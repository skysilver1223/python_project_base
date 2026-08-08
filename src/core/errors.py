"""
예외 계층

베이스 전반에서 "이 실패를 재시도해도 되는가"를 **타입으로** 판단할 수 있게 합니다.
클라이언트가 실패를 `None`이나 `[]`로 돌려주면 호출자는 "빈 결과"와 "실패"를 구분할 수
없고, 그 구분 불가가 조용한 데이터 손실로 이어집니다. 실패는 삼키지 말고 분류합니다.

분류 기준:
    RetryableError   — 같은 요청을 나중에 다시 하면 성공할 수 있다 (일시적)
    FatalError       — 다시 해도 같은 결과다. 즉시 중단해야 한다 (설정 오류, 인증 실패)
    PermanentFailure — 이 **항목**은 영구 실패지만 작업 전체는 계속 진행한다
    QuotaExceeded    — 외부 쿼터 소진. 오늘(또는 reset_at 까지)은 재시도 무의미

사용법:
    from src.core.errors import RetryableError, FatalError

    if resp.status_code == 429:
        raise RateLimited(retry_after=resp.headers.get("Retry-After"))
    if resp.status_code >= 500:
        raise RetryableError(f"서버 오류: {resp.status_code}")
    if resp.status_code == 401:
        raise FatalError("인증 실패 — 재시도해도 소용없음")
"""

from __future__ import annotations

from typing import Any


class BaseProjectError(Exception):
    """베이스 프로젝트의 모든 예외의 최상위."""


# ──────────────────────────────────────────────────────────────────────────
# 설정 / 기동
# ──────────────────────────────────────────────────────────────────────────


class ConfigError(BaseProjectError):
    """설정이 없거나, 잘못되었거나, 서로 모순되는 경우."""


class TaskLoadError(BaseProjectError):
    """태스크 모듈/클래스를 로드하지 못한 경우."""


# ──────────────────────────────────────────────────────────────────────────
# 실행 중 실패
# ──────────────────────────────────────────────────────────────────────────


class FatalError(BaseProjectError):
    """재시도가 무의미한 실패. 호출자는 즉시 중단해야 한다."""


class RetryableError(BaseProjectError):
    """일시적 실패. 백오프 후 재시도할 수 있다.

    Args:
        message: 사람이 읽을 설명
        retry_after: 서버가 알려준 대기 시간(초). None이면 백오프 정책을 따른다.
    """

    def __init__(self, message: str = "", retry_after: float | None = None):
        super().__init__(message)
        self.retry_after = retry_after


class OperationTimeout(RetryableError):
    """작업이 제한 시간 안에 끝나지 않음."""


class RateLimited(RetryableError):
    """레이트리밋에 걸림 (HTTP 429 등).

    `retry_after`가 있으면 재시도 로직이 백오프 대신 그 값을 우선한다.
    """


class QuotaExceeded(BaseProjectError):
    """외부 API 쿼터 소진. 리셋 전까지는 재시도해도 실패한다.

    Args:
        message: 설명
        reset_at: 쿼터가 회복되는 시각 (epoch seconds). 모르면 None.
        key_hint: 어떤 키가 소진됐는지에 대한 **마스킹된** 힌트 (원문 금지)
    """

    def __init__(
        self,
        message: str = "",
        reset_at: float | None = None,
        key_hint: str | None = None,
    ):
        super().__init__(message)
        self.reset_at = reset_at
        self.key_hint = key_hint


class PermanentFailure(BaseProjectError):
    """이 항목은 회복 불가능하다. 재시도 대상에서 제외한다.

    작업 전체를 중단시키지는 않는다. 원장(`runtime.ledger`)이 이 예외를 보고
    해당 항목을 permanent 로 마킹한다.

    Args:
        message: 설명
        item_id: 실패한 항목 식별자
    """

    def __init__(self, message: str = "", item_id: Any | None = None):
        super().__init__(message)
        self.item_id = item_id


# ──────────────────────────────────────────────────────────────────────────
# 중단 신호
# ──────────────────────────────────────────────────────────────────────────


class GracefulExit(BaseException):
    """협조적 중단 요청.

    `Exception`이 아니라 `BaseException`을 상속하는 것은 의도적입니다.
    태스크 루프에는 보통 `except Exception:`이 있는데, 여기에 걸려 삼켜지면
    중단 신호가 무시되고 워커가 SIGKILL 될 때까지 살아남습니다.
    `KeyboardInterrupt`/`SystemExit`와 같은 이유로 같은 위치에 둡니다.
    """


def is_retryable(exc: BaseException) -> bool:
    """예외가 재시도 가능한 종류인지 판정합니다."""
    return isinstance(exc, RetryableError)
