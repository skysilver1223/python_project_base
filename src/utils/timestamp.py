"""
시간 관련 유틸리티 모듈

자주 사용되는 시간 관련 함수들을 모듈 레벨 함수로 제공합니다.
기존 Timestamp 클래스의 self 참조 버그 및 Deprecated API 사용 문제를 해결합니다.

사용법:
    from src.utils.timestamp import get_now, get_utc_now, get_file_date, time_gap_seconds
"""

from datetime import datetime, timezone


def get_now() -> datetime:
    """현재 로컬 시간을 datetime 객체로 반환합니다."""
    return datetime.now()


def get_now_timestamp() -> float:
    """현재 시간을 POSIX timestamp (float)로 반환합니다."""
    return datetime.now().timestamp()


def get_utc_now() -> datetime:
    """현재 UTC 시간을 timezone-aware datetime 객체로 반환합니다."""
    return datetime.now(timezone.utc)


def get_utc_now_string(fmt: str = "%Y-%m-%d %H:%M:%S") -> str:
    """현재 UTC 시간을 문자열로 반환합니다."""
    return datetime.now(timezone.utc).strftime(fmt)


def get_file_date(fmt: str = "%Y%m%d") -> str:
    """로그 파일명 등에 사용할 날짜 문자열을 반환합니다."""
    return datetime.now().strftime(fmt)


def unix_to_utc_string(unix_timestamp: float, fmt: str = "%Y-%m-%d %H:%M:%S") -> str:
    """
    Unix 타임스탬프를 UTC 문자열로 변환합니다.

    Note:
        Python 3.12+에서 deprecated된 utcfromtimestamp() 대신
        fromtimestamp(ts, tz=timezone.utc)를 사용합니다.

    Args:
        unix_timestamp: Unix 타임스탬프 (초)
        fmt: 출력 포맷

    Returns:
        UTC 시간 문자열
    """
    return datetime.fromtimestamp(unix_timestamp, tz=timezone.utc).strftime(fmt)


def time_gap_seconds(time1: str, time2: str, fmt: str = "%Y-%m-%d %H:%M:%S") -> float:
    """
    두 시간 문자열의 차이를 초 단위로 반환합니다.

    Args:
        time1: 첫 번째 시간 문자열
        time2: 두 번째 시간 문자열
        fmt: 시간 포맷

    Returns:
        시간 차이 (초). time1 - time2
    """
    t1 = datetime.strptime(time1, fmt)
    t2 = datetime.strptime(time2, fmt)
    return (t1 - t2).total_seconds()


def format_duration(seconds: float) -> str:
    """
    초를 사람이 읽기 쉬운 형식으로 변환합니다.

    Examples:
        format_duration(3661) → "1시간 1분 1초"
        format_duration(59) → "59초"

    Args:
        seconds: 초

    Returns:
        읽기 쉬운 문자열
    """
    seconds = int(seconds)
    if seconds < 0:
        return f"-{format_duration(-seconds)}"

    parts = []
    if seconds >= 3600:
        hours = seconds // 3600
        seconds %= 3600
        parts.append(f"{hours}시간")
    if seconds >= 60:
        minutes = seconds // 60
        seconds %= 60
        parts.append(f"{minutes}분")
    if seconds > 0 or not parts:
        parts.append(f"{seconds}초")

    return " ".join(parts)
