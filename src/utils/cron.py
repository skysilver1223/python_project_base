"""
최소 cron 표현식 파서

프로세스 내부 스케줄러(`runtime.mode: schedule`)가 쓰는 5필드 cron 파서입니다.
외부 의존성 없이 표준 라이브러리만 사용합니다.

    ┌───── 분    (0-59)
    │ ┌─── 시    (0-23)
    │ │ ┌─ 일    (1-31)
    │ │ │ ┌─ 월  (1-12)
    │ │ │ │ ┌─ 요일 (0-6, 0=일요일. 7도 일요일로 취급)
    * * * * *

지원 문법: `*`, `5`, `1-5`, `*/10`, `1-20/5`, `1,3,5`
지원 별칭: `@yearly` `@annually` `@monthly` `@weekly` `@daily` `@midnight` `@hourly`

주의: 일(day)과 요일(weekday)이 **둘 다** 지정되면 표준 cron 과 동일하게
**OR** 로 동작합니다 (둘 중 하나만 맞아도 실행).

사용법:
    from src.utils.cron import CronSchedule

    sched = CronSchedule("0 7 * * *")       # 매일 07:00
    sched.matches(datetime.now())
    sched.next_after(datetime.now())
"""

from __future__ import annotations

from datetime import datetime, timedelta

ALIASES = {
    "@yearly": "0 0 1 1 *",
    "@annually": "0 0 1 1 *",
    "@monthly": "0 0 1 * *",
    "@weekly": "0 0 * * 0",
    "@daily": "0 0 * * *",
    "@midnight": "0 0 * * *",
    "@hourly": "0 * * * *",
}

_FIELD_RANGES = (
    ("minute", 0, 59),
    ("hour", 0, 23),
    ("day", 1, 31),
    ("month", 1, 12),
    ("weekday", 0, 6),
)

# 다음 실행 시각 탐색 상한 (분). 4년치 — 2월 29일 같은 희소한 표현식도 찾는다.
_SEARCH_LIMIT_MINUTES = 4 * 366 * 24 * 60


class CronError(ValueError):
    """cron 표현식이 잘못된 경우."""


def _parse_field(text: str, lo: int, hi: int, field_name: str) -> set[int]:
    """단일 필드를 허용 값 집합으로 변환한다."""
    values: set[int] = set()
    for part in text.split(","):
        part = part.strip()
        if not part:
            raise CronError(f"{field_name} 필드가 비어 있습니다: {text!r}")

        step = 1
        if "/" in part:
            part, _, step_text = part.partition("/")
            try:
                step = int(step_text)
            except ValueError:
                raise CronError(f"{field_name} 의 step 이 정수가 아닙니다: {step_text!r}") from None
            if step < 1:
                raise CronError(f"{field_name} 의 step 은 1 이상이어야 합니다: {step}")
            part = part.strip() or "*"

        if part == "*":
            start, end = lo, hi
        elif "-" in part:
            a, _, b = part.partition("-")
            try:
                start, end = int(a), int(b)
            except ValueError:
                raise CronError(f"{field_name} 의 범위가 정수가 아닙니다: {part!r}") from None
        else:
            try:
                start = end = int(part)
            except ValueError:
                raise CronError(f"{field_name} 값이 정수가 아닙니다: {part!r}") from None

        # 요일 7 은 일요일(0)
        if field_name == "weekday":
            start = 0 if start == 7 else start
            end = 0 if end == 7 else end
            if end < start:
                start, end = end, start

        if start < lo or end > hi or start > end:
            raise CronError(f"{field_name} 값이 허용 범위({lo}-{hi})를 벗어났습니다: {part!r}")
        values.update(range(start, end + 1, step))

    if not values:
        raise CronError(f"{field_name} 필드에서 값을 얻지 못했습니다: {text!r}")
    return values


class CronSchedule:
    """5필드 cron 표현식.

    Args:
        expression: cron 문자열 또는 별칭

    Raises:
        CronError: 필드 수가 다르거나 값이 잘못된 경우
    """

    def __init__(self, expression: str):
        raw = str(expression).strip()
        self.expression = raw
        expanded = ALIASES.get(raw.lower(), raw)

        fields = expanded.split()
        if len(fields) != 5:
            raise CronError(
                f"cron 표현식은 5개 필드여야 합니다 (분 시 일 월 요일): {expression!r} "
                f"— {len(fields)}개를 받았습니다."
            )

        self.minutes = _parse_field(fields[0], 0, 59, "minute")
        self.hours = _parse_field(fields[1], 0, 23, "hour")
        self.days = _parse_field(fields[2], 1, 31, "day")
        self.months = _parse_field(fields[3], 1, 12, "month")
        self.weekdays = _parse_field(fields[4], 0, 6, "weekday")

        # 일/요일이 둘 다 제한적이면 OR 로 판정한다 (표준 cron 동작)
        self._day_restricted = fields[2].strip() != "*"
        self._weekday_restricted = fields[4].strip() != "*"

    def _day_matches(self, dt: datetime) -> bool:
        # datetime.weekday(): 월=0 … 일=6 → cron: 일=0 … 토=6
        cron_weekday = (dt.weekday() + 1) % 7
        day_ok = dt.day in self.days
        weekday_ok = cron_weekday in self.weekdays

        if self._day_restricted and self._weekday_restricted:
            return day_ok or weekday_ok
        return day_ok and weekday_ok

    def matches(self, dt: datetime) -> bool:
        """주어진 시각(분 단위)에 실행되어야 하는가."""
        return (
            dt.minute in self.minutes
            and dt.hour in self.hours
            and dt.month in self.months
            and self._day_matches(dt)
        )

    def next_after(self, dt: datetime) -> datetime | None:
        """`dt` **이후** 첫 실행 시각. 4년 안에 없으면 None."""
        candidate = dt.replace(second=0, microsecond=0) + timedelta(minutes=1)
        for _ in range(_SEARCH_LIMIT_MINUTES):
            if self.matches(candidate):
                return candidate
            # 날짜 자체가 안 맞으면 하루를 통째로 건너뛴다 (탐색 가속)
            if not self._day_matches(candidate) or candidate.month not in self.months:
                candidate = (candidate + timedelta(days=1)).replace(hour=0, minute=0)
                continue
            candidate += timedelta(minutes=1)
        return None

    def seconds_until_next(self, now: datetime | None = None) -> float | None:
        """다음 실행까지 남은 초."""
        now = now or datetime.now()
        nxt = self.next_after(now)
        if nxt is None:
            return None
        return max(0.0, (nxt - now).total_seconds())

    def __repr__(self) -> str:
        return f"CronSchedule({self.expression!r})"


class IntervalSchedule:
    """`every: 300` 처럼 초 단위 주기로 실행한다.

    Args:
        seconds: 실행 간격(초)
        run_at_start: True 면 기동 즉시 1회 실행한 뒤 주기를 센다
    """

    def __init__(self, seconds: float, run_at_start: bool = True):
        if seconds <= 0:
            raise CronError(f"every 는 0보다 커야 합니다: {seconds}")
        self.seconds = float(seconds)
        self.run_at_start = run_at_start
        self._next: float | None = None

    def seconds_until_next(self, now: datetime | None = None) -> float:
        import time

        current = time.monotonic()
        if self._next is None:
            self._next = current if self.run_at_start else current + self.seconds
        return max(0.0, self._next - current)

    def mark_ran(self) -> None:
        """실행 직후 호출해 다음 시각을 계산한다.

        실행이 주기보다 오래 걸렸다면 밀린 회차는 건너뜁니다
        (따라잡기 위해 연속 실행하지 않는다).
        """
        import time

        current = time.monotonic()
        if self._next is None:
            self._next = current
        self._next += self.seconds
        if self._next <= current:
            self._next = current + self.seconds

    def __repr__(self) -> str:
        return f"IntervalSchedule({self.seconds}s)"


def build_schedule(
    cron_expression: str | None = None,
    every_seconds: float | None = None,
):
    """설정에서 스케줄 객체를 만든다.

    Raises:
        CronError: 둘 다 없거나 둘 다 지정된 경우
    """
    if cron_expression and every_seconds:
        raise CronError("schedule 과 every 는 동시에 지정할 수 없습니다.")
    if cron_expression:
        return CronSchedule(cron_expression)
    if every_seconds:
        return IntervalSchedule(float(every_seconds))
    raise CronError("schedule 또는 every 중 하나는 지정해야 합니다.")
