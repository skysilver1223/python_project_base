"""
정적 샤딩

항목을 N등분해 워커에게 나눠 줍니다. 조정 비용이 0이고 프로세스 간 통신이
없어서, 컨테이너·cron·k8s Job 어디에나 그대로 맞습니다.

    python -m src.cli once --task etl --shard 0/2 &
    python -m src.cli once --task etl --shard 1/2 &

**한계** — 스트래글러를 보정하지 못합니다. 샤드별 작업량이 크게 다르면
한쪽이 먼저 끝나고 놀게 됩니다. 그럴 때는 `workqueue`(동적 분배)를 쓰세요.

**왜 파이썬 `hash()` 를 쓰면 안 되는가**

`hash("문자열")` 은 프로세스마다 시드가 다릅니다(해시 랜덤화).
워커들이 **같은 분배 결과**를 봐야 하므로 결정적 해시가 필요합니다.
`blake2b` 를 씁니다 — 표준 라이브러리이고 빠릅니다.
"""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any, TypeVar

logger = logging.getLogger(__name__)

T = TypeVar("T")


def shard_of(value: Any, shard_count: int) -> int:
    """값을 0..shard_count-1 로 결정적으로 사상한다.

    같은 값은 어느 프로세스에서든 항상 같은 샤드로 갑니다.
    """
    if shard_count < 1:
        raise ValueError(f"shard_count 는 1 이상이어야 합니다: {shard_count}")
    if shard_count == 1:
        return 0
    digest = hashlib.blake2b(str(value).encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big") % shard_count


@dataclass(frozen=True)
class ShardSpec:
    """`i/N` 형태의 샤드 지정.

    Attributes:
        index: 0부터 시작하는 샤드 번호
        count: 전체 샤드 수
    """

    index: int
    count: int

    def __post_init__(self) -> None:
        if self.count < 1:
            raise ValueError(f"샤드 수는 1 이상이어야 합니다: {self.count}")
        if not (0 <= self.index < self.count):
            raise ValueError(
                f"샤드 번호가 범위를 벗어났습니다: {self.index}/{self.count} "
                f"(0 이상 {self.count} 미만이어야 합니다)"
            )

    @classmethod
    def parse(cls, text: str) -> ShardSpec:
        """`"2/7"` 형태의 문자열을 파싱한다."""
        raw = str(text).strip()
        if "/" not in raw:
            raise ValueError(f"샤드 형식은 'i/N' 이어야 합니다: {text!r}")
        left, _, right = raw.partition("/")
        try:
            return cls(index=int(left), count=int(right))
        except ValueError as e:
            raise ValueError(f"샤드 형식이 잘못되었습니다: {text!r}") from e

    @property
    def is_whole(self) -> bool:
        """샤딩하지 않는 것과 같은가."""
        return self.count == 1

    def owns(self, value: Any) -> bool:
        """이 값이 내 몫인가."""
        return self.count == 1 or shard_of(value, self.count) == self.index

    def select(self, items: Iterable[T], key: Any | None = None) -> list[T]:
        """내 몫의 항목만 골라낸다 (순서 유지).

        Args:
            items: 전체 항목
            key: 항목 → 샤딩 키 함수. 기본은 항목 자신.
        """
        if self.count == 1:
            return list(items)
        key_of = key or (lambda x: x)
        return [item for item in items if self.owns(key_of(item))]

    def suffix(self) -> str:
        """파일명 등에 붙일 접미사 (`-shard-00`)."""
        width = max(2, len(str(self.count - 1)))
        return f"-shard-{self.index:0{width}d}"

    def __str__(self) -> str:
        return f"{self.index}/{self.count}"


def distribution(items: Sequence[Any], shard_count: int, key: Any | None = None) -> list[int]:
    """샤드별 항목 수를 계산한다 (분배 균형 확인용).

    편차가 크면 정적 샤딩이 아니라 `workqueue` 를 쓰는 편이 낫습니다.
    """
    key_of = key or (lambda x: x)
    counts = [0] * shard_count
    for item in items:
        counts[shard_of(key_of(item), shard_count)] += 1
    return counts


def report_balance(items: Sequence[Any], shard_count: int, key: Any | None = None) -> str:
    """분배 균형을 사람이 읽을 수 있게 요약한다."""
    counts = distribution(items, shard_count, key)
    if not counts:
        return "항목 없음"
    lo, hi = min(counts), max(counts)
    skew = (hi - lo) / hi * 100 if hi else 0.0
    detail = ", ".join(f"#{i}={n}" for i, n in enumerate(counts))
    note = ""
    if skew > 30:
        note = (
            " ⚠️ 편차가 큽니다. 정적 샤딩은 스트래글러를 보정하지 못하므로 "
            "strategy: queue 를 고려하세요."
        )
    return f"{detail} (편차 {skew:.0f}%){note}"
