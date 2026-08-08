"""
샤드 출력과 병합

**전체 파일 덮어쓰기는 멀티프로세스에서 치명적입니다.**

    def save(results):
        write_json_atomic(path, results)     # ← 전체 목록을 통째로 쓴다

각 프로세스가 **자기 몫만 담긴 전체 목록**으로 서로를 지웁니다.
`os.replace` 는 파일 교체만 원자적이라 이걸 막지 못합니다.
예외도 로그도 없이 데이터가 사라집니다.

해법은 단순합니다 — **워커마다 자기 파일에 append 만** 합니다.

    out/result-shard-00.jsonl   ← 워커 0
    out/result-shard-01.jsonl   ← 워커 1
    out/result.jsonl            ← reduce 단계에서 병합

서로의 파일을 건드리지 않으므로 락이 필요 없고, 중간에 죽어도
이미 쓴 결과는 남습니다.

사용법:
    from src.parallel.sink import ShardSink, merge_shards

    # 워커 쪽
    with ShardSink("./out/result.jsonl", shard_index=0) as sink:
        for item in items:
            sink.write({"id": item.id, "value": process(item)})

    # 리더 쪽 (모든 워커 종료 후)
    total = merge_shards("./out/result.jsonl", dedupe_key="id")
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

from src.utils.atomic_io import iter_jsonl, write_text_atomic

logger = logging.getLogger(__name__)

PathLike = str | Path


def shard_path(base: PathLike, shard_index: int, width: int = 2) -> Path:
    """`out/result.jsonl` + 0 → `out/result-shard-00.jsonl`"""
    base_path = Path(base)
    stem = base_path.stem
    suffix = base_path.suffix or ".jsonl"
    return base_path.parent / f"{stem}-shard-{shard_index:0{width}d}{suffix}"


def find_shards(base: PathLike) -> list[Path]:
    """기준 경로에 해당하는 샤드 파일들을 찾는다 (정렬됨)."""
    base_path = Path(base)
    suffix = base_path.suffix or ".jsonl"
    pattern = f"{base_path.stem}-shard-*{suffix}"
    return sorted(base_path.parent.glob(pattern))


class ShardSink:
    """워커별 append 전용 출력.

    JSON Lines 로 한 줄씩 씁니다. append 는 그 자체로 크래시에 강합니다
    (이미 쓴 줄은 남습니다).

    Args:
        base_path: 최종 산출물 경로. 실제로는 샤드 파일에 씁니다.
        shard_index: 워커 인덱스
        buffer_size: 이만큼 모이면 flush (0이면 줄마다 flush)
        truncate: True 면 기존 샤드 파일을 비우고 시작.
                  재개(resume)를 쓴다면 False 여야 합니다.
    """

    def __init__(
        self,
        base_path: PathLike,
        shard_index: int = 0,
        *,
        buffer_size: int = 100,
        truncate: bool = False,
    ):
        self.base_path = Path(base_path)
        self.shard_index = shard_index
        self.path = shard_path(self.base_path, shard_index)
        self.buffer_size = buffer_size
        self._buffer: list[str] = []
        self._count = 0
        self._file: Any = None

        self.path.parent.mkdir(parents=True, exist_ok=True)
        if truncate and self.path.exists():
            self.path.unlink()

    def _ensure_open(self) -> Any:
        if self._file is None:
            # 여러 write 에 걸쳐 열어 두므로 컨텍스트 매니저를 쓸 수 없다.
            # close() 와 __exit__ 에서 반드시 닫는다.
            self._file = open(self.path, "a", encoding="utf-8")  # noqa: SIM115
        return self._file

    def write(self, record: Any) -> None:
        """레코드 한 건을 기록한다."""
        self._buffer.append(json.dumps(record, ensure_ascii=False, default=str))
        self._count += 1
        if self.buffer_size <= 0 or len(self._buffer) >= self.buffer_size:
            self.flush()

    def write_many(self, records: Any) -> int:
        """여러 건을 기록한다."""
        n = 0
        for record in records:
            self.write(record)
            n += 1
        return n

    def flush(self) -> None:
        """버퍼를 파일에 내보낸다."""
        if not self._buffer:
            return
        f = self._ensure_open()
        f.write("\n".join(self._buffer) + "\n")
        f.flush()
        self._buffer.clear()

    @property
    def count(self) -> int:
        """지금까지 기록한 건수."""
        return self._count

    def close(self) -> None:
        self.flush()
        if self._file is not None:
            try:
                self._file.close()
            finally:
                self._file = None

    def __enter__(self) -> ShardSink:
        return self

    def __exit__(self, *exc: Any) -> bool:
        self.close()
        return False

    def __repr__(self) -> str:
        return f"<ShardSink {self.path.name} count={self._count}>"


def iter_all_shards(base_path: PathLike) -> Iterator[Any]:
    """모든 샤드의 레코드를 순회한다 (메모리에 다 올리지 않는다)."""
    for path in find_shards(base_path):
        yield from iter_jsonl(path)


def merge_shards(
    base_path: PathLike,
    *,
    dedupe_key: str | None = None,
    sort_key: Callable[[Any], Any] | None = None,
    output_format: str = "jsonl",
    cleanup: bool = False,
) -> int:
    """샤드 파일들을 최종 산출물 하나로 병합한다.

    Args:
        base_path: 최종 산출물 경로
        dedupe_key: 이 키가 같은 레코드는 하나만 남긴다.
                    (리스 회수로 같은 항목이 두 번 처리됐을 수 있다)
        sort_key: 정렬 함수. None 이면 샤드 순서대로.
        output_format: `jsonl` | `json`
        cleanup: True 면 병합 후 샤드 파일을 지운다

    Returns:
        병합된 레코드 수
    """
    shards = find_shards(base_path)
    if not shards:
        logger.warning("병합할 샤드 파일이 없습니다: %s", base_path)
        return 0

    records: list[Any] = []
    seen: set = set()
    duplicates = 0

    for path in shards:
        for record in iter_jsonl(path):
            if dedupe_key is not None and isinstance(record, dict):
                key = record.get(dedupe_key)
                if key in seen:
                    duplicates += 1
                    continue
                seen.add(key)
            records.append(record)

    if sort_key is not None:
        records.sort(key=sort_key)

    target = Path(base_path)
    if output_format == "json":
        write_text_atomic(target, json.dumps(records, ensure_ascii=False, indent=2, default=str))
    else:
        lines = [json.dumps(r, ensure_ascii=False, default=str) for r in records]
        write_text_atomic(target, "\n".join(lines) + ("\n" if lines else ""))

    logger.info(
        "샤드 %d개를 병합했습니다 → %s (%d건%s)",
        len(shards),
        target,
        len(records),
        f", 중복 {duplicates}건 제거" if duplicates else "",
    )

    if cleanup:
        for path in shards:
            try:
                path.unlink()
            except OSError:
                logger.debug("샤드 파일 삭제 실패: %s", path, exc_info=True)

    return len(records)


def shard_counts(base_path: PathLike) -> dict[str, int]:
    """샤드별 레코드 수 (분배 균형 확인용)."""
    return {p.name: sum(1 for _ in iter_jsonl(p)) for p in find_shards(base_path)}
