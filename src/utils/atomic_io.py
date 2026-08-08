"""
원자적 파일 입출력

**해결하는 문제**

상태 파일을 `open(path, "w")` 로 바로 쓰면, 쓰는 도중 프로세스가 죽었을 때
**잘린 파일**이 남습니다. 다음 실행은 그 깨진 JSON 을 읽고 실패하거나,
더 나쁘게는 빈 상태로 리셋합니다.

해법은 "임시 파일에 다 쓰고 → `os.replace` 로 교체"입니다. `os.replace` 는
같은 파일시스템 안에서 원자적이라, 읽는 쪽은 항상 옛 파일 아니면 새 파일을 봅니다.

**중요한 한계 — 이것이 보장하지 않는 것**

`os.replace` 는 **파일 교체**의 원자성만 보장합니다.
"읽고 → 고치고 → 쓰기(read-modify-write)"의 원자성은 보장하지 않습니다.

    # 프로세스 A, B 가 동시에 실행되면
    data = read_json_safe(path)   # 둘 다 {"count": 5} 를 읽고
    data["count"] += 1            # 둘 다 6 으로 만들고
    write_json_atomic(path, data) # 나중에 쓴 쪽이 이긴다 → 결과 6 (7 이어야 함)

멀티프로세스에서 상태를 갱신해야 한다면 이 모듈이 아니라
`src.runtime.state.StateStore` (SQLite 백엔드) 를 쓰십시오.
그쪽은 진짜 트랜잭션으로 read-modify-write 를 보호합니다.

사용법:
    from src.utils.atomic_io import write_json_atomic, read_json_safe

    write_json_atomic("state/progress.json", {"done": 120})
    data = read_json_safe("state/progress.json", default={})
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
from pathlib import Path
from typing import Any, Union

logger = logging.getLogger(__name__)

PathLike = Union[str, "os.PathLike[str]", Path]


def write_bytes_atomic(path: PathLike, data: bytes, *, fsync: bool = False) -> None:
    """바이트를 원자적으로 기록한다.

    Args:
        path: 대상 경로 (상위 디렉토리는 자동 생성)
        data: 기록할 바이트
        fsync: True 면 교체 전에 fsync 한다. 전원 차단까지 견뎌야 하는
               경우에만 켠다 (느리다).
    """
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)

    # 같은 디렉토리에 임시 파일을 만든다 — os.replace 는 파일시스템을 넘지 못한다.
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{target.name}.", suffix=".tmp", dir=str(target.parent)
    )
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            if fsync:
                f.flush()
                os.fsync(f.fileno())
        os.replace(tmp_name, target)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def write_text_atomic(
    path: PathLike, text: str, *, encoding: str = "utf-8", fsync: bool = False
) -> None:
    """텍스트를 원자적으로 기록한다."""
    write_bytes_atomic(path, text.encode(encoding), fsync=fsync)


def write_json_atomic(
    path: PathLike,
    obj: Any,
    *,
    indent: int | None = 2,
    ensure_ascii: bool = False,
    sort_keys: bool = False,
    fsync: bool = False,
    default: Any = str,
) -> None:
    """JSON 을 원자적으로 기록한다.

    Args:
        default: 직렬화할 수 없는 객체의 변환 함수. 기본 `str` —
                 datetime 등이 섞여 있어도 상태 저장이 실패하지 않게 한다.
    """
    text = json.dumps(
        obj, indent=indent, ensure_ascii=ensure_ascii, sort_keys=sort_keys, default=default
    )
    write_text_atomic(path, text, fsync=fsync)


def read_json_safe(path: PathLike, default: Any = None) -> Any:
    """JSON 을 읽는다. 파일이 없거나 손상됐으면 `default` 를 돌려준다.

    상태 파일은 "없을 수도 있는 것"이 정상이므로, 없다고 예외를 던지지 않습니다.
    손상된 경우에는 경고를 남겨 조용히 넘어가지 않게 합니다.
    """
    p = Path(path)
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return default
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        logger.warning("상태 파일이 손상되어 기본값으로 시작합니다: %s (%s)", p, e)
        return default
    except OSError as e:
        logger.warning("상태 파일을 읽지 못했습니다: %s (%s)", p, e)
        return default


def append_jsonl(path: PathLike, obj: Any, *, ensure_ascii: bool = False) -> None:
    """JSON Lines 파일에 한 줄을 덧붙인다.

    append 는 그 자체로 크래시에 강합니다(이미 쓴 줄은 남는다).
    여러 프로세스가 **각자 자기 파일에** 쓰는 팬아웃 출력에 적합합니다.
    같은 파일에 여러 프로세스가 쓰는 것은 권장하지 않습니다.
    """
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps(obj, ensure_ascii=ensure_ascii, default=str)
    with open(p, "a", encoding="utf-8") as f:
        f.write(line + "\n")


def iter_jsonl(path: PathLike):
    """JSON Lines 파일을 한 줄씩 읽는다. 깨진 줄은 건너뛰고 경고한다."""
    p = Path(path)
    if not p.exists():
        return
    with open(p, encoding="utf-8") as f:
        for lineno, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                logger.warning("%s:%d 깨진 JSON 줄을 건너뜁니다", p, lineno)
