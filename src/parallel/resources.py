"""
워커별 자원 격리

**병렬 사고의 단일 최대 원인은 "두 워커가 같은 전역 자원을 배타 제어 없이
잡는 것"입니다.** 포트, 임시 디렉토리, 프로필 디렉토리, 디스플레이,
출력 파일, 락 이름 — 전부 워커마다 달라야 합니다.

격리하지 않으면 이런 일이 벌어집니다.

| 자원 | 격리 안 하면 |
|---|---|
| 임시 디렉토리 | 중간 파일 상호 덮어쓰기 |
| 출력 파일 | 결과 상호 삭제 (예외도 로그도 없이) |
| 포트 | 두 번째 워커가 바인드 실패 |
| 프로필·캐시 디렉토리 | 잠금 경합 |
| 디스플레이(GUI 워크로드) | 서버 충돌 → 렌더링 이상 → **데이터 오염** |
| 상태·health 키 | 상태 상호 덮어쓰기 |

워커 인덱스에서 전부 자동 파생시킵니다.

사용법:
    from src.parallel.resources import WorkerResources

    with WorkerResources(index=1, root="./state", isolate=["tmpdir", "port"]) as res:
        os.environ["DISPLAY"] = res.display     # :100
        server.bind(res.port)                   # base + 1
        download_to(res.tmpdir)
        # 블록을 벗어나면 tmpdir 는 자동 정리된다
"""

from __future__ import annotations

import logging
import os
import shutil
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

PathLike = str | Path

#: 격리 가능한 자원 이름
KNOWN_RESOURCES = (
    "tmpdir",
    "output",
    "port",
    "display",
    "profile",
    "state",
    "lock",
)

DEFAULT_PORT_BASE = 8080
DEFAULT_DISPLAY_BASE = 99


class WorkerResources:
    """워커 인덱스로부터 격리된 자원 이름·경로를 만든다.

    Args:
        index: 워커 인덱스 (0부터)
        root: 파일 자원의 기준 디렉토리
        name: 태스크 이름 (경로·락 이름에 포함)
        isolate: 격리할 자원 목록. None 이면 파일 계열 기본값.
        port_base: 포트 기준값 (`port_base + index`)
        display_base: 디스플레이 기준값 (`:display_base + index`)
        cleanup_tmp: 컨텍스트를 벗어날 때 임시 디렉토리를 지울지
    """

    def __init__(
        self,
        index: int,
        root: PathLike = "./state",
        name: str = "worker",
        isolate: Sequence[str] | None = None,
        *,
        port_base: int = DEFAULT_PORT_BASE,
        display_base: int = DEFAULT_DISPLAY_BASE,
        cleanup_tmp: bool = True,
    ):
        if index < 0:
            raise ValueError(f"워커 인덱스는 0 이상이어야 합니다: {index}")

        self.index = index
        self.name = name
        self.root = Path(root)
        self.port_base = port_base
        self.display_base = display_base
        self.cleanup_tmp = cleanup_tmp

        requested = list(isolate) if isolate is not None else ["tmpdir", "output", "state"]
        unknown = [r for r in requested if r not in KNOWN_RESOURCES]
        if unknown:
            logger.warning(
                "알 수 없는 격리 자원을 무시합니다: %s (가능: %s)",
                ", ".join(unknown),
                ", ".join(KNOWN_RESOURCES),
            )
        self.isolate = [r for r in requested if r in KNOWN_RESOURCES]

        self._created: list[Path] = []
        self._tmpdir: Path | None = None

    # ── 파생 이름 ────────────────────────────────────────────────────
    @property
    def suffix(self) -> str:
        """`-00` 형태의 접미사."""
        return f"-{self.index:02d}"

    @property
    def slot(self) -> str:
        """`worker-00` 형태의 슬롯 이름."""
        return f"{self.name}{self.suffix}"

    @property
    def port(self) -> int:
        """이 워커가 쓸 포트."""
        return self.port_base + self.index

    @property
    def display(self) -> str:
        """이 워커가 쓸 X 디스플레이 (`:100`).

        GUI 워크로드(브라우저 등)를 병렬로 돌릴 때, 두 워커가 같은
        디스플레이를 잡으면 서버가 충돌해 렌더링이 흔들리고
        결과가 잘못 배분될 수 있습니다.
        """
        return f":{self.display_base + self.index}"

    @property
    def lock_name(self) -> str:
        """워커별 락 이름."""
        return f"{self.name}.{self.index}"

    @property
    def state_key(self) -> str:
        """워커별 상태 키."""
        return f"{self.name}#{self.index}"

    # ── 경로 ────────────────────────────────────────────────────────
    @property
    def tmpdir(self) -> Path:
        """이 워커 전용 임시 디렉토리 (필요할 때 생성)."""
        if self._tmpdir is None:
            if "tmpdir" in self.isolate:
                path = self.root / "tmp" / self.slot
                path.mkdir(parents=True, exist_ok=True)
            else:
                path = Path(tempfile.gettempdir())
            self._tmpdir = path
            self._created.append(path)
        return self._tmpdir

    @property
    def profile_dir(self) -> Path:
        """브라우저 프로필 등 워커 전용 상태 디렉토리."""
        path = self.root / "profiles" / self.slot
        path.mkdir(parents=True, exist_ok=True)
        return path

    def output_path(self, base: PathLike, suffix: str = ".jsonl") -> Path:
        """워커별 출력 파일 경로.

        **결과 파일을 통째로 덮어쓰지 마세요.** 각 워커가 자기 파일에만
        쓰면 락이 필요 없고, 중간에 죽어도 이미 쓴 결과가 남습니다.
        """
        base_path = Path(base)
        if "output" not in self.isolate:
            return base_path
        stem = base_path.name
        for ext in (".jsonl", ".json", ".csv", ".txt"):
            if stem.endswith(ext):
                stem = stem[: -len(ext)]
                suffix = ext
                break
        return base_path.parent / f"{stem}{self.suffix}{suffix}"

    # ── 환경 적용 ────────────────────────────────────────────────────
    def env(self) -> dict[str, str]:
        """이 워커에 적용할 환경변수."""
        env: dict[str, str] = {}
        if "display" in self.isolate:
            env["DISPLAY"] = self.display
        if "tmpdir" in self.isolate:
            env["TMPDIR"] = str(self.tmpdir)
        return env

    def apply_env(self) -> dict[str, str]:
        """환경변수를 실제로 적용하고, 이전 값을 돌려준다."""
        previous: dict[str, str] = {}
        for key, value in self.env().items():
            previous[key] = os.environ.get(key, "")
            os.environ[key] = value
            logger.debug("[%s] %s=%s", self.slot, key, value)
        return previous

    # ── 정리 ────────────────────────────────────────────────────────
    def cleanup(self) -> None:
        """생성한 임시 디렉토리를 지운다."""
        if not self.cleanup_tmp or "tmpdir" not in self.isolate:
            return
        if self._tmpdir is None:
            return
        try:
            shutil.rmtree(self._tmpdir, ignore_errors=True)
            logger.debug("[%s] 임시 디렉토리 정리: %s", self.slot, self._tmpdir)
        except OSError:
            logger.debug("[%s] 임시 디렉토리 정리 실패", self.slot, exc_info=True)

    def __enter__(self) -> WorkerResources:
        self.apply_env()
        return self

    def __exit__(self, *exc: Any) -> bool:
        self.cleanup()
        return False

    def describe(self) -> str:
        """할당된 자원 요약 (로그용)."""
        parts = [f"slot={self.slot}"]
        if "tmpdir" in self.isolate:
            parts.append(f"tmp={self.tmpdir}")
        if "port" in self.isolate:
            parts.append(f"port={self.port}")
        if "display" in self.isolate:
            parts.append(f"display={self.display}")
        return " ".join(parts)

    def __repr__(self) -> str:
        return f"<WorkerResources {self.slot} isolate={self.isolate}>"
