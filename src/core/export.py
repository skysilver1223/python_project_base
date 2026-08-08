"""
프로젝트 내보내기 / 초기화

**해결하는 문제**

운영 중이던 프로젝트를 다른 곳에 이식할 때, **런타임 산출물과 시크릿이
따라가면 안 됩니다.**

| 따라가면 벌어지는 일 | 예 |
|---|---|
| **시크릿 유출** | `secrets/`, `.env`, `api_keys.json` 이 그대로 복사된다 |
| 상태 오염 | 이전 실행의 체크포인트 때문에 새 환경이 "이미 처리했다"고 판단한다 |
| 원장 오염 | 이전 환경의 영구 실패 마킹이 새 환경에서도 항목을 건너뛴다 |
| 쿼터 오염 | 소진 마킹이 남아 새 환경이 키를 안 쓴다 |
| PID 혼선 | 죽은 PID 파일 때문에 "이미 실행 중"으로 오판한다 |

**왜 하드코딩된 제외 목록으로는 부족한가**

`rsync --exclude='logs/*' --exclude='pid/'` 같은 고정 목록은 설정과 어긋납니다.

    paths:
      state: /mnt/d/wsl_data/project_state   # ← 고정 목록엔 없다

이 모듈은 **설정에서 `paths.*` 를 읽어** 제외 대상을 정합니다.
경로를 바꿔도 자동으로 따라갑니다.

**시크릿은 절대 복사하지 않습니다.** 대상에서 다시 설정해야 하며,
무엇이 빠졌는지 명확히 알려줍니다.

사용법:
    # 깨끗한 사본을 다른 곳에 만든다
    python -m src.cli export /path/to/target

    # 새 프로젝트로 이름을 바꿔서
    python -m src.cli export /path/to/new_project --name new_project

    # 무엇이 빠지는지 먼저 확인
    python -m src.cli export /path/to/target --dry-run

    # 현재 프로젝트의 런타임 산출물만 지운다 (제자리 초기화)
    python -m src.cli reset
"""

from __future__ import annotations

import fnmatch
import logging
import os
import shutil
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from src.core.errors import ConfigError

logger = logging.getLogger(__name__)

#: 절대 복사하면 안 되는 것 — 시크릿.
#: 대상 환경에서 다시 설정해야 합니다.
SECRET_PATTERNS = (
    "secrets",
    ".env",
    ".env.*",
    "*.pem",
    "*.key",
    "*.p12",
    "*.pfx",
    "api_keys.json",
    "credentials.json",
    "service_account*.json",
    ".netrc",
    ".pgpass",
)

#: 값싸게 다시 만들어지는 캐시·빌드 산출물.
#: export 에서 제외되고, reset 에서 삭제됩니다.
ARTIFACT_PATTERNS = (
    "__pycache__",
    "*.py[cod]",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
    ".coverage",
    "htmlcov",
    "build",
    "dist",
    "*.egg-info",
    "*.spec",
    "tmp",
    "nohup*.log",
    "core.[0-9]*",
)

#: **다시 만드는 데 비용이 드는** 분석 산출물.
#: 새 프로젝트에는 맞지 않으므로 export 에서는 제외하지만,
#: reset 은 **지우지 않습니다** — 제자리 초기화가 재생성 비용이 큰 것을
#: 없애 버리면 곤란합니다 (외부 API 호출이 필요할 수 있습니다).
EXPORT_ONLY_PATTERNS = (
    "graphify-out",
    "repomix-output.*",
)

#: **공개 저장소에 내보내지 않는 것.**
#:
#: 베이스 코드 자체에는 비밀이 없지만, 문서에는 파생 프로젝트의 운영 정보가
#: 인용될 수 있습니다. 코드만 훑고 "괜찮네" 하고 공개하면 그런 문서가 함께 나갑니다.
#: 판단 기준: "모르는 사람이 읽었을 때 내 다른 프로젝트의 사정이 드러나는가?"
PRIVATE_PATTERNS = (
    "docs/internal",
    "scripts/sync_public.sh",   # 개인용 → 공개용 동기화 도구 (공개본엔 불필요)
    "*.private.md",
    "*.internal.md",
    "NOTES.md",
    "TODO.private*",
)

#: 가상환경 — 대상에서 새로 만들어야 합니다 (경로가 박혀 있습니다).
VENV_PATTERNS = ("venv", ".venv", "env", "ENV", "node_modules")

#: 비운 뒤 `.gitkeep` 을 남길 런타임 디렉토리 키
RUNTIME_PATH_KEYS = ("logs", "health", "state")


@dataclass
class ExportPlan:
    """무엇을 복사하고 무엇을 제외할지."""

    source: Path
    target: Path
    excluded_secrets: list[str] = field(default_factory=list)
    excluded_runtime: list[str] = field(default_factory=list)
    excluded_artifacts: list[str] = field(default_factory=list)
    copied_files: int = 0
    copied_bytes: int = 0
    new_name: str | None = None
    excluded_private: list[str] = field(default_factory=list)
    public: bool = False

    def summary(self) -> str:
        lines = [
            f"원본: {self.source}",
            f"대상: {self.target}",
            f"복사: 파일 {self.copied_files}개 ({self.copied_bytes / 1024:.0f}KB)",
        ]
        if self.new_name:
            lines.append(f"프로젝트 이름: → {self.new_name}")
        if self.excluded_runtime:
            lines.append(f"런타임 산출물 제외: {', '.join(sorted(set(self.excluded_runtime))[:8])}")
        if self.excluded_artifacts:
            lines.append(f"빌드·캐시 제외: {len(set(self.excluded_artifacts))}종")
        if self.public:
            lines.append("모드: 공개용 (내부 문서 제외)")
        if self.excluded_private:
            lines.append(
                f"내부 문서 제외: {', '.join(sorted(set(self.excluded_private))[:6])}"
            )
        if self.excluded_secrets:
            lines.append("")
            lines.append("⚠️  시크릿은 복사하지 않았습니다. 대상에서 다시 설정하세요:")
            for item in sorted(set(self.excluded_secrets)):
                lines.append(f"      {item}")
        return "\n".join(lines)


def resolve_runtime_dirs(config: Mapping[str, Any], source: Path) -> list[Path]:
    """설정에서 런타임 디렉토리들의 **실제 경로**를 해석한다.

    고정 목록이 아니라 설정을 읽으므로, `paths.state` 를 바꿔도 따라갑니다.
    프로젝트 밖을 가리키는 경로는 복사 대상이 아니므로 무시합니다.
    """
    from src.core.bootstrap import resolve_paths

    dirs: list[Path] = []
    for key, raw in resolve_paths(config).items():
        if key not in RUNTIME_PATH_KEYS:
            continue
        path = Path(raw)
        absolute = path if path.is_absolute() else (source / path)
        try:
            absolute.relative_to(source)
        except ValueError:
            # 프로젝트 밖 — 애초에 복사되지 않는다.
            continue
        dirs.append(absolute.resolve())
    return dirs


def _matches(name: str, patterns: tuple) -> bool:
    return any(fnmatch.fnmatch(name, p) for p in patterns)


def build_plan(
    source: Path,
    target: Path,
    config: Mapping[str, Any],
    *,
    new_name: str | None = None,
    keep_git: bool = False,
    keep_venv: bool = False,
    public: bool = False,
) -> ExportPlan:
    """복사 계획을 세운다 (실제로 복사하지는 않는다)."""
    source = source.resolve()
    target = target.resolve()

    if target == source:
        raise ConfigError("대상이 원본과 같습니다.")
    try:
        target.relative_to(source)
        raise ConfigError(
            f"대상이 원본 안에 있습니다 ({target}). 재귀 복사가 되므로 허용하지 않습니다."
        )
    except ValueError:
        pass

    plan = ExportPlan(source=source, target=target, new_name=new_name, public=public)
    runtime_dirs = set(resolve_runtime_dirs(config, source))
    plan._runtime_dirs = runtime_dirs  # type: ignore[attr-defined]
    plan._keep_git = keep_git  # type: ignore[attr-defined]
    plan._keep_venv = keep_venv  # type: ignore[attr-defined]
    return plan


def _classify(path: Path, plan: ExportPlan) -> str | None:
    """이 경로를 제외해야 하는가. 제외 사유 또는 None."""
    name = path.name
    runtime_dirs = getattr(plan, "_runtime_dirs", set())

    if _matches(name, SECRET_PATTERNS):
        return "secret"

    if plan.public:
        # 내부 문서는 파일명이 아니라 **경로**로 판정한다 (docs/internal 등).
        try:
            relative = path.resolve().relative_to(plan.source).as_posix()
        except ValueError:
            relative = name
        for pattern in PRIVATE_PATTERNS:
            if fnmatch.fnmatch(relative, pattern) or fnmatch.fnmatch(name, pattern):
                return "private"
            if relative.startswith(pattern.rstrip("/") + "/"):
                return "private"
    if not getattr(plan, "_keep_git", False) and name == ".git":
        return "artifact"
    if not getattr(plan, "_keep_venv", False) and name in VENV_PATTERNS:
        return "artifact"
    if _matches(name, ARTIFACT_PATTERNS) or _matches(name, EXPORT_ONLY_PATTERNS):
        return "artifact"

    resolved = path.resolve()
    for runtime_dir in runtime_dirs:
        if resolved == runtime_dir or runtime_dir in resolved.parents:
            return "runtime"
    return None


def export_project(
    source: Path | str,
    target: Path | str,
    config: Mapping[str, Any],
    *,
    new_name: str | None = None,
    keep_git: bool = False,
    keep_venv: bool = False,
    public: bool = False,
    dry_run: bool = False,
    force: bool = False,
) -> ExportPlan:
    """깨끗한 사본을 만든다.

    Args:
        source: 원본 프로젝트 경로
        target: 대상 경로
        config: 로드된 설정 (런타임 경로 해석에 쓴다)
        new_name: 프로젝트 이름을 바꿀 때
        keep_git: `.git` 을 함께 복사할지
        keep_venv: 가상환경을 함께 복사할지 (권장하지 않음 — 경로가 박혀 있다)
        public: True 면 내부 문서(`PRIVATE_PATTERNS`)도 제외한다.
                공개 저장소로 내보낼 때 씁니다.
        dry_run: 계획만 세우고 복사하지 않는다
        force: 대상이 비어 있지 않아도 진행

    Raises:
        ConfigError: 대상이 부적절한 경우
    """
    source = Path(source).resolve()
    target = Path(target)

    if not source.is_dir():
        raise ConfigError(f"원본이 디렉토리가 아닙니다: {source}")

    # 원본/대상 관계를 **먼저** 검사한다.
    # 비어있음 검사를 앞에 두면 `export .` 이 "비어 있지 않다"는
    # 엉뚱한 메시지를 내 원인을 오해하게 만든다.
    plan = build_plan(
        source,
        target,
        config,
        new_name=new_name,
        keep_git=keep_git,
        keep_venv=keep_venv,
        public=public,
    )

    if target.exists() and any(target.iterdir()) and not force and not dry_run:
        raise ConfigError(
            f"대상이 비어 있지 않습니다: {target}\n덮어쓰려면 --force 를 쓰거나 대상을 비우세요."
        )

    for root, dirnames, filenames in os.walk(source):
        root_path = Path(root)

        # 디렉토리 가지치기 — 제외 대상은 들어가지도 않는다
        kept_dirs = []
        for dirname in dirnames:
            reason = _classify(root_path / dirname, plan)
            if reason is None:
                kept_dirs.append(dirname)
            else:
                _record(plan, reason, str((root_path / dirname).relative_to(source)) + "/")
        dirnames[:] = kept_dirs

        relative_root = root_path.relative_to(source)
        for filename in filenames:
            file_path = root_path / filename
            reason = _classify(file_path, plan)
            if reason is not None:
                _record(plan, reason, str(file_path.relative_to(source)))
                continue

            plan.copied_files += 1
            try:
                plan.copied_bytes += file_path.stat().st_size
            except OSError:
                pass

            if dry_run:
                continue
            destination = plan.target / relative_root / filename
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(file_path, destination)

    if dry_run:
        return plan

    _create_runtime_dirs(plan, config)
    if new_name:
        _rename_project(plan.target, new_name)
    _make_scripts_executable(plan.target)
    return plan


def _record(plan: ExportPlan, reason: str, item: str) -> None:
    if reason == "secret":
        plan.excluded_secrets.append(item)
    elif reason == "private":
        plan.excluded_private.append(item)
    elif reason == "runtime":
        plan.excluded_runtime.append(item)
    else:
        plan.excluded_artifacts.append(item)


def _create_runtime_dirs(plan: ExportPlan, config: Mapping[str, Any]) -> None:
    """비어 있는 런타임 디렉토리를 만들고 `.gitkeep` 을 남긴다."""
    from src.core.bootstrap import resolve_paths

    for key, raw in resolve_paths(config).items():
        if key not in RUNTIME_PATH_KEYS:
            continue
        path = Path(raw)
        if path.is_absolute():
            continue  # 프로젝트 밖 — 대상 환경에서 알아서 만든다
        directory = plan.target / path
        directory.mkdir(parents=True, exist_ok=True)
        (directory / ".gitkeep").touch()


def _rename_project(target: Path, new_name: str) -> None:
    """`config.yaml` 의 프로젝트 이름을 바꾼다."""
    config_file = target / "config" / "config.yaml"
    if not config_file.exists():
        logger.warning("config.yaml 이 없어 프로젝트 이름을 바꾸지 못했습니다.")
        return

    text = config_file.read_text(encoding="utf-8")
    lines = text.splitlines()
    in_project = False
    for i, line in enumerate(lines):
        if line.startswith("project:"):
            in_project = True
            continue
        if in_project:
            if line and not line[0].isspace():
                break
            if line.strip().startswith("name:"):
                indent = line[: len(line) - len(line.lstrip())]
                lines[i] = f"{indent}name: {new_name}"
                break
    config_file.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _make_scripts_executable(target: Path) -> None:
    for pattern in ("scripts/*.sh", ".githooks/*"):
        for path in target.glob(pattern):
            if path.is_file():
                path.chmod(path.stat().st_mode | 0o111)


# ──────────────────────────────────────────────────────────────────────────
# 제자리 초기화
# ──────────────────────────────────────────────────────────────────────────


@dataclass
class ResetResult:
    """초기화 결과."""

    removed: list[str] = field(default_factory=list)
    freed_bytes: int = 0
    skipped_running: bool = False

    def summary(self) -> str:
        if self.skipped_running:
            return "실행 중인 프로세스가 있어 초기화하지 않았습니다."
        if not self.removed:
            return "지울 런타임 산출물이 없습니다 (이미 깨끗합니다)."
        return (
            f"런타임 산출물 {len(self.removed)}건 삭제 ({self.freed_bytes / 1024:.0f}KB 회수)\n"
            + "\n".join(f"      {item}" for item in sorted(self.removed)[:20])
        )


def reset_project(
    source: Path | str,
    config: Mapping[str, Any],
    *,
    dry_run: bool = False,
    include_caches: bool = True,
) -> ResetResult:
    """현재 프로젝트의 런타임 산출물을 지운다 (제자리 초기화).

    로그·상태·체크포인트·원장·쿼터·PID 를 지웁니다.
    **시크릿과 소스 코드는 건드리지 않습니다.**

    실행 중인 프로세스가 있으면 지우지 않습니다 — 돌고 있는 워커의 상태를
    지우면 그 워커가 무엇을 하고 있는지 알 수 없게 됩니다.
    """
    source = Path(source).resolve()
    result = ResetResult()

    if _is_running(source, config):
        result.skipped_running = True
        return result

    targets: list[Path] = []
    for directory in resolve_runtime_dirs(config, source):
        if directory.exists():
            targets.extend(p for p in directory.iterdir() if p.name != ".gitkeep")

    if include_caches:
        # ARTIFACT_PATTERNS 만 본다 — EXPORT_ONLY_PATTERNS(graphify-out 등)는
        # 재생성 비용이 커서 제자리 초기화로 지우지 않는다.
        for root, dirnames, filenames in os.walk(source):
            root_path = Path(root)
            for name in list(dirnames):
                if _matches(name, ARTIFACT_PATTERNS):
                    targets.append(root_path / name)
                    dirnames.remove(name)
            targets.extend(
                root_path / name for name in filenames if _matches(name, ARTIFACT_PATTERNS)
            )

    for path in targets:
        try:
            size = _size_of(path)
            if not dry_run:
                if path.is_dir():
                    shutil.rmtree(path, ignore_errors=True)
                else:
                    path.unlink(missing_ok=True)
            result.removed.append(str(path.relative_to(source)))
            result.freed_bytes += size
        except OSError:
            logger.debug("삭제 실패: %s", path, exc_info=True)

    return result


def _is_running(source: Path, config: Mapping[str, Any]) -> bool:
    """이 프로젝트가 지금 실행 중인가 (PID 파일 기준)."""
    from src.core.bootstrap import resolve_paths

    health_dir = Path(resolve_paths(config)["health"])
    pid_file = health_dir if health_dir.is_absolute() else source / health_dir
    pid_file = pid_file / "run.pid"

    try:
        pid = int(pid_file.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return False

    try:
        os.kill(pid, 0)
        return True
    except (OSError, ProcessLookupError):
        return False


def _size_of(path: Path) -> int:
    if path.is_file():
        try:
            return path.stat().st_size
        except OSError:
            return 0
    total = 0
    for root, _, filenames in os.walk(path):
        for name in filenames:
            try:
                total += (Path(root) / name).stat().st_size
            except OSError:
                pass
    return total


# ──────────────────────────────────────────────────────────────────────────
# .dockerignore 생성
# ──────────────────────────────────────────────────────────────────────────


def render_dockerignore(config: Mapping[str, Any], source: Path | str = ".") -> str:
    """`.dockerignore` 내용을 만든다.

    **제외 목록을 두 곳에서 관리하지 않기 위해서입니다.**
    `.dockerignore` 를 손으로 쓰면 `export` 의 목록과 갈라지고,
    그러면 "export 로는 안 나가는데 이미지에는 굽히는" 파일이 생깁니다.
    시크릿이 그렇게 이미지에 들어가면 이미지를 받는 모두가 볼 수 있습니다.

    같은 상수(`SECRET_PATTERNS` 등)에서 생성하므로 갈라질 수 없습니다.
    """
    source = Path(source).resolve()
    runtime = [str(path.relative_to(source)) for path in resolve_runtime_dirs(config, source)]

    sections = [
        ("# 자동 생성됨 — python -m src.cli dockerignore", []),
        ("# src/core/export.py 의 패턴에서 만들어집니다. 직접 고치지 마세요.", []),
        ("", []),
        ("# 시크릿 — 이미지에 절대 굽지 않습니다", sorted(SECRET_PATTERNS)),
        ("# 런타임 상태 (설정의 paths.* 에서 해석)", sorted(runtime)),
        ("# 캐시·빌드 산출물", sorted(ARTIFACT_PATTERNS)),
        ("# 분석 산출물", sorted(EXPORT_ONLY_PATTERNS)),
        ("# 가상환경 (경로가 박혀 있어 컨테이너에서 못 씁니다)", sorted(VENV_PATTERNS)),
        ("# 버전 관리·IDE", [".git", ".github", ".gitignore", ".idea", ".vscode", "*.swp"]),
    ]

    lines: list[str] = []
    for header, patterns in sections:
        if header:
            lines.append(header)
        lines.extend(patterns)
        if patterns:
            lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def write_dockerignore(
    config: Mapping[str, Any], source: Path | str = ".", *, dry_run: bool = False
) -> str:
    """`.dockerignore` 를 프로젝트 루트에 쓴다."""
    content = render_dockerignore(config, source)
    if not dry_run:
        (Path(source) / ".dockerignore").write_text(content, encoding="utf-8")
    return content
