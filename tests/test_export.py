"""
내보내기 / 초기화 테스트

**핵심 보장**

  - 시크릿이 절대 따라가지 않는다
  - 런타임 상태가 따라가지 않는다 (설정에서 경로를 바꿔도)
  - 필요한 소스·설정은 전부 간다
  - 실행 중인 프로젝트는 초기화하지 않는다
  - 재생성 비용이 큰 산출물은 reset 이 지우지 않는다
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from src.core.errors import ConfigError
from src.core.export import (
    ARTIFACT_PATTERNS,
    EXPORT_ONLY_PATTERNS,
    SECRET_PATTERNS,
    export_project,
    reset_project,
    resolve_runtime_dirs,
)


def make_project(root: Path, *, state_dir: str = "./state") -> dict:
    """운영 중인 프로젝트를 흉내 낸 디렉토리를 만든다."""
    (root / "src" / "tasks").mkdir(parents=True)
    (root / "src" / "tasks" / "my_task.py").write_text("# 태스크", encoding="utf-8")
    (root / "src" / "__init__.py").write_text("", encoding="utf-8")

    (root / "config").mkdir()
    (root / "config" / "config.yaml").write_text(
        f"""project:
  name: old_name
paths:
  logs: ./logs
  health: ./pid
  state: {state_dir}
""",
        encoding="utf-8",
    )

    (root / "scripts").mkdir()
    (root / "scripts" / "run.sh").write_text("#!/bin/bash\necho hi\n", encoding="utf-8")

    # 런타임 산출물
    (root / "logs").mkdir()
    (root / "logs" / "run.log").write_text("운영 로그", encoding="utf-8")
    (root / "pid").mkdir()
    (root / "pid" / "run.pid").write_text("99999", encoding="utf-8")
    (root / "pid" / "health.json").write_text("{}", encoding="utf-8")

    state_path = (
        root / state_dir.lstrip("./") if not Path(state_dir).is_absolute() else Path(state_dir)
    )
    state_path.mkdir(parents=True, exist_ok=True)
    (state_path / "etl.checkpoint.db").write_text("CHECKPOINT_DATA", encoding="utf-8")
    (state_path / "etl.ledger.db").write_text("LEDGER_DATA", encoding="utf-8")

    # 시크릿
    (root / "secrets").mkdir()
    (root / "secrets" / "API_KEY").write_text("SUPER_SECRET_VALUE", encoding="utf-8")
    (root / ".env").write_text("DB_PASSWORD=hunter2", encoding="utf-8")
    (root / "api_keys.json").write_text('{"key":"sk-real"}', encoding="utf-8")
    (root / "server.pem").write_text("-----BEGIN KEY-----", encoding="utf-8")

    # 캐시·분석 산출물
    (root / "__pycache__").mkdir()
    (root / "__pycache__" / "x.pyc").write_text("bytecode", encoding="utf-8")
    (root / "graphify-out").mkdir()
    (root / "graphify-out" / "GRAPH_REPORT.md").write_text("지식그래프", encoding="utf-8")

    from src.core import config as config_module

    config_module.reset()
    config_module.load_config(config_dir=str(root / "config"))
    return config_module.get_config_mutable()


def all_text(root: Path) -> str:
    """디렉토리 전체의 텍스트를 이어붙인다 (유출 검사용)."""
    chunks = []
    for path in root.rglob("*"):
        if path.is_file():
            try:
                chunks.append(path.read_text(encoding="utf-8", errors="ignore"))
            except OSError:
                pass
    return "\n".join(chunks)


# ──────────────────────────────────────────────────────────────────────────
# 내보내기
# ──────────────────────────────────────────────────────────────────────────


class TestExportSecrets:
    """**시크릿이 따라가면 안 된다.** 가장 중요한 보장이다."""

    def test_no_secret_values_leak(self, tmp_path):
        source, target = tmp_path / "src_proj", tmp_path / "dst_proj"
        config = make_project(source)
        export_project(source, target, config)

        text = all_text(target)
        for secret in ("SUPER_SECRET_VALUE", "hunter2", "sk-real", "BEGIN KEY"):
            assert secret not in text, f"시크릿이 유출되었습니다: {secret}"

    def test_secret_files_absent(self, tmp_path):
        source, target = tmp_path / "s", tmp_path / "d"
        config = make_project(source)
        export_project(source, target, config)

        for name in ("secrets", ".env", "api_keys.json", "server.pem"):
            assert not (target / name).exists(), f"{name} 이 복사되었습니다"

    def test_secrets_are_reported(self, tmp_path):
        source, target = tmp_path / "s", tmp_path / "d"
        config = make_project(source)
        plan = export_project(source, target, config)

        assert plan.excluded_secrets, "무엇이 빠졌는지 알려주어야 한다"
        assert "⚠️" in plan.summary()

    def test_secret_patterns_cover_common_names(self):
        for name in (".env", "api_keys.json", "server.key", "credentials.json"):
            assert any(__import__("fnmatch").fnmatch(name, p) for p in SECRET_PATTERNS), (
                f"{name} 이 시크릿 패턴에 없습니다"
            )


class TestExportRuntimeState:
    def test_runtime_dirs_not_copied(self, tmp_path):
        source, target = tmp_path / "s", tmp_path / "d"
        config = make_project(source)
        export_project(source, target, config)

        assert not (target / "logs" / "run.log").exists()
        assert not (target / "pid" / "run.pid").exists()
        assert not (target / "state" / "etl.checkpoint.db").exists()

    def test_custom_state_path_is_followed(self, tmp_path):
        """**설정에서 경로를 바꿔도 따라가야 한다.**

        고정 exclude 목록이라면 이 경우를 놓쳐 상태 파일이 복사된다.
        """
        source, target = tmp_path / "s", tmp_path / "d"
        config = make_project(source, state_dir="./custom_data")
        export_project(source, target, config)

        assert not (target / "custom_data" / "etl.checkpoint.db").exists(), (
            "설정에서 읽은 커스텀 상태 경로가 복사되었습니다"
        )
        assert "CHECKPOINT_DATA" not in all_text(target)

    def test_runtime_dirs_recreated_empty(self, tmp_path):
        source, target = tmp_path / "s", tmp_path / "d"
        config = make_project(source)
        export_project(source, target, config)

        for name in ("logs", "pid", "state"):
            directory = target / name
            assert directory.is_dir(), f"{name}/ 이 생성되지 않았습니다"
            assert (directory / ".gitkeep").exists()
            assert list(directory.iterdir()) == [directory / ".gitkeep"]

    def test_external_state_path_ignored(self, tmp_path):
        """프로젝트 밖 상태 경로는 애초에 복사 대상이 아니다."""
        source = tmp_path / "s"
        external = tmp_path / "external_state"
        external.mkdir()
        config = make_project(source, state_dir=str(external))
        assert external.resolve() not in resolve_runtime_dirs(config, source)


class TestExportContent:
    def test_source_and_config_are_copied(self, tmp_path):
        source, target = tmp_path / "s", tmp_path / "d"
        config = make_project(source)
        export_project(source, target, config)

        assert (target / "src" / "tasks" / "my_task.py").exists()
        assert (target / "config" / "config.yaml").exists()
        assert (target / "scripts" / "run.sh").exists()

    def test_caches_and_analysis_artifacts_excluded(self, tmp_path):
        source, target = tmp_path / "s", tmp_path / "d"
        config = make_project(source)
        export_project(source, target, config)

        assert not (target / "__pycache__").exists()
        assert not (target / "graphify-out").exists(), (
            "분석 산출물은 새 프로젝트에 맞지 않으므로 제외해야 한다"
        )

    def test_rename_updates_config(self, tmp_path):
        source, target = tmp_path / "s", tmp_path / "d"
        config = make_project(source)
        export_project(source, target, config, new_name="brand_new")

        text = (target / "config" / "config.yaml").read_text(encoding="utf-8")
        assert "name: brand_new" in text
        assert "name: old_name" not in text

    def test_scripts_are_executable(self, tmp_path):
        source, target = tmp_path / "s", tmp_path / "d"
        config = make_project(source)
        export_project(source, target, config)
        assert os.access(target / "scripts" / "run.sh", os.X_OK)


class TestExportSafety:
    def test_same_target_rejected(self, tmp_path):
        source = tmp_path / "s"
        config = make_project(source)
        with pytest.raises(ConfigError, match="원본과 같습니다"):
            export_project(source, source, config)

    def test_nested_target_rejected(self, tmp_path):
        """대상이 원본 안에 있으면 재귀 복사가 된다."""
        source = tmp_path / "s"
        config = make_project(source)
        with pytest.raises(ConfigError, match="원본 안에"):
            export_project(source, source / "inside", config)

    def test_non_empty_target_rejected(self, tmp_path):
        source, target = tmp_path / "s", tmp_path / "d"
        config = make_project(source)
        target.mkdir()
        (target / "existing.txt").write_text("기존 파일", encoding="utf-8")

        with pytest.raises(ConfigError, match="비어 있지 않습니다"):
            export_project(source, target, config)

    def test_force_allows_non_empty_target(self, tmp_path):
        source, target = tmp_path / "s", tmp_path / "d"
        config = make_project(source)
        target.mkdir()
        (target / "existing.txt").write_text("기존", encoding="utf-8")

        export_project(source, target, config, force=True)
        assert (target / "src" / "tasks" / "my_task.py").exists()

    def test_dry_run_copies_nothing(self, tmp_path):
        source, target = tmp_path / "s", tmp_path / "d"
        config = make_project(source)
        plan = export_project(source, target, config, dry_run=True)

        assert plan.copied_files > 0, "무엇을 복사할지는 계산해야 한다"
        assert not target.exists(), "dry-run 은 아무것도 만들지 않아야 한다"


# ──────────────────────────────────────────────────────────────────────────
# 제자리 초기화
# ──────────────────────────────────────────────────────────────────────────


class TestReset:
    def test_removes_runtime_artifacts(self, tmp_path):
        source = tmp_path / "s"
        config = make_project(source)
        result = reset_project(source, config)

        assert not (source / "logs" / "run.log").exists()
        assert not (source / "state" / "etl.checkpoint.db").exists()
        assert not (source / "__pycache__").exists()
        assert result.removed

    def test_keeps_secrets_and_source(self, tmp_path):
        """초기화가 시크릿이나 소스를 지우면 안 된다."""
        source = tmp_path / "s"
        config = make_project(source)
        reset_project(source, config)

        assert (source / "secrets" / "API_KEY").exists()
        assert (source / ".env").exists()
        assert (source / "src" / "tasks" / "my_task.py").exists()
        assert (source / "config" / "config.yaml").exists()

    def test_keeps_expensive_artifacts(self, tmp_path):
        """재생성 비용이 큰 것은 제자리 초기화로 지우지 않는다."""
        source = tmp_path / "s"
        config = make_project(source)
        reset_project(source, config)

        assert (source / "graphify-out" / "GRAPH_REPORT.md").exists(), (
            "graphify-out 은 재생성에 비용이 들어 reset 대상이 아니다"
        )

    def test_keeps_gitkeep(self, tmp_path):
        source = tmp_path / "s"
        config = make_project(source)
        (source / "logs" / ".gitkeep").touch()
        reset_project(source, config)
        assert (source / "logs" / ".gitkeep").exists()

    def test_refuses_while_running(self, tmp_path):
        """돌고 있는 워커의 상태를 지우면 무엇을 하고 있는지 알 수 없게 된다."""
        source = tmp_path / "s"
        config = make_project(source)
        (source / "pid" / "run.pid").write_text(str(os.getpid()), encoding="utf-8")

        result = reset_project(source, config)
        assert result.skipped_running is True
        assert (source / "logs" / "run.log").exists(), "지우지 않아야 한다"

    def test_dead_pid_does_not_block(self, tmp_path):
        source = tmp_path / "s"
        config = make_project(source)
        (source / "pid" / "run.pid").write_text("999999", encoding="utf-8")

        result = reset_project(source, config)
        assert result.skipped_running is False
        assert not (source / "logs" / "run.log").exists()

    def test_dry_run_removes_nothing(self, tmp_path):
        source = tmp_path / "s"
        config = make_project(source)
        result = reset_project(source, config, dry_run=True)

        assert result.removed, "무엇을 지울지는 계산해야 한다"
        assert (source / "logs" / "run.log").exists()

    def test_idempotent(self, tmp_path):
        source = tmp_path / "s"
        config = make_project(source)
        reset_project(source, config)
        second = reset_project(source, config)
        assert second.removed == []


class TestPatternSets:
    def test_expensive_artifacts_not_in_cheap_set(self):
        """reset 이 지우는 목록과 export 만 제외하는 목록은 겹치면 안 된다."""
        assert set(ARTIFACT_PATTERNS).isdisjoint(set(EXPORT_ONLY_PATTERNS))
