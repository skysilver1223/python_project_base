"""
Docker 배포 관련 테스트

컨테이너를 실제로 띄우는 테스트는 CI 환경에 도커가 없을 수 있어 넣지 않습니다.
대신 **컨테이너가 의존하는 계약**을 검증합니다.

  - `cli health` 가 상태를 종료 코드로 정확히 알리는가 (healthcheck 의 전부)
  - `.dockerignore` 가 export 제외 목록과 갈라지지 않는가 (시크릿이 이미지에 굽히는 경로)
  - Dockerfile·compose 가 이 프레임워크의 전제를 지키는가
    (PID 1, 종료 유예, 상태 볼륨, 비루트)
"""

from __future__ import annotations

import re
import time
from pathlib import Path

import pytest

from src.core.health import (
    HEALTH_DEGRADED,
    HEALTH_OK,
    HEALTH_UNHEALTHY,
    HEALTH_UNKNOWN,
    evaluate,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DOCKERFILE = PROJECT_ROOT / "docker" / "Dockerfile"
COMPOSE = PROJECT_ROOT / "docker" / "docker-compose.yml"


# ──────────────────────────────────────────────────────────────────────────
# health 판정 — 컨테이너 healthcheck 가 이것만 본다
# ──────────────────────────────────────────────────────────────────────────


def summary(workers: dict, *, age: float = 0.0) -> dict:
    return {"workers": workers, "written_at": time.time() - age}


class TestHealthEvaluation:
    def test_running_workers_are_healthy(self):
        status, _ = evaluate(summary({"w": {"status": "running"}}))
        assert status == HEALTH_OK

    def test_missing_summary_is_unknown(self):
        """아직 기동 중일 수 있다 — healthcheck 의 start_period 가 이 구간을 덮는다."""
        status, _ = evaluate(None)
        assert status == HEALTH_UNKNOWN

    def test_stale_summary_is_unhealthy(self):
        """워커가 멀쩡해도 슈퍼바이저가 요약을 안 쓰면 멈춘 것이다."""
        status, reason = evaluate(summary({"w": {"status": "running"}}, age=300), max_age_sec=60)
        assert status == HEALTH_UNHEALTHY
        assert "슈퍼바이저" in reason

    def test_gave_up_worker_is_unhealthy(self):
        """재시작을 포기한 워커가 있으면 컨테이너를 갈아야 한다."""
        status, reason = evaluate(summary({"w": {"status": "gave_up"}}))
        assert status == HEALTH_UNHEALTHY
        assert "포기" in reason

    def test_stale_worker_is_degraded(self):
        """응답 없는 워커 하나로 컨테이너 전체를 죽이지는 않는다."""
        status, _ = evaluate(summary({"a": {"status": "running"}, "b": {"stale": True}}))
        assert status == HEALTH_DEGRADED

    def test_restarting_worker_is_degraded(self):
        status, _ = evaluate(summary({"w": {"status": "restarting"}}))
        assert status == HEALTH_DEGRADED

    def test_completed_workers_are_healthy(self):
        """oneshot/on-failure 로 정상 완료한 워커는 아픈 것이 아니다."""
        status, _ = evaluate(summary({"w": {"status": "completed"}}))
        assert status == HEALTH_OK

    def test_no_workers_is_unhealthy(self):
        status, _ = evaluate(summary({}))
        assert status == HEALTH_UNHEALTHY

    def test_all_exited_is_unhealthy(self):
        status, _ = evaluate(summary({"w": {"status": "exited(code=1)"}}))
        assert status == HEALTH_UNHEALTHY


# ──────────────────────────────────────────────────────────────────────────
# .dockerignore — 시크릿이 이미지에 굽히는 경로
# ──────────────────────────────────────────────────────────────────────────


class TestDockerignore:
    def _render(self, tmp_path: Path) -> str:
        from src.core.export import render_dockerignore

        config = {"paths": {"logs": "./logs", "health": "./pid", "state": "./state"}}
        return render_dockerignore(config, tmp_path)

    def test_covers_all_secret_patterns(self, tmp_path):
        """**시크릿은 이미지에 굽히면 이미지를 받는 모두가 본다.**"""
        from src.core.export import SECRET_PATTERNS

        content = self._render(tmp_path)
        for pattern in SECRET_PATTERNS:
            assert pattern in content, f"시크릿 패턴이 빠졌습니다: {pattern}"

    def test_covers_runtime_paths(self, tmp_path):
        content = self._render(tmp_path)
        for name in ("logs", "pid", "state"):
            assert name in content

    def test_follows_custom_state_path(self, tmp_path):
        """설정에서 경로를 바꾸면 .dockerignore 도 따라가야 한다."""
        from src.core.export import render_dockerignore

        config = {"paths": {"logs": "./logs", "health": "./pid", "state": "./custom_state"}}
        assert "custom_state" in render_dockerignore(config, tmp_path)

    def test_generated_file_matches_current_patterns(self):
        """저장소의 `.dockerignore` 가 최신 패턴과 일치하는가.

        손으로 고쳐 export 목록과 갈라지면, export 로는 안 나가는 파일이
        이미지에는 굽히게 됩니다.
        """
        dockerignore = PROJECT_ROOT / ".dockerignore"
        if not dockerignore.exists():
            pytest.skip(".dockerignore 가 아직 없습니다 (cli dockerignore 로 생성)")

        from src.core.config import load_config
        from src.core.export import render_dockerignore

        load_config(config_dir=str(PROJECT_ROOT / "config"))
        from src.core.config import get_config_mutable

        expected = render_dockerignore(get_config_mutable(), PROJECT_ROOT)
        actual = dockerignore.read_text(encoding="utf-8")
        assert actual == expected, (
            "`.dockerignore` 가 export 패턴과 다릅니다. "
            "`python -m src.cli dockerignore` 로 다시 생성하세요."
        )


# ──────────────────────────────────────────────────────────────────────────
# Dockerfile / compose 계약
# ──────────────────────────────────────────────────────────────────────────


@pytest.mark.skipif(not DOCKERFILE.exists(), reason="Dockerfile 없음")
class TestDockerfileContract:
    @property
    def text(self) -> str:
        return DOCKERFILE.read_text(encoding="utf-8")

    def test_uses_init_for_pid1(self):
        """이 프레임워크는 워커를 fork 한다 — PID 1 이 좀비를 거두어야 한다."""
        assert "tini" in self.text, "init(tini) 없이 fork 하면 좀비가 쌓인다"
        assert "ENTRYPOINT" in self.text and "tini" in self.text.split("ENTRYPOINT")[1]

    def test_runs_as_non_root(self):
        assert re.search(r"^USER\s+app", self.text, re.M), "루트로 돌리면 안 된다"

    def test_has_healthcheck_using_exit_code(self):
        assert "HEALTHCHECK" in self.text
        assert "src.cli" in self.text and "health" in self.text

    def test_declares_data_volume(self):
        """상태(체크포인트·원장·쿼터)가 컨테이너와 함께 사라지면 안 된다."""
        assert "/data" in self.text
        assert "VOLUME" in self.text

    def test_installs_ps_for_operations(self):
        """`run.sh` 와 장애 진단이 `ps` 에 의존한다."""
        assert "procps" in self.text

    def test_is_multi_stage(self):
        """빌드 도구가 최종 이미지에 남으면 안 된다."""
        assert self.text.count("FROM ") >= 2
        assert "AS builder" in self.text


@pytest.mark.skipif(not COMPOSE.exists(), reason="compose 파일 없음")
class TestComposeContract:
    @property
    def text(self) -> str:
        return COMPOSE.read_text(encoding="utf-8")

    def test_stop_grace_exceeds_shutdown_grace(self):
        """**핵심 계약** — docker 의 stop timeout 이 프레임워크의 종료 유예보다
        짧으면, graceful shutdown 도중 SIGKILL 되어 쓰기가 파손된다.
        """
        import yaml

        compose = yaml.safe_load(self.text)
        docker_config = yaml.safe_load(
            (PROJECT_ROOT / "config" / "config.docker.yaml").read_text(encoding="utf-8")
        )
        shutdown_grace = float(docker_config["runtime"]["shutdown_grace_sec"])

        for name, service in compose.get("services", {}).items():
            raw = service.get("stop_grace_period")
            if raw is None:
                continue
            seconds = float(str(raw).rstrip("s"))
            assert seconds > shutdown_grace, (
                f"서비스 '{name}' 의 stop_grace_period({seconds}s) 가 "
                f"shutdown_grace_sec({shutdown_grace}s) 보다 크지 않습니다. "
                f"graceful shutdown 도중 SIGKILL 됩니다."
            )

    def test_init_enabled(self):
        assert "init: true" in self.text

    def test_state_volume_mounted(self):
        assert "/data" in self.text

    def test_project_name_is_pinned(self):
        """고정하지 않으면 상위 디렉토리명('docker')이 쓰여 프로젝트가 뒤섞인다."""
        assert re.search(r"^name:\s*\S+", self.text, re.M)

    def test_log_rotation_configured(self):
        """컨테이너 로그가 디스크를 채우지 않게."""
        assert "max-size" in self.text


class TestDockerConfig:
    def test_docker_config_puts_state_on_volume(self):
        import yaml

        path = PROJECT_ROOT / "config" / "config.docker.yaml"
        config = yaml.safe_load(path.read_text(encoding="utf-8"))
        for key in ("logs", "health", "state"):
            assert config["paths"][key].startswith("/data"), (
                f"paths.{key} 가 볼륨(/data) 밖입니다 — 컨테이너와 함께 사라집니다"
            )

    def test_docker_config_merges_cleanly(self, tmp_path, clean_env):
        """`APP_ENV=docker` 로 병합했을 때 설정이 유효해야 한다."""
        from src.core.config import load_config, validate

        clean_env.setenv("APP_ENV", "docker")
        config = load_config(config_dir=str(PROJECT_ROOT / "config"))
        errors = [m for level, m in validate(config) if level == "error"]
        assert errors == [], f"docker 설정 병합 후 오류: {errors}"
        assert config["paths"]["state"] == "/data/state"
