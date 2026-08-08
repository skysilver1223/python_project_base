"""
service / consumer 모드 및 클라이언트 테스트

**핵심 보장**

  - 잘못된 구성은 기동 전에 거부된다 (uvicorn 부재, ConsumerTask 미상속)
  - 컨슈머는 성공한 메시지만 ack 한다 (실패는 되돌리거나 DLQ)
  - DLQ 가 큐를 막지 않는다
  - 클라이언트가 실패를 삼키지 않고 분류한다
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from src.core.errors import FatalError, RateLimited, RetryableError
from src.core.lifecycle import ExitCode
from src.parallel.workqueue import WorkQueue

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def write_config(tmp_path: Path, tasks_yaml: str, extra: str = "") -> Path:
    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    (cfg_dir / "config.yaml").write_text(
        f"""
project:
  name: itest
paths:
  logs: {tmp_path / "logs"}
  health: {tmp_path / "pid"}
  state: {tmp_path / "state"}
logging: {{level: INFO, console: true, file: false}}
runtime:
  mode: oneshot
  shutdown_grace_sec: 10
  check_interval_sec: 0.2
{extra}
active_tasks:
{tasks_yaml}
""",
        encoding="utf-8",
    )
    return cfg_dir


def run_cli(cfg_dir: Path, *args: str, timeout: float = 90) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "src.cli", *args, "--config-dir", str(cfg_dir)],
        cwd=str(PROJECT_ROOT),
        capture_output=True,
        text=True,
        timeout=timeout,
        env={**os.environ, "PYTHONPATH": str(PROJECT_ROOT)},
        check=False,
    )


# ──────────────────────────────────────────────────────────────────────────
# 컨슈머
# ──────────────────────────────────────────────────────────────────────────


def _consumer_config(tmp_path: Path, **options) -> Path:
    opts = {
        "source": str(tmp_path / "state" / "events.db"),
        "dlq": str(tmp_path / "state" / "events.dlq.db"),
        "idle_sleep": 0.05,
        "max_attempts": 2,
        **options,
    }
    return write_config(
        tmp_path,
        "  - name: c\n"
        "    module: src.tasks.sample_consumer_task\n"
        "    class: SampleConsumerTask\n"
        "    enabled: true\n"
        f"    options: {json.dumps(opts)}",
    )


def _seed(tmp_path: Path, count: int) -> WorkQueue:
    path = tmp_path / "state" / "events.db"
    path.parent.mkdir(parents=True, exist_ok=True)
    queue = WorkQueue(path)
    queue.enqueue_many([{"key": str(i), "payload": {"n": i}} for i in range(1, count + 1)])
    return queue


class TestConsumerMode:
    def test_drains_queue_and_exits(self, tmp_path):
        """oneshot 에서는 큐를 비우고 종료해야 한다 (영원히 대기하면 안 된다)."""
        _seed(tmp_path, 10)
        result = run_cli(_consumer_config(tmp_path), "once", timeout=60)
        assert result.returncode == int(ExitCode.OK)
        assert "큐가 비어 종료" in (result.stdout + result.stderr)

        queue = WorkQueue(tmp_path / "state" / "events.db")
        assert queue.stats()["done"] == 10

    def test_only_successful_messages_are_acked(self, tmp_path):
        """실패한 메시지는 ack 되면 안 된다 — 사라지기 때문이다."""
        _seed(tmp_path, 10)
        cfg = _consumer_config(tmp_path, poison_every=5)  # 5, 10 이 회복 불가
        result = run_cli(cfg, "once", timeout=60)
        assert result.returncode == int(ExitCode.PARTIAL_FAILURE)

        stats = WorkQueue(tmp_path / "state" / "events.db").stats()
        assert stats["done"] == 8
        assert stats["failed"] == 2

    def test_permanent_failures_go_to_dlq(self, tmp_path):
        """회복 불가 메시지는 DLQ 로 격리되어 큐를 막지 않아야 한다."""
        _seed(tmp_path, 6)
        cfg = _consumer_config(tmp_path, poison_every=3)  # 3, 6
        run_cli(cfg, "once", timeout=60)

        dlq = WorkQueue(tmp_path / "state" / "events.dlq.db")
        assert dlq.stats()["total"] == 2
        assert WorkQueue(tmp_path / "state" / "events.db").remaining() == 0

    def test_retries_before_dlq(self, tmp_path):
        """일시적 실패는 상한까지 재시도한 뒤에야 DLQ 로 간다."""
        _seed(tmp_path, 4)
        cfg = _consumer_config(tmp_path, fail_every=4, max_attempts=3)
        result = run_cli(cfg, "once", timeout=60)

        # n=4 만 실패하고 3회 시도된다
        output = result.stdout + result.stderr
        assert output.count("메시지 4 처리 중 일시적 오류") >= 2
        assert WorkQueue(tmp_path / "state" / "events.dlq.db").stats()["total"] == 1

    def test_empty_queue_exits_cleanly(self, tmp_path):
        (tmp_path / "state").mkdir(parents=True, exist_ok=True)
        WorkQueue(tmp_path / "state" / "events.db")
        assert run_cli(_consumer_config(tmp_path), "once", timeout=60).returncode == 0

    def test_non_consumer_task_is_rejected(self, tmp_path):
        """ConsumerTask 를 상속하지 않은 태스크는 기동 전에 거부한다."""
        cfg = write_config(
            tmp_path,
            "  - {name: t, module: tests.fixtures_tasks, class: OkTask, enabled: true}",
        )
        result = run_cli(cfg, "run", "--mode", "consumer")
        assert result.returncode == int(ExitCode.CONFIG_ERROR)
        assert "ConsumerTask" in (result.stdout + result.stderr)

    def test_missing_source_is_reported(self, tmp_path):
        cfg = write_config(
            tmp_path,
            "  - name: c\n"
            "    module: src.tasks.sample_consumer_task\n"
            "    class: SampleConsumerTask\n"
            "    enabled: true\n"
            "    options: {}",
        )
        result = run_cli(cfg, "once", timeout=60)
        assert result.returncode != 0
        assert "source" in (result.stdout + result.stderr)


# ──────────────────────────────────────────────────────────────────────────
# 서비스 모드
# ──────────────────────────────────────────────────────────────────────────


class TestServiceMode:
    def test_bind_parsing(self):
        from src.modes.service import _parse_bind

        assert _parse_bind("0.0.0.0:8080") == ("0.0.0.0", 8080)
        assert _parse_bind(":9000") == ("0.0.0.0", 9000)
        assert _parse_bind("127.0.0.1:1") == ("127.0.0.1", 1)

    def test_bad_bind_rejected(self):
        from src.core.errors import ConfigError
        from src.modes.service import _parse_bind

        for bad in ("8080", "host:notaport", "host:0", "host:70000"):
            with pytest.raises(ConfigError):
                _parse_bind(bad)

    def test_missing_uvicorn_reports_clearly(self, tmp_path, monkeypatch):
        """의존성이 없으면 기동 전에 설치 방법과 함께 실패해야 한다."""
        import builtins

        from src.core.errors import ConfigError
        from src.modes.service import _require_uvicorn

        real_import = builtins.__import__

        def fake_import(name, *args, **kwargs):
            if name == "uvicorn":
                raise ImportError("no uvicorn")
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", fake_import)
        with pytest.raises(ConfigError, match="uvicorn"):
            _require_uvicorn()

    def test_registered_as_mode(self):
        from src.core.registry import available_modes

        assert "service" in available_modes()
        assert "consumer" in available_modes()


# ──────────────────────────────────────────────────────────────────────────
# 실행 모드 우선순위
# ──────────────────────────────────────────────────────────────────────────


class TestModePrecedence:
    def test_cli_mode_overrides_task_mode(self, tmp_path):
        """`cli once` 는 태스크에 선언된 mode 를 이긴다.

        사용자가 "지금 한 번 돌려라"라고 명시했는데 태스크 설정이
        이를 무시하면, 상주 모드로 돌아 영원히 끝나지 않는다.
        """
        from src.core.context import RunContext
        from src.core.loader import TaskSpec

        spec = TaskSpec(name="t", module="m", class_name="C", mode="consumer")

        forced = RunContext(config={}, specs=[spec], mode="oneshot", mode_forced=True)
        assert forced.mode_for(spec) == "oneshot"

        natural = RunContext(config={}, specs=[spec], mode="daemon", mode_forced=False)
        assert natural.mode_for(spec) == "consumer"

    def test_run_mode_is_injected_into_task(self, tmp_path):
        from src.core.context import RunContext
        from src.core.loader import TaskSpec

        spec = TaskSpec(
            name="t",
            module="tests.fixtures_tasks",
            class_name="OkTask",
            mode="daemon",
        )
        context = RunContext(config={}, specs=[spec], mode="oneshot", mode_forced=True)
        task = context.make_task(spec)
        assert task.run_mode == "oneshot"


# ──────────────────────────────────────────────────────────────────────────
# 클라이언트
# ──────────────────────────────────────────────────────────────────────────


class TestHttpClient:
    def _client(self, **kwargs):
        pytest.importorskip("requests")
        from src.clients.http_client import HttpClient

        return HttpClient(timeout=(1, 2), max_retries=0, **kwargs)

    def test_retryable_status_includes_429(self):
        pytest.importorskip("requests")
        from src.clients.http_client import RETRYABLE_STATUS

        assert 429 in RETRYABLE_STATUS, "레이트리밋은 반드시 재시도 대상이어야 한다"

    def test_connection_failure_raises_retryable(self):
        client = self._client()
        with pytest.raises(RetryableError):
            client.get("http://192.0.2.1:9999/nope")  # RFC5737 TEST-NET
        client.close()

    def test_legacy_mode_returns_none(self):
        """옛 호출부와의 호환 — raise_on_error=False 면 None."""
        client = self._client(raise_on_error=False)
        assert client.get("http://192.0.2.1:9999/nope") is None
        client.close()

    def test_classify_maps_status_to_errors(self):
        pytest.importorskip("requests")
        from src.clients.http_client import HttpClient

        class FakeResponse:
            def __init__(self, status, headers=None):
                self.status_code = status
                self.headers = headers or {}
                self.text = "body"

        assert isinstance(HttpClient._classify("GET", "u", FakeResponse(429)), RateLimited)
        assert isinstance(HttpClient._classify("GET", "u", FakeResponse(503)), RetryableError)
        assert isinstance(HttpClient._classify("GET", "u", FakeResponse(401)), FatalError)
        assert isinstance(HttpClient._classify("GET", "u", FakeResponse(404)), FatalError)

    def test_retry_after_is_carried(self):
        pytest.importorskip("requests")
        from src.clients.http_client import HttpClient

        class FakeResponse:
            status_code = 429
            headers = {"Retry-After": "42"}
            text = ""

        error = HttpClient._classify("GET", "u", FakeResponse())
        assert error.retry_after == 42.0

    def test_pool_size_is_configurable(self):
        client = self._client(pool_maxsize=50)
        adapter = client._session.get_adapter("https://example.com")
        assert adapter._pool_maxsize == 50
        client.close()

    def test_closed_client_rejects_requests(self):
        client = self._client()
        client.close()
        with pytest.raises(RuntimeError, match="닫힌"):
            client.get("http://example.com")


class TestClientProtocols:
    def test_http_client_satisfies_protocol(self):
        pytest.importorskip("requests")
        from src.clients.base import HttpLike
        from src.clients.http_client import HttpClient

        client = HttpClient()
        assert isinstance(client, HttpLike)
        client.close()

    def test_close_quietly_ignores_failures(self):
        from src.clients.base import close_quietly

        class Bad:
            def close(self):
                raise RuntimeError("boom")

        closed = []

        class Good:
            def close(self):
                closed.append(True)

        close_quietly(Bad(), None, Good(), object())
        assert closed == [True], "하나가 실패해도 나머지는 정리되어야 한다"


# ──────────────────────────────────────────────────────────────────────────
# 환경변수 설정 오버라이드
# ──────────────────────────────────────────────────────────────────────────


class TestEnvOverrides:
    def test_collects_prefixed_vars(self, clean_env):
        from src.core.config import collect_env_overrides

        clean_env.setenv("APP__LOGGING__LEVEL", "DEBUG")
        clean_env.setenv("APP__RUNTIME__STALE_AFTER_SEC", "300")
        clean_env.setenv("NOT_APP__X", "ignored")

        collected = collect_env_overrides()
        assert collected["logging.level"] == "DEBUG"
        assert collected["runtime.stale_after_sec"] == 300
        assert not any(k.startswith("not_app") for k in collected)

    def test_applied_on_load(self, tmp_path, clean_env):
        from src.core.config import get_value, load_config

        cfg_dir = tmp_path / "config"
        cfg_dir.mkdir()
        (cfg_dir / "config.yaml").write_text("logging:\n  level: INFO\n", encoding="utf-8")

        clean_env.setenv("APP__LOGGING__LEVEL", "WARNING")
        load_config(config_dir=str(cfg_dir))
        assert get_value("logging.level") == "WARNING"

    def test_cli_beats_env(self, tmp_path, clean_env):
        from src.core.config import get_value, load_config

        cfg_dir = tmp_path / "config"
        cfg_dir.mkdir()
        (cfg_dir / "config.yaml").write_text("logging:\n  level: INFO\n", encoding="utf-8")

        clean_env.setenv("APP__LOGGING__LEVEL", "WARNING")
        load_config(config_dir=str(cfg_dir), overrides=["logging.level=ERROR"])
        assert get_value("logging.level") == "ERROR"

    def test_bad_env_override_does_not_block_startup(self, tmp_path, clean_env):
        """오타 난 환경변수 하나가 기동을 막으면 안 된다 (경고만)."""
        from src.core.config import load_config

        cfg_dir = tmp_path / "config"
        cfg_dir.mkdir()
        (cfg_dir / "config.yaml").write_text("items:\n  - a\n", encoding="utf-8")

        clean_env.setenv("APP__ITEMS__99", "x")  # 범위 밖 인덱스
        load_config(config_dir=str(cfg_dir))  # 예외 없이 통과해야 한다
