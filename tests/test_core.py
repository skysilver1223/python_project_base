"""
코어 테스트 — 설정, 로깅, 생명주기, health, 예외
"""

from __future__ import annotations

import logging
import os
import signal
import threading
import time
from pathlib import Path

import pytest

from src.core.config import (
    dig,
    get_config,
    get_config_mutable,
    get_value,
    load_config,
    validate,
)
from src.core.errors import ConfigError, GracefulExit, RetryableError, is_retryable
from src.core.health import HealthRegistry, HealthReporter, format_summary
from src.core.lifecycle import ExitCode, ShutdownContext, exit_code_for

# ──────────────────────────────────────────────────────────────────────────
# 설정
# ──────────────────────────────────────────────────────────────────────────


class TestConfig:
    def _write(self, d: Path, name: str, text: str) -> None:
        d.mkdir(parents=True, exist_ok=True)
        (d / name).write_text(text, encoding="utf-8")

    def test_load_basic(self, tmp_path):
        d = tmp_path / "config"
        self._write(d, "config.yaml", "project:\n  name: p1\nvalue: 3\n")
        cfg = load_config(config_dir=str(d))
        assert cfg["project"]["name"] == "p1"
        assert get_value("project.name") == "p1"
        assert get_value("nope.key", "default") == "default"

    def test_env_specific_merge(self, tmp_path, clean_env):
        d = tmp_path / "config"
        self._write(d, "config.yaml", "db:\n  host: localhost\n  port: 5432\n")
        self._write(d, "config.dev.yaml", "db:\n  host: dev-host\n")
        clean_env.setenv("APP_ENV", "dev")
        cfg = load_config(config_dir=str(d))
        assert cfg["db"]["host"] == "dev-host"
        assert cfg["db"]["port"] == 5432, "덮어쓰지 않은 키는 유지되어야 한다"

    def test_env_var_expansion(self, tmp_path, clean_env):
        d = tmp_path / "config"
        self._write(
            d,
            "config.yaml",
            'a: "${MY_VAR}"\nb: "${MISSING:-fallback}"\nc: "prefix-${MY_VAR}-suffix"\n',
        )
        clean_env.setenv("MY_VAR", "resolved")
        cfg = load_config(config_dir=str(d))
        assert cfg["a"] == "resolved"
        assert cfg["b"] == "fallback"
        assert cfg["c"] == "prefix-resolved-suffix"

    def test_missing_file_raises_config_error(self, tmp_path):
        with pytest.raises(ConfigError, match="찾을 수 없습니다"):
            load_config(config_dir=str(tmp_path / "nope"))

    def test_invalid_yaml_raises_config_error(self, tmp_path):
        d = tmp_path / "config"
        self._write(d, "config.yaml", "a: [1, 2\nb: {{{\n")
        with pytest.raises(ConfigError, match="문법 오류"):
            load_config(config_dir=str(d))

    def test_get_config_before_load_raises(self):
        with pytest.raises(ConfigError, match="로드되지 않았습니다"):
            get_config()

    def test_readonly_view_is_immutable_and_cached(self, tmp_path):
        d = tmp_path / "config"
        self._write(d, "config.yaml", "a:\n  b: 1\n")
        load_config(config_dir=str(d))
        view1 = get_config()
        view2 = get_config()
        assert view1 is view2, "읽기 전용 뷰는 재사용되어야 한다 (호출마다 deepcopy 금지)"
        with pytest.raises(TypeError):
            view1["a"]["b"] = 2  # type: ignore[index]

    def test_get_config_mutable_is_a_copy(self, tmp_path):
        d = tmp_path / "config"
        self._write(d, "config.yaml", "a:\n  b: 1\n")
        load_config(config_dir=str(d))
        m = get_config_mutable()
        m["a"]["b"] = 999
        assert get_value("a.b") == 1, "가변 사본 수정이 원본에 영향을 주면 안 된다"

    def test_cli_overrides(self, tmp_path):
        d = tmp_path / "config"
        self._write(d, "config.yaml", "logging:\n  level: INFO\nitems:\n  - name: x\n")
        cfg = load_config(
            config_dir=str(d),
            overrides=["logging.level=DEBUG", "new.key=42", "flag=true"],
        )
        assert cfg["logging"]["level"] == "DEBUG"
        assert cfg["new"]["key"] == 42, "숫자는 int 로 변환되어야 한다"
        assert cfg["flag"] is True

    def test_override_into_list_index(self, tmp_path):
        d = tmp_path / "config"
        self._write(d, "config.yaml", "items:\n  - name: a\n    opts:\n      n: 1\n")
        cfg = load_config(config_dir=str(d), overrides=["items.0.opts.n=9"])
        assert cfg["items"][0]["opts"]["n"] == 9

    def test_override_out_of_range_raises(self, tmp_path):
        d = tmp_path / "config"
        self._write(d, "config.yaml", "items:\n  - name: a\n")
        with pytest.raises(ConfigError, match="범위를 벗어났"):
            load_config(config_dir=str(d), overrides=["items.5.name=x"])

    def test_override_bad_format_raises(self, tmp_path):
        d = tmp_path / "config"
        self._write(d, "config.yaml", "a: 1\n")
        with pytest.raises(ConfigError, match="key=value"):
            load_config(config_dir=str(d), overrides=["no-equals-sign"])

    def test_dig_helper(self):
        data = {"a": {"b": {"c": 7}}}
        assert dig(data, "a.b.c") == 7
        assert dig(data, "a.x.c", "d") == "d"


class TestConfigValidation:
    def test_detects_bad_mode_and_level(self):
        problems = validate(
            {
                "runtime": {"mode": "nonsense"},
                "logging": {"level": "VERBOSE"},
                "active_tasks": [{"name": "a", "module": "m", "class": "C", "enabled": True}],
            }
        )
        messages = [m for lvl, m in problems if lvl == "error"]
        assert any("runtime.mode" in m for m in messages)
        assert any("logging.level" in m for m in messages)

    def test_detects_no_enabled_tasks(self):
        problems = validate(
            {"active_tasks": [{"name": "a", "module": "m", "class": "C", "enabled": False}]}
        )
        assert any("활성화된 태스크가 하나도 없습니다" in m for lvl, m in problems)

    def test_detects_duplicate_task_names(self):
        problems = validate(
            {
                "active_tasks": [
                    {"name": "dup", "module": "m", "class": "C"},
                    {"name": "dup", "module": "m", "class": "D"},
                ]
            }
        )
        assert any("중복" in m for lvl, m in problems)

    def test_detects_missing_schedule(self):
        problems = validate(
            {
                "runtime": {"mode": "schedule"},
                "active_tasks": [{"name": "a", "module": "m", "class": "C"}],
            }
        )
        assert any("schedule" in m and "every" in m for lvl, m in problems)

    def test_detects_typo_in_top_level_key(self):
        problems = validate(
            {
                "loging": {"level": "INFO"},
                "active_tasks": [{"name": "a", "module": "m", "class": "C"}],
            }
        )
        assert any("오타처럼" in m for lvl, m in problems)

    def test_clean_config_passes(self):
        problems = validate(
            {
                "project": {"name": "p"},
                "runtime": {"mode": "daemon"},
                "logging": {"level": "INFO"},
                "active_tasks": [{"name": "a", "module": "m", "class": "C"}],
            }
        )
        assert [m for lvl, m in problems if lvl == "error"] == []


# ──────────────────────────────────────────────────────────────────────────
# 생명주기
# ──────────────────────────────────────────────────────────────────────────


class TestShutdownContext:
    def test_sleep_returns_true_when_uninterrupted(self):
        stop = ShutdownContext(install_handlers=False)
        assert stop.sleep(0.01) is True

    def test_sleep_wakes_immediately_on_stop(self):
        stop = ShutdownContext(install_handlers=False)
        threading.Timer(0.05, lambda: stop.request_stop("test")).start()
        started = time.monotonic()
        result = stop.sleep(5.0)
        elapsed = time.monotonic() - started
        assert result is False
        assert elapsed < 1.0, f"중단 신호 후 즉시 깨어나야 한다 (실제 {elapsed:.2f}초)"

    def test_checkpoint_raises_graceful_exit(self):
        stop = ShutdownContext(install_handlers=False)
        stop.checkpoint()  # 중단 전에는 아무 일 없음
        stop.request_stop("test")
        with pytest.raises(GracefulExit):
            stop.checkpoint()

    def test_graceful_exit_is_not_caught_by_except_exception(self):
        """태스크 루프의 `except Exception` 이 중단 신호를 삼키면 안 된다."""
        stop = ShutdownContext(install_handlers=False)
        stop.request_stop("test")
        caught_by_exception = False
        try:
            try:
                stop.checkpoint()
            except Exception:  # noqa: BLE001 — 의도적으로 넓게 잡아본다
                caught_by_exception = True
        except GracefulExit:
            pass
        assert not caught_by_exception, "GracefulExit 은 BaseException 이어야 한다"

    def test_request_stop_is_idempotent(self):
        stop = ShutdownContext(install_handlers=False)
        calls = []
        stop.on_stop(lambda reason: calls.append(reason))
        stop.request_stop("first")
        stop.request_stop("second")
        assert calls == ["first"]
        assert stop.reason == "first"

    def test_callback_failure_does_not_break_stop(self):
        stop = ShutdownContext(install_handlers=False)
        stop.on_stop(lambda reason: 1 / 0)
        stop.request_stop("test")
        assert stop.stopping is True

    def test_signal_handler_installs_and_restores(self):
        original = signal.getsignal(signal.SIGTERM)
        stop = ShutdownContext(name="t")
        assert signal.getsignal(signal.SIGTERM) is not original
        os.kill(os.getpid(), signal.SIGTERM)
        time.sleep(0.05)
        assert stop.stopping is True
        stop.uninstall()
        assert signal.getsignal(signal.SIGTERM) is original


class TestExitCode:
    def test_values(self):
        assert int(ExitCode.OK) == 0
        assert int(ExitCode.RUNTIME_ERROR) == 1
        assert int(ExitCode.CONFIG_ERROR) == 2
        assert int(ExitCode.PARTIAL_FAILURE) == 3
        assert int(ExitCode.INTERRUPTED) == 130

    def test_exit_code_for(self):
        assert exit_code_for(ConfigError("x")) == ExitCode.CONFIG_ERROR
        assert exit_code_for(KeyboardInterrupt()) == ExitCode.INTERRUPTED
        assert exit_code_for(GracefulExit()) == ExitCode.OK
        assert exit_code_for(ValueError("x")) == ExitCode.RUNTIME_ERROR


class TestErrors:
    def test_is_retryable(self):
        assert is_retryable(RetryableError("x")) is True
        assert is_retryable(ValueError("x")) is False

    def test_retry_after_is_carried(self):
        assert RetryableError("x", retry_after=12.0).retry_after == 12.0


# ──────────────────────────────────────────────────────────────────────────
# Health
# ──────────────────────────────────────────────────────────────────────────


class TestHealth:
    def test_reporter_writes_after_explicit_beat(self, tmp_path):
        reporter = HealthReporter(str(tmp_path), "w1", min_interval=0)
        reporter.beat(force=True)
        registry = HealthRegistry(str(tmp_path), stale_after=1000)
        rec = registry.read_worker("w1")
        assert rec is not None
        assert rec["heartbeat"] is True
        assert rec["pid"] == os.getpid()

    def test_progress_is_recorded(self, tmp_path):
        reporter = HealthReporter(str(tmp_path), "w1", min_interval=0)
        reporter.progress(done=7, total=10, stage="parse", force=True)
        rec = HealthRegistry(str(tmp_path)).read_worker("w1")
        assert rec["done"] == 7 and rec["total"] == 10 and rec["stage"] == "parse"

    def test_writes_are_throttled(self, tmp_path):
        reporter = HealthReporter(str(tmp_path), "w1", min_interval=60)
        reporter.beat(force=True)
        first = HealthRegistry(str(tmp_path)).read_worker("w1")["last_beat_at"]
        reporter.progress(done=99)
        second = HealthRegistry(str(tmp_path)).read_worker("w1")["last_beat_at"]
        assert first == second, "min_interval 안에서는 다시 쓰지 않아야 한다"

    def test_stale_requires_explicit_heartbeat_optin(self, tmp_path):
        """heartbeat 를 보내지 않는 태스크는 stale 판정 대상이 아니다.

        이 규약이 없으면 기존 태스크가 재시작 루프에 빠진다.
        """
        reporter = HealthReporter(str(tmp_path), "silent", min_interval=0)
        reporter.note(force=True, status="running")  # note 는 opt-in 이 아니다
        registry = HealthRegistry(str(tmp_path), stale_after=0.01)
        time.sleep(0.05)
        assert registry.is_stale("silent") is False

    def test_stale_detected_after_threshold(self, tmp_path):
        reporter = HealthReporter(str(tmp_path), "w1", min_interval=0)
        reporter.beat(force=True)
        registry = HealthRegistry(str(tmp_path), stale_after=0.05)
        assert registry.is_stale("w1") is False
        time.sleep(0.15)
        assert registry.is_stale("w1") is True

    def test_stale_disabled_when_threshold_zero(self, tmp_path):
        HealthReporter(str(tmp_path), "w1", min_interval=0).beat(force=True)
        time.sleep(0.05)
        assert HealthRegistry(str(tmp_path), stale_after=0).is_stale("w1") is False

    def test_stopped_worker_is_not_stale(self, tmp_path):
        reporter = HealthReporter(str(tmp_path), "w1", min_interval=0)
        reporter.beat(force=True)
        reporter.close("stopped")
        time.sleep(0.15)
        assert HealthRegistry(str(tmp_path), stale_after=0.05).is_stale("w1") is False

    def test_missing_worker_is_not_stale(self, tmp_path):
        assert HealthRegistry(str(tmp_path), stale_after=0.01).is_stale("ghost") is False

    def test_forget_removes_record(self, tmp_path):
        HealthReporter(str(tmp_path), "w1", min_interval=0).beat(force=True)
        registry = HealthRegistry(str(tmp_path))
        registry.forget("w1")
        assert registry.read_worker("w1") is None

    def test_disabled_reporter_is_noop(self, tmp_path):
        reporter = HealthReporter(None, "w1")
        reporter.beat(force=True)
        reporter.progress(done=1)
        assert reporter.enabled is False

    def test_format_summary_handles_empty(self):
        assert "상태 정보 없음" in format_summary(None)


# ──────────────────────────────────────────────────────────────────────────
# 로깅
# ──────────────────────────────────────────────────────────────────────────


class TestLogger:
    def test_config_driven_level_is_applied(self, tmp_path):
        from src.core.logger import setup_logging_from_config, shutdown_logging

        cfg = {
            "paths": {"logs": str(tmp_path)},
            "logging": {"level": "DEBUG", "console": False, "file": True},
        }
        setup_logging_from_config(cfg, multi_process=False)
        try:
            assert logging.getLogger().level == logging.DEBUG
        finally:
            shutdown_logging()

    def test_log_reaches_file(self, tmp_path):
        from src.core.logger import setup_logging, shutdown_logging

        setup_logging(
            log_dir=str(tmp_path),
            log_level="INFO",
            log_filename="t.log",
            multi_process=False,
            console=False,
        )
        logging.getLogger("x").info("HELLO-MARKER")
        shutdown_logging()
        assert "HELLO-MARKER" in (tmp_path / "t.log").read_text(encoding="utf-8")

    def test_bounded_queue_drops_instead_of_raising(self, tmp_path):
        """큐가 가득 차도 로깅 호출이 예외를 던지면 안 된다."""
        import queue as queue_module

        from src.core.logger import BoundedQueueHandler

        handler = BoundedQueueHandler(queue_module.Queue(maxsize=1))
        record = logging.LogRecord("n", logging.INFO, "f", 1, "msg", None, None)
        handler.enqueue(record)
        handler.enqueue(record)  # 두 번째는 드롭되어야 한다
        handler.enqueue(record)
        assert handler.dropped == 2

    def test_size_rotation_config(self, tmp_path):
        from src.core.logger import setup_logging_from_config, shutdown_logging

        cfg = {
            "paths": {"logs": str(tmp_path)},
            "logging": {
                "console": False,
                "file": True,
                "rotation": "size",
                "max_size": "1KB",
                "retention": 2,
            },
        }
        setup_logging_from_config(cfg, multi_process=False)
        for i in range(200):
            logging.getLogger("x").info("filler %d %s", i, "y" * 50)
        shutdown_logging()
        assert list(tmp_path.glob("run.log*")), "로그 파일이 생성되어야 한다"
