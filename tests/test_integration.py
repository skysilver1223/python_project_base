"""
통합 테스트 — 실행 모드, 종료 코드, 슈퍼바이저, 태스크 생명주기

여기서 검증하는 것들이 이번 개선의 **핵심 보장**입니다:

  - 종료 코드 규약 (cron/systemd 가 실패를 감지할 수 있는가)
  - graceful shutdown 데이터 무결성 (중단 시 쓰기가 파손되지 않는가)
  - 응답 없는 워커 감지 (hang 을 정상으로 오판하지 않는가)
  - 재시작 백오프와 카운터 리셋 (영구히 죽은 워커가 생기지 않는가)
  - 배치 재개 (중단 후 이어서 하는가)
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from src.core.lifecycle import ExitCode

PROJECT_ROOT = Path(__file__).resolve().parents[1]


class _FakeProcess:
    """재시작 정책 검증용 최소 프로세스 스텁."""

    def __init__(self, alive: bool, exitcode, pid: int = 0):
        self._alive = alive
        self.exitcode = exitcode
        self.pid = pid

    def is_alive(self) -> bool:
        return self._alive


# ──────────────────────────────────────────────────────────────────────────
# 헬퍼
# ──────────────────────────────────────────────────────────────────────────


def write_config(tmp_path: Path, tasks_yaml: str, extra: str = "") -> Path:
    """테스트용 설정 디렉토리를 만든다."""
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
logging:
  level: INFO
  console: true
  file: false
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
    """CLI 를 서브프로세스로 실행한다 (실제 종료 코드를 확인하기 위해)."""
    return subprocess.run(
        [sys.executable, "-m", "src.cli", *args, "--config-dir", str(cfg_dir)],
        cwd=str(PROJECT_ROOT),
        capture_output=True,
        text=True,
        timeout=timeout,
        env={**os.environ, "PYTHONPATH": str(PROJECT_ROOT)},
    )


# ──────────────────────────────────────────────────────────────────────────
# 종료 코드 규약
# ──────────────────────────────────────────────────────────────────────────


class TestExitCodeContract:
    """cron·systemd·CI 가 실패를 감지할 수 있어야 한다."""

    def test_success_is_zero(self, tmp_path):
        cfg = write_config(
            tmp_path,
            "  - {name: t1, module: tests.fixtures_tasks, class: OkTask, enabled: true}",
        )
        assert run_cli(cfg, "once").returncode == int(ExitCode.OK)

    def test_task_failure_is_nonzero(self, tmp_path):
        cfg = write_config(
            tmp_path,
            "  - {name: t1, module: tests.fixtures_tasks, class: FailTask, enabled: true}",
        )
        assert run_cli(cfg, "once").returncode == int(ExitCode.RUNTIME_ERROR)

    def test_config_error_is_two(self, tmp_path):
        cfg = write_config(
            tmp_path,
            "  - {name: t1, module: tests.fixtures_tasks, class: OkTask, enabled: true}",
        )
        result = run_cli(cfg, "run", "--set", "runtime.mode=nonsense")
        assert result.returncode == int(ExitCode.CONFIG_ERROR)
        assert "runtime.mode" in (result.stdout + result.stderr)

    def test_no_enabled_tasks_is_config_error(self, tmp_path):
        cfg = write_config(
            tmp_path,
            "  - {name: t1, module: tests.fixtures_tasks, class: OkTask, enabled: false}",
        )
        result = run_cli(cfg, "once")
        assert result.returncode == int(ExitCode.CONFIG_ERROR), "워커 0개로 조용히 기동하면 안 된다"

    def test_unknown_task_is_config_error(self, tmp_path):
        cfg = write_config(
            tmp_path,
            "  - {name: t1, module: tests.fixtures_tasks, class: OkTask, enabled: true}",
        )
        result = run_cli(cfg, "once", "--task", "ghost")
        assert result.returncode == int(ExitCode.CONFIG_ERROR)
        assert "ghost" in (result.stdout + result.stderr)

    def test_missing_module_is_config_error(self, tmp_path):
        cfg = write_config(
            tmp_path,
            "  - {name: t1, module: nonexistent.module, class: X, enabled: true}",
        )
        assert run_cli(cfg, "once").returncode == int(ExitCode.CONFIG_ERROR)

    def test_missing_config_dir_is_config_error(self, tmp_path):
        result = run_cli(tmp_path / "nope", "once")
        assert result.returncode == int(ExitCode.CONFIG_ERROR)

    def test_partial_failure_is_three(self, tmp_path):
        """일부 태스크만 실패하면 3 (완전 실패 1과 구분되어야 한다)."""
        cfg = write_config(
            tmp_path,
            "  - {name: ok, module: tests.fixtures_tasks, class: OkTask, enabled: true}\n"
            "  - {name: bad, module: tests.fixtures_tasks, class: FailTask, enabled: true}",
        )
        assert run_cli(cfg, "once").returncode == int(ExitCode.PARTIAL_FAILURE)

    def test_batch_partial_failure_is_three(self, tmp_path):
        """배치 안에서 일부 항목만 실패한 경우도 3이어야 한다."""
        cfg = write_config(
            tmp_path,
            "  - name: b\n"
            "    module: tests.fixtures_tasks\n"
            "    class: CountingBatchTask\n"
            "    enabled: true\n"
            "    options: {count: 5, fail_ids: [2], retry_attempts: 1}",
        )
        assert run_cli(cfg, "once").returncode == int(ExitCode.PARTIAL_FAILURE)

    def test_validate_config_command(self, tmp_path):
        cfg = write_config(
            tmp_path,
            "  - {name: t1, module: tests.fixtures_tasks, class: OkTask, enabled: true}",
        )
        assert run_cli(cfg, "validate-config").returncode == 0
        bad = run_cli(cfg, "validate-config", "--set", "logging.level=NOPE")
        assert bad.returncode == int(ExitCode.CONFIG_ERROR)

    def test_list_tasks_command(self, tmp_path):
        cfg = write_config(
            tmp_path,
            "  - {name: t1, module: tests.fixtures_tasks, class: OkTask, enabled: true}",
        )
        result = run_cli(cfg, "list-tasks")
        assert result.returncode == 0 and "t1" in result.stdout


# ──────────────────────────────────────────────────────────────────────────
# 태스크 생명주기
# ──────────────────────────────────────────────────────────────────────────


class TestTaskLifecycle:
    def test_hooks_run_in_order(self, tmp_path):
        trace = tmp_path / "trace.txt"
        cfg = write_config(
            tmp_path,
            "  - name: t1\n"
            "    module: tests.fixtures_tasks\n"
            "    class: LifecycleTask\n"
            "    enabled: true\n"
            f"    options: {{trace_path: '{trace}'}}",
        )
        assert run_cli(cfg, "once").returncode == 0
        assert trace.read_text(encoding="utf-8").split() == ["setup", "task_start", "teardown"]

    def test_teardown_runs_even_on_failure(self, tmp_path):
        trace = tmp_path / "trace.txt"
        cfg = write_config(
            tmp_path,
            "  - name: t1\n"
            "    module: tests.fixtures_tasks\n"
            "    class: LifecycleTask\n"
            "    enabled: true\n"
            f"    options: {{trace_path: '{trace}', raise_error: true}}",
        )
        assert run_cli(cfg, "once").returncode == int(ExitCode.RUNTIME_ERROR)
        events = trace.read_text(encoding="utf-8").split()
        assert events == ["setup", "task_start", "on_error", "teardown"], (
            "실패해도 on_error 와 teardown 이 반드시 실행되어야 한다"
        )


# ──────────────────────────────────────────────────────────────────────────
# Graceful shutdown
# ──────────────────────────────────────────────────────────────────────────


@pytest.mark.slow
class TestGracefulShutdown:
    def test_writes_are_not_torn_by_sigterm(self, tmp_path):
        """**핵심 보장** — SIGTERM 이 쓰기 도중에 와도 파일이 파손되지 않는다.

        중단 신호가 워커 내부까지 전파되지 않으면 `while True` 루프가
        임의 지점에서 끊겨 미완성 줄이 남습니다.
        """
        out = tmp_path / "out.txt"
        cfg = write_config(
            tmp_path,
            "  - name: w\n"
            "    module: tests.fixtures_tasks\n"
            "    class: SlowWriterTask\n"
            "    enabled: true\n"
            f"    options: {{out_path: '{out}'}}",
            extra="",
        )
        proc = subprocess.Popen(
            [sys.executable, "-m", "src.cli", "run", "--mode", "daemon", "--config-dir", str(cfg)],
            cwd=str(PROJECT_ROOT),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env={**os.environ, "PYTHONPATH": str(PROJECT_ROOT)},
        )
        try:
            # 쓰기가 여러 번 일어나도록 기다린 뒤 쓰기 도중을 노려 종료시킨다.
            time.sleep(1.5)
            proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=30)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)

        lines = out.read_text(encoding="utf-8").splitlines()
        assert lines, "최소 한 줄은 기록되어야 한다"
        for i, line in enumerate(lines, 1):
            assert line.startswith("BEGIN-") and line.endswith(
                f"END-{line.split('-')[1].split()[0]}"
            ), f"{i}번째 줄이 파손되었습니다: {line!r}"

    def test_no_orphan_processes_after_shutdown(self, tmp_path):
        out = tmp_path / "out.txt"
        cfg = write_config(
            tmp_path,
            "  - name: w\n"
            "    module: tests.fixtures_tasks\n"
            "    class: SlowWriterTask\n"
            "    enabled: true\n"
            "    replicas: 3\n"
            f"    options: {{out_path: '{out}'}}",
        )
        proc = subprocess.Popen(
            [sys.executable, "-m", "src.cli", "run", "--mode", "daemon", "--config-dir", str(cfg)],
            cwd=str(PROJECT_ROOT),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            env={**os.environ, "PYTHONPATH": str(PROJECT_ROOT)},
        )
        pgid = os.getpgid(proc.pid)
        try:
            time.sleep(1.5)
            proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=30)
            time.sleep(0.5)
            remaining = subprocess.run(
                ["ps", "-e", "-o", "pgid="], capture_output=True, text=True
            ).stdout.split()
            assert str(pgid) not in remaining, "워커가 좀비로 남으면 안 된다"
        finally:
            if proc.poll() is None:
                proc.kill()


# ──────────────────────────────────────────────────────────────────────────
# 슈퍼바이저
# ──────────────────────────────────────────────────────────────────────────


class TestProcessManager:
    def test_backoff_grows_exponentially(self):
        from src.core.process_manager import ProcessManager

        m = ProcessManager(restart_delay=1.0, max_restart_delay=100.0)
        # 지터가 있으므로 범위로 확인한다
        assert 0.8 <= m._backoff_delay(1) <= 1.2
        assert 1.6 <= m._backoff_delay(2) <= 2.4
        assert 3.2 <= m._backoff_delay(3) <= 4.8

    def test_backoff_is_capped(self):
        from src.core.process_manager import ProcessManager

        m = ProcessManager(restart_delay=1.0, max_restart_delay=5.0)
        assert m._backoff_delay(20) <= 6.0

    def test_restart_counter_resets_after_healthy_uptime(self):
        """**핵심 보장** — 오래 정상 가동한 워커의 실패 카운터는 리셋된다.

        리셋이 없으면 몇 달에 걸쳐 10번 크래시한 워커가 영원히 죽은 채로 남는다.
        """
        from src.core.process_manager import ProcessManager, WorkerInfo

        m = ProcessManager(max_restart_count=3, healthy_uptime_sec=1.0)
        worker = WorkerInfo(name="w", target=lambda: None)
        worker.restart_count = 3
        worker.started_at = time.time() - 10  # 10초간 정상 가동

        m._schedule_restart(worker, "테스트")
        assert worker.restart_count == 0, "정상 가동 후에는 카운터가 리셋되어야 한다"
        assert worker.next_restart_at > 0, "재시작이 예약되어야 한다"
        assert worker.give_up is False

    def test_gives_up_after_max_restarts(self):
        from src.core.process_manager import ProcessManager, WorkerInfo

        m = ProcessManager(max_restart_count=2, healthy_uptime_sec=3600)
        worker = WorkerInfo(name="w", target=lambda: None)
        worker.restart_count = 2
        worker.started_at = time.time()  # 방금 시작 = 정상 가동 아님

        m._schedule_restart(worker, "테스트")
        assert worker.give_up is True
        assert worker.next_restart_at == 0

    def test_schedule_restart_does_not_block(self):
        """재시작 예약이 감시 루프를 블록하면 안 된다."""
        from src.core.process_manager import ProcessManager, WorkerInfo

        m = ProcessManager(restart_delay=5.0, healthy_uptime_sec=3600)
        worker = WorkerInfo(name="w", target=lambda: None)
        worker.started_at = time.time()

        started = time.monotonic()
        m._schedule_restart(worker, "테스트")
        assert time.monotonic() - started < 0.5, "예약은 즉시 반환되어야 한다"

    def test_add_worker_group_creates_replicas(self):
        from src.core.process_manager import ProcessManager

        m = ProcessManager()
        names = m.add_worker_group("etl", factory=lambda i, n: lambda: None, replicas=3)
        assert names == ["etl#0", "etl#1", "etl#2"]
        assert m.worker_names == names

    def test_single_replica_keeps_plain_name(self):
        from src.core.process_manager import ProcessManager

        m = ProcessManager()
        assert m.add_worker_group("etl", factory=lambda i, n: lambda: None, replicas=1) == ["etl"]

    def test_on_failure_policy_does_not_restart_completed_worker(self):
        """정상 완료(exit 0)한 워커를 재시작하면 무한 루프가 된다."""
        from src.core.process_manager import ProcessManager

        m = ProcessManager(restart_policy="on-failure")
        m.add_worker("w", target=lambda: None)
        worker = m._workers["w"]
        worker.process = _FakeProcess(alive=False, exitcode=0, pid=123)
        worker.started_at = time.time()

        m._check_once()
        assert worker.completed is True
        assert worker.next_restart_at == 0, "재시작이 예약되면 안 된다"

    def test_on_failure_policy_restarts_crashed_worker(self):
        from src.core.process_manager import ProcessManager

        m = ProcessManager(restart_policy="on-failure", healthy_uptime_sec=3600)
        m.add_worker("w", target=lambda: None)
        worker = m._workers["w"]
        worker.process = _FakeProcess(alive=False, exitcode=1, pid=123)
        worker.started_at = time.time()

        m._check_once()
        assert worker.completed is False
        assert worker.next_restart_at > 0, "실패한 워커는 재시작되어야 한다"

    def test_always_policy_restarts_completed_worker(self):
        from src.core.process_manager import ProcessManager

        m = ProcessManager(restart_policy="always", healthy_uptime_sec=3600)
        m.add_worker("w", target=lambda: None)
        worker = m._workers["w"]
        worker.process = _FakeProcess(alive=False, exitcode=0, pid=123)
        worker.started_at = time.time()

        m._check_once()
        assert worker.next_restart_at > 0

    def test_rejects_zero_replicas(self):
        from src.core.process_manager import ProcessManager

        with pytest.raises(ValueError):
            ProcessManager().add_worker_group("x", factory=lambda i, n: None, replicas=0)


@pytest.mark.slow
class TestStaleDetection:
    def test_hung_worker_is_restarted(self, tmp_path):
        """**핵심 보장** — 살아 있지만 응답 없는 워커를 감지해 재시작한다.

        `is_alive()` 만 보면 무한 대기에 빠진 워커가 영원히 정상으로 보인다.
        """
        cfg = write_config(
            tmp_path,
            "  - name: h\n"
            "    module: tests.fixtures_tasks\n"
            "    class: HangTask\n"
            "    enabled: true\n"
            "    options: {beats: 2}",
            extra="  stale_after_sec: 1.0\n  healthy_uptime_sec: 0.1\n",
        )
        proc = subprocess.Popen(
            [sys.executable, "-m", "src.cli", "run", "--mode", "daemon", "--config-dir", str(cfg)],
            cwd=str(PROJECT_ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            start_new_session=True,
            env={**os.environ, "PYTHONPATH": str(PROJECT_ROOT)},
        )
        try:
            deadline = time.time() + 40
            output = ""
            while time.time() < deadline:
                line = proc.stdout.readline()
                if not line:
                    break
                output += line
                if "heartbeat 가 끊겼습니다" in output:
                    break
            assert "heartbeat 가 끊겼습니다" in output, (
                f"응답 없는 워커를 감지하지 못했습니다.\n{output[-2000:]}"
            )
        finally:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc.kill()


# ──────────────────────────────────────────────────────────────────────────
# 배치 재개
# ──────────────────────────────────────────────────────────────────────────


class TestBatchResume:
    def test_permanent_failures_are_excluded_on_rerun(self, tmp_path):
        """회복 불가 항목은 다음 실행에서 재시도하지 않는다 (쿼터 보호)."""
        cfg = write_config(
            tmp_path,
            "  - name: b\n"
            "    module: tests.fixtures_tasks\n"
            "    class: CountingBatchTask\n"
            "    enabled: true\n"
            "    options: {count: 6, gone_ids: [2, 4], retry_attempts: 1}",
        )
        first = run_cli(cfg, "once")
        assert first.returncode == int(ExitCode.PARTIAL_FAILURE)

        second = run_cli(cfg, "once")
        assert "영구 실패로 마킹된 2건을 제외합니다" in (second.stdout + second.stderr)
        assert second.returncode == int(ExitCode.OK), (
            "성공분은 체크포인트로, 영구 실패분은 원장으로 걸러져 할 일이 없어야 한다"
        )

    def test_checkpoint_skips_completed_items(self, tmp_path):
        cfg = write_config(
            tmp_path,
            "  - name: b\n"
            "    module: tests.fixtures_tasks\n"
            "    class: CountingBatchTask\n"
            "    enabled: true\n"
            "    options: {count: 5, fail_ids: [3], retry_attempts: 1}",
        )
        run_cli(cfg, "once")
        second = run_cli(cfg, "once")
        assert "이미 처리된 4건을 건너뜁니다" in (second.stdout + second.stderr)

    def test_fatal_error_stops_batch(self, tmp_path):
        cfg = write_config(
            tmp_path,
            "  - {name: b, module: tests.fixtures_tasks, class: FatalBatchTask, enabled: true}",
        )
        result = run_cli(cfg, "once")
        assert result.returncode == int(ExitCode.RUNTIME_ERROR)
        assert "치명적 오류" in (result.stdout + result.stderr)

    def test_worker_group_partitions_items(self, tmp_path):
        """워커 그룹은 같은 항목을 중복 처리하지 않는다."""
        out = tmp_path / "items"
        cfg = write_config(
            tmp_path,
            "  - name: b\n"
            "    module: tests.fixtures_tasks\n"
            "    class: CountingBatchTask\n"
            "    enabled: true\n"
            "    replicas: 3\n"
            f"    options: {{count: 30, out_path: '{out}'}}",
        )
        assert run_cli(cfg, "once").returncode == int(ExitCode.OK)

        processed = []
        for shard in tmp_path.glob("items.*"):
            processed.extend(shard.read_text(encoding="utf-8").split())
        assert sorted(int(x) for x in processed) == list(range(1, 31)), (
            "모든 항목이 정확히 한 번씩 처리되어야 한다 (중복·누락 없음)"
        )


# ──────────────────────────────────────────────────────────────────────────
# 확장 지점
# ──────────────────────────────────────────────────────────────────────────


class TestRegistry:
    def test_custom_mode_registration(self):
        from src.core.registry import available_modes, get_mode, register_mode

        @register_mode("my_test_mode")
        def _run(context):
            return 0

        assert "my_test_mode" in available_modes()
        assert get_mode("my_test_mode") is _run

    def test_hooks_fire_and_survive_failure(self):
        from src.core.registry import hooks

        seen = []

        @hooks.before_task
        def _before(name):
            seen.append(("before", name))

        @hooks.on_error
        def _boom(name, exc):
            raise RuntimeError("훅이 실패해도 작업은 계속되어야 한다")

        @hooks.after_task
        def _after(name, code):
            seen.append(("after", name, code))

        hooks.fire_before("t")
        hooks.fire_error("t", ValueError("x"))
        hooks.fire_after("t", 0)
        assert seen == [("before", "t"), ("after", "t", 0)]

    def test_config_source_extension(self):
        from src.core.registry import apply_config_sources, register_config_source

        @register_config_source
        def _extra(config):
            return {"injected": {"value": 42}}

        cfg = {"existing": 1}
        assert apply_config_sources(cfg)["injected"]["value"] == 42

    def test_failing_config_source_does_not_break(self):
        from src.core.registry import apply_config_sources, register_config_source

        @register_config_source
        def _bad(config):
            raise RuntimeError("boom")

        assert apply_config_sources({"a": 1}) == {"a": 1}
