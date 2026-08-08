"""
schedule 모드 — 프로세스 내부 스케줄러

주기 작업을 위한 모드입니다. 이 모드가 없으면 태스크가
"작업 → 다음 실행 시각까지 sleep → 반복" 구조를 스스로 만들어야 하는데,
그러면 다음 문제가 생깁니다:

  - 대기하는 동안에도 워커가 상주해 자원(연결, 브라우저 등)을 붙들고 있다
  - 코드를 배포해도 다음 주기까지 반영되지 않는다
  - 슈퍼바이저 입장에서 "sleep 중"과 "hang"을 구분할 수 없다

이 모드는 실행 시각이 되면 **그때 워커 프로세스를 띄우고**, 끝나면 회수합니다.
대기 중에는 스케줄러 프로세스 하나만 남습니다.

설정:
    runtime:
      mode: schedule
    active_tasks:
      - name: nightly
        module: src.tasks.nightly
        class: NightlyTask
        schedule: "0 3 * * *"     # cron (분 시 일 월 요일)
        timeout_sec: 7200         # 초과 시 중단
      - name: poller
        module: src.tasks.poller
        class: PollerTask
        every: 300                # 또는 초 단위 주기

**중복 실행 방지** — 이전 회차가 아직 돌고 있으면 이번 회차는 건너뜁니다
(`overlap: skip`, 기본). `overlap: allow` 로 동시 실행을 허용할 수 있습니다.
"""

from __future__ import annotations

import logging
import multiprocessing
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from src.core.context import RunContext
from src.core.lifecycle import ExitCode, ShutdownContext
from src.core.loader import TaskSpec
from src.core.registry import hooks, register_mode
from src.utils.cron import CronError, build_schedule

logger = logging.getLogger(__name__)

# 스케줄 점검 주기. cron 은 분 단위이므로 이보다 촘촘할 필요가 없다.
_TICK_SEC = 1.0


@dataclass
class _Job:
    spec: TaskSpec
    schedule: Any
    process: multiprocessing.Process | None = None
    started_at: float = 0.0
    runs: int = 0
    failures: int = 0
    last_exit: int | None = None
    next_log_at: float = 0.0

    @property
    def running(self) -> bool:
        return self.process is not None and self.process.is_alive()

    @property
    def overlap_policy(self) -> str:
        return str(self.spec.options.get("overlap", "skip")).lower()


@register_mode("schedule")
def run(context: RunContext) -> int:
    """스케줄 모드로 실행한다 (중단 신호까지 블로킹)."""
    jobs = _build_jobs(context)
    if not jobs:
        logger.error("스케줄을 가진 태스크가 없습니다.")
        return int(ExitCode.CONFIG_ERROR)

    stop = ShutdownContext(name="scheduler")
    _log_plan(jobs)

    try:
        while not stop.stopping:
            now = datetime.now()
            for job in jobs:
                _reap(job)
                if _is_due(job, now, stop):
                    _launch(context, job)
            _write_health(context, jobs)
            stop.sleep(_TICK_SEC)
    finally:
        _shutdown_jobs(jobs, context.shutdown_grace_sec)

    total_failures = sum(j.failures for j in jobs)
    if total_failures:
        logger.warning("스케줄러 종료 — 누적 실패 %d회", total_failures)
    return int(ExitCode.OK)


# ──────────────────────────────────────────────────────────────────────────
# 구성
# ──────────────────────────────────────────────────────────────────────────


def _build_jobs(context: RunContext) -> list[_Job]:
    jobs: list[_Job] = []
    for spec in context.specs:
        if context.mode_for(spec) != "schedule":
            logger.warning(
                "태스크 '%s' 는 schedule 모드가 아니어서 스케줄러에서 제외합니다 (mode=%s)",
                spec.name,
                context.mode_for(spec),
            )
            continue
        try:
            schedule = build_schedule(spec.schedule, spec.every)
        except CronError as e:
            # 스케줄 표현식 오류는 조용히 넘기면 안 된다 — 그 태스크는 영원히 안 돈다.
            raise CronError(f"태스크 '{spec.name}' 의 스케줄이 잘못되었습니다: {e}") from e
        if spec.replicas > 1:
            logger.warning(
                "태스크 '%s' 의 replicas=%d 는 schedule 모드에서 무시됩니다 "
                "(주기 실행은 회차당 1개 프로세스).",
                spec.name,
                spec.replicas,
            )
        jobs.append(_Job(spec=spec, schedule=schedule))
    return jobs


def _log_plan(jobs: list[_Job]) -> None:
    logger.info("스케줄러 시작 — 등록된 작업 %d개", len(jobs))
    for job in jobs:
        nxt = _describe_next(job)
        logger.info("  • %-20s %-22s → 다음 실행: %s", job.spec.name, job.schedule, nxt)


def _describe_next(job: _Job) -> str:
    try:
        seconds = job.schedule.seconds_until_next()
    except Exception:
        return "알 수 없음"
    if seconds is None:
        return "없음 (표현식 확인 필요)"
    return f"{seconds / 60:.1f}분 후"


# ──────────────────────────────────────────────────────────────────────────
# 실행 판정
# ──────────────────────────────────────────────────────────────────────────


def _is_due(job: _Job, now: datetime, stop: ShutdownContext) -> bool:
    if stop.stopping:
        return False

    schedule = job.schedule
    if hasattr(schedule, "matches"):  # CronSchedule
        # 같은 분에 두 번 뜨지 않도록 마지막 실행 분을 기억한다.
        minute_key = now.replace(second=0, microsecond=0).timestamp()
        if not schedule.matches(now):
            return False
        if getattr(job, "_last_minute", None) == minute_key:
            return False
        job._last_minute = minute_key  # type: ignore[attr-defined]
    else:  # IntervalSchedule
        if schedule.seconds_until_next() > 0:
            return False
        schedule.mark_ran()

    if job.running:
        if job.overlap_policy == "allow":
            logger.info("태스크 '%s' 이전 회차와 병행 실행합니다.", job.spec.name)
        else:
            elapsed = time.time() - job.started_at
            logger.warning(
                "태스크 '%s' 이전 회차가 아직 실행 중(%.0f초)이라 이번 회차를 건너뜁니다. "
                "주기를 늘리거나 timeout_sec 을 설정하세요.",
                job.spec.name,
                elapsed,
            )
            return False
    return True


# ──────────────────────────────────────────────────────────────────────────
# 프로세스 관리
# ──────────────────────────────────────────────────────────────────────────


def _launch(context: RunContext, job: _Job) -> None:
    task = context.make_task(job.spec)
    process = multiprocessing.Process(target=task.run_as_process, name=job.spec.name, daemon=False)
    process.start()
    job.process = process
    job.started_at = time.time()
    job.runs += 1
    hooks.fire_before(job.spec.name)
    logger.info("▶ 태스크 실행: %s (회차 %d, PID %s)", job.spec.name, job.runs, process.pid)


def _reap(job: _Job) -> None:
    """끝난 프로세스를 회수하고, 타임아웃을 초과한 프로세스를 중단시킨다."""
    proc = job.process
    if proc is None:
        return

    if proc.is_alive():
        limit = job.spec.timeout_sec
        if limit and (time.time() - job.started_at) > limit:
            logger.error(
                "태스크 '%s' 이 제한 시간 %.0f초를 초과했습니다. 중단합니다.",
                job.spec.name,
                limit,
            )
            proc.terminate()
            proc.join(timeout=10)
            if proc.is_alive():
                proc.kill()
                proc.join(timeout=3)
        else:
            return

    proc.join(timeout=0)
    code = proc.exitcode
    job.last_exit = code
    job.process = None
    elapsed = time.time() - job.started_at

    if code == 0:
        logger.info("✅ 태스크 완료: %s (%.1f초)", job.spec.name, elapsed)
    else:
        job.failures += 1
        logger.error(
            "❌ 태스크 실패: %s (exit=%s, %.1f초, 누적 실패 %d회)",
            job.spec.name,
            code,
            elapsed,
            job.failures,
        )
    hooks.fire_after(job.spec.name, code if code is not None else 1)


def _shutdown_jobs(jobs: list[_Job], grace: float) -> None:
    running = [j for j in jobs if j.running]
    if not running:
        logger.info("스케줄러 종료 (실행 중인 작업 없음)")
        return

    logger.info("실행 중인 작업 %d개를 정리합니다 (유예 %.0f초)", len(running), grace)
    for job in running:
        job.process.terminate()
    deadline = time.time() + grace
    for job in running:
        job.process.join(timeout=max(0.0, deadline - time.time()))
        if job.process.is_alive():
            logger.warning("태스크 '%s' 강제 종료 (SIGKILL)", job.spec.name)
            job.process.kill()
            job.process.join(timeout=3)


def _write_health(context: RunContext, jobs: list[_Job]) -> None:
    """스케줄러 상태를 health.json 에 기록한다 (5초 주기)."""
    if not context.health_dir:
        return
    now = time.time()
    if now - getattr(_write_health, "_last", 0.0) < 5.0:
        return
    _write_health._last = now  # type: ignore[attr-defined]

    from src.core.health import HealthRegistry

    registry = HealthRegistry(context.health_dir)
    workers: dict[str, Any] = {}
    for job in jobs:
        workers[job.spec.name] = {
            "pid": job.process.pid if job.process else None,
            "status": "running" if job.running else "idle",
            "uptime_sec": round(now - job.started_at) if job.running else 0,
            "restart_count": 0,
            "runs": job.runs,
            "failures": job.failures,
            "last_exit": job.last_exit,
            "stage": _describe_next(job) if not job.running else "실행 중",
        }
    registry.write_summary(
        {
            "project": context.project_name,
            "mode": "schedule",
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "written_at": time.time(),
            "main_pid": __import__("os").getpid(),
            "workers": workers,
        }
    )
