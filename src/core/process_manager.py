"""
프로세스 관리 모듈 (슈퍼바이저)

여러 워커 프로세스를 감시하고, 죽거나 응답 없는 워커만 개별 재시작합니다.

**이번 개조에서 해결한 것**

1. **재시작 카운터가 영구 누적되던 문제**
   한 달에 걸쳐 10번 크래시한 워커가 이후 영원히 재시작되지 않았습니다.
   이제 `healthy_uptime_sec` 이상 정상 가동하면 카운터가 리셋됩니다.

2. **고정 3초 재시작 간격**
   외부 의존성이 죽었을 때 3초마다 계속 두들겼습니다.
   이제 지수 백오프 + 지터를 씁니다.

3. **재시작이 감시 루프를 블록하던 문제**
   `_restart_worker` 안의 `time.sleep(restart_delay)` 가 슈퍼바이저 전체를
   멈춰, 워커 5개가 동시에 죽으면 15초간 감시도 종료 처리도 멈췄습니다.
   이제 워커별 `next_restart_at` 을 두고 루프는 절대 블록되지 않습니다.

4. **hang 감지 불가**
   `is_alive()` 만 봤기 때문에 무한 대기에 빠진 워커는 영원히 정상으로
   보였습니다. 이제 heartbeat 가 끊긴 워커를 stale 로 보고 재시작합니다.

5. **워커 그룹 미지원**
   같은 태스크를 여러 개 띄울 수 없었습니다 (`add_worker` 가 이름당 1개).
   이제 `add_worker_group(replicas=N)` 으로 동일 태스크를 N개 띄웁니다.

사용법:
    manager = ProcessManager(log_queue=log_queue, health_dir="./pid")
    manager.add_worker("task_1", target_func)
    manager.add_worker_group("task_2", factory=make_task, replicas=4)
    manager.start_all()
    manager.supervise(check_interval=5)      # 블로킹
"""

from __future__ import annotations

import logging
import multiprocessing
import os
import random
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from src.core.health import HealthRegistry
from src.core.lifecycle import ShutdownContext

logger = logging.getLogger(__name__)


@dataclass
class WorkerInfo:
    """워커 프로세스 정보."""

    name: str
    target: Callable
    args: tuple = ()
    kwargs: dict[str, Any] = field(default_factory=dict)
    process: multiprocessing.Process | None = None
    restart_count: int = 0
    total_restarts: int = 0
    started_at: float = 0.0
    next_restart_at: float = 0.0
    give_up: bool = False
    completed: bool = False
    last_exit_code: int | None = None
    group: str | None = None
    index: int = 0

    @property
    def uptime(self) -> float:
        return time.time() - self.started_at if self.started_at else 0.0


class ProcessManager:
    """멀티 프로세스 슈퍼바이저."""

    #: 기동 직후 이 시간(초) 동안은 stale 판정에 유예를 준다.
    #: 워커가 setup() 중이라 아직 첫 heartbeat 를 보내지 못했을 수 있다.
    STARTUP_GRACE_SEC = 30.0

    def __init__(
        self,
        log_queue: Any | None = None,
        health_check_path: str | None = None,
        max_restart_count: int = 10,
        restart_delay: float = 3.0,
        *,
        health_dir: str | None = None,
        max_restart_delay: float = 300.0,
        healthy_uptime_sec: float = 300.0,
        stale_after: float = 0.0,
        shutdown_grace_sec: float = 20.0,
        project_name: str = "",
        mode: str = "daemon",
        restart_policy: str = "always",
    ):
        """
        Args:
            log_queue: 워커에 전달할 로그 큐
            health_check_path: (하위 호환) health JSON 경로. `health_dir` 이 우선.
            max_restart_count: 워커당 연속 재시작 허용 횟수
            restart_delay: 첫 재시작 대기 시간(초). 이후 지수 증가.
            health_dir: health 파일 디렉토리
            max_restart_delay: 백오프 상한(초)
            healthy_uptime_sec: 이 시간 이상 살아 있으면 재시작 카운터 리셋
            stale_after: heartbeat 가 이 시간(초) 넘게 없으면 stale 판정.
                         0 이면 stale 판정 안 함.
            shutdown_grace_sec: 종료 시 SIGTERM 후 대기 시간
            project_name: health 요약에 기록할 이름
            mode: health 요약에 기록할 실행 모드
            restart_policy: `always` | `on-failure`
                always     — 종료 코드와 무관하게 재시작 (상주 워커의 기본값)
                on-failure — 0이 아닌 코드로 끝났을 때만 재시작.
                             정상 완료(0)한 워커는 `completed` 로 남긴다.
        """
        self._workers: dict[str, WorkerInfo] = {}
        self._log_queue = log_queue
        self._max_restart_count = max_restart_count
        self._restart_delay = restart_delay
        self._max_restart_delay = max_restart_delay
        self._healthy_uptime = healthy_uptime_sec
        self._shutdown_grace = shutdown_grace_sec
        self._project_name = project_name
        self._mode = mode
        self._restart_policy = restart_policy

        # 하위 호환: health_check_path 가 파일 경로로 주어지면 그 디렉토리를 쓴다.
        if health_dir is None and health_check_path:
            health_dir = os.path.dirname(health_check_path) or "."
        self._health_dir = health_dir
        self._health_check_path = health_check_path
        self._registry = HealthRegistry(health_dir, stale_after=stale_after)

        # 중단 신호. 워커는 fork 후 자기 핸들러로 덮어쓰므로(BaseTask._bootstrap)
        # 여기 설치한 핸들러가 자식에서 오작동하지 않는다.
        self._shutdown = ShutdownContext(name="supervisor")

    # ──────────────────────────────────────────────────────────────────
    # 등록
    # ──────────────────────────────────────────────────────────────────

    def add_worker(
        self,
        name: str,
        target: Callable,
        args: tuple = (),
        kwargs: dict[str, Any] | None = None,
    ) -> None:
        """워커 프로세스를 등록한다."""
        if name in self._workers:
            logger.warning("워커 '%s' 이 이미 등록되어 있습니다. 덮어씁니다.", name)
        self._workers[name] = WorkerInfo(name=name, target=target, args=args, kwargs=kwargs or {})
        logger.debug("워커 등록: %s", name)

    def add_worker_group(
        self,
        name: str,
        factory: Callable[[int, int], Callable],
        replicas: int = 1,
    ) -> list[str]:
        """같은 태스크를 `replicas` 개의 워커로 등록한다.

        Args:
            name: 그룹 이름. 실제 워커 이름은 `name#0`, `name#1`, … 이 된다
                  (replicas == 1 이면 그냥 `name`).
            factory: `(worker_index, worker_count) -> callable` 을 만드는 팩토리.
                     각 워커의 target 을 만들 때 호출된다.
            replicas: 워커 수

        Returns:
            등록된 워커 이름 목록
        """
        if replicas < 1:
            raise ValueError(f"replicas 는 1 이상이어야 합니다: {replicas}")

        names: list[str] = []
        for i in range(replicas):
            worker_name = name if replicas == 1 else f"{name}#{i}"
            target = factory(i, replicas)
            self._workers[worker_name] = WorkerInfo(
                name=worker_name, target=target, group=name, index=i
            )
            names.append(worker_name)
        logger.debug("워커 그룹 등록: %s (replicas=%d)", name, replicas)
        return names

    @property
    def worker_names(self) -> list[str]:
        return list(self._workers.keys())

    # ──────────────────────────────────────────────────────────────────
    # 시작 / 재시작
    # ──────────────────────────────────────────────────────────────────

    def _create_process(self, worker: WorkerInfo) -> multiprocessing.Process:
        return multiprocessing.Process(
            target=worker.target,
            name=worker.name,
            args=worker.args,
            kwargs=worker.kwargs,
            daemon=False,
        )

    def start_all(self) -> None:
        """등록된 모든 워커를 시작한다."""
        if not self._workers:
            logger.warning("등록된 워커가 없습니다.")
            return
        logger.info("전체 워커 시작: %s", ", ".join(self._workers))
        for worker in self._workers.values():
            self._start_worker(worker)

    def _start_worker(self, worker: WorkerInfo) -> None:
        # 이전 실행의 heartbeat 를 지운다 — 남아 있으면 방금 뜬 워커를
        # 옛 타임스탬프로 stale 오판할 수 있다.
        self._registry.forget(worker.name)
        process = self._create_process(worker)
        process.start()
        worker.process = process
        worker.started_at = time.time()
        logger.info("워커 시작: %s (PID: %s)", worker.name, process.pid)

    def _backoff_delay(self, attempt: int) -> float:
        """지수 백오프 + 지터. 외부 의존성 장애 시 재시도 폭주를 막는다."""
        base = self._restart_delay * (2 ** max(0, attempt - 1))
        capped = min(base, self._max_restart_delay)
        return capped * random.uniform(0.8, 1.2)

    def _schedule_restart(self, worker: WorkerInfo, reason: str) -> None:
        """워커 재시작을 예약한다 (블로킹하지 않는다)."""
        # 충분히 오래 정상 가동했다면 연속 실패 카운터를 리셋한다.
        if worker.uptime >= self._healthy_uptime and worker.restart_count:
            logger.info(
                "워커 '%s' 이 %.0f초 정상 가동했으므로 재시작 카운터를 리셋합니다 (%d → 0)",
                worker.name,
                worker.uptime,
                worker.restart_count,
            )
            worker.restart_count = 0

        if worker.restart_count >= self._max_restart_count:
            if not worker.give_up:
                worker.give_up = True
                logger.error(
                    "워커 '%s' 이 연속 %d회 실패해 재시작을 중단합니다. "
                    "원인을 해결한 뒤 프로세스를 재기동하세요.",
                    worker.name,
                    worker.restart_count,
                )
            return

        delay = self._backoff_delay(worker.restart_count + 1)
        worker.next_restart_at = time.time() + delay
        logger.warning(
            "워커 '%s' %s → %.1f초 후 재시작 예약 (연속 실패 %d회)",
            worker.name,
            reason,
            delay,
            worker.restart_count + 1,
        )

    def _kill_worker(self, worker: WorkerInfo, timeout: float = 5.0) -> None:
        """워커를 확실히 종료시킨다 (SIGTERM → SIGKILL)."""
        proc = worker.process
        if not proc or not proc.is_alive():
            return
        proc.terminate()
        proc.join(timeout=timeout)
        if proc.is_alive():
            logger.warning("워커 '%s' 이 응답하지 않아 강제 종료합니다 (SIGKILL)", worker.name)
            proc.kill()
            proc.join(timeout=3)

    def _restart_worker(self, worker: WorkerInfo) -> None:
        """예약된 재시작을 실행한다."""
        old_pid = worker.process.pid if worker.process else "N/A"
        self._kill_worker(worker)
        worker.restart_count += 1
        worker.total_restarts += 1
        worker.next_restart_at = 0.0
        worker.completed = False
        self._start_worker(worker)
        logger.info(
            "워커 '%s' 재시작 완료 (이전 PID: %s → 새 PID: %s)",
            worker.name,
            old_pid,
            worker.process.pid if worker.process else "N/A",
        )

    # ──────────────────────────────────────────────────────────────────
    # 감시
    # ──────────────────────────────────────────────────────────────────

    def supervise(self, check_interval: float = 5.0) -> None:
        """워커를 감시하며 죽거나 멈춘 워커를 재시작한다 (블로킹).

        중단 신호를 받으면 graceful shutdown 후 반환합니다.
        """
        logger.info("슈퍼바이저 시작 (점검 주기: %.1f초)", check_interval)
        try:
            while not self._shutdown.stopping:
                self._check_once()
                self._write_health_check()
                # 재시작 예약이 있으면 그 시각까지만 자고 깨어난다 —
                # 고정 주기로 자면 예약된 재시작이 최대 check_interval 만큼 밀린다.
                self._shutdown.wait(timeout=self._next_wakeup(check_interval))
        finally:
            self._graceful_shutdown()

    def _next_wakeup(self, check_interval: float) -> float:
        """다음에 깨어날 시각까지 남은 시간."""
        pending = [w.next_restart_at for w in self._workers.values() if w.next_restart_at]
        if not pending:
            return check_interval
        remaining = min(pending) - time.time()
        return max(0.05, min(check_interval, remaining))

    def _check_once(self) -> None:
        """워커 상태를 한 번 점검한다. 절대 블록하지 않는다."""
        now = time.time()
        for worker in self._workers.values():
            proc = worker.process

            # 1) 재시작 예약이 도래했으면 실행
            if worker.next_restart_at and now >= worker.next_restart_at:
                self._restart_worker(worker)
                continue

            if proc is None or worker.next_restart_at:
                continue

            # 2) 죽었는가
            if not proc.is_alive():
                if worker.completed:
                    continue
                worker.last_exit_code = proc.exitcode
                if self._restart_policy == "on-failure" and proc.exitcode == 0:
                    # 정상 완료한 워커를 재시작하면, 짧게 끝나는 태스크가
                    # 무한 재시작 루프에 빠진다.
                    worker.completed = True
                    logger.info(
                        "워커 '%s' 이 정상 완료했습니다 (PID %s). "
                        "restart_policy=on-failure 이므로 재시작하지 않습니다.",
                        worker.name,
                        proc.pid,
                    )
                    continue
                self._schedule_restart(worker, f"종료 감지 (PID {proc.pid}, exit={proc.exitcode})")
                continue

            # 3) 살아 있지만 응답이 없는가 (hang)
            #    재시작 직후에는 유예를 준다 — 아직 첫 heartbeat 전일 수 있다.
            grace = max(0.0, self.STARTUP_GRACE_SEC - worker.uptime)
            if self._registry.is_stale(worker.name, grace=grace):
                logger.error(
                    "워커 '%s' 이 살아 있으나 heartbeat 가 끊겼습니다 (PID %s). "
                    "응답 없음으로 판단해 재시작합니다.",
                    worker.name,
                    proc.pid,
                )
                self._kill_worker(worker)
                self._schedule_restart(worker, "heartbeat 중단(stale)")

    def all_finished(self) -> bool:
        """모든 워커가 종료되었고 재시작 예약도 없는가 (원샷 모드용)."""
        for w in self._workers.values():
            if w.next_restart_at:
                return False
            if w.process is not None and w.process.is_alive():
                return False
        return True

    def exit_codes(self) -> dict[str, int | None]:
        """워커별 마지막 종료 코드."""
        return {
            name: (w.process.exitcode if w.process else w.last_exit_code)
            for name, w in self._workers.items()
        }

    # ──────────────────────────────────────────────────────────────────
    # Health
    # ──────────────────────────────────────────────────────────────────

    def _write_health_check(self) -> None:
        """워커 상태를 집계해 health.json 에 기록한다."""
        if not self._registry.enabled:
            return
        try:
            beats = self._registry.snapshot(self.worker_names)
            workers_status: dict[str, Any] = {}
            for name, worker in self._workers.items():
                proc = worker.process
                if worker.completed:
                    status = "completed"
                elif worker.give_up:
                    status = "gave_up"
                elif worker.next_restart_at:
                    status = "restarting"
                elif proc and proc.is_alive():
                    status = "running"
                elif proc and proc.exitcode is not None:
                    status = f"exited(code={proc.exitcode})"
                else:
                    status = "unknown"

                entry: dict[str, Any] = {
                    "pid": proc.pid if proc else None,
                    "status": status,
                    "uptime_sec": round(worker.uptime),
                    "restart_count": worker.restart_count,
                    "total_restarts": worker.total_restarts,
                }
                beat = beats.get(name)
                if beat:
                    for key in (
                        "done",
                        "total",
                        "stage",
                        "last_error",
                        "beat_age_sec",
                        "stale",
                        "heartbeat",
                    ):
                        if key in beat:
                            entry[key] = beat[key]
                workers_status[name] = entry

            self._registry.write_summary(
                {
                    "project": self._project_name,
                    "mode": self._mode,
                    "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S"),
                    # 기계가 신선도를 판정하는 값. 사람이 읽는 timestamp 와 별도로 둔다.
                    "written_at": time.time(),
                    "main_pid": os.getpid(),
                    "workers": workers_status,
                }
            )
        except Exception:
            logger.exception("Health Check 기록 실패")

    # ──────────────────────────────────────────────────────────────────
    # 종료
    # ──────────────────────────────────────────────────────────────────

    def _graceful_shutdown(self, timeout: float | None = None) -> None:
        """모든 워커를 안전하게 종료한다.

        SIGTERM 을 보낸 뒤 유예 시간 동안 기다립니다. 워커의 `ShutdownContext`
        가 이를 받아 진행 중인 작업을 마무리하고 스스로 빠져나옵니다.
        """
        grace = self._shutdown_grace if timeout is None else timeout
        alive = [w for w in self._workers.values() if w.process and w.process.is_alive()]
        if not alive:
            logger.info("종료할 워커가 없습니다.")
            return

        logger.info("Graceful Shutdown 시작 (유예 %.0f초, 대상 %d개)", grace, len(alive))

        # 1단계: 전원에게 SIGTERM
        for worker in alive:
            logger.info("워커 '%s' (PID %s)에 SIGTERM 전송", worker.name, worker.process.pid)
            try:
                worker.process.terminate()
            except Exception:
                logger.exception("워커 '%s' terminate 실패", worker.name)

        # 2단계: 공통 데드라인까지 대기
        deadline = time.time() + grace
        for worker in alive:
            proc = worker.process
            remaining = max(0.0, deadline - time.time())
            proc.join(timeout=remaining)
            if not proc.is_alive():
                logger.info("워커 '%s' 정상 종료 (exit=%s)", worker.name, proc.exitcode)

        # 3단계: 남은 워커 강제 종료
        for worker in alive:
            proc = worker.process
            if proc.is_alive():
                logger.warning(
                    "워커 '%s' 이 유예 시간 내에 끝나지 않아 강제 종료합니다 (SIGKILL)",
                    worker.name,
                )
                proc.kill()
                proc.join(timeout=3)

        self._write_health_check()
        logger.info("Graceful Shutdown 완료")

    def stop_all(self) -> None:
        """외부에서 종료를 요청한다 (supervise 루프가 빠져나온다)."""
        self._shutdown.request_stop("stop_all()")

    @property
    def stopping(self) -> bool:
        return self._shutdown.stopping


def configure_start_method(method: str | None = None) -> str:
    """멀티프로세싱 start method 를 명시적으로 고정한다.

    고정하지 않으면 파이썬 버전에 따라 기본값이 바뀝니다.
    특히 **Python 3.14 부터 리눅스 기본값이 `fork` 에서 `forkserver` 로**
    바뀌므로, 명시하지 않으면 상위 버전에서 동작이 조용히 달라집니다.

    또한 이 프로젝트는 워커를 fork 하기 전에 로깅 리스너 스레드를 띄우는데,
    멀티스레드 프로세스에서의 fork 는 3.12+ 에서 DeprecationWarning 대상입니다.

    Args:
        method: `fork` | `spawn` | `forkserver` | None(플랫폼 기본값 유지)

    Returns:
        실제 적용된 start method 이름
    """
    if method:
        try:
            multiprocessing.set_start_method(method, force=True)
        except (RuntimeError, ValueError) as e:
            logger.warning(
                "start method 를 '%s' 로 설정하지 못했습니다: %s (현재: %s)",
                method,
                e,
                multiprocessing.get_start_method(allow_none=True),
            )
    return multiprocessing.get_start_method(allow_none=False)
