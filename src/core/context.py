"""
실행 컨텍스트 — 부트스트랩 결과를 실행 모드에 넘기는 그릇

`main.py` / `cli.py` 가 설정·로깅·공유데이터·태스크 명세를 준비해서
`RunContext` 로 묶고, 실행 모드가 그것을 받아 돌립니다.
모드는 부트스트랩 방법을 몰라도 되고, 부트스트랩은 모드를 몰라도 됩니다.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from src.core.config import dig
from src.core.loader import TaskSpec

logger = logging.getLogger(__name__)


@dataclass
class RunContext:
    """실행에 필요한 모든 것."""

    config: Mapping[str, Any]
    specs: list[TaskSpec]
    log_queue: Any = None
    shared_data: Any = None
    health_dir: str | None = None
    project_name: str = "base_project"
    mode: str = "daemon"
    log_level: str = "INFO"
    cli_options: dict[str, Any] = field(default_factory=dict)
    #: 모드가 CLI(`--mode`, `once`)로 **명시 지정**되었는가.
    #: 명시 지정은 태스크에 선언된 mode 보다 우선한다 —
    #: "지금 이 태스크를 한 번 돌려라"는 사용자의 직접 지시이기 때문이다.
    mode_forced: bool = False

    # ── 설정 편의 접근자 ────────────────────────────────────────────────
    @property
    def shutdown_grace_sec(self) -> float:
        return float(dig(self.config, "runtime.shutdown_grace_sec", 20.0))

    @property
    def check_interval(self) -> float:
        return float(dig(self.config, "runtime.check_interval_sec", 5.0))

    @property
    def max_restart_count(self) -> int:
        return int(dig(self.config, "runtime.max_restart_count", 10))

    @property
    def restart_delay(self) -> float:
        return float(dig(self.config, "runtime.restart_delay_sec", 3.0))

    @property
    def max_restart_delay(self) -> float:
        return float(dig(self.config, "runtime.max_restart_delay_sec", 300.0))

    @property
    def healthy_uptime_sec(self) -> float:
        return float(dig(self.config, "runtime.healthy_uptime_sec", 300.0))

    @property
    def restart_policy(self) -> str:
        """`always` | `on-failure`. 정상 완료한 워커를 재시작할지 결정한다."""
        return str(dig(self.config, "runtime.restart_policy", "always"))

    @property
    def stale_after_sec(self) -> float:
        """heartbeat 가 이 시간 넘게 없으면 stale. 0 이면 판정하지 않음."""
        return float(dig(self.config, "runtime.stale_after_sec", 0.0))

    def mode_for(self, spec: TaskSpec) -> str:
        """이 태스크에 실제로 적용될 실행 모드.

        우선순위: CLI 강제 > 태스크 설정 > 전역 설정
        """
        if self.mode_forced:
            return self.mode
        return spec.mode or self.mode

    def build_manager(self, mode_name: str | None = None):
        """이 컨텍스트 설정으로 ProcessManager 를 만든다."""
        from src.core.process_manager import ProcessManager

        return ProcessManager(
            log_queue=self.log_queue,
            health_dir=self.health_dir,
            max_restart_count=self.max_restart_count,
            restart_delay=self.restart_delay,
            max_restart_delay=self.max_restart_delay,
            healthy_uptime_sec=self.healthy_uptime_sec,
            stale_after=self.stale_after_sec,
            shutdown_grace_sec=self.shutdown_grace_sec,
            project_name=self.project_name,
            mode=mode_name or self.mode,
            restart_policy=self.restart_policy,
        )

    def make_task(self, spec: TaskSpec, worker_index: int = 0, worker_count: int = 1):
        """명세로부터 태스크 인스턴스를 만든다."""
        from src.core.loader import make_task

        return make_task(
            spec,
            self.config,
            shared_data=self.shared_data,
            log_queue=self.log_queue,
            worker_index=worker_index,
            worker_count=worker_count,
            health_dir=self.health_dir,
            log_level=self.log_level,
            run_mode=self.mode_for(spec),
            extra_options=self.cli_options,
        )

    def task_factory(self, spec: TaskSpec):
        """`ProcessManager.add_worker_group` 용 팩토리."""

        def factory(worker_index: int, worker_count: int):
            task = self.make_task(spec, worker_index, worker_count)
            return task.run_as_process

        return factory
