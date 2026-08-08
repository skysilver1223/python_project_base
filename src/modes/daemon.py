"""
daemon 모드 — 상주 슈퍼바이저

모든 태스크를 워커 프로세스로 띄우고, 죽거나 응답 없는 워커를 재시작하며
중단 신호가 올 때까지 계속 돕니다. 기존 `main.py` 의 동작을 대체합니다.
"""

from __future__ import annotations

import logging

from src.core.context import RunContext
from src.core.lifecycle import ExitCode
from src.core.registry import hooks, register_mode

logger = logging.getLogger(__name__)


@register_mode("daemon")
def run(context: RunContext) -> int:
    """상주 모드로 실행한다.

    Returns:
        종료 코드. 정상 종료는 0.
    """
    manager = context.build_manager("daemon")

    total_workers = 0
    for spec in context.specs:
        names = manager.add_worker_group(
            spec.name, factory=context.task_factory(spec), replicas=spec.replicas
        )
        total_workers += len(names)
        hooks.fire_before(spec.name)
        if spec.replicas > 1:
            logger.info("태스크 등록: %s (워커 %d개)", spec.name, spec.replicas)
        else:
            logger.info("태스크 등록: %s (%s)", spec.name, spec.qualified)

    if total_workers == 0:
        logger.error("등록된 워커가 없습니다.")
        return int(ExitCode.CONFIG_ERROR)

    logger.info("슈퍼바이저 모드 진입 — 워커 %d개 (Ctrl+C 또는 SIGTERM 으로 종료)", total_workers)
    manager.start_all()
    manager.supervise(check_interval=context.check_interval)

    # 종료 후 워커들의 마지막 상태를 확인한다.
    codes = manager.exit_codes()
    failed = {n: c for n, c in codes.items() if c not in (0, None, -15)}
    for spec in context.specs:
        hooks.fire_after(spec.name, 0)

    if failed:
        logger.warning(
            "일부 워커가 비정상 종료 상태였습니다: %s",
            ", ".join(f"{n}(exit={c})" for n, c in failed.items()),
        )
    return int(ExitCode.OK)
