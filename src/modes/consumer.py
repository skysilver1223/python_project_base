"""
consumer 모드 — 큐·스트림 소비

이벤트 기반 백엔드를 위한 모드입니다. 컨슈머를 워커로 띄우고,
죽으면 재시작하며, 중단 신호를 전파합니다.

    runtime:
      mode: consumer
    active_tasks:
      - name: events
        module: src.tasks.event_consumer
        class: EventConsumer
        replicas: 4
        options:
          source: ./state/events.db
          dlq: ./state/events.dlq.db

실제 소비 루프는 `src.tasks.consumer_task.ConsumerTask` 에 있습니다.
이 모드는 **감독과 검증**을 담당합니다:

  - 태스크가 `ConsumerTask` 인지 확인 (아니면 기동 전에 거부)
  - DLQ 상태를 기동 시 보고 (쌓여 있으면 알려준다)
  - 컨슈머는 정상 종료해도 재시작한다 (`restart_policy` 와 무관)

**왜 컨슈머는 항상 재시작하는가**

컨슈머가 종료했다는 것은 보통 "큐가 비어서"가 아니라 "무언가 잘못돼서"입니다.
큐가 비면 유휴 대기를 할 뿐 종료하지 않습니다. 따라서 종료 = 이상 신호이고,
슈퍼바이저가 다시 띄우는 것이 맞습니다.
(`max_messages` / `max_runtime_sec` 로 의도적으로 끝내는 경우는 예외이며,
 그때는 `mode: oneshot` 으로 도는 편이 맞습니다.)
"""

from __future__ import annotations

import logging

from src.core.context import RunContext
from src.core.errors import TaskLoadError
from src.core.lifecycle import ExitCode
from src.core.loader import TaskSpec
from src.core.registry import hooks, register_mode

logger = logging.getLogger(__name__)


@register_mode("consumer")
def run(context: RunContext) -> int:
    """컨슈머 모드로 실행한다 (중단 신호까지 블로킹)."""
    specs = [s for s in context.specs if context.mode_for(s) == "consumer"]
    if not specs:
        logger.error("consumer 모드로 실행할 태스크가 없습니다.")
        return int(ExitCode.CONFIG_ERROR)

    _validate_consumers(specs)
    _report_dead_letters(specs)

    manager = context.build_manager("consumer")
    # 컨슈머의 종료는 곧 이상 신호다 — 종료 코드와 무관하게 다시 띄운다.
    manager._restart_policy = "always"  # noqa: SLF001 — 의도적 구성

    total = 0
    for spec in specs:
        names = manager.add_worker_group(
            spec.name, factory=context.task_factory(spec), replicas=spec.replicas
        )
        total += len(names)
        hooks.fire_before(spec.name)
        logger.info(
            "컨슈머 등록: %s (source=%s%s)",
            spec.name,
            spec.options.get("source", "custom"),
            f", 워커 {spec.replicas}개" if spec.replicas > 1 else "",
        )

    manager.start_all()
    logger.info("컨슈머 모드 진입 — 워커 %d개 (Ctrl+C 또는 SIGTERM 으로 종료)", total)
    manager.supervise(check_interval=context.check_interval)

    _report_dead_letters(specs, final=True)
    for spec in specs:
        hooks.fire_after(spec.name, 0)
    return int(ExitCode.OK)


def _validate_consumers(specs: list[TaskSpec]) -> None:
    """`ConsumerTask` 가 아닌 태스크를 기동 전에 거부한다."""
    from src.tasks.consumer_task import ConsumerTask

    for spec in specs:
        cls = spec.task_class
        if cls is not None and not issubclass(cls, ConsumerTask):
            raise TaskLoadError(
                f"태스크 '{spec.name}' 은 consumer 모드인데 ConsumerTask 를 "
                f"상속하지 않았습니다 ({spec.qualified}).\n"
                f"src.tasks.consumer_task.ConsumerTask 를 상속하고 "
                f"handle(message) 를 구현하세요."
            )


def _report_dead_letters(specs: list[TaskSpec], final: bool = False) -> None:
    """DLQ 에 쌓인 메시지를 알린다.

    DLQ 는 조용히 쌓이면 의미가 없습니다 — 누군가 봐야 합니다.
    """
    from src.parallel.workqueue import WorkQueue

    for spec in specs:
        dlq_path = spec.options.get("dlq")
        if not dlq_path:
            continue
        try:
            dlq = WorkQueue(dlq_path)
            count = dlq.stats()["total"]
            dlq.close()
        except Exception:
            logger.debug("DLQ 상태를 읽지 못했습니다: %s", dlq_path, exc_info=True)
            continue

        if count:
            logger.warning(
                "%s컨슈머 '%s' 의 DLQ 에 %d건이 쌓여 있습니다: %s",
                "종료 시점 — " if final else "",
                spec.name,
                count,
                dlq_path,
            )
