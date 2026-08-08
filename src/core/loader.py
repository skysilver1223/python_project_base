"""
태스크 로더 — `config.active_tasks` 를 실제 인스턴스로

`config.yaml` 의 선언을 읽어 태스크 클래스를 임포트하고 인스턴스를 만듭니다.

    active_tasks:
      - name: collector          # 워커 이름 (고유)
        module: src.tasks.collector
        class: CollectorTask
        enabled: true
        mode: oneshot            # 태스크별 실행 모드 (선택)
        schedule: "0 7 * * *"    # mode: schedule 일 때
        every: 300               # 또는 초 단위 주기
        replicas: 4              # 동일 태스크를 N개 워커로 (선택)
        timeout_sec: 3600        # 최대 실행 시간 (oneshot/schedule)
        options:                 # 이 태스크 전용 설정 → self.options
          batch_size: 500

**태스크 로드 실패는 조용히 넘어가지 않습니다.** 과거에는 로드에 실패해도
로그만 남기고 진행해, 워커 0개짜리 슈퍼바이저가 정상인 척 도는 상태가
만들어졌습니다.
"""

from __future__ import annotations

import importlib
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from src.core.errors import TaskLoadError

logger = logging.getLogger(__name__)


@dataclass
class TaskSpec:
    """`active_tasks` 항목 하나를 해석한 결과."""

    name: str
    module: str
    class_name: str
    enabled: bool = True
    mode: str | None = None
    schedule: str | None = None
    every: float | None = None
    replicas: int = 1
    timeout_sec: float | None = None
    options: dict[str, Any] = field(default_factory=dict)
    task_class: type | None = None

    @property
    def qualified(self) -> str:
        return f"{self.module}.{self.class_name}"


def parse_specs(config: Mapping[str, Any], only: list[str] | None = None) -> list[TaskSpec]:
    """설정에서 태스크 명세를 읽는다 (클래스 임포트는 하지 않는다).

    Args:
        config: 전체 설정
        only: 이 이름들만 선택 (None 이면 enabled 인 것 전부).
              명시적으로 지정하면 `enabled: false` 여도 포함한다 —
              "이 태스크를 지금 한 번 돌려라"는 명시적 지시이기 때문이다.

    Raises:
        TaskLoadError: 필수 필드가 없거나, `only` 에 없는 이름을 지정한 경우
    """
    raw = config.get("active_tasks") or []
    if not isinstance(raw, (list, tuple)):
        raise TaskLoadError(f"active_tasks 는 리스트여야 합니다 (실제: {type(raw).__name__})")

    specs: list[TaskSpec] = []
    seen: set = set()
    for i, item in enumerate(raw):
        if not isinstance(item, Mapping):
            raise TaskLoadError(f"active_tasks[{i}] 가 매핑이 아닙니다: {item!r}")

        name = item.get("name")
        module = item.get("module")
        class_name = item.get("class")
        missing = [
            f for f, v in (("name", name), ("module", module), ("class", class_name)) if not v
        ]
        if missing:
            raise TaskLoadError(
                f"active_tasks[{i}] 에 필수 항목이 없습니다: {', '.join(missing)} ({item!r})"
            )
        if name in seen:
            raise TaskLoadError(f"태스크 이름이 중복됩니다: {name!r}")
        seen.add(name)

        replicas = item.get("replicas", 1)
        if not isinstance(replicas, int) or replicas < 1:
            raise TaskLoadError(
                f"태스크 {name!r} 의 replicas 는 1 이상의 정수여야 합니다: {replicas!r}"
            )

        specs.append(
            TaskSpec(
                name=str(name),
                module=str(module),
                class_name=str(class_name),
                enabled=bool(item.get("enabled", True)),
                mode=item.get("mode"),
                schedule=item.get("schedule"),
                every=item.get("every"),
                replicas=replicas,
                timeout_sec=item.get("timeout_sec"),
                options=dict(item.get("options") or {}),
            )
        )

    if only:
        by_name = {s.name: s for s in specs}
        unknown = [n for n in only if n not in by_name]
        if unknown:
            raise TaskLoadError(
                f"설정에 없는 태스크입니다: {', '.join(unknown)}\n"
                f"사용 가능한 태스크: {', '.join(by_name) or '(없음)'}"
            )
        return [by_name[n] for n in only]

    return [s for s in specs if s.enabled]


def import_task_class(spec: TaskSpec) -> type:
    """태스크 클래스를 임포트한다.

    Raises:
        TaskLoadError: 모듈이 없거나, 클래스가 없거나, BaseTask 서브클래스가 아닌 경우
    """
    if spec.task_class is not None:
        return spec.task_class

    try:
        module = importlib.import_module(spec.module)
    except ImportError as e:
        raise TaskLoadError(
            f"태스크 '{spec.name}' 의 모듈을 임포트하지 못했습니다: {spec.module}\n{e}"
        ) from e

    try:
        cls = getattr(module, spec.class_name)
    except AttributeError as e:
        available = [n for n in dir(module) if not n.startswith("_")]
        raise TaskLoadError(
            f"태스크 '{spec.name}': 모듈 {spec.module} 에 클래스 "
            f"{spec.class_name} 이 없습니다.\n사용 가능한 이름: {', '.join(available[:20])}"
        ) from e

    from src.tasks.base_task import BaseTask

    if not (isinstance(cls, type) and issubclass(cls, BaseTask)):
        raise TaskLoadError(
            f"태스크 '{spec.name}': {spec.qualified} 는 BaseTask 를 상속해야 합니다."
        )

    spec.task_class = cls
    return cls


def load_specs(config: Mapping[str, Any], only: list[str] | None = None) -> list[TaskSpec]:
    """명세를 읽고 클래스까지 임포트한다 (기동 전 조기 실패)."""
    specs = parse_specs(config, only=only)
    if not specs:
        raise TaskLoadError(
            "실행할 태스크가 없습니다. config.yaml 의 active_tasks 에 "
            "'enabled: true' 인 항목이 있는지 확인하세요."
        )
    for spec in specs:
        import_task_class(spec)
        logger.debug("태스크 클래스 로드: %s → %s", spec.name, spec.qualified)
    return specs


def make_task(
    spec: TaskSpec,
    config: Mapping[str, Any],
    *,
    shared_data: Any = None,
    log_queue: Any = None,
    worker_index: int = 0,
    worker_count: int = 1,
    health_dir: str | None = None,
    log_level: str = "INFO",
    run_mode: str = "daemon",
    extra_options: Mapping[str, Any] | None = None,
) -> Any:
    """명세로부터 태스크 인스턴스를 만든다."""
    cls = import_task_class(spec)
    options = dict(spec.options)
    if extra_options:
        options.update({k: v for k, v in extra_options.items() if v is not None})

    name = spec.name if worker_count == 1 else f"{spec.name}#{worker_index}"
    return cls(
        name=name,
        config=config,
        shared_data=shared_data,
        log_queue=log_queue,
        options=options,
        worker_index=worker_index,
        worker_count=worker_count,
        health_dir=health_dir,
        log_level=log_level,
        run_mode=run_mode,
    )


def task_factory(
    spec: TaskSpec,
    config: Mapping[str, Any],
    **kwargs: Any,
) -> Callable[[int, int], Callable[[], None]]:
    """`ProcessManager.add_worker_group` 에 넘길 팩토리를 만든다.

    반환된 팩토리는 `(worker_index, worker_count)` 를 받아
    워커 프로세스의 target(호출 가능 객체)을 돌려줍니다.
    """

    def factory(worker_index: int, worker_count: int) -> Callable[[], None]:
        task = make_task(
            spec, config, worker_index=worker_index, worker_count=worker_count, **kwargs
        )
        return task.run_as_process

    return factory
