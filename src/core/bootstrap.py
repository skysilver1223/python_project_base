"""
부트스트랩 — 설정·로깅·공유데이터·태스크를 준비해 RunContext 를 만든다

`main.py` 와 `cli.py` 가 공유하는 기동 절차입니다.

절차:
    1. 설정 로드 (+ 확장 모듈, 설정 소스)
    2. 설정 검증 — **문제가 있으면 여기서 멈춘다**
    3. 로깅 초기화 (config.logging 반영)
    4. 멀티프로세싱 start method 고정
    5. 태스크 클래스 임포트 — **실패하면 여기서 멈춘다**
    6. 공유 데이터 준비 (필요한 모드에서만)

과거에는 태스크 로드에 실패해도 로그만 남기고 계속 진행해서,
**워커 0개짜리 슈퍼바이저가 정상인 척 도는** 상태가 만들어졌습니다.
지금은 기동 단계에서 조기 실패시키고 0이 아닌 종료 코드를 돌려줍니다.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Sequence
from typing import Any

from src.core import config as config_module
from src.core import registry
from src.core.config import dig
from src.core.context import RunContext
from src.core.errors import ConfigError
from src.core.loader import load_specs

logger = logging.getLogger(__name__)

DEFAULT_CONFIG_DIR = "./config"


def resolve_paths(config: Any) -> dict[str, str]:
    """설정에서 경로들을 해석한다.

    health 파일을 `/tmp` 가 아니라 **프로젝트 디렉토리 안**에 두는 것이 기본입니다.
    `/tmp` 는 tmpfiles.d 가 청소하고 컨테이너 재시작 시 사라지며,
    같은 호스트의 다른 프로젝트와 파일이 섞입니다.
    """
    return {
        "logs": str(dig(config, "paths.logs", "./logs")),
        "health": str(dig(config, "paths.health", "./pid")),
        "state": str(dig(config, "paths.state", "./state")),
    }


def load_and_validate(
    config_dir: str = DEFAULT_CONFIG_DIR,
    overrides: Sequence[str] | None = None,
    strict: bool = True,
) -> tuple[dict[str, Any], list[tuple[str, str]]]:
    """설정을 로드하고 검증한다.

    Args:
        config_dir: 설정 디렉토리
        overrides: `key.path=value` 오버라이드
        strict: True 면 error 수준 문제가 있을 때 `ConfigError` 를 던진다

    Returns:
        (설정, 문제 목록)

    Raises:
        ConfigError: strict 이고 error 수준 문제가 있는 경우
    """
    config_module.load_config(config_dir=config_dir, overrides=overrides)

    # 확장 모듈을 먼저 로드해야 추가 설정 소스가 등록된다.
    extensions = dig(config_module.get_config(), "runtime.extensions", []) or []
    if extensions:
        loaded = registry.load_extensions(extensions)
        logger.debug("확장 모듈 %d개 로드", len(loaded))

    merged = config_module.get_config_mutable()
    registry.apply_config_sources(merged)
    config_module.set_config(merged)

    problems = config_module.validate(merged)
    errors = [(lvl, msg) for lvl, msg in problems if lvl == "error"]

    if strict and errors:
        detail = "\n".join(f"  - {msg}" for _, msg in errors)
        raise ConfigError(f"설정에 문제가 있어 기동할 수 없습니다:\n{detail}")

    return merged, problems


def report_problems(problems: list[tuple[str, str]]) -> None:
    """검증 결과를 로그로 남긴다."""
    for level, message in problems:
        if level == "error":
            logger.error("설정 오류: %s", message)
        else:
            logger.warning("설정 경고: %s", message)


def bootstrap(
    *,
    config_dir: str = DEFAULT_CONFIG_DIR,
    overrides: Sequence[str] | None = None,
    mode: str | None = None,
    only_tasks: list[str] | None = None,
    cli_options: dict[str, Any] | None = None,
    need_shared_data: bool | None = None,
) -> RunContext:
    """기동에 필요한 모든 것을 준비한다.

    Args:
        config_dir: 설정 디렉토리
        overrides: `key.path=value` 오버라이드
        mode: 실행 모드 강제 (None 이면 `runtime.mode`).
              지정하면 태스크에 선언된 mode 보다 우선한다.
        only_tasks: 이 태스크들만 실행
        cli_options: 태스크에 전달할 CLI 옵션
        need_shared_data: SharedData 생성 여부.
                          None 이면 모드에 따라 자동 판단 (원샷 단일 태스크면 불필요)

    Returns:
        준비된 RunContext

    Raises:
        ConfigError / TaskLoadError: 설정이나 태스크에 문제가 있는 경우
    """
    config, problems = load_and_validate(config_dir, overrides, strict=True)
    project_name = str(dig(config, "project.name", "base_project"))
    paths = resolve_paths(config)
    run_mode = mode or str(dig(config, "runtime.mode", "daemon"))
    log_level = str(dig(config, "logging.level", "INFO"))

    # 태스크를 먼저 로드한다 — 로깅을 켜기 전에 실패하는 편이
    # 로그 파일을 만들지 않아 깔끔하다.
    specs = load_specs(config, only=only_tasks)

    # 워커 프로세스를 쓰지 않는 경우 스레드 큐가 더 가볍다.
    single_process = (
        run_mode == "oneshot"
        and len(specs) == 1
        and specs[0].replicas == 1
        and not specs[0].timeout_sec
    )

    from src.core.logger import setup_logging_from_config

    log_queue = setup_logging_from_config(
        config,
        multi_process=not single_process,
        context={"task": "main"},
        log_dir_override=paths["logs"],
    )

    # 로깅이 켜졌으니 이제 경고를 남긴다.
    report_problems(problems)

    from src.core.process_manager import configure_start_method

    start_method = configure_start_method(dig(config, "runtime.start_method"))

    logger.info("=" * 60)
    logger.info("%s 기동 (PID: %s)", project_name, os.getpid())
    logger.info(
        "모드: %s | 태스크: %s | start_method: %s",
        run_mode,
        ", ".join(s.name for s in specs),
        start_method,
    )
    logger.info("=" * 60)

    shared_data = None
    if need_shared_data is None:
        need_shared_data = not single_process and bool(dig(config, "runtime.shared_data", True))
    if need_shared_data:
        from src.core.shared_data import SharedData

        shared_data = SharedData()

    return RunContext(
        config=config,
        specs=specs,
        log_queue=log_queue,
        shared_data=shared_data,
        health_dir=paths["health"],
        project_name=project_name,
        mode=run_mode,
        log_level=log_level,
        cli_options=dict(cli_options or {}),
        mode_forced=mode is not None,
    )


def shutdown(context: RunContext | None) -> None:
    """부트스트랩이 만든 자원을 정리한다."""
    if context is not None and context.shared_data is not None:
        try:
            context.shared_data.shutdown()
        except Exception:
            logger.exception("SharedData 종료 실패")

    from src.core.logger import shutdown_logging

    shutdown_logging()
