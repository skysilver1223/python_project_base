"""
확장 지점 레지스트리

`AGENTS.md` 는 `src/core/` 수정을 금지합니다. 그 규칙이 지켜지려면
**코어를 고치지 않고도 동작을 바꿀 수 있어야** 합니다. 확장 지점이 없으면
규칙은 반드시 깨집니다 (실제로 파생 프로젝트 하나가 로거를 포크했습니다).

이 모듈은 코어가 공식적으로 제공하는 확장 지점을 한곳에 모읍니다.

**1. 실행 모드**

    from src.core.registry import register_mode

    @register_mode("my_mode")
    def run_my_mode(context) -> int:
        ...

**2. 로그 싱크** — 원격 로깅, JSON 출력 등

    from src.core.registry import register_log_handler

    @register_log_handler
    def make_handler(config):
        return MyRemoteHandler(config["endpoint"])

**3. 설정 소스** — 시크릿 매니저, 원격 설정 등

    from src.core.registry import register_config_source

    @register_config_source
    def load_remote(config):
        return {"api": {"token": fetch_token()}}

**4. 태스크 훅** — 계측, 알림, 트레이싱

    from src.core.registry import hooks

    @hooks.on_error
    def report(task_name, exc):
        notifier.send(f"{task_name} 실패: {exc}")

확장은 **프로젝트 코드에서 등록**합니다. 등록 코드가 실행되도록
`config.yaml` 의 `runtime.extensions` 에 모듈 경로를 나열하세요.

    runtime:
      extensions:
        - src.extensions.reporting
"""

from __future__ import annotations

import importlib
import logging
from collections.abc import Callable, Mapping
from typing import Any

logger = logging.getLogger(__name__)

# ── 실행 모드 ─────────────────────────────────────────────────────────────
_modes: dict[str, Callable[[Any], int]] = {}

# ── 로그 싱크 팩토리: (config) -> logging.Handler | None ──────────────────
_log_handlers: list[Callable[[Mapping[str, Any]], Any]] = []

# ── 설정 소스: (config) -> dict (병합됨) ──────────────────────────────────
_config_sources: list[Callable[[Mapping[str, Any]], Mapping[str, Any]]] = []


def register_mode(name: str) -> Callable:
    """실행 모드를 등록하는 데코레이터."""

    def decorator(fn: Callable[[Any], int]) -> Callable[[Any], int]:
        if name in _modes:
            logger.warning("실행 모드 '%s' 가 이미 등록되어 있습니다. 덮어씁니다.", name)
        _modes[name] = fn
        return fn

    return decorator


def get_mode(name: str) -> Callable[[Any], int] | None:
    """등록된 실행 모드를 조회한다."""
    return _modes.get(name)


def available_modes() -> list[str]:
    """등록된 실행 모드 이름 목록."""
    return sorted(_modes)


def register_log_handler(factory: Callable[[Mapping[str, Any]], Any]) -> Callable:
    """추가 로그 핸들러 팩토리를 등록한다.

    팩토리는 설정을 받아 `logging.Handler` 를 반환하거나,
    이 환경에서 불필요하면 None 을 반환합니다.
    """
    _log_handlers.append(factory)
    return factory


def build_extra_log_handlers(config: Mapping[str, Any]) -> list[Any]:
    """등록된 팩토리로 추가 핸들러들을 만든다."""
    handlers = []
    for factory in _log_handlers:
        try:
            h = factory(config)
            if h is not None:
                handlers.append(h)
        except Exception:
            logger.exception("로그 핸들러 팩토리 실패: %r", factory)
    return handlers


def register_config_source(loader: Callable[[Mapping[str, Any]], Mapping[str, Any]]) -> Callable:
    """추가 설정 소스를 등록한다 (기존 설정 위에 병합된다)."""
    _config_sources.append(loader)
    return loader


def apply_config_sources(config: dict[str, Any]) -> dict[str, Any]:
    """등록된 설정 소스들을 순서대로 병합한다."""
    from src.core.config import _deep_merge

    for loader in _config_sources:
        try:
            extra = loader(config)
            if extra:
                _deep_merge(config, extra)
        except Exception:
            logger.exception("설정 소스 실패: %r", loader)
    return config


class _Hooks:
    """태스크 실행 훅.

    훅에서 발생한 예외는 잡아서 로그만 남깁니다 — 계측이 작업을 망가뜨리면 안 됩니다.
    """

    def __init__(self) -> None:
        self._before: list[Callable] = []
        self._after: list[Callable] = []
        self._error: list[Callable] = []

    def before_task(self, fn: Callable) -> Callable:
        """`(task_name: str) -> None` 훅 등록."""
        self._before.append(fn)
        return fn

    def after_task(self, fn: Callable) -> Callable:
        """`(task_name: str, exit_code: int) -> None` 훅 등록."""
        self._after.append(fn)
        return fn

    def on_error(self, fn: Callable) -> Callable:
        """`(task_name: str, exc: BaseException) -> None` 훅 등록."""
        self._error.append(fn)
        return fn

    # 프레임워크가 호출
    def fire_before(self, task_name: str) -> None:
        self._fire(self._before, task_name)

    def fire_after(self, task_name: str, exit_code: int) -> None:
        self._fire(self._after, task_name, exit_code)

    def fire_error(self, task_name: str, exc: BaseException) -> None:
        self._fire(self._error, task_name, exc)

    @staticmethod
    def _fire(callbacks: list[Callable], *args: Any) -> None:
        for cb in callbacks:
            try:
                cb(*args)
            except Exception:
                logger.exception("훅 실행 실패: %r", cb)

    def clear(self) -> None:
        """등록된 훅을 모두 제거한다 (테스트 용)."""
        self._before.clear()
        self._after.clear()
        self._error.clear()


hooks = _Hooks()


def load_extensions(module_paths: Any) -> list[str]:
    """확장 모듈들을 임포트해 등록 코드를 실행시킨다.

    Args:
        module_paths: 모듈 경로 문자열의 리스트

    Returns:
        성공적으로 로드된 모듈 경로 목록
    """
    loaded: list[str] = []
    for path in module_paths or ():
        try:
            importlib.import_module(str(path))
            loaded.append(str(path))
            logger.debug("확장 모듈 로드: %s", path)
        except Exception:
            logger.exception("확장 모듈 로드 실패: %s", path)
    return loaded


def reset() -> None:
    """레지스트리를 초기화한다 (테스트 용). 내장 모드는 유지된다."""
    _log_handlers.clear()
    _config_sources.clear()
    hooks.clear()
