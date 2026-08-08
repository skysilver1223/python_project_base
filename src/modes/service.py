"""
service 모드 — HTTP/ASGI 상시 대기

HTTP 를 노출하는 백엔드(API 서버, 웹훅 수신기)를 위한 모드입니다.
이 모드가 없으면 HTTP 를 쓰는 모든 백엔드가 이 베이스를 못 씁니다.

**설계**

ASGI 앱을 태스크처럼 등록해 슈퍼바이저가 관리합니다.
워커가 죽으면 재시작되고, health·중단 신호·로깅이 다른 모드와 동일하게 동작합니다.

    runtime:
      mode: service
    active_tasks:
      - name: api
        module: src.services.api
        factory: create_app          # ASGI 앱을 만드는 함수
        bind: "0.0.0.0:8080"
        replicas: 4                  # 워커마다 포트가 자동 분리된다
        enabled: true

**무중단 종료(graceful drain)**

SIGTERM 을 받으면 새 연결을 받지 않고, 진행 중인 요청이 끝날 때까지
기다린 뒤 종료합니다. `runtime.shutdown_grace_sec` 이 그 상한입니다.

**의존성**

`uvicorn` 이 필요합니다 — `pip install "uvicorn"` 또는 extras `[serve]`.
설치되어 있지 않으면 기동 시 명확한 메시지로 실패합니다.

**기본 엔드포인트**

앱이 제공하지 않으면 프레임워크가 붙입니다.

    GET /healthz    프로세스가 살아 있는가 (liveness)
    GET /readyz     요청을 받을 준비가 되었는가 (readiness)
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

from src.core.context import RunContext
from src.core.errors import ConfigError, TaskLoadError
from src.core.lifecycle import ExitCode
from src.core.loader import TaskSpec
from src.core.registry import hooks, register_mode

logger = logging.getLogger(__name__)

DEFAULT_BIND = "0.0.0.0:8000"


@register_mode("service")
def run(context: RunContext) -> int:
    """서비스 모드로 실행한다 (중단 신호까지 블로킹)."""
    specs = [s for s in context.specs if context.mode_for(s) == "service"]
    if not specs:
        logger.error("service 모드로 실행할 태스크가 없습니다.")
        return int(ExitCode.CONFIG_ERROR)

    _require_uvicorn()

    manager = context.build_manager("service")
    for spec in specs:
        host, port = _parse_bind(_spec_option(spec, "bind", DEFAULT_BIND))
        manager.add_worker_group(
            spec.name,
            factory=_server_factory(context, spec, host, port),
            replicas=spec.replicas,
        )
        hooks.fire_before(spec.name)
        if spec.replicas > 1:
            logger.info(
                "서비스 등록: %s → %s:%d~%d (워커 %d개)",
                spec.name,
                host,
                port,
                port + spec.replicas - 1,
                spec.replicas,
            )
        else:
            logger.info("서비스 등록: %s → %s:%d", spec.name, host, port)

    manager.start_all()
    logger.info("서비스 모드 진입 (Ctrl+C 또는 SIGTERM 으로 종료)")
    manager.supervise(check_interval=context.check_interval)

    for spec in specs:
        hooks.fire_after(spec.name, 0)
    return int(ExitCode.OK)


# ──────────────────────────────────────────────────────────────────────────
# 서버 워커
# ──────────────────────────────────────────────────────────────────────────


def _server_factory(
    context: RunContext, spec: TaskSpec, host: str, base_port: int
) -> Callable[[int, int], Callable[[], None]]:
    """워커별 서버 실행 함수를 만든다."""

    def factory(worker_index: int, worker_count: int) -> Callable[[], None]:
        # 워커마다 포트를 분리한다. 같은 포트를 두 워커가 잡으면
        # 두 번째가 바인드 실패로 죽는다.
        port = base_port + worker_index

        def target() -> None:
            _serve(context, spec, host, port, worker_index, worker_count)

        return target

    return factory


def _serve(
    context: RunContext,
    spec: TaskSpec,
    host: str,
    port: int,
    worker_index: int,
    worker_count: int,
) -> None:
    """워커 프로세스 안에서 ASGI 서버를 띄운다."""
    import sys

    from src.core.health import HealthReporter
    from src.core.lifecycle import ShutdownContext
    from src.core.logger import setup_worker_logging

    name = spec.name if worker_count == 1 else f"{spec.name}#{worker_index}"
    stop = ShutdownContext(name=name)

    if context.log_queue is not None:
        setup_worker_logging(
            context.log_queue,
            log_level=context.log_level,
            context={"task": name, "worker": str(worker_index)},
        )
    log = logging.getLogger(f"service.{name}")
    health = HealthReporter(context.health_dir, name)
    health.note(force=True, status="running", bind=f"{host}:{port}")

    code = ExitCode.OK
    try:
        import uvicorn

        app = _load_app(spec, context)
        app = _wrap_health(app, health)

        config = uvicorn.Config(
            app,
            host=host,
            port=port,
            log_config=None,  # 코어 로깅을 쓴다
            access_log=bool(_spec_option(spec, "access_log", False)),
            timeout_graceful_shutdown=int(context.shutdown_grace_sec),
            workers=1,  # 다중화는 ProcessManager 가 한다
        )
        server = uvicorn.Server(config)

        # 중단 신호를 uvicorn 에 전달한다 —
        # 새 연결을 받지 않고 진행 중인 요청을 마무리한 뒤 빠져나온다.
        stop.on_stop(lambda reason: setattr(server, "should_exit", True))

        log.info("서버 시작: http://%s:%d", host, port)
        health.beat(force=True)
        server.run()
        log.info("서버 정상 종료")
    except BaseException as e:  # noqa: BLE001
        code = ExitCode.RUNTIME_ERROR
        log.exception("서버 실행 중 예외 발생")
        health.note(last_error=f"{type(e).__name__}: {e}")
    finally:
        health.close("stopped" if code == ExitCode.OK else "failed")
        stop.uninstall()

    sys.exit(int(code))


def _load_app(spec: TaskSpec, context: RunContext) -> Any:
    """설정에서 ASGI 앱을 만든다.

    `factory` 가 있으면 호출해서 앱을 얻고, 없으면 `class` 를 앱 객체로 봅니다.
    팩토리에는 설정을 넘길 수 있습니다 (인자를 받는 경우에만).
    """
    import importlib
    import inspect

    try:
        module = importlib.import_module(spec.module)
    except ImportError as e:
        raise TaskLoadError(f"서비스 모듈을 임포트하지 못했습니다: {spec.module}\n{e}") from e

    attr_name = spec.options.get("factory") or spec.class_name
    app_or_factory = getattr(module, attr_name, None)
    if app_or_factory is None:
        raise TaskLoadError(f"서비스 '{spec.name}': {spec.module} 에 {attr_name!r} 이 없습니다.")

    if callable(app_or_factory) and not _looks_like_asgi_app(app_or_factory):
        try:
            sig = inspect.signature(app_or_factory)
            if len(sig.parameters) >= 1:
                return app_or_factory(context.config)
        except (TypeError, ValueError):
            pass
        return app_or_factory()
    return app_or_factory


def _looks_like_asgi_app(obj: Any) -> bool:
    """이미 만들어진 ASGI 앱인가 (FastAPI/Starlette 인스턴스 등)."""
    return hasattr(obj, "router") or hasattr(obj, "routes") or hasattr(obj, "middleware_stack")


def _wrap_health(app: Any, health: Any) -> Any:
    """앱이 제공하지 않으면 `/healthz`, `/readyz` 를 붙인다.

    쿠버네티스·도커 헬스체크가 기대하는 최소 엔드포인트입니다.
    """
    existing = set()
    try:
        for route in getattr(app, "routes", []):
            path = getattr(route, "path", None)
            if path:
                existing.add(path)
    except Exception:
        pass

    async def wrapper(scope: dict[str, Any], receive: Any, send: Any) -> None:
        is_builtin_health = (
            scope.get("type") == "http"
            and scope.get("path") in ("/healthz", "/readyz")
            and scope.get("path") not in existing
        )
        if is_builtin_health:
            health.beat()
            body = b'{"status":"ok"}'
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"content-length", str(len(body)).encode()),
                    ],
                }
            )
            await send({"type": "http.response.body", "body": body})
            return
        await app(scope, receive, send)

    return wrapper


# ──────────────────────────────────────────────────────────────────────────
# 헬퍼
# ──────────────────────────────────────────────────────────────────────────


def _require_uvicorn() -> None:
    try:
        import uvicorn  # noqa: F401
    except ImportError as e:
        raise ConfigError(
            "service 모드에는 uvicorn 이 필요합니다.\n"
            '  pip install "uvicorn"     또는     pip install -e ".[serve]"'
        ) from e


def _parse_bind(bind: str) -> tuple[str, int]:
    """`"0.0.0.0:8080"` → `("0.0.0.0", 8080)`"""
    text = str(bind).strip()
    if ":" not in text:
        raise ConfigError(f"bind 형식은 'host:port' 여야 합니다: {bind!r}")
    host, _, port_text = text.rpartition(":")
    try:
        port = int(port_text)
    except ValueError:
        raise ConfigError(f"bind 의 포트가 정수가 아닙니다: {bind!r}") from None
    if not (1 <= port <= 65535):
        raise ConfigError(f"bind 의 포트가 범위를 벗어났습니다: {port}")
    return host or "0.0.0.0", port


def _spec_option(spec: TaskSpec, key: str, default: Any = None) -> Any:
    """태스크 명세의 옵션을 읽는다 (options 안팎 모두 지원)."""
    if key in spec.options:
        return spec.options[key]
    return getattr(spec, key, default) if hasattr(spec, key) else default
