"""
멀티프로세스 안전 로깅

QueueHandler + QueueListener 패턴으로 여러 프로세스가 동시에 로그를 남겨도
파일 경합이 일어나지 않게 합니다.

    모든 프로세스 → QueueHandler → [Queue] → QueueListener(메인) → 파일/콘솔

**이번 개조에서 해결한 것**

1. `config.yaml` 의 `logging` 설정이 실제로 반영됩니다.
   (기존에는 level/rotation/retention 을 읽는 코드가 없어, 설정을 바꿔도
    아무 일도 일어나지 않았습니다.)
2. 로그 큐에 **상한**이 생겼습니다. 무제한 큐는 소비가 밀리면 메모리를 계속
   먹습니다. 이제 가득 차면 레코드를 드롭하고 **드롭 수를 주기적으로 경고**합니다.
   (조용히 사라지는 로그가 가장 나쁩니다.)
3. 워커별 컨텍스트(`task`, `worker_index`, `run_id`)가 모든 레코드에 붙습니다.
4. 단일 프로세스 실행에서도 쓸 수 있도록 `multi_process=False` 를 지원합니다.
   (파생 프로젝트가 이 기능을 위해 코어를 포크했던 것을 흡수했습니다.)

사용법:
    # 메인 프로세스 (1회)
    log_queue = setup_logging_from_config(config)

    # 워커 프로세스
    setup_worker_logging(log_queue, context={"task": "my_task"})

    # 모든 모듈
    logger = logging.getLogger(__name__)

    # 종료 시 (메인)
    shutdown_logging()
"""

from __future__ import annotations

import logging
import logging.handlers
import multiprocessing
import os
import queue
import sys
import threading
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

_queue_listener: logging.handlers.QueueListener | None = None
_is_main_setup: bool = False
_log_queue: Any = None
_fork_hooks_installed: bool = False
_listener_paused: bool = False


# ──────────────────────────────────────────────────────────────────────────
# fork 안전성
# ──────────────────────────────────────────────────────────────────────────
#
# **해결하는 문제 — 워커가 기동 직후 영구히 멈추던 현상**
#
# 이 프로젝트는 워커를 fork 하기 전에 QueueListener 스레드를 띄웁니다.
# 그 스레드는 로그를 `sys.stdout` 에 씁니다.
#
# `fork()` 는 **호출한 스레드만** 복제합니다. 다른 스레드가 잡고 있던 잠금은
# **잠긴 상태 그대로, 풀어줄 주인 없이** 자식에게 복사됩니다.
#
# 하필 fork 하는 순간 리스너 스레드가 `sys.stdout`(BufferedWriter)의 내부
# 잠금을 쥐고 있으면, 자식의 stdout 은 영원히 잠긴 채로 태어납니다.
# 자식은 종료 시점의 `multiprocessing.util._flush_std_streams()` 에서
# 그 잠금을 기다리며 **영구 대기**합니다. 로그도 예외도 남지 않고,
# 프로세스는 살아 있어 보입니다.
#
# 재현이 간헐적이라(경합) 더 위험합니다. 워커 수가 많을수록 확률이 올라갑니다.
#
# **대응** — fork 직전에 리스너를 잠시 멈추고 표준 스트림을 비웁니다.
# 그 순간 stdout 에 손대는 스레드가 없으므로 자식은 깨끗한 상태로 태어납니다.
# fork 가 끝나면 부모에서 리스너를 다시 시작합니다.
# 큐에 쌓인 레코드는 그대로 남아 재개 후 처리되므로 로그 유실은 없습니다.
#
# (Python 3.12+ 는 멀티스레드 프로세스의 fork 에 DeprecationWarning 을 냅니다.
#  3.14 부터는 리눅스 기본 start method 가 forkserver 로 바뀝니다.
#  `runtime.start_method` 로 명시 고정할 수 있습니다.)


def _before_fork() -> None:
    """fork 직전(부모): 리스너를 멈추고 표준 스트림을 비운다."""
    global _listener_paused

    if _queue_listener is not None:
        try:
            _queue_listener.stop()
            _listener_paused = True
        except Exception:
            # 큐가 가득 차 sentinel 을 넣지 못하는 등. 최선 노력으로 진행한다.
            _listener_paused = False

    # 버퍼에 남은 내용을 비운다. 비우지 않으면 자식이 그 버퍼를 복제해
    # 같은 로그를 중복 출력한다.
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.flush()
        except Exception:
            pass


def _after_fork_in_parent() -> None:
    """fork 직후(부모): 리스너를 재개한다."""
    global _listener_paused

    if _listener_paused and _queue_listener is not None:
        try:
            _queue_listener.start()
        except Exception:
            logging.getLogger(__name__).warning("로그 리스너를 재개하지 못했습니다.", exc_info=True)
    _listener_paused = False


def _after_fork_in_child() -> None:
    """fork 직후(자식): 부모에게 속한 리스너 상태를 버린다.

    자식은 QueueHandler 만 씁니다. 상속된 리스너 객체를 그대로 두면
    자식이 종료할 때 부모의 리스너를 멈추려 시도합니다.
    """
    global _queue_listener, _is_main_setup, _listener_paused

    _queue_listener = None
    _is_main_setup = False
    _listener_paused = False


def _install_fork_hooks() -> None:
    """fork 훅을 한 번만 등록한다."""
    global _fork_hooks_installed

    if _fork_hooks_installed or not hasattr(os, "register_at_fork"):
        return
    os.register_at_fork(
        before=_before_fork,
        after_in_parent=_after_fork_in_parent,
        after_in_child=_after_fork_in_child,
    )
    _fork_hooks_installed = True


DEFAULT_FORMAT = "%(asctime)s :: [%(levelname)8s] :: %(processName)-18s :: %(name)s :: %(message)s"
CONTEXT_FORMAT = (
    "%(asctime)s :: [%(levelname)8s] :: %(processName)-18s :: %(name)s%(ctx)s :: %(message)s"
)


# ──────────────────────────────────────────────────────────────────────────
# 컨텍스트 필터
# ──────────────────────────────────────────────────────────────────────────


class ContextFilter(logging.Filter):
    """모든 레코드에 워커 컨텍스트를 붙인다.

    포매터에서 `%(ctx)s` 로 쓸 수 있고, 구조화 로깅으로 넘어갈 때
    개별 필드(`record.task` 등)로도 접근할 수 있습니다.
    """

    def __init__(self, context: Mapping[str, Any] | None = None):
        super().__init__()
        self.context: dict[str, Any] = dict(context or {})

    def filter(self, record: logging.LogRecord) -> bool:
        for k, v in self.context.items():
            setattr(record, k, v)
        if not hasattr(record, "ctx"):
            parts = [f"{k}={v}" for k, v in self.context.items() if v not in (None, "")]
            record.ctx = f" [{' '.join(parts)}]" if parts else ""
        return True


class _EnsureCtxFilter(logging.Filter):
    """리스너 쪽에서 `ctx` 가 없는 레코드에 빈 값을 채운다.

    포매터가 `%(ctx)s` 를 요구하는데 컨텍스트 없이 들어온 레코드가 있으면
    포매팅이 깨지므로, 소비 지점에서 한 번 더 보정합니다.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        if not hasattr(record, "ctx"):
            record.ctx = ""
        return True


class BoundedQueueHandler(logging.handlers.QueueHandler):
    """큐가 가득 차면 레코드를 드롭하고 그 사실을 알린다.

    표준 `QueueHandler` 는 무제한 큐를 전제로 합니다. 상한을 두면
    `put_nowait` 가 `queue.Full` 을 던지는데, 그대로 두면 로깅 호출이
    예외를 내면서 애플리케이션을 방해합니다.

    여기서는 **작업을 막지 않는 것**을 우선합니다: 드롭하고 카운트한 뒤,
    일정 간격마다 stderr 로 드롭 수를 알립니다.
    """

    _WARN_INTERVAL = 30.0

    def __init__(self, q: Any):
        super().__init__(q)
        self.dropped = 0
        self._last_warn = 0.0

    def enqueue(self, record: logging.LogRecord) -> None:
        try:
            self.queue.put_nowait(record)
        except queue.Full:
            self.dropped += 1
            now = time.monotonic()
            if now - self._last_warn >= self._WARN_INTERVAL:
                self._last_warn = now
                # 로거를 쓰면 재귀가 되므로 stderr 로 직접 알린다.
                print(
                    f"[logger] 로그 큐 포화 — 지금까지 {self.dropped}건 드롭됨 "
                    f"(pid={os.getpid()}). logging.queue_size 를 늘리거나 "
                    f"로그 레벨을 올리세요.",
                    file=sys.stderr,
                    flush=True,
                )


# ──────────────────────────────────────────────────────────────────────────
# 메인 프로세스 초기화
# ──────────────────────────────────────────────────────────────────────────


def _parse_size(value: str | int | None, default: int) -> int:
    """`"10MB"`, `"512KB"`, `1048576` 같은 값을 바이트로 변환한다."""
    if value is None:
        return default
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).strip().upper().replace(" ", "")
    multipliers = {"KB": 1024, "MB": 1024**2, "GB": 1024**3, "B": 1}
    for suffix, mult in multipliers.items():
        if text.endswith(suffix):
            try:
                return int(float(text[: -len(suffix)]) * mult)
            except ValueError:
                return default
    try:
        return int(float(text))
    except ValueError:
        return default


def setup_logging(
    log_dir: str = "./logs",
    log_level: str = "INFO",
    log_filename: str = "run.log",
    max_bytes: int = 10 * 1024 * 1024,
    backup_count: int = 20,
    when: str = "midnight",
    interval: int = 1,
    use_timed_rotation: bool = True,
    multi_process: bool = True,
    console: bool = True,
    to_file: bool = True,
    queue_size: int = 10000,
    context: Mapping[str, Any] | None = None,
) -> Any:
    """메인 프로세스에서 로깅을 초기화한다.

    Args:
        log_dir: 로그 디렉토리
        log_level: DEBUG/INFO/WARNING/ERROR/CRITICAL
        log_filename: 로그 파일명
        max_bytes: 크기 기반 로테이션 시 최대 크기
        backup_count: 보관할 백업 파일 수
        when: 시간 기반 로테이션 주기 (`midnight`, `H`, `D` …)
        interval: 로테이션 간격
        use_timed_rotation: True 면 시간 기반, False 면 크기 기반
        multi_process: True 면 `multiprocessing.Queue`, False 면 스레드 전용 `queue.Queue`.
                       워커 프로세스를 쓰지 않는 원샷 실행에서는 False 가 더 가볍다.
        console: 콘솔 출력 여부
        to_file: 파일 출력 여부
        queue_size: 로그 큐 상한 (0 이하면 무제한 — 권장하지 않음)
        context: 모든 레코드에 붙일 기본 컨텍스트

    Returns:
        워커 프로세스에 전달할 로그 큐
    """
    global _queue_listener, _is_main_setup, _log_queue

    if _is_main_setup:
        logging.getLogger(__name__).warning("로깅이 이미 초기화되었습니다. 기존 큐를 재사용합니다.")
        return _log_queue

    formatter = logging.Formatter(fmt=CONTEXT_FORMAT, datefmt="%Y-%m-%d %H:%M:%S")
    ensure_ctx = _EnsureCtxFilter()

    handlers = []
    if console:
        stream_handler = logging.StreamHandler(sys.stdout)
        stream_handler.setFormatter(formatter)
        stream_handler.addFilter(ensure_ctx)
        handlers.append(stream_handler)

    if to_file:
        Path(log_dir).mkdir(parents=True, exist_ok=True)
        log_path = os.path.join(log_dir, log_filename)
        if use_timed_rotation:
            file_handler: logging.Handler = logging.handlers.TimedRotatingFileHandler(
                filename=log_path,
                when=when,
                interval=interval,
                backupCount=backup_count,
                encoding="utf-8",
            )
        else:
            file_handler = logging.handlers.RotatingFileHandler(
                filename=log_path,
                maxBytes=max_bytes,
                backupCount=backup_count,
                encoding="utf-8",
            )
        file_handler.setFormatter(formatter)
        file_handler.addFilter(ensure_ctx)
        handlers.append(file_handler)

    if not handlers:
        # 둘 다 껐다면 로그가 통째로 사라진다. 최소한 콘솔은 살려둔다.
        fallback = logging.StreamHandler(sys.stderr)
        fallback.setFormatter(formatter)
        fallback.addFilter(ensure_ctx)
        handlers.append(fallback)

    maxsize = queue_size if queue_size and queue_size > 0 else 0
    if multi_process:
        log_queue: Any = multiprocessing.Queue(maxsize if maxsize else -1)
    else:
        log_queue = queue.Queue(maxsize)

    root = logging.getLogger()
    root.setLevel(_level_of(log_level))
    root.handlers.clear()

    queue_handler = BoundedQueueHandler(log_queue)
    queue_handler.addFilter(ContextFilter(context))
    root.addHandler(queue_handler)

    _queue_listener = logging.handlers.QueueListener(
        log_queue, *handlers, respect_handler_level=True
    )
    _queue_listener.start()

    # 리스너 스레드가 도는 상태에서 워커를 fork 하므로 반드시 필요하다.
    # (위 "fork 안전성" 주석 참조)
    _install_fork_hooks()

    _is_main_setup = True
    _log_queue = log_queue

    logging.getLogger(__name__).debug(
        "로깅 초기화 완료 (level=%s, multi_process=%s, queue_size=%s)",
        log_level,
        multi_process,
        maxsize or "무제한",
    )
    return log_queue


def setup_logging_from_config(
    config: Mapping[str, Any],
    *,
    multi_process: bool = True,
    context: Mapping[str, Any] | None = None,
    log_dir_override: str | None = None,
) -> Any:
    """`config.yaml` 의 `logging` / `paths` 섹션을 반영해 로깅을 초기화한다.

    지원하는 설정:

        paths:
          logs: ./logs
        logging:
          level: INFO
          console: true
          file: true
          filename: run.log
          rotation: time          # time | size
          when: midnight          # rotation: time 일 때
          max_size: 10MB          # rotation: size 일 때
          retention: 20           # 보관 파일 수
          queue_size: 10000
    """
    from src.core.config import dig

    log_dir = log_dir_override or dig(config, "paths.logs", "./logs")
    rotation = str(dig(config, "logging.rotation", "time")).strip().lower()
    # 하위 호환: 과거 config 는 rotation 에 "10MB" 같은 크기를 넣었다.
    size_like = rotation not in ("time", "size") and any(ch.isdigit() for ch in rotation)
    use_timed = not (rotation == "size" or size_like)
    max_bytes = _parse_size(
        dig(config, "logging.max_size", rotation if size_like else None),
        10 * 1024 * 1024,
    )

    return setup_logging(
        log_dir=str(log_dir),
        log_level=str(dig(config, "logging.level", "INFO")),
        log_filename=str(dig(config, "logging.filename", "run.log")),
        max_bytes=max_bytes,
        backup_count=int(dig(config, "logging.retention", 20) or 20),
        when=str(dig(config, "logging.when", "midnight")),
        use_timed_rotation=use_timed,
        multi_process=multi_process,
        console=bool(dig(config, "logging.console", True)),
        to_file=bool(dig(config, "logging.file", True)),
        queue_size=int(dig(config, "logging.queue_size", 10000) or 0),
        context=context,
    )


# ──────────────────────────────────────────────────────────────────────────
# 워커 프로세스
# ──────────────────────────────────────────────────────────────────────────


def setup_worker_logging(
    log_queue: Any,
    log_level: str = "INFO",
    context: Mapping[str, Any] | None = None,
) -> None:
    """워커(자식) 프로세스에서 로깅을 초기화한다.

    QueueHandler 만 등록해 모든 레코드가 메인의 QueueListener 로 가게 합니다.

    Args:
        log_queue: 메인에서 `setup_logging()` 이 반환한 큐
        log_level: 로그 레벨
        context: 이 워커의 컨텍스트 (`{"task": ..., "worker_index": ...}`)
    """
    root = logging.getLogger()
    root.setLevel(_level_of(log_level))
    # fork 로 복제된 부모 핸들러를 정리한다 (파일 핸들러가 복제되면 경합이 생긴다).
    root.handlers.clear()

    handler = BoundedQueueHandler(log_queue)
    handler.addFilter(ContextFilter(context))
    root.addHandler(handler)


def shutdown_logging() -> None:
    """로깅을 안전하게 종료한다 (남은 레코드 플러시).

    메인 프로세스 종료 시 반드시 호출합니다.
    """
    global _queue_listener, _is_main_setup, _log_queue

    if _queue_listener is not None:
        try:
            _queue_listener.stop()
        except Exception:
            pass
        _queue_listener = None

    # multiprocessing.Queue 는 피더 스레드를 쓰므로 명시적으로 닫아준다.
    q = _log_queue
    if q is not None and hasattr(q, "close"):
        try:
            q.close()
            if hasattr(q, "join_thread"):
                q.join_thread()
        except Exception:
            pass

    _log_queue = None
    _is_main_setup = False


def is_configured() -> bool:
    """메인 로깅이 초기화되었는가."""
    return _is_main_setup


def get_log_queue() -> Any:
    """현재 로그 큐 (초기화 전이면 None)."""
    return _log_queue


def _level_of(level: str | int) -> int:
    if isinstance(level, int):
        return level
    return getattr(logging, str(level).upper(), logging.INFO)


def new_run_id() -> str:
    """실행 단위 식별자를 만든다 (로그 상관관계 추적용)."""
    return f"{int(time.time())}-{os.getpid()}-{threading.get_ident() % 10000:04d}"
