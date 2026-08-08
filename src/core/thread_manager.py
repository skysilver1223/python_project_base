"""
스레드 관리 모듈

프로세스 내부에서 여러 스레드를 생성, 관리, 감시합니다.

사용법:
    from src.core.thread_manager import ThreadManager

    tm = ThreadManager()
    tm.add_thread("worker_1", target_func, args=(arg1,))
    tm.add_thread("worker_2", target_func, args=(arg2,))
    tm.start_all()
    tm.join_all(timeout=30)
"""

import logging
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class ThreadInfo:
    """스레드 정보를 담는 데이터 클래스."""

    name: str
    target: Callable
    args: tuple = ()
    kwargs: dict[str, Any] = field(default_factory=dict)
    daemon: bool = True
    thread: threading.Thread | None = None


class ThreadManager:
    """
    스레드 관리자.

    프로세스 내부에서 여러 스레드를 등록, 시작, 감시합니다.
    """

    def __init__(self, process_name: str = ""):
        """
        Args:
            process_name: 이 스레드 관리자가 속한 프로세스 이름 (로그용)
        """
        self._process_name = process_name
        self._threads: dict[str, ThreadInfo] = {}
        self._lock = threading.Lock()

    def add_thread(
        self,
        name: str,
        target: Callable,
        args: tuple = (),
        kwargs: dict[str, Any] | None = None,
        daemon: bool = True,
    ):
        """
        스레드를 등록합니다.

        Args:
            name: 스레드 이름 (고유)
            target: 스레드 함수
            args: 위치 인자
            kwargs: 키워드 인자
            daemon: 데몬 스레드 여부
        """
        with self._lock:
            if name in self._threads:
                logger.warning(f"[{self._process_name}] 스레드 '{name}'이 이미 등록됨. 덮어씁니다.")

            self._threads[name] = ThreadInfo(
                name=name,
                target=target,
                args=args,
                kwargs=kwargs or {},
                daemon=daemon,
            )
            logger.info(f"[{self._process_name}] 스레드 등록: {name}")

    def start_all(self):
        """등록된 모든 스레드를 시작합니다."""
        with self._lock:
            for name, info in self._threads.items():
                thread = threading.Thread(
                    target=info.target,
                    name=info.name,
                    args=info.args,
                    kwargs=info.kwargs,
                    daemon=info.daemon,
                )
                thread.start()
                info.thread = thread
                logger.info(f"[{self._process_name}] 스레드 시작: {name}")

    def join_all(self, timeout: float | None = None):
        """
        모든 스레드의 종료를 대기합니다.

        Args:
            timeout: 각 스레드 대기 최대 시간(초), None이면 무한 대기
        """
        with self._lock:
            for name, info in self._threads.items():
                if info.thread and info.thread.is_alive():
                    info.thread.join(timeout=timeout)
                    if info.thread.is_alive():
                        logger.warning(
                            f"[{self._process_name}] 스레드 '{name}'이 "
                            f"타임아웃({timeout}s) 내에 종료되지 않았습니다."
                        )

    def is_all_alive(self) -> bool:
        """모든 스레드가 살아있는지 확인합니다."""
        with self._lock:
            return all(
                info.thread is not None and info.thread.is_alive()
                for info in self._threads.values()
            )

    def get_dead_threads(self) -> list[str]:
        """종료된 스레드 이름 목록을 반환합니다."""
        with self._lock:
            return [
                name
                for name, info in self._threads.items()
                if info.thread is not None and not info.thread.is_alive()
            ]
