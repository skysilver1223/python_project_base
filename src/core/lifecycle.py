"""
프로세스 생명주기 — 중단 신호 전파와 종료 코드 규약

**해결하는 문제**

ProcessManager 는 종료 시 워커에 SIGTERM 을 보내지만, 워커 쪽에는 그 신호를 받아
"지금 하던 일을 마무리하고 나가라"로 바꿔줄 장치가 없었습니다. 그래서 워커의
`while True` 루프는 작업 도중 어느 지점에서든 끊겼고, 파일이나 DB 에 쓰는 중이었다면
그대로 파손됐습니다.

이 모듈은 SIGTERM/SIGINT 를 **협조적 중단**으로 바꿉니다.

    self.stop.sleep(60)      # 중단 신호가 오면 60초를 안 채우고 즉시 깨어남
    self.stop.checkpoint()   # 중단 중이면 GracefulExit 을 던져 루프를 빠져나감
    if self.stop.stopping: ...

**부수 효과 — 시그널 핸들러 상속 버그 차단**

`multiprocessing.Process` 는 fork 시 부모의 시그널 핸들러를 **그대로 물려받습니다.**
ProcessManager 가 설치한 핸들러는 프로세스 간 공유되는 `multiprocessing.Event` 를
세팅하므로, 슈퍼바이저가 워커 하나를 terminate() 하면 그 워커가 상속받은 핸들러가
공유 이벤트를 세팅해 **애플리케이션 전체가 종료**되는 일이 벌어집니다.
워커는 기동 직후 `ShutdownContext` 로 자기 핸들러를 덮어써서 이 경로를 끊습니다.

사용법:
    from src.core.lifecycle import ShutdownContext

    with ShutdownContext(name="my_worker") as stop:
        while not stop.stopping:
            do_work()
            stop.sleep(10)
"""

from __future__ import annotations

import logging
import os
import signal
import threading
from collections.abc import Callable
from enum import IntEnum
from types import FrameType

from src.core.errors import GracefulExit

logger = logging.getLogger(__name__)


class ExitCode(IntEnum):
    """프로세스 종료 코드 규약.

    cron·systemd·docker healthcheck·CI 가 실패를 감지할 수 있게 하려면
    실패를 반드시 0 이 아닌 코드로 알려야 합니다.
    """

    OK = 0
    RUNTIME_ERROR = 1  # 실행 중 처리하지 못한 예외
    CONFIG_ERROR = 2  # 설정 없음/불량, 태스크 로드 실패, 활성 태스크 0개
    PARTIAL_FAILURE = 3  # 일부 항목/태스크 실패 (oneshot 등)
    INTERRUPTED = 130  # SIGINT 로 중단 (셸 관례: 128 + SIGINT)


class ShutdownContext:
    """SIGTERM/SIGINT 를 협조적 중단으로 변환한다.

    스레드 안전하며, 워커 프로세스와 메인 프로세스 양쪽에서 쓸 수 있습니다.

    Args:
        name: 로그에 표시할 이름
        signals: 가로챌 시그널 목록. None 이면 (SIGTERM, SIGINT).
        install_handlers: False 면 시그널을 걸지 않고 `request_stop()` 로만 동작
                          (메인 스레드가 아닌 곳에서 생성할 때 필요)
    """

    def __init__(
        self,
        name: str = "",
        signals: list[int] | None = None,
        install_handlers: bool = True,
    ):
        self.name = name or f"pid-{os.getpid()}"
        self._event = threading.Event()
        self._reason: str | None = None
        self._callbacks: list[Callable[[str], None]] = []
        self._signals = (
            list(signals)
            if signals is not None
            else [
                signal.SIGTERM,
                signal.SIGINT,
            ]
        )
        self._previous: dict = {}
        self._installed = False

        if install_handlers:
            self.install()

    # ── 시그널 설치/해제 ──────────────────────────────────────────────────
    def install(self) -> bool:
        """시그널 핸들러를 설치한다. 메인 스레드가 아니면 조용히 건너뛴다.

        Returns:
            실제로 설치했으면 True
        """
        if self._installed:
            return True
        if threading.current_thread() is not threading.main_thread():
            # 파이썬은 메인 스레드에서만 시그널을 걸 수 있다.
            return False

        for sig in self._signals:
            try:
                self._previous[sig] = signal.getsignal(sig)
                signal.signal(sig, self._handle)
            except (ValueError, OSError):  # 플랫폼 미지원 시그널
                self._previous.pop(sig, None)
        self._installed = True
        return True

    def uninstall(self) -> None:
        """설치했던 핸들러를 원래대로 되돌린다."""
        for sig, previous in self._previous.items():
            try:
                signal.signal(sig, previous)
            except (ValueError, OSError, TypeError):
                pass
        self._previous.clear()
        self._installed = False

    def _handle(self, signum: int, frame: FrameType | None) -> None:
        try:
            name = signal.Signals(signum).name
        except ValueError:
            name = str(signum)
        self.request_stop(f"signal:{name}")

    # ── 상태 ────────────────────────────────────────────────────────────
    @property
    def stopping(self) -> bool:
        """중단이 요청되었는가."""
        return self._event.is_set()

    @property
    def reason(self) -> str | None:
        """중단 사유 (요청되지 않았으면 None)."""
        return self._reason

    def request_stop(self, reason: str = "manual") -> None:
        """외부에서 중단을 요청한다. 여러 번 호출해도 안전하다."""
        if self._event.is_set():
            return
        self._reason = reason
        self._event.set()
        logger.warning("[%s] 중단 요청 수신: %s", self.name, reason)
        for cb in list(self._callbacks):
            try:
                cb(reason)
            except Exception:
                logger.exception("[%s] 중단 콜백 실패", self.name)

    def on_stop(self, callback: Callable[[str], None]) -> None:
        """중단 시 호출할 콜백을 등록한다.

        블로킹 클라이언트를 끊는 용도로 쓴다 (예: `client.disconnect`).
        콜백은 시그널 핸들러 문맥에서 실행될 수 있으므로 짧아야 한다.
        """
        self._callbacks.append(callback)

    # ── 대기 / 체크포인트 ────────────────────────────────────────────────
    def sleep(self, seconds: float) -> bool:
        """`time.sleep` 대체. 중단 신호가 오면 즉시 깨어난다.

        Returns:
            True  — 요청한 시간을 다 잤다 (계속 진행해도 좋다)
            False — 중단 신호로 일찍 깨어났다
        """
        if seconds <= 0:
            return not self._event.is_set()
        interrupted = self._event.wait(timeout=seconds)
        return not interrupted

    def wait(self, timeout: float | None = None) -> bool:
        """중단 신호를 기다린다.

        Returns:
            True — 중단이 요청됨 / False — 타임아웃
        """
        return self._event.wait(timeout=timeout)

    def checkpoint(self) -> None:
        """루프 안에서 호출한다. 중단 중이면 `GracefulExit` 을 던진다.

        긴 루프의 반복 경계마다 넣어두면, 진행 중인 항목은 끝내고
        다음 항목으로 넘어가기 전에 깔끔하게 빠져나간다.
        """
        if self._event.is_set():
            raise GracefulExit(self._reason or "stop requested")

    def __enter__(self) -> ShutdownContext:
        self.install()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        self.uninstall()
        return False


def exit_code_for(exc: BaseException) -> ExitCode:
    """예외로부터 적절한 종료 코드를 고른다."""
    from src.core.errors import ConfigError, TaskLoadError

    if isinstance(exc, (ConfigError, TaskLoadError)):
        return ExitCode.CONFIG_ERROR
    if isinstance(exc, KeyboardInterrupt):
        return ExitCode.INTERRUPTED
    if isinstance(exc, GracefulExit):
        return ExitCode.OK
    return ExitCode.RUNTIME_ERROR
