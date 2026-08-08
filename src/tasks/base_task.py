"""
태스크 기본 추상 클래스

모든 워커 태스크는 이 클래스를 상속하고 `task_start()` 를 구현합니다.

**생명주기**

    run()                       ← 프레임워크가 호출 (직접 호출 금지)
      ├─ 중단 신호 핸들러 설치     self.stop
      ├─ 로깅 초기화              self.logger
      ├─ health 리포터 준비        self.health
      ├─ setup()                 ← 1회 초기화 (DB 연결, 로그인 등)
      ├─ task_start()            ← 실제 로직 (구현 필수)
      ├─ on_error(exc)           ← 실패 시 (선택)
      └─ teardown()              ← 정리 (예외가 나도 반드시 호출)

**중단 신호**

`self.stop` 은 SIGTERM/SIGINT 를 협조적 중단으로 바꿉니다.
`time.sleep()` 대신 `self.stop.sleep()` 을 쓰면 종료 요청 시 즉시 깨어납니다.

    while not self.stop.stopping:
        self.do_work()
        self.stop.sleep(60)

**진행 상태**

`self.health.beat()` 을 주기적으로 호출하면 슈퍼바이저가 응답 없는 워커를
감지해 재시작할 수 있습니다. 호출하지 않는 태스크는 stale 판정 대상이 아닙니다.

사용법:
    from src.tasks.base_task import BaseTask

    class MyTask(BaseTask):
        def setup(self):
            self.client = SomeClient(**self.config.get("api", {}))

        def task_start(self):
            while not self.stop.stopping:
                self.health.beat()
                self.client.poll()
                self.stop.sleep(self.option("interval", 10))

        def teardown(self):
            self.client.close()
"""

from __future__ import annotations

import logging
import multiprocessing
import os
import sys
from abc import ABC, abstractmethod
from collections.abc import Mapping
from typing import Any

from src.core.errors import GracefulExit
from src.core.health import HealthReporter
from src.core.lifecycle import ExitCode, ShutdownContext, exit_code_for

try:
    import setproctitle
except ImportError:  # 선택적 의존성
    setproctitle = None  # type: ignore[assignment]


class BaseTask(ABC):
    """워커 태스크 추상 클래스.

    Args:
        name: 태스크(워커) 이름
        config: 설정 딕셔너리
        shared_data: SharedData 인스턴스 (선택)
        log_queue: 로그 큐 (멀티프로세스 로깅용, 선택)
        options: 이 태스크 전용 설정 (`active_tasks[].options`)
        worker_index: 워커 그룹 내 인덱스 (replicas > 1 일 때 0..N-1)
        worker_count: 워커 그룹 크기
        health_dir: health 파일 디렉토리 (None 이면 health 비활성)
        log_level: 워커 로그 레벨
        run_mode: 실효 실행 모드 (daemon/oneshot/schedule/service/consumer).
                  `config` 의 `runtime.mode` 가 아니라 **실제로 적용된** 모드다
                  (`cli once` 는 설정과 무관하게 oneshot 이다).
                  "한 번 돌고 끝나는 실행인가"를 알아야 하는 태스크가 참조한다.
    """

    def __init__(
        self,
        name: str,
        config: Mapping[str, Any],
        shared_data: Any = None,
        log_queue: Any = None,
        *,
        options: Mapping[str, Any] | None = None,
        worker_index: int = 0,
        worker_count: int = 1,
        health_dir: str | None = None,
        log_level: str = "INFO",
        run_mode: str = "daemon",
    ):
        self.name = name
        self.config = config
        self.shared_data = shared_data
        self.options: dict[str, Any] = dict(options or {})
        self.worker_index = worker_index
        self.worker_count = worker_count
        self.run_mode = run_mode

        self._log_queue = log_queue
        self._health_dir = health_dir
        self._log_level = log_level

        # run() 에서 실제 인스턴스로 교체된다. 여기서 만들지 않는 이유:
        # 이 객체는 fork 되기 전에 생성되므로, 시그널 핸들러나 파일 핸들은
        # **자식 프로세스 안에서** 준비해야 한다.
        self.logger: logging.Logger = logging.getLogger(f"task.{name}")
        self.stop: ShutdownContext = ShutdownContext(name=name, install_handlers=False)
        self.health: HealthReporter = HealthReporter(None, name, enabled=False)

    # ──────────────────────────────────────────────────────────────────
    # 프레임워크 진입점 (직접 호출하지 마세요)
    # ──────────────────────────────────────────────────────────────────

    def run(self) -> int:
        """워커 진입점. 종료 코드를 반환한다.

        `ProcessManager` 는 `run_as_process()` 를, 원샷 실행기는 이 메서드를
        직접 호출합니다.
        """
        self._bootstrap()
        code = ExitCode.OK
        try:
            self.logger.info("태스크 시작 (PID: %s)", os.getpid())
            # 프레임워크 초기화를 setup() 보다 먼저 한다.
            # 서브클래스의 setup() 이 프레임워크가 준비한 속성
            # (BatchTask 의 self.concurrency 등)을 읽을 수 있어야 하기 때문이다.
            self._pre_setup()
            self.setup()
            self.task_start()
            self.logger.info("태스크 정상 완료")
        except GracefulExit as e:
            self.logger.info("중단 요청으로 종료합니다 (%s)", e or self.stop.reason)
        except KeyboardInterrupt:
            self.logger.info("인터럽트 수신")
            code = ExitCode.INTERRUPTED
        except BaseException as e:  # noqa: BLE001 — 종료 코드를 정하기 위해 모두 잡는다
            code = exit_code_for(e)
            self.logger.exception("태스크 실행 중 예외 발생")
            self.health.note(last_error=f"{type(e).__name__}: {e}")
            try:
                self.on_error(e)
            except Exception:
                self.logger.exception("on_error 훅에서 예외 발생")
        finally:
            try:
                self.teardown()
            except Exception:
                self.logger.exception("teardown 에서 예외 발생")
                if code == ExitCode.OK:
                    code = ExitCode.RUNTIME_ERROR
            self.health.close("stopped" if code == ExitCode.OK else f"failed(code={int(code)})")
            self.stop.uninstall()
            self.logger.info("태스크 종료 (exit=%s)", int(code))
        return int(code)

    def run_as_process(self) -> None:
        """`multiprocessing.Process` 의 target 으로 쓰는 래퍼.

        `run()` 의 종료 코드를 프로세스 종료 코드로 전달해,
        슈퍼바이저가 실패를 구분할 수 있게 합니다.
        """
        sys.exit(self.run())

    def _bootstrap(self) -> None:
        """워커 프로세스 안에서 실행 환경을 준비한다."""
        # 1) 중단 신호 핸들러 — fork 로 상속된 부모(ProcessManager)의 핸들러를 덮어쓴다.
        #    상속된 핸들러를 그대로 두면, 슈퍼바이저가 이 워커 하나만
        #    terminate() 해도 공유 이벤트가 세팅돼 애플리케이션 전체가 종료된다.
        self.stop = ShutdownContext(name=self.name, install_handlers=True)

        # 2) 로깅
        context = {"task": self.name}
        if self.worker_count > 1:
            context["worker"] = str(self.worker_index)

        from src.core.logger import ContextFilter, setup_worker_logging

        if multiprocessing.parent_process() is not None:
            # 자식(워커) 프로세스 — fork 로 복제된 핸들러를 정리하고
            # 이 프로세스의 모든 로그를 메인의 큐로 보낸다.
            if self._log_queue is not None:
                setup_worker_logging(self._log_queue, log_level=self._log_level, context=context)
        else:
            # 메인 프로세스에서 인프로세스로 실행 중(원샷 단일 태스크).
            # 루트 핸들러를 건드리면 메인의 로깅 설정이 태스크 컨텍스트로
            # 오염되므로, 이 태스크의 로거에만 컨텍스트를 붙인다.
            task_logger = logging.getLogger(f"task.{self.name}")
            if not any(isinstance(f, ContextFilter) for f in task_logger.filters):
                task_logger.addFilter(ContextFilter(context))

        self.logger = logging.getLogger(f"task.{self.name}")

        # 3) 프로세스 이름 (ps 출력 가독성)
        if setproctitle is not None:
            try:
                setproctitle.setproctitle(self.name)
            except Exception:
                pass

        # 4) health
        self.health = HealthReporter(self._health_dir, self.name)
        self.health.note(force=True, status="running")

    # ──────────────────────────────────────────────────────────────────
    # 구현 지점
    # ──────────────────────────────────────────────────────────────────

    def _pre_setup(self) -> None:
        """프레임워크 내부 초기화 훅 (서브클래스가 아니라 **기반 클래스**용).

        `setup()` 직전에 호출됩니다. `BatchTask` 처럼 기반 클래스가
        옵션을 읽어 속성을 준비해야 할 때 오버라이드합니다.
        일반 태스크는 `setup()` 을 쓰십시오.
        """

    def setup(self) -> None:
        """1회 초기화. `task_start()` 직전에 호출된다.

        DB 연결, API 로그인, 파일 핸들 열기 등을 여기서 합니다.
        여기서 발생한 예외는 태스크 실패로 처리됩니다.
        """

    @abstractmethod
    def task_start(self) -> None:
        """실제 태스크 로직. 서브클래스에서 반드시 구현한다."""

    def teardown(self) -> None:
        """정리. 성공/실패/중단 어느 경우에도 반드시 호출된다."""

    def on_error(self, exc: BaseException) -> None:
        """태스크가 예외로 끝났을 때 호출된다 (알림 전송 등)."""

    @classmethod
    def add_arguments(cls, parser: Any) -> None:
        """이 태스크 전용 CLI 인자를 선언한다 (선택).

        코어는 도메인을 모르므로, 도메인 인자는 태스크가 직접 선언합니다.
        여기서 등록한 인자는 `self.options` 로 전달됩니다.

            @classmethod
            def add_arguments(cls, parser):
                parser.add_argument("--region", action="append")
        """

    # ──────────────────────────────────────────────────────────────────
    # 헬퍼
    # ──────────────────────────────────────────────────────────────────

    def option(self, key: str, default: Any = None) -> Any:
        """태스크 전용 옵션을 조회한다.

        조회 순서: `options` (태스크 전용) → 최상위 `config` → default.
        최상위 fallback 은 기존 태스크들이 `self.config.get(...)` 로
        전역 키를 읽던 방식과의 호환을 위한 것입니다.
        """
        if key in self.options:
            return self.options[key]
        try:
            if key in self.config:
                return self.config[key]
        except TypeError:
            pass
        return default

    def sleep(self, seconds: float) -> bool:
        """heartbeat 를 남기고 중단 가능한 대기를 한다.

        Returns:
            True — 다 잤다 / False — 중단 신호로 일찍 깨어났다
        """
        self.health.beat()
        return self.stop.sleep(seconds)

    @property
    def stopping(self) -> bool:
        """중단이 요청되었는가."""
        return self.stop.stopping

    def __repr__(self) -> str:
        if self.worker_count > 1:
            return f"<{type(self).__name__} {self.name}#{self.worker_index}>"
        return f"<{type(self).__name__} {self.name}>"
