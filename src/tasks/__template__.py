"""
태스크 템플릿

새 비즈니스 로직을 만들 때 이 파일을 복사해서 시작하세요.

    cp src/tasks/__template__.py src/tasks/my_task.py

그리고 `config/config.yaml` 의 `active_tasks` 에 등록하면 끝입니다
(`main.py` 는 건드리지 않습니다).

    active_tasks:
      - name: my_task
        module: src.tasks.my_task
        class: MyTask
        enabled: true
        options:
          interval: 30

**항목 리스트를 처리하는 배치 작업이라면** 이 템플릿 대신
`src/tasks/batch_task.py` 의 `BatchTask` 를 상속하세요.
체크포인트·재개·실패 원장·재시도·진행률이 이미 들어 있습니다.

주의: 이 파일 자체를 임포트하거나 실행하지 마세요.
"""

from __future__ import annotations

from src.tasks.base_task import BaseTask


class TemplateTask(BaseTask):
    """태스크 클래스 템플릿.

    `BaseTask` 를 상속하면 다음이 준비됩니다:
        self.logger       — 로거 (logging.getLogger 직접 호출 금지)
        self.config       — 전체 설정 (읽기 전용)
        self.options      — 이 태스크 전용 설정 (`self.option("key", 기본값)`)
        self.shared_data  — 프로세스 간 공유 저장소 (선택)
        self.stop         — 중단 신호 (`self.stopping`, `self.sleep()`)
        self.health       — 진행 상태 보고 (`beat`, `progress`, `note`)
    """

    # ──────────────────────────────────────────────────────────────────
    # 1) 초기화 — 1회만 실행됩니다
    # ──────────────────────────────────────────────────────────────────
    def setup(self) -> None:
        """DB 연결, API 로그인, 파일 열기 등을 여기서 합니다.

        여기서 난 예외는 태스크 실패로 처리되고, 프로세스는 0이 아닌
        종료 코드로 끝납니다 (cron/systemd 가 실패를 감지할 수 있습니다).
        """
        self.interval = float(self.option("interval", 10))
        # self.client = SomeClient(**self.config.get("api", {}))

    # ──────────────────────────────────────────────────────────────────
    # 2) 본체 — 반드시 구현합니다
    # ──────────────────────────────────────────────────────────────────
    def task_start(self) -> None:
        """태스크 메인 로직. 프레임워크가 호출합니다.

        `run()` 은 절대 오버라이드하지 마세요.
        """
        while not self.stopping:
            try:
                self._do_work()
            except Exception:
                # 한 회차가 실패해도 다음 주기에 재시도하도록 여기서 잡습니다.
                # (중단 신호는 GracefulExit — BaseException 이라 여기 안 걸립니다.)
                self.logger.exception("작업 실행 중 예외 발생")
                self.health.note(last_error="작업 실패")

            # time.sleep 대신 self.sleep 을 씁니다.
            # 종료 요청이 오면 남은 시간을 기다리지 않고 즉시 깨어납니다.
            if not self.sleep(self.interval):
                break

    def _do_work(self) -> None:
        """실제 비즈니스 로직."""
        self.logger.debug("작업 실행")

        # 진행 상태 보고 (선택).
        # beat()/progress() 를 호출하는 태스크만 "응답 없음" 감지 대상이 됩니다.
        # runtime.stale_after_sec 를 켜두면 멈춘 워커가 자동 재시작됩니다.
        self.health.beat()

        # 긴 루프 안에서는 중단 지점을 명시할 수 있습니다.
        # for item in items:
        #     self.stop.checkpoint()   # 중단 중이면 여기서 빠져나감
        #     process(item)

    # ──────────────────────────────────────────────────────────────────
    # 3) 정리 — 성공/실패/중단 어느 경우에도 호출됩니다
    # ──────────────────────────────────────────────────────────────────
    def teardown(self) -> None:
        """연결 종료, 임시 파일 삭제 등."""
        # if hasattr(self, "client"):
        #     self.client.close()

    # ──────────────────────────────────────────────────────────────────
    # 4) 선택 훅
    # ──────────────────────────────────────────────────────────────────
    def on_error(self, exc: BaseException) -> None:
        """태스크가 예외로 끝났을 때 (알림 전송 등)."""

    @classmethod
    def add_arguments(cls, parser) -> None:
        """이 태스크 전용 CLI 인자를 선언합니다 (선택).

        코어는 도메인을 모르므로 도메인 인자는 태스크가 직접 선언합니다.

            parser.add_argument("--region", action="append")

        실행:
            python -m src.cli once --task my_task --region 서울
        조회:
            regions = self.option("region") or []
        """
