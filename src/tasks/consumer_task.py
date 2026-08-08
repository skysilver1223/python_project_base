"""
컨슈머 태스크 — 큐·스트림에서 메시지를 받아 처리

이벤트 기반 백엔드의 표준형입니다. 한 메서드만 구현하면 됩니다.

    def handle(self, message) -> None: ...

**프레임워크가 제공하는 것**

| 기능 | 설명 |
|---|---|
| ack / nack | 처리 성공에만 ack. 실패하면 되돌려 재처리 |
| 재시도 상한 | `max_attempts` 초과 시 DLQ 로 이동 |
| DLQ | 회복 불가 메시지를 격리해 큐를 막지 않게 한다 |
| 백프레셔 | `prefetch` 로 한 번에 받는 양을 제한 |
| 유휴 처리 | 메시지가 없으면 `idle_sleep` 만큼 쉬어 CPU 를 태우지 않는다 |
| 종료 조건 | `drain`(큐가 비면 종료) / `max_messages` / `max_runtime_sec` |
| 협조적 중단 | 처리 중인 메시지를 끝내고 종료. 받은 채 안 끝낸 것은 반납 |
| 진행 보고 | 처리량·in-flight·DLQ 크기를 health 로 |

**자동 ack 를 쓰지 않는 이유**

받자마자 ack 하면 처리에 실패한 메시지가 사라집니다. 컨슈머가 죽으면
그 순간 in-flight 였던 메시지도 사라집니다. 처리에 **성공한 뒤에만**
ack 해야 최소 1회 전달(at-least-once)이 보장됩니다.

그 대가로 **중복 처리가 발생할 수 있습니다** — `handle()` 은 멱등해야 합니다.

**메시지 소스**

기본은 내장 SQLite 큐라 **추가 인프라 없이 동작**합니다.
외부 브로커는 `src.clients.base.QueueLike` 를 구현해 주입합니다.

사용법:
    from src.tasks.consumer_task import ConsumerTask

    class EventConsumer(ConsumerTask):
        def handle(self, message):
            payload = message.payload
            if payload["kind"] == "unknown":
                raise PermanentFailure("처리할 수 없는 종류")   # DLQ 로
            self.process(payload)

설정:
    active_tasks:
      - name: events
        module: src.tasks.event_consumer
        class: EventConsumer
        mode: consumer
        replicas: 4
        options:
          source: ./state/events.db     # 내장 큐 경로
          prefetch: 1
          max_attempts: 3
          idle_sleep: 1.0
          dlq: ./state/events.dlq.db
          # drain: true       # 큐가 비면 종료 (oneshot 에서는 기본값 true)

**상주 소비 vs 1회 소비**

    mode: consumer   큐가 비어도 기다린다 (상시 대기)
    mode: oneshot    큐를 비우고 종료한다 (cron 으로 주기 소비)
"""

from __future__ import annotations

import logging
import time
from pathlib import Path
from typing import Any

from src.core.errors import FatalError, GracefulExit, PermanentFailure
from src.core.lifecycle import ExitCode
from src.parallel.workqueue import WorkItem, WorkQueue
from src.runtime.metrics import RunMetrics
from src.runtime.retry import retry_call
from src.tasks.base_task import BaseTask

logger = logging.getLogger(__name__)


class ConsumerTask(BaseTask):
    """큐에서 메시지를 받아 처리하는 태스크."""

    # ──────────────────────────────────────────────────────────────────
    # 구현 지점
    # ──────────────────────────────────────────────────────────────────

    def handle(self, message: WorkItem) -> Any:
        """메시지 하나를 처리한다. **반드시 구현.**

        **멱등해야 합니다.** at-least-once 전달이므로 같은 메시지가
        두 번 올 수 있습니다 (컨슈머가 ack 직전에 죽은 경우 등).

        - `RetryableError` → 되돌려 재시도
        - `PermanentFailure` → 즉시 DLQ
        - `FatalError` → 컨슈머 중단
        """
        raise NotImplementedError("handle() 을 구현하세요.")

    def make_source(self) -> Any:
        """메시지 소스를 만든다.

        기본은 내장 SQLite 큐입니다. 외부 브로커를 쓰려면 오버라이드해서
        `QueueLike` 구현을 돌려주세요.
        """
        source = self.option("source")
        if not source:
            raise FatalError(
                f"컨슈머 '{self.name}' 에 source 가 없습니다. "
                f"options.source 에 큐 경로를 지정하거나 make_source() 를 구현하세요."
            )
        return WorkQueue(
            source,
            lease_sec=float(self.option("lease_sec", 300)),
            max_attempts=int(self.option("max_attempts", 3)),
        )

    def on_dead_letter(self, message: WorkItem, reason: str) -> None:
        """메시지가 DLQ 로 갈 때 호출된다 (알림 등)."""

    # ──────────────────────────────────────────────────────────────────
    # 프레임워크
    # ──────────────────────────────────────────────────────────────────

    def _pre_setup(self) -> None:
        self.prefetch = max(1, int(self.option("prefetch", 1)))
        self.idle_sleep = float(self.option("idle_sleep", 1.0))
        self.max_attempts = int(self.option("max_attempts", 3))
        self.retry_attempts = max(1, int(self.option("retry_attempts", 1)))
        self.retry_base_delay = float(self.option("retry_base_delay", 1.0))
        self.max_messages = int(self.option("max_messages", 0))  # 0 = 무제한
        self.max_runtime_sec = float(self.option("max_runtime_sec", 0))

        # drain: 큐가 비면 종료한다.
        # 상주 컨슈머(daemon/consumer 모드)는 비어도 기다려야 하지만,
        # 1회 실행(oneshot)에서는 비었는데 계속 기다리면 영원히 끝나지 않는다.
        # 그래서 oneshot 일 때는 기본값을 true 로 둔다.
        # self.config 의 runtime.mode 가 아니라 **실효 모드**를 봐야 한다
        # (`cli once` 는 설정과 무관하게 oneshot 으로 돈다).
        self.drain = bool(self.option("drain", self.run_mode == "oneshot"))
        # 생산자가 잠깐 느릴 수 있으므로, 연속으로 이만큼 비어야 종료한다.
        self.drain_idle_rounds = max(1, int(self.option("drain_idle_rounds", 2)))

        self.source: Any = None
        self.dlq: WorkQueue | None = None
        self.metrics = RunMetrics(self._base_name(), output_dir=Path(self._state_dir()) / "metrics")
        self._inflight: list[WorkItem] = []
        self._fatal: BaseException | None = None

    def _base_name(self) -> str:
        return self.name.split("#", 1)[0]

    def _state_dir(self) -> str:
        from src.core.config import dig

        return str(dig(self.config, "paths.state", "./state"))

    def setup(self) -> None:
        """소스와 DLQ 를 연다. 서브클래스가 오버라이드하면 super() 를 부르세요."""
        self.source = self.make_source()
        dlq_path = self.option("dlq")
        if dlq_path:
            self.dlq = WorkQueue(dlq_path, lease_sec=86400, max_attempts=1)
        self.logger.info(
            "컨슈머 준비 (prefetch=%d, max_attempts=%d, DLQ=%s)",
            self.prefetch,
            self.max_attempts,
            "사용" if self.dlq else "미사용",
        )

    def task_start(self) -> None:
        """소비 루프. 오버라이드하지 마세요."""
        started = time.monotonic()
        consumed = 0
        idle_rounds = 0

        while not self.stopping:
            if self._reached_limit(consumed, started):
                break

            messages = self._receive()
            if not messages:
                idle_rounds += 1
                self.health.beat()
                if self.drain and idle_rounds >= self.drain_idle_rounds:
                    self.logger.info("큐가 비어 종료합니다 (drain 모드, 처리 %d건).", consumed)
                    break
                # 메시지가 없을 때 바쁘게 돌면 CPU 만 태운다.
                if not self.sleep(self.idle_sleep):
                    break
                continue

            idle_rounds = 0
            for message in messages:
                if self.stopping:
                    # 아직 손대지 않은 메시지는 반납해 다른 컨슈머가 처리하게 한다.
                    self._release(message)
                    continue
                self._handle_one(message)
                consumed += 1
                if self._fatal is not None:
                    break

            self.health.progress(done=consumed, stage="consuming")
            if self._fatal is not None:
                break

        self._drain()
        self.metrics.set(consumed=consumed, idle_rounds=idle_rounds)
        self.metrics.finish()

        if self._fatal is not None:
            raise self._fatal

        # drain(1회 소비)에서 실패가 있었다면 종료 코드로 알린다.
        # 상주 컨슈머는 실패가 있어도 계속 도는 것이 정상이므로 해당 없음.
        if self.drain and self.metrics.failed:
            if self.metrics.succeeded == 0:
                raise RuntimeError(
                    f"처리한 메시지가 모두 실패했습니다 ({self.metrics.failed}건). "
                    f"DLQ 와 로그를 확인하세요."
                )
            self._exit_code = int(ExitCode.PARTIAL_FAILURE)

    # ── 수신 / 처리 ──────────────────────────────────────────────────
    def _receive(self) -> list[WorkItem]:
        """메시지를 최대 `prefetch` 개 받는다."""
        try:
            if hasattr(self.source, "claim_batch"):
                messages = self.source.claim_batch(self.prefetch, owner=self.name)
            elif hasattr(self.source, "receive"):
                messages = self.source.receive(max_messages=self.prefetch, timeout=self.idle_sleep)
            else:
                raise FatalError(
                    "메시지 소스에 claim_batch() 도 receive() 도 없습니다. QueueLike 를 구현하세요."
                )
        except FatalError:
            raise
        except Exception:
            self.logger.exception("메시지 수신 실패")
            self.metrics.failure("receive_error")
            return []

        self._inflight.extend(messages)
        return messages

    def _handle_one(self, message: WorkItem) -> None:
        """메시지 하나를 처리하고 ack/nack 한다."""
        try:
            if self.retry_attempts > 1:
                retry_call(
                    self.handle,
                    message,
                    attempts=self.retry_attempts,
                    base_delay=self.retry_base_delay,
                    sleep=self.stop.sleep,
                    on_retry=lambda *_: self.metrics.retry(),
                )
            else:
                self.handle(message)
        except GracefulExit:
            self._release(message)
            raise
        except FatalError as e:
            self._fatal = e
            self._release(message)
            self.logger.error("치명적 오류로 컨슈머를 중단합니다: %s", e)
            self.stop.request_stop(f"치명적 오류: {e}")
        except PermanentFailure as e:
            self._dead_letter(message, str(e))
        except BaseException as e:  # noqa: BLE001 — 메시지 하나가 컨슈머를 죽이면 안 된다
            self._nack(message, e)
        else:
            self._ack(message)

    # ── ack / nack / DLQ ────────────────────────────────────────────
    def _ack(self, message: WorkItem) -> None:
        self._forget(message)
        try:
            if hasattr(self.source, "complete"):
                self.source.complete(message)
            elif hasattr(self.source, "ack"):
                self.source.ack(message)
        except Exception:
            # ack 실패는 중복 처리로 이어진다(치명적이지 않음). handle 이 멱등이어야 하는 이유.
            self.logger.exception("ack 실패 — 메시지가 재전달될 수 있습니다: %s", message.key)
        self.metrics.success()

    def _nack(self, message: WorkItem, exc: BaseException) -> None:
        """실패를 되돌린다. 시도 상한을 넘으면 DLQ 로 보낸다."""
        self._forget(message)
        reason = f"{type(exc).__name__}: {exc}"
        attempts = getattr(message, "attempts", 1)

        if attempts >= self.max_attempts:
            self._dead_letter(message, reason, already_forgotten=True)
            return

        try:
            if hasattr(self.source, "fail"):
                self.source.fail(message, reason=reason)
            elif hasattr(self.source, "nack"):
                self.source.nack(message, requeue=True)
        except Exception:
            self.logger.exception("nack 실패: %s", message.key)

        self.logger.warning(
            "메시지 %s 처리 실패 (%d/%d): %s", message.key, attempts, self.max_attempts, reason
        )
        self.metrics.failure(type(exc).__name__)
        self.health.note(last_error=reason[:200])

    def _dead_letter(self, message: WorkItem, reason: str, already_forgotten: bool = False) -> None:
        """회복 불가 메시지를 DLQ 로 격리한다.

        격리하지 않으면 그 메시지가 계속 돌아와 큐를 막고, 정상 메시지의
        처리를 방해합니다.
        """
        if not already_forgotten:
            self._forget(message)

        if self.dlq is not None:
            try:
                self.dlq.enqueue(
                    message.key,
                    {
                        "payload": message.payload,
                        "reason": reason[:500],
                        "attempts": getattr(message, "attempts", 1),
                        "at": time.time(),
                    },
                )
            except Exception:
                self.logger.exception("DLQ 적재 실패: %s", message.key)

        try:
            if hasattr(self.source, "fail"):
                self.source.fail(message, reason=reason, permanent=True)
            elif hasattr(self.source, "nack"):
                self.source.nack(message, requeue=False)
        except Exception:
            self.logger.exception("DLQ 이동 중 소스 정리 실패: %s", message.key)

        self.logger.error("메시지 %s 을(를) DLQ 로 보냅니다: %s", message.key, reason[:160])
        self.metrics.failure("dead_letter")
        try:
            self.on_dead_letter(message, reason)
        except Exception:
            self.logger.exception("on_dead_letter 훅 실패")

    def _release(self, message: WorkItem) -> None:
        """처리하지 않고 반납한다 (중단 시)."""
        self._forget(message)
        try:
            if hasattr(self.source, "release"):
                self.source.release(message)
            elif hasattr(self.source, "nack"):
                self.source.nack(message, requeue=True)
        except Exception:
            self.logger.debug("메시지 반납 실패: %s", message.key, exc_info=True)

    def _forget(self, message: WorkItem) -> None:
        try:
            self._inflight.remove(message)
        except ValueError:
            pass

    def _drain(self) -> None:
        """중단 시 아직 처리하지 않은 메시지를 전부 반납한다."""
        if not self._inflight:
            return
        self.logger.info("미처리 메시지 %d건을 반납합니다.", len(self._inflight))
        for message in list(self._inflight):
            self._release(message)

    # ── 종료 조건 ────────────────────────────────────────────────────
    def _reached_limit(self, consumed: int, started: float) -> bool:
        """실행 상한에 도달했는가 (cron 으로 주기 소비할 때 유용)."""
        if self.max_messages and consumed >= self.max_messages:
            self.logger.info("최대 처리 건수 %d 에 도달해 종료합니다.", self.max_messages)
            return True
        if self.max_runtime_sec and (time.monotonic() - started) >= self.max_runtime_sec:
            self.logger.info("최대 실행 시간 %.0f초에 도달해 종료합니다.", self.max_runtime_sec)
            return True
        return False

    def run(self) -> int:
        """부분 실패를 종료 코드에 반영한다 (drain 실행에 한함)."""
        self._exit_code = int(ExitCode.OK)
        code = super().run()
        if code == int(ExitCode.OK) and getattr(self, "_exit_code", 0):
            return self._exit_code
        return code

    def teardown(self) -> None:
        self._drain()
        for resource in (self.source, self.dlq):
            if resource is not None and hasattr(resource, "close"):
                try:
                    resource.close()
                except Exception:
                    self.logger.debug("자원 정리 실패: %r", resource, exc_info=True)
