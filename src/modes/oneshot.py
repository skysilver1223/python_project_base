"""
oneshot 모드 — 1회 실행 후 종료 코드 반환

cron 배치, ETL, CI 잡처럼 **한 번 돌고 끝나는** 작업을 위한 모드입니다.
이 모드가 없으면 cron 으로 도는 백엔드 작업은 베이스를 쓸 수 없습니다.

**실행 방식 결정**

    워커 1개 & 타임아웃 없음  → 인프로세스 실행 (fork 없음, 트레이스백이 직접 보임)
    그 외                    → 워커 프로세스로 격리 실행

타임아웃이 지정되면 반드시 프로세스로 격리합니다. 파이썬은 다른 스레드에서
블로킹 호출을 끊을 수 없으므로, **프로세스를 죽이는 것만이 유일하게 확실한
타임아웃 수단**이기 때문입니다.

**종료 코드**

    0 — 모든 태스크 성공
    3 — 일부 태스크 실패 (PARTIAL_FAILURE)
    1 — 전부 실패하거나 실행 자체가 실패
"""

from __future__ import annotations

import logging
import time

from src.core.context import RunContext
from src.core.lifecycle import ExitCode
from src.core.loader import TaskSpec
from src.core.registry import hooks, register_mode

logger = logging.getLogger(__name__)

# 워커가 SIGTERM 을 받고 스스로 정리할 시간 (타임아웃 처리 시)
_TIMEOUT_GRACE_SEC = 10.0


@register_mode("oneshot")
def run(context: RunContext) -> int:
    """모든 태스크를 1회 실행하고 결과에 맞는 종료 코드를 반환한다."""
    specs = context.specs
    if not specs:
        logger.error("실행할 태스크가 없습니다.")
        return int(ExitCode.CONFIG_ERROR)

    needs_isolation = any(s.replicas > 1 or s.timeout_sec for s in specs) or len(specs) > 1

    started = time.time()
    results = _run_isolated(context, specs) if needs_isolation else _run_inline(context, specs[0])
    elapsed = time.time() - started

    return _summarize(results, elapsed)


# ──────────────────────────────────────────────────────────────────────────
# 인프로세스 실행
# ──────────────────────────────────────────────────────────────────────────


def _run_inline(context: RunContext, spec: TaskSpec) -> dict[str, int]:
    """태스크 하나를 현재 프로세스에서 실행한다.

    fork 를 하지 않으므로 예외 트레이스백이 그대로 보이고, 디버깅이 쉽습니다.
    """
    logger.info("태스크 1회 실행 (인프로세스): %s (%s)", spec.name, spec.qualified)
    task = context.make_task(spec)
    hooks.fire_before(spec.name)
    try:
        code = task.run()
    except BaseException as e:  # run() 이 삼키지 못한 것까지 방어
        logger.exception("태스크 실행기에서 예외 발생: %s", spec.name)
        hooks.fire_error(spec.name, e)
        code = int(ExitCode.RUNTIME_ERROR)
    hooks.fire_after(spec.name, code)
    return {spec.name: code}


# ──────────────────────────────────────────────────────────────────────────
# 프로세스 격리 실행
# ──────────────────────────────────────────────────────────────────────────


def _run_isolated(context: RunContext, specs: list[TaskSpec]) -> dict[str, int]:
    """태스크들을 워커 프로세스로 띄우고 모두 끝날 때까지 기다린다.

    이 모드에서는 **재시작하지 않습니다.** 원샷 작업이 실패하면 그 사실을
    종료 코드로 알려야지, 자동 재시작으로 감추면 안 됩니다.
    """
    manager = context.build_manager("oneshot")
    # 원샷에서는 자동 재시작을 끈다.
    manager._max_restart_count = 0  # noqa: SLF001 — 의도적 구성

    deadlines: dict[str, float | None] = {}
    for spec in specs:
        names = manager.add_worker_group(
            spec.name, factory=context.task_factory(spec), replicas=spec.replicas
        )
        hooks.fire_before(spec.name)
        for n in names:
            deadlines[n] = spec.timeout_sec
        logger.info(
            "태스크 등록: %s (%s%s)",
            spec.name,
            spec.qualified,
            f", 워커 {spec.replicas}개" if spec.replicas > 1 else "",
        )

    manager.start_all()
    started_at = {n: time.time() for n in manager.worker_names}
    timed_out: set = set()

    while not manager.stopping:
        if manager.all_finished():
            break
        now = time.time()
        for name, limit in deadlines.items():
            if limit is None or name in timed_out:
                continue
            worker = manager._workers.get(name)  # noqa: SLF001
            if not worker or not worker.process or not worker.process.is_alive():
                continue
            if now - started_at[name] > limit:
                timed_out.add(name)
                logger.error(
                    "태스크 '%s' 이 제한 시간 %.0f초를 초과했습니다. 중단합니다.",
                    name,
                    limit,
                )
                manager._kill_worker(worker, timeout=_TIMEOUT_GRACE_SEC)  # noqa: SLF001
        manager._write_health_check()  # noqa: SLF001
        time.sleep(0.2)

    if manager.stopping:
        logger.warning("중단 신호를 받아 원샷 실행을 종료합니다.")
        manager._graceful_shutdown()  # noqa: SLF001

    results: dict[str, int] = {}
    for name, code in manager.exit_codes().items():
        if name in timed_out or code is None:
            results[name] = int(ExitCode.RUNTIME_ERROR)
        else:
            results[name] = int(code)
    for spec in specs:
        group_codes = [
            c for n, c in results.items() if n == spec.name or n.startswith(f"{spec.name}#")
        ]
        hooks.fire_after(spec.name, max(group_codes) if group_codes else 0)
    return results


# ──────────────────────────────────────────────────────────────────────────
# 결과 집계
# ──────────────────────────────────────────────────────────────────────────


def _summarize(results: dict[str, int], elapsed: float) -> int:
    """결과를 로그로 남기고 종료 코드를 정한다.

    태스크가 돌려준 `PARTIAL_FAILURE`(3)는 **완전 실패가 아닙니다** —
    그 태스크는 일부 항목을 성공적으로 처리했습니다(`BatchTask` 등).
    이를 완전 실패로 취급하면, 단일 태스크 실행에서 부분 실패가
    "전부 실패"로 승격되어 종료 코드가 1로 잘못 나옵니다.
    """
    partial_code = int(ExitCode.PARTIAL_FAILURE)
    succeeded = [n for n, c in results.items() if c == 0]
    partial = [n for n, c in results.items() if c == partial_code]
    failed = {n: c for n, c in results.items() if c not in (0, partial_code)}

    logger.info("=" * 60)
    logger.info(
        "원샷 실행 완료 — 성공 %d / 부분 실패 %d / 실패 %d (소요 %.1f초)",
        len(succeeded),
        len(partial),
        len(failed),
        elapsed,
    )
    for name in succeeded:
        logger.info("  ✅ %s", name)
    for name in partial:
        logger.warning("  ⚠️  %s (일부 항목 실패 — 자세한 내용은 실행 요약 참조)", name)
    for name, code in failed.items():
        logger.error("  ❌ %s (exit=%s)", name, code)
    logger.info("=" * 60)

    if not partial and not failed:
        return int(ExitCode.OK)

    if not succeeded and not partial:
        # 완전히 실패한 것만 남았다 — 설정 오류면 그 코드를 그대로 전달한다.
        if set(failed.values()) == {int(ExitCode.CONFIG_ERROR)}:
            return int(ExitCode.CONFIG_ERROR)
        return int(ExitCode.RUNTIME_ERROR)

    return partial_code
