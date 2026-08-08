"""
Health Check — heartbeat 기반 워커 상태

**해결하는 문제**

기존 health check 는 `process.is_alive()` 만 기록했습니다. 그래서 무한 대기에 빠진
워커(외부 API 응답을 영원히 기다리는 등)는 **영원히 `running` 으로 보고**됐습니다.
프로세스는 살아 있으니 슈퍼바이저도 재시작하지 않습니다. 사실상 멈춘 파이프라인이
정상으로 보이는 상태가 며칠씩 이어질 수 있습니다.

이 모듈은 워커가 **직접 갱신하는 heartbeat** 를 도입합니다.
슈퍼바이저는 마지막 heartbeat 가 임계 시간을 넘으면 그 워커를 `stale` 로 판정하고
크래시와 동일하게 취급(재시작)할 수 있습니다.

**구조**

    워커 프로세스                          메인 프로세스
    HealthReporter.beat()                 HealthRegistry.collect()
      → <health_dir>/workers/<name>.json    → 워커 파일들을 읽어 집계
                                            → <health_dir>/health.json

프로세스 간 통신(Manager 프록시)이 아니라 **파일**을 쓰는 이유:
  - IPC 왕복 비용이 없다 (SharedData 는 호출당 소켓 왕복 3회)
  - fork/spawn/별도 컨테이너 어디서든 동일하게 동작한다
  - 프로세스가 죽어도 마지막 상태가 남는다 (사후 분석 가능)

사용법:
    # 워커 쪽 (BaseTask 가 self.health 로 자동 제공)
    self.health.beat()
    self.health.progress(done=120, total=980, stage="parse")
    self.health.note(last_error="ES timeout")

    # 슈퍼바이저 쪽
    registry = HealthRegistry(health_dir, stale_after=120)
    for name in registry.stale_workers():
        ...
"""

from __future__ import annotations

import logging
import os
import time
from pathlib import Path
from typing import Any

from src.utils.atomic_io import read_json_safe, write_json_atomic

logger = logging.getLogger(__name__)

# 워커별 heartbeat 파일이 놓이는 하위 디렉토리
WORKERS_SUBDIR = "workers"


def _worker_path(health_dir: str, name: str) -> Path:
    safe = "".join(c if c.isalnum() or c in "-_.#" else "_" for c in name)
    return Path(health_dir) / WORKERS_SUBDIR / f"{safe}.json"


class HealthReporter:
    """워커 프로세스가 자기 상태를 기록한다.

    쓰기는 `min_interval` 로 스로틀링됩니다. 루프마다 `beat()` 를 불러도
    실제 파일 쓰기는 그 간격으로만 일어나므로, 고빈도 루프에서도 안전합니다.

    Args:
        health_dir: health 파일 루트 디렉토리
        name: 워커 이름 (파일명이 된다)
        min_interval: 최소 쓰기 간격(초)
        enabled: False 면 모든 호출이 no-op (테스트/일회성 실행용)
    """

    def __init__(
        self,
        health_dir: str | None,
        name: str,
        min_interval: float = 5.0,
        enabled: bool = True,
    ):
        self.name = name
        self.enabled = bool(enabled and health_dir)
        self._path = _worker_path(health_dir, name) if health_dir else None
        self._min_interval = min_interval
        self._last_write = 0.0
        self._started_at = time.time()
        # 태스크가 heartbeat 를 **명시적으로** 보냈는지. stale 판정의 전제 조건이다.
        # 이 플래그가 없으면, heartbeat 를 쓰지 않는 (기존) 태스크가 기동 직후
        # 남긴 초기 기록만 보고 stale 로 오판해 재시작 루프에 빠진다.
        self._explicit = False
        self._state: dict[str, Any] = {
            "name": name,
            "pid": os.getpid(),
            "started_at": self._started_at,
            "done": 0,
            "total": None,
            "stage": None,
        }

    # ── 워커가 호출하는 API ──────────────────────────────────────────────
    def beat(self, force: bool = False) -> None:
        """살아 있음을 알린다. 루프마다 불러도 된다 (스로틀링됨).

        이 메서드를 한 번이라도 호출한 태스크만 stale 판정 대상이 됩니다.
        """
        self._explicit = True
        self._flush(force=force)

    def progress(
        self,
        done: int | None = None,
        total: int | None = None,
        stage: str | None = None,
        force: bool = False,
    ) -> None:
        """진행률을 갱신한다."""
        if done is not None:
            self._state["done"] = done
        if total is not None:
            self._state["total"] = total
        if stage is not None:
            self._state["stage"] = stage
        self._explicit = True
        self._flush(force=force)

    def increment(self, n: int = 1, force: bool = False) -> None:
        """처리 건수를 n 만큼 증가시킨다."""
        self._state["done"] = int(self._state.get("done") or 0) + n
        self._explicit = True
        self._flush(force=force)

    def note(self, force: bool = False, **fields: Any) -> None:
        """임의 필드를 기록한다 (예: `note(last_error="timeout")`)."""
        self._state.update(fields)
        self._flush(force=force)

    def close(self, status: str = "stopped") -> None:
        """워커 종료 시 마지막 상태를 남긴다."""
        self._state["status"] = status
        self._flush(force=True)

    # ── 내부 ────────────────────────────────────────────────────────────
    def _flush(self, force: bool = False) -> None:
        if not self.enabled or self._path is None:
            return
        now = time.time()
        if not force and (now - self._last_write) < self._min_interval:
            return
        self._last_write = now

        payload = dict(self._state)
        payload["last_beat_at"] = now
        payload["uptime_sec"] = round(now - self._started_at, 1)
        payload["heartbeat"] = self._explicit
        payload.setdefault("status", "running")
        try:
            write_json_atomic(self._path, payload)
        except Exception:
            # health 기록 실패가 작업을 막아서는 안 된다.
            logger.debug("health 기록 실패: %s", self._path, exc_info=True)


class HealthRegistry:
    """슈퍼바이저가 워커 heartbeat 를 모아 판정한다.

    Args:
        health_dir: health 파일 루트 (None 이면 비활성)
        stale_after: 마지막 heartbeat 이후 이 시간(초)을 넘으면 stale 로 본다.
                     0 이하면 stale 판정을 하지 않는다.
    """

    def __init__(self, health_dir: str | None, stale_after: float = 0.0):
        self.health_dir = health_dir
        self.stale_after = stale_after
        self.enabled = bool(health_dir)

    def read_worker(self, name: str) -> dict[str, Any] | None:
        """워커 하나의 마지막 보고를 읽는다."""
        if not self.enabled:
            return None
        return read_json_safe(_worker_path(self.health_dir, name), default=None)

    def is_stale(self, name: str, grace: float = 0.0) -> bool:
        """워커가 stale 인지 판정한다.

        Args:
            name: 워커 이름
            grace: 추가 유예 시간(초). 방금 재시작한 워커에 준다.

        Returns:
            True — 마지막 heartbeat 가 stale_after + grace 를 넘었다.
            보고 파일이 없거나, 태스크가 heartbeat 를 한 번도 보내지 않았으면
            판정하지 않는다(False). heartbeat 를 쓰지 않는 태스크를 stale 로
            오판해 재시작 루프에 빠지는 것을 막기 위한 옵트인 규약이다.
        """
        if not self.enabled or self.stale_after <= 0:
            return False
        rec = self.read_worker(name)
        if not rec:
            return False
        if not rec.get("heartbeat"):
            # 이 태스크는 heartbeat 를 보내지 않는다 → 응답성을 판정할 근거가 없다.
            return False
        if rec.get("status") not in (None, "running"):
            # 이미 정상 종료를 보고한 워커는 stale 이 아니다.
            return False
        last = rec.get("last_beat_at")
        if not isinstance(last, (int, float)):
            return False
        return (time.time() - last) > (self.stale_after + grace)

    def stale_workers(self, names: list[str]) -> list[str]:
        """stale 로 판정된 워커 이름 목록."""
        return [n for n in names if self.is_stale(n)]

    def forget(self, name: str) -> None:
        """워커 보고 파일을 지운다 (재시작 직후 오판 방지)."""
        if not self.enabled:
            return
        try:
            _worker_path(self.health_dir, name).unlink()
        except FileNotFoundError:
            pass
        except OSError:
            logger.debug("health 파일 삭제 실패: %s", name, exc_info=True)

    def snapshot(self, names: list[str]) -> dict[str, Any]:
        """워커별 마지막 보고를 모은 딕셔너리."""
        out: dict[str, Any] = {}
        for n in names:
            rec = self.read_worker(n)
            if rec is None:
                continue
            last = rec.get("last_beat_at")
            if isinstance(last, (int, float)):
                rec = dict(rec)
                rec["beat_age_sec"] = round(time.time() - last, 1)
                rec["stale"] = self.is_stale(n)
            out[n] = rec
        return out

    def write_summary(self, data: dict[str, Any]) -> None:
        """집계 결과를 `<health_dir>/health.json` 에 기록한다."""
        if not self.enabled:
            return
        try:
            write_json_atomic(Path(self.health_dir) / "health.json", data)
        except Exception:
            logger.debug("health 요약 기록 실패", exc_info=True)

    def read_summary(self) -> dict[str, Any] | None:
        """`status` 명령 등에서 쓰는 집계 결과 조회."""
        if not self.enabled:
            return None
        return read_json_safe(Path(self.health_dir) / "health.json", default=None)


#: health 판정 결과
HEALTH_OK = "healthy"
HEALTH_DEGRADED = "degraded"
HEALTH_UNHEALTHY = "unhealthy"
HEALTH_UNKNOWN = "unknown"


def evaluate(
    summary: dict[str, Any] | None,
    *,
    max_age_sec: float = 60.0,
    now: float | None = None,
) -> tuple[str, str]:
    """집계 결과로 전체 건강 상태를 판정한다.

    컨테이너 healthcheck 가 쓰는 판정입니다. 무엇을 "아픔"으로 볼지가
    곧 오케스트레이터의 재시작 정책이 되므로 기준이 분명해야 합니다.

    | 상태 | 판정 근거 |
    |---|---|
    | `unknown` | 요약 파일이 없다 (아직 기동 중이거나 health 미사용) |
    | `unhealthy` | 요약이 오래됐다(메인이 멈춤) / 재시작을 포기한 워커가 있다 |
    | `degraded` | 응답 없는(stale) 워커나 재시작 중인 워커가 있다 |
    | `healthy` | 그 외 |

    Returns:
        `(상태, 사람이 읽을 사유)`
    """
    if not summary:
        return HEALTH_UNKNOWN, "상태 파일이 아직 없습니다"

    current = time.time() if now is None else now

    # 1) 메인 프로세스가 요약을 갱신하고 있는가.
    #    워커가 다 멀쩡해도 슈퍼바이저가 멈췄으면 아픈 것이다.
    written = summary.get("written_at")
    if isinstance(written, (int, float)):
        age = current - written
        if age > max_age_sec:
            return (
                HEALTH_UNHEALTHY,
                f"상태 갱신이 {age:.0f}초째 없습니다 (슈퍼바이저 멈춤 의심)",
            )

    workers = summary.get("workers") or {}
    if not workers:
        return HEALTH_UNHEALTHY, "등록된 워커가 없습니다"

    gave_up = [n for n, w in workers.items() if w.get("status") == "gave_up"]
    if gave_up:
        return HEALTH_UNHEALTHY, f"재시작을 포기한 워커: {', '.join(gave_up)}"

    stale = [n for n, w in workers.items() if w.get("stale")]
    if stale:
        return HEALTH_DEGRADED, f"응답 없는 워커: {', '.join(stale)}"

    restarting = [n for n, w in workers.items() if w.get("status") == "restarting"]
    if restarting:
        return HEALTH_DEGRADED, f"재시작 중인 워커: {', '.join(restarting)}"

    running = [n for n, w in workers.items() if w.get("status") == "running"]
    completed = [n for n, w in workers.items() if w.get("status") == "completed"]
    if not running and not completed:
        broken = ", ".join(f"{n}={w.get('status')}" for n, w in workers.items())
        return HEALTH_UNHEALTHY, f"동작 중인 워커가 없습니다 ({broken})"

    return HEALTH_OK, f"워커 {len(running)}개 정상" + (
        f", {len(completed)}개 완료" if completed else ""
    )


def format_summary(summary: dict[str, Any] | None) -> str:
    """사람이 읽을 수 있는 상태 요약 문자열을 만든다 (CLI status 용)."""
    if not summary:
        return "상태 정보 없음 (실행 중이 아니거나 health 파일이 아직 없습니다)"

    lines = [
        f"프로젝트 : {summary.get('project', '-')}",
        f"메인 PID : {summary.get('main_pid', '-')}",
        f"모드     : {summary.get('mode', '-')}",
        f"기록 시각 : {summary.get('timestamp', '-')}",
        "",
        f"{'워커':<24} {'상태':<12} {'PID':>8} {'가동(초)':>10} {'재시작':>7}  진행",
        "-" * 88,
    ]
    workers = summary.get("workers") or {}
    if not workers:
        lines.append("(등록된 워커 없음)")
    for name, w in workers.items():
        done = w.get("done")
        total = w.get("total")
        if done is None:
            progress = "-"
        elif total:
            pct = (done / total * 100) if total else 0
            progress = f"{done}/{total} ({pct:.0f}%)"
        else:
            progress = str(done)
        stage = w.get("stage")
        if stage:
            progress += f" [{stage}]"
        lines.append(
            f"{name:<24} {str(w.get('status', '-')):<12} "
            f"{str(w.get('pid', '-')):>8} {str(w.get('uptime_sec', '-')):>10} "
            f"{str(w.get('restart_count', 0)):>7}  {progress}"
        )
        if w.get("stale"):
            lines.append(f"{'':<24} ⚠️  heartbeat {w.get('beat_age_sec')}초 경과 — 응답 없음 의심")
        if w.get("last_error"):
            lines.append(f"{'':<24} 최근 오류: {w['last_error']}")
    return "\n".join(lines)
