"""
동시 처리 — 항목별 재시도·타임아웃·진행률이 있는 map

"N개 항목을 워커 M개로 처리한다"는 배치 백엔드의 기본 패턴입니다.
이게 없으면 프로젝트마다 `ThreadPoolExecutor` + 큐 + 결과 수집 + 예외 처리
배관을 매번 다시 만듭니다.

**타임아웃에 대한 정직한 설명**

스레드 기반이므로 `per_item_timeout` 은 **결과를 기다리는 것을 포기하는 것**이지
실행 중인 함수를 실제로 중단시키지 못합니다 (파이썬은 다른 스레드의 블로킹
호출을 끊을 수 없습니다). 진짜 중단이 필요하면 프로세스 격리가 필요합니다.
그래서 타임아웃된 항목은 `timed_out` 으로 보고하되, 남은 스레드가 계속
돌 수 있다는 점을 알려줍니다. I/O 라이브러리 자체의 타임아웃을 함께 거는 것이
가장 확실합니다.

사용법:
    from src.runtime.pool import map_concurrent

    result = map_concurrent(
        fetch_one,
        urls,
        workers=8,
        retry_attempts=3,
        on_progress=lambda done, total: task.health.progress(done, total),
        stop=task.stop,
    )
    print(result.succeeded, result.failed)
    for item, error in result.errors.items():
        ...
"""

from __future__ import annotations

import concurrent.futures
import logging
import threading
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import (
    Any,
    TypeVar,
)

from src.core.errors import GracefulExit, PermanentFailure, RetryableError
from src.runtime.retry import RetryExhausted, retry_call

logger = logging.getLogger(__name__)

T = TypeVar("T")
R = TypeVar("R")


@dataclass
class MapResult:
    """`map_concurrent` 의 결과."""

    results: dict[Any, Any] = field(default_factory=dict)
    errors: dict[Any, BaseException] = field(default_factory=dict)
    timed_out: list[Any] = field(default_factory=list)
    skipped: list[Any] = field(default_factory=list)
    duration: float = 0.0
    stopped_early: bool = False

    @property
    def succeeded(self) -> int:
        return len(self.results)

    @property
    def failed(self) -> int:
        return len(self.errors)

    @property
    def total(self) -> int:
        return self.succeeded + self.failed + len(self.skipped)

    def raise_if_all_failed(self) -> None:
        """전부 실패했으면 예외를 던진다 (부분 실패는 통과)."""
        if self.failed and not self.succeeded:
            first = next(iter(self.errors.values()))
            raise RuntimeError(f"모든 항목이 실패했습니다 ({self.failed}건): {first}") from first

    def summary(self) -> str:
        parts = [f"성공 {self.succeeded}", f"실패 {self.failed}"]
        if self.skipped:
            parts.append(f"스킵 {len(self.skipped)}")
        if self.timed_out:
            parts.append(f"타임아웃 {len(self.timed_out)}")
        return f"{', '.join(parts)} ({self.duration:.1f}초)"

    def __repr__(self) -> str:
        return f"<MapResult {self.summary()}>"


def map_concurrent(
    fn: Callable[[T], R],
    items: Iterable[T],
    *,
    workers: int = 4,
    key: Callable[[T], Any] | None = None,
    retry_attempts: int = 1,
    retry_base_delay: float = 1.0,
    retry_on: Any = RetryableError,
    per_item_timeout: float | None = None,
    total_timeout: float | None = None,
    on_progress: Callable[[int, int], None] | None = None,
    on_result: Callable[[T, R], None] | None = None,
    on_error: Callable[[T, BaseException], None] | None = None,
    stop: Any = None,
    stop_on_error: bool = False,
    limiter: Any = None,
) -> MapResult:
    """항목들을 동시에 처리한다.

    Args:
        fn: 항목 하나를 처리하는 함수
        items: 처리할 항목들
        workers: 동시 실행 스레드 수
        key: 항목 → 결과 딕셔너리의 키. 기본은 항목 자신 (해시 가능해야 함).
        retry_attempts: 항목별 시도 횟수 (1이면 재시도 없음)
        retry_base_delay: 재시도 첫 대기 시간
        retry_on: 재시도할 예외 타입
        per_item_timeout: 항목별 결과 대기 상한 (실행을 중단시키지는 못함)
        total_timeout: 전체 처리 상한
        on_progress: `(done, total)` 진행 콜백
        on_result: `(item, result)` 성공 콜백. 결과를 즉시 기록할 때 씁니다.
        on_error: `(item, exc)` 실패 콜백
        stop: `ShutdownContext`. 중단 요청 시 남은 항목을 시작하지 않습니다.
        stop_on_error: True 면 첫 실패에서 나머지를 중단합니다.
        limiter: `acquire()`/`release()` 를 가진 동시성 제한자 (선택).
                 외부 서비스에 가하는 부하를 워커 수와 별개로 묶을 때 씁니다.

    Returns:
        MapResult
    """
    item_list: list[T] = list(items)
    total = len(item_list)
    result = MapResult()
    started = time.time()

    if total == 0:
        return result
    if workers < 1:
        raise ValueError(f"workers 는 1 이상이어야 합니다: {workers}")

    key_of = key or (lambda x: x)
    workers = min(workers, total)
    deadline = None if total_timeout is None else started + total_timeout

    done_count = 0
    progress_lock = threading.Lock()
    abort = threading.Event()

    def _should_stop() -> bool:
        if abort.is_set():
            return True
        if stop is not None and getattr(stop, "stopping", False):
            return True
        return deadline is not None and time.time() >= deadline

    def _work(item: T) -> R:
        if limiter is not None:
            token = limiter.acquire() if hasattr(limiter, "acquire") else None
            try:
                return _invoke(item)
            finally:
                if hasattr(limiter, "release"):
                    limiter.release(token) if token is not None else limiter.release()
        return _invoke(item)

    def _invoke(item: T) -> R:
        if retry_attempts > 1:
            return retry_call(
                fn,
                item,
                attempts=retry_attempts,
                base_delay=retry_base_delay,
                retry_on=retry_on,
                sleep=stop.sleep if stop is not None else None,
            )
        return fn(item)

    with concurrent.futures.ThreadPoolExecutor(
        max_workers=workers, thread_name_prefix="pool"
    ) as executor:
        futures: dict[concurrent.futures.Future, T] = {}
        pending = iter(item_list)
        submitted = 0

        # 처음에는 워커 수만큼만 제출하고, 하나 끝날 때마다 하나씩 채운다.
        # 전부 한꺼번에 제출하면 중단 요청 시에도 큐에 쌓인 작업이 모두 실행된다.
        def _submit_next() -> bool:
            nonlocal submitted
            try:
                item = next(pending)
            except StopIteration:
                return False
            futures[executor.submit(_work, item)] = item
            submitted += 1
            return True

        for _ in range(workers):
            if not _submit_next():
                break

        while futures:
            done, _ = concurrent.futures.wait(
                futures,
                timeout=per_item_timeout,
                return_when=concurrent.futures.FIRST_COMPLETED,
            )

            if not done and per_item_timeout is not None:
                # 대기 중인 모든 항목이 타임아웃 시간 동안 아무것도 못 끝냈다.
                for future, item in list(futures.items()):
                    result.timed_out.append(key_of(item))
                    result.errors[key_of(item)] = TimeoutError(
                        f"항목 처리가 {per_item_timeout}초 안에 끝나지 않았습니다."
                    )
                    future.cancel()
                    del futures[future]
                logger.warning(
                    "%d개 항목이 %.1f초 안에 완료되지 않아 대기를 포기했습니다. "
                    "실행 중인 스레드는 계속 돌 수 있습니다.",
                    len(result.timed_out),
                    per_item_timeout,
                )
                break

            for future in done:
                item = futures.pop(future)
                k = key_of(item)
                try:
                    value = future.result()
                except GracefulExit:
                    result.stopped_early = True
                    abort.set()
                    continue
                except PermanentFailure as e:
                    result.errors[k] = e
                    if on_error:
                        _safe_call(on_error, item, e)
                except RetryExhausted as e:
                    result.errors[k] = e
                    if on_error:
                        _safe_call(on_error, item, e)
                    if stop_on_error:
                        abort.set()
                except BaseException as e:  # noqa: BLE001 — 항목 실패가 전체를 죽이면 안 된다
                    result.errors[k] = e
                    if on_error:
                        _safe_call(on_error, item, e)
                    if stop_on_error:
                        abort.set()
                else:
                    result.results[k] = value
                    if on_result:
                        _safe_call(on_result, item, value)

                with progress_lock:
                    done_count += 1
                    if on_progress:
                        _safe_call(on_progress, done_count, total)

                if not _should_stop():
                    _submit_next()

            if _should_stop():
                result.stopped_early = True
                break

        # 중단된 경우 남은 항목을 정리한다.
        if result.stopped_early or _should_stop():
            for future, item in list(futures.items()):
                if future.cancel():
                    result.skipped.append(key_of(item))
                    del futures[future]
            for item in pending:
                result.skipped.append(key_of(item))
            if result.skipped:
                logger.info("중단으로 %d개 항목을 처리하지 않았습니다.", len(result.skipped))
            # 취소하지 못한(이미 실행 중인) 것은 끝날 때까지 기다린다.
            for future in concurrent.futures.as_completed(list(futures)):
                item = futures.pop(future, None)
                if item is None:
                    continue
                k = key_of(item)
                try:
                    result.results[k] = future.result()
                except BaseException as e:  # noqa: BLE001
                    result.errors[k] = e

    result.duration = time.time() - started
    logger.info("동시 처리 완료: %s", result.summary())
    return result


def chunked(items: Sequence[T], size: int) -> Iterable[Sequence[T]]:
    """시퀀스를 `size` 크기 묶음으로 나눈다.

    항목당 오버헤드가 큰 작업(HTTP 왕복, DB 왕복)을 묶어 보낼 때 씁니다.
    """
    if size < 1:
        raise ValueError(f"size 는 1 이상이어야 합니다: {size}")
    for start in range(0, len(items), size):
        yield items[start : start + size]


def _safe_call(fn: Callable, *args: Any) -> None:
    """콜백 실패가 처리 자체를 망가뜨리지 않게 한다."""
    try:
        fn(*args)
    except Exception:
        logger.exception("콜백 실행 실패: %r", fn)
