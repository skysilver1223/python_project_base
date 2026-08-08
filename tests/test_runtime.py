"""
런타임 계층 테스트 — 상태, 원장, 체크포인트, 쿼터, 재시도, 레이트리밋, 풀, 메트릭
"""

from __future__ import annotations

import json
import multiprocessing
import time
from datetime import datetime
from pathlib import Path

import pytest

from src.core.errors import PermanentFailure, QuotaExceeded, RetryableError
from src.runtime.checkpoint import Checkpoint
from src.runtime.ledger import FailureLedger
from src.runtime.metrics import RunMetrics
from src.runtime.pool import chunked, map_concurrent
from src.runtime.quota import KeyRotator, QuotaManager
from src.runtime.ratelimit import (
    ConcurrencyLimiter,
    ProcessConcurrencyLimiter,
    ProcessTokenBucket,
    TokenBucket,
)
from src.runtime.retry import RetryExhausted, compute_delay, parse_retry_after, retry, retry_call
from src.runtime.state import FileStateStore, SqliteStateStore, open_state
from src.utils.atomic_io import (
    append_jsonl,
    iter_jsonl,
    read_json_safe,
    write_json_atomic,
    write_text_atomic,
)
from src.utils.cron import CronError, CronSchedule, IntervalSchedule, build_schedule
from src.utils.secrets import (
    SecretNotFound,
    expand_secrets,
    mask,
    resolve_secret,
    resolve_secret_list,
)

# ──────────────────────────────────────────────────────────────────────────
# 원자적 IO
# ──────────────────────────────────────────────────────────────────────────


class TestAtomicIO:
    def test_roundtrip(self, tmp_path):
        p = tmp_path / "a" / "b.json"
        write_json_atomic(p, {"k": [1, 2, {"n": None}]})
        assert read_json_safe(p) == {"k": [1, 2, {"n": None}]}

    def test_missing_file_returns_default(self, tmp_path):
        assert read_json_safe(tmp_path / "nope.json", default={"d": 1}) == {"d": 1}

    def test_corrupt_file_returns_default(self, tmp_path):
        p = tmp_path / "bad.json"
        p.write_text('{"truncated": ', encoding="utf-8")
        assert read_json_safe(p, default={}) == {}

    def test_no_temp_files_left_behind(self, tmp_path):
        write_json_atomic(tmp_path / "x.json", {"a": 1})
        assert [p.name for p in tmp_path.iterdir()] == ["x.json"]

    def test_non_serializable_falls_back_to_str(self, tmp_path):
        p = tmp_path / "d.json"
        write_json_atomic(p, {"when": datetime(2026, 1, 1)})
        assert "2026-01-01" in read_json_safe(p)["when"]

    def test_jsonl_append_and_iter(self, tmp_path):
        p = tmp_path / "out.jsonl"
        append_jsonl(p, {"i": 1})
        append_jsonl(p, {"i": 2})
        assert [r["i"] for r in iter_jsonl(p)] == [1, 2]

    def test_jsonl_skips_broken_lines(self, tmp_path):
        p = tmp_path / "out.jsonl"
        append_jsonl(p, {"i": 1})
        with open(p, "a", encoding="utf-8") as f:
            f.write("{broken\n")
        append_jsonl(p, {"i": 3})
        assert [r["i"] for r in iter_jsonl(p)] == [1, 3]

    def test_text_atomic(self, tmp_path):
        p = tmp_path / "t.txt"
        write_text_atomic(p, "안녕")
        assert p.read_text(encoding="utf-8") == "안녕"


# ──────────────────────────────────────────────────────────────────────────
# 상태 저장소
# ──────────────────────────────────────────────────────────────────────────


def _increment_worker(db_path: str, times: int) -> None:
    """별도 프로세스에서 카운터를 증가시킨다."""
    store = SqliteStateStore(db_path)
    for _ in range(times):
        store.increment("counter")
    store.close()


class TestStateStore:
    @pytest.mark.parametrize("filename", ["s.db", "s.json"])
    def test_basic_operations(self, tmp_path, filename):
        store = open_state(tmp_path / filename)
        assert store.get("missing", "dflt") == "dflt"
        store.set("a", {"x": 1})
        assert store.get("a") == {"x": 1}
        assert "a" in store
        assert store.keys() == ["a"]
        assert store.delete("a") is True
        assert store.delete("a") is False

    def test_backend_selection(self, tmp_path):
        assert isinstance(open_state(tmp_path / "x.json"), FileStateStore)
        assert isinstance(open_state(tmp_path / "x.db"), SqliteStateStore)
        assert isinstance(open_state(tmp_path / "x.state"), SqliteStateStore), (
            "확장자가 불분명하면 멀티프로세스 안전한 sqlite 가 기본이어야 한다"
        )

    def test_update_is_read_modify_write(self, tmp_path):
        store = open_state(tmp_path / "s.db")
        assert store.update("n", lambda v: (v or 0) + 5, default=0) == 5
        assert store.update("n", lambda v: v * 2) == 10

    def test_increment_and_setdefault(self, tmp_path):
        store = open_state(tmp_path / "s.db")
        assert store.increment("c") == 1
        assert store.increment("c", 4) == 5
        assert store.setdefault("d", "first") == "first"
        assert store.setdefault("d", "second") == "first"

    def test_daily_reset(self, tmp_path):
        store = open_state(tmp_path / "s.db")
        store.set("a", 1)
        assert store.reset_if_new_day() is True, "첫 호출은 기준일을 세운다"
        assert store.get("a") is None
        store.set("b", 2)
        assert store.reset_if_new_day() is False, "같은 날에는 초기화하지 않는다"
        assert store.get("b") == 2

    def test_internal_keys_are_hidden(self, tmp_path):
        store = open_state(tmp_path / "s.db")
        store.reset_if_new_day()
        store.set("visible", 1)
        assert store.keys() == ["visible"]

    @pytest.mark.slow
    def test_sqlite_update_is_atomic_across_processes(self, tmp_path):
        """**핵심 보장** — 멀티프로세스 read-modify-write 에서 갱신이 유실되지 않는다.

        JSON 파일 방식(`os.replace`)은 파일 교체만 원자적이라 이 시나리오에서
        갱신을 잃습니다. SQLite 백엔드는 `BEGIN IMMEDIATE` 로 보호합니다.
        """
        db = str(tmp_path / "counter.db")
        SqliteStateStore(db).set("counter", 0)

        procs = [multiprocessing.Process(target=_increment_worker, args=(db, 50)) for _ in range(4)]
        for p in procs:
            p.start()
        for p in procs:
            p.join(timeout=60)

        assert SqliteStateStore(db).get("counter") == 200, (
            "4프로세스 × 50회 = 200이어야 한다. 값이 작으면 갱신이 유실된 것이다."
        )

    def test_corrupt_json_backend_starts_empty(self, tmp_path):
        p = tmp_path / "s.json"
        p.write_text("{not json", encoding="utf-8")
        assert open_state(p).all() == {}

    def test_bad_table_name_rejected(self, tmp_path):
        with pytest.raises(ValueError, match="영숫자"):
            SqliteStateStore(tmp_path / "s.db", table="bad-name; DROP TABLE x")


# ──────────────────────────────────────────────────────────────────────────
# 실패 원장
# ──────────────────────────────────────────────────────────────────────────


class TestFailureLedger:
    def test_retries_until_limit_then_permanent(self, tmp_path):
        ledger = FailureLedger(tmp_path / "l.db", max_retries=3)
        for expected in (False, False, True):
            ledger.record_failure("i1", "일시 오류")
            assert ledger.should_skip("i1") is expected

    def test_unrecoverable_marker_is_immediate(self, tmp_path):
        ledger = FailureLedger(tmp_path / "l.db", max_retries=99, unrecoverable_markers=["deleted"])
        ledger.record_failure("i1", "the item was DELETED upstream")
        assert ledger.should_skip("i1") is True, "대소문자 무시 매칭이어야 한다"

    def test_permanent_failure_exception_is_immediate(self, tmp_path):
        ledger = FailureLedger(tmp_path / "l.db", max_retries=99)
        ledger.record_failure("i1", exc=PermanentFailure("gone"))
        assert ledger.should_skip("i1") is True

    def test_success_clears_history(self, tmp_path):
        ledger = FailureLedger(tmp_path / "l.db", max_retries=2)
        ledger.record_failure("i1", "x")
        ledger.record_success("i1")
        assert ledger.fail_count("i1") == 0
        assert ledger.should_skip("i1") is False

    def test_fail_count_is_preserved_across_marking(self, tmp_path):
        """차단 마킹이 사용 이력을 지우면 안 된다."""
        ledger = FailureLedger(tmp_path / "l.db", max_retries=5)
        ledger.record_failure("i1", "a")
        ledger.record_failure("i1", "b")
        ledger.mark_permanent("i1", "수동")
        assert ledger.fail_count("i1") == 2

    def test_reset_permanent(self, tmp_path):
        ledger = FailureLedger(tmp_path / "l.db", max_retries=1)
        ledger.record_failure("i1", "x")
        ledger.record_failure("i2", "x")
        assert ledger.reset_permanent() == 2
        assert ledger.permanent_ids() == []

    def test_filter_pending(self, tmp_path):
        ledger = FailureLedger(tmp_path / "l.db", max_retries=1)
        ledger.record_failure(2, "x")
        assert ledger.filter_pending([1, 2, 3]) == [1, 3]

    def test_summary(self, tmp_path):
        ledger = FailureLedger(tmp_path / "l.db", max_retries=2)
        ledger.record_failure("a", "timeout")
        ledger.record_failure("b", "timeout")
        ledger.record_failure("b", "timeout")
        s = ledger.summary()
        assert s["total"] == 2 and s["permanent"] == 1 and s["retryable"] == 1


# ──────────────────────────────────────────────────────────────────────────
# 체크포인트
# ──────────────────────────────────────────────────────────────────────────


class TestCheckpoint:
    def test_pending_excludes_done(self, tmp_path):
        cp = Checkpoint(tmp_path / "c.db")
        cp.mark(1)
        cp.mark(3)
        assert cp.pending([1, 2, 3, 4]) == [2, 4]

    def test_run_id_change_resets(self, tmp_path):
        Checkpoint(tmp_path / "c.db", run_id="r1").mark(1)
        cp2 = Checkpoint(tmp_path / "c.db", run_id="r2")
        assert cp2.pending([1, 2]) == [1, 2]

    def test_same_run_id_resumes(self, tmp_path):
        Checkpoint(tmp_path / "c.db", run_id="r1").mark(1)
        cp2 = Checkpoint(tmp_path / "c.db", run_id="r1")
        assert cp2.pending([1, 2]) == [2]

    def test_result_value_is_stored(self, tmp_path):
        cp = Checkpoint(tmp_path / "c.db")
        cp.mark("a", {"score": 7})
        assert cp.result("a") == {"score": 7}

    def test_unmark_and_finish(self, tmp_path):
        cp = Checkpoint(tmp_path / "c.db", run_id="r")
        cp.mark_many([1, 2, 3])
        assert cp.completed_count == 3
        cp.unmark(2)
        assert cp.completed_count == 2
        cp.finish()
        assert cp.completed_count == 0

    def test_progress(self, tmp_path):
        cp = Checkpoint(tmp_path / "c.db", run_id="r")
        cp.mark_many([1, 2])
        p = cp.progress(total=10)
        assert p["done"] == 2 and p["remaining"] == 8 and p["percent"] == 20.0


# ──────────────────────────────────────────────────────────────────────────
# 쿼터
# ──────────────────────────────────────────────────────────────────────────


class TestQuota:
    def test_round_robin(self, tmp_path):
        q = QuotaManager(tmp_path / "q.db", keys=["k1", "k2", "k3"])
        assert [q.acquire() for _ in range(4)] == ["k1", "k2", "k3", "k1"]

    def test_daily_limit_blocks_key(self, tmp_path):
        q = QuotaManager(tmp_path / "q.db", keys=["k1", "k2"], daily_limit=2)
        q.record_use("k1")
        q.record_use("k1")
        assert q.is_available("k1") is False
        assert q.available_keys() == ["k2"]
        assert q.headroom() == 2

    def test_mark_exhausted_preserves_usage(self, tmp_path):
        """차단 마킹이 사용량 카운트를 지우면 남은 여유를 알 수 없게 된다."""
        q = QuotaManager(tmp_path / "q.db", keys=["k1"], daily_limit=10)
        q.record_use("k1", 3)
        q.mark_exhausted("k1", reason="429")
        assert q.used("k1") == 3
        assert q.is_available("k1") is False

    def test_all_exhausted_raises(self, tmp_path):
        q = QuotaManager(tmp_path / "q.db", keys=["k1"])
        q.mark_exhausted("k1")
        with pytest.raises(QuotaExceeded):
            q.acquire()
        assert q.acquire(required=False) is None

    def test_no_keys_raises(self, tmp_path):
        with pytest.raises(QuotaExceeded, match="등록된 API 키가 없습니다"):
            QuotaManager(tmp_path / "q.db", keys=[]).acquire()

    def test_reset_at_expiry_restores_key(self, tmp_path):
        q = QuotaManager(tmp_path / "q.db", keys=["k1"])
        q.mark_exhausted("k1", reset_at=time.time() - 1)
        assert q.is_available("k1") is True

    def test_release(self, tmp_path):
        q = QuotaManager(tmp_path / "q.db", keys=["k1"])
        q.mark_exhausted("k1")
        q.release("k1")
        assert q.is_available("k1") is True

    def test_summary_never_leaks_key(self, tmp_path):
        secret = "super-secret-key-1234"
        q = QuotaManager(tmp_path / "q.db", keys=[secret], daily_limit=5)
        q.record_use(secret)
        text = json.dumps(q.summary(), ensure_ascii=False)
        assert secret not in text
        assert "...1234" in text

    def test_usage_shared_across_manager_instances(self, tmp_path):
        """프로세스가 나뉘어도 집계는 하나여야 한다 (같은 파일 = 같은 집계)."""
        db = tmp_path / "q.db"
        QuotaManager(db, keys=["k1"], daily_limit=10).record_use("k1", 3)
        assert QuotaManager(db, keys=["k1"], daily_limit=10).used("k1") == 3

    def test_key_rotator(self):
        r = KeyRotator(["a", "b"])
        assert [r.next() for _ in range(3)] == ["a", "b", "a"]
        with pytest.raises(ValueError):
            KeyRotator([])


# ──────────────────────────────────────────────────────────────────────────
# 재시도
# ──────────────────────────────────────────────────────────────────────────


class TestRetry:
    def test_succeeds_after_transient_failures(self):
        calls = {"n": 0}

        def flaky():
            calls["n"] += 1
            if calls["n"] < 3:
                raise RetryableError("일시")
            return "ok"

        assert retry_call(flaky, attempts=5, base_delay=0.001) == "ok"
        assert calls["n"] == 3

    def test_raises_retry_exhausted(self):
        def always():
            raise RetryableError("계속")

        with pytest.raises(RetryExhausted) as info:
            retry_call(always, attempts=3, base_delay=0.001)
        assert info.value.attempts == 3
        assert isinstance(info.value.last_error, RetryableError)

    def test_non_retryable_propagates_immediately(self):
        calls = {"n": 0}

        def bad():
            calls["n"] += 1
            raise ValueError("재시도 대상 아님")

        with pytest.raises(ValueError):
            retry_call(bad, attempts=5, base_delay=0.001)
        assert calls["n"] == 1, "재시도 대상이 아니면 한 번만 호출되어야 한다"

    def test_decorator(self):
        calls = {"n": 0}

        @retry(attempts=3, base_delay=0.001)
        def flaky():
            calls["n"] += 1
            if calls["n"] < 2:
                raise RetryableError("x")
            return 42

        assert flaky() == 42

    def test_retry_after_is_respected(self):
        delays = []

        def always():
            raise RetryableError("x", retry_after=0.002)

        with pytest.raises(RetryExhausted):
            retry_call(
                always,
                attempts=2,
                base_delay=99.0,
                on_retry=lambda a, e, d: delays.append(d),
                sleep=lambda d: None,
            )
        assert delays == [0.002], "서버가 알려준 대기 시간이 백오프보다 우선해야 한다"

    def test_stop_signal_aborts_retry(self):
        def always():
            raise RetryableError("x")

        with pytest.raises(RetryExhausted):
            # 중단 가능한 sleep 이 False 를 반환하면 재시도를 멈춘다
            retry_call(always, attempts=10, base_delay=0.001, sleep=lambda d: False)

    def test_compute_delay_grows_and_caps(self):
        assert compute_delay(1, base_delay=1, max_delay=100, jitter=0) == 1
        assert compute_delay(3, base_delay=1, max_delay=100, jitter=0) == 4
        assert compute_delay(20, base_delay=1, max_delay=10, jitter=0) == 10

    def test_jitter_spreads_delays(self):
        values = {compute_delay(3, base_delay=1, max_delay=100, jitter=0.5) for _ in range(20)}
        assert len(values) > 1, "지터가 있으면 값이 흩어져야 한다"

    def test_parse_retry_after(self):
        assert parse_retry_after("30") == 30.0
        assert parse_retry_after(None) is None
        assert parse_retry_after("") is None
        assert parse_retry_after("not-a-date") is None


# ──────────────────────────────────────────────────────────────────────────
# 레이트리밋
# ──────────────────────────────────────────────────────────────────────────


def _limiter_worker(db_path: str, results_path: str) -> None:
    """별도 프로세스에서 슬롯 획득을 시도하고 결과를 기록한다."""
    limiter = ProcessConcurrencyLimiter(db_path, "shared", limit=2, lease_sec=30)
    token = limiter.try_acquire()
    with open(results_path, "a", encoding="utf-8") as f:
        f.write("acquired\n" if token else "denied\n")
    if token:
        time.sleep(1.0)
        limiter.release(token)


class TestRateLimit:
    def test_token_bucket_burst_then_refill(self):
        bucket = TokenBucket(rate=1000, burst=2)
        assert bucket.try_acquire() is True
        assert bucket.try_acquire() is True
        assert bucket.try_acquire() is False
        time.sleep(0.01)
        assert bucket.try_acquire() is True, "시간이 지나면 보충되어야 한다"

    def test_token_bucket_rejects_bad_rate(self):
        with pytest.raises(ValueError):
            TokenBucket(rate=0)

    def test_concurrency_limiter(self):
        limiter = ConcurrencyLimiter(2)
        assert limiter.acquire() and limiter.acquire()
        assert limiter.acquire(timeout=0.01) is False
        limiter.release()
        assert limiter.acquire(timeout=0.01) is True

    def test_process_limiter_enforces_limit(self, tmp_path):
        limiter = ProcessConcurrencyLimiter(tmp_path / "l.db", "dl", limit=2)
        t1 = limiter.try_acquire()
        t2 = limiter.try_acquire()
        assert t1 and t2
        assert limiter.try_acquire() is None
        assert limiter.in_use() == 2
        limiter.release(t1)
        assert limiter.try_acquire() is not None

    def test_process_limiter_reclaims_expired_lease(self, tmp_path):
        """워커가 죽어도 슬롯이 영구히 잠기면 안 된다.

        리스를 너무 짧게 잡으면(수십 ms) SQLite I/O 시간만으로 만료되어
        무엇을 검증하는지 알 수 없어지므로 여유를 둔다.
        """
        limiter = ProcessConcurrencyLimiter(tmp_path / "l.db", "dl", limit=1, lease_sec=0.5)
        assert limiter.try_acquire() is not None
        assert limiter.try_acquire() is None, "만료 전에는 상한을 지켜야 한다"
        time.sleep(0.8)
        assert limiter.try_acquire() is not None, "리스 만료 후 회수되어야 한다"

    def test_process_limiter_renew(self, tmp_path):
        limiter = ProcessConcurrencyLimiter(tmp_path / "l.db", "dl", limit=1, lease_sec=10)
        token = limiter.try_acquire()
        assert limiter.renew(token) is True
        assert limiter.renew("bogus") is False

    @pytest.mark.slow
    def test_limit_holds_across_processes(self, tmp_path):
        """**핵심 보장** — 워커를 프로세스로 나눠도 상한은 전체 합으로 지켜진다.

        `threading.Semaphore` 는 프로세스 경계를 넘지 못해 상한이 N배가 됩니다.
        """
        db = str(tmp_path / "l.db")
        results = str(tmp_path / "results.txt")
        procs = [
            multiprocessing.Process(target=_limiter_worker, args=(db, results)) for _ in range(5)
        ]
        for p in procs:
            p.start()
        for p in procs:
            p.join(timeout=60)

        lines = Path(results).read_text(encoding="utf-8").split()
        assert lines.count("acquired") == 2, (
            f"동시 획득은 2개여야 한다 (실제: {lines.count('acquired')})"
        )
        assert lines.count("denied") == 3

    def test_process_token_bucket(self, tmp_path):
        # rate 를 낮게 잡는다 — 높으면 호출 사이 디스크 I/O 시간에 토큰이
        # 다시 채워져 무엇을 검증하는지 알 수 없어진다.
        bucket = ProcessTokenBucket(tmp_path / "b.db", "api", rate=0.5, burst=2)
        assert bucket.try_acquire() is True
        assert bucket.try_acquire() is True
        assert bucket.try_acquire() is False

    def test_process_token_bucket_refills(self, tmp_path):
        bucket = ProcessTokenBucket(tmp_path / "b.db", "api", rate=100, burst=1)
        assert bucket.try_acquire() is True
        time.sleep(0.05)
        assert bucket.try_acquire() is True, "시간이 지나면 보충되어야 한다"


# ──────────────────────────────────────────────────────────────────────────
# 동시 처리
# ──────────────────────────────────────────────────────────────────────────


class TestPool:
    def test_all_succeed(self):
        result = map_concurrent(lambda x: x * 2, [1, 2, 3], workers=2)
        assert result.results == {1: 2, 2: 4, 3: 6}
        assert result.failed == 0

    def test_failures_are_isolated(self):
        def work(x):
            if x == 2:
                raise ValueError("bad")
            return x

        result = map_concurrent(work, [1, 2, 3], workers=2)
        assert result.succeeded == 2
        assert isinstance(result.errors[2], ValueError)

    def test_retry_per_item(self):
        state = {"n": 0}

        def work(x):
            if x == 2:
                state["n"] += 1
                if state["n"] < 3:
                    raise RetryableError("일시")
            return x

        result = map_concurrent(
            work, [1, 2, 3], workers=1, retry_attempts=5, retry_base_delay=0.001
        )
        assert result.failed == 0

    def test_custom_key(self):
        items = [{"id": "a"}, {"id": "b"}]
        result = map_concurrent(lambda i: i["id"].upper(), items, workers=2, key=lambda i: i["id"])
        assert result.results == {"a": "A", "b": "B"}

    def test_progress_callback(self):
        seen = []
        map_concurrent(
            lambda x: x, range(5), workers=2, on_progress=lambda d, t: seen.append((d, t))
        )
        assert seen[-1] == (5, 5)

    def test_callback_failure_does_not_break_run(self):
        result = map_concurrent(
            lambda x: x,
            [1, 2],
            workers=1,
            on_result=lambda i, r: 1 / 0,  # 의도적 예외 — 콜백 실패가 처리를 막으면 안 된다
        )
        assert result.succeeded == 2

    def test_stop_signal_skips_remaining(self):
        from src.core.lifecycle import ShutdownContext

        stop = ShutdownContext(install_handlers=False)

        def work(x):
            if x == 2:
                stop.request_stop("test")
            time.sleep(0.01)
            return x

        result = map_concurrent(work, list(range(20)), workers=1, stop=stop)
        assert result.stopped_early is True
        assert len(result.skipped) > 0

    def test_empty_input(self):
        assert map_concurrent(lambda x: x, [], workers=4).total == 0

    def test_raise_if_all_failed(self):
        def work(x):
            raise ValueError("nope")

        result = map_concurrent(work, [1, 2], workers=1)
        with pytest.raises(RuntimeError, match="모든 항목이 실패"):
            result.raise_if_all_failed()

    def test_partial_failure_does_not_raise(self):
        def work(x):
            if x == 1:
                raise ValueError("nope")
            return x

        map_concurrent(work, [1, 2], workers=1).raise_if_all_failed()

    def test_chunked(self):
        assert list(chunked([1, 2, 3, 4, 5], 2)) == [[1, 2], [3, 4], [5]]
        with pytest.raises(ValueError):
            list(chunked([1], 0))


# ──────────────────────────────────────────────────────────────────────────
# 메트릭
# ──────────────────────────────────────────────────────────────────────────


class TestMetrics:
    def test_counts_and_rate(self):
        m = RunMetrics("t")
        m.success(3)
        m.failure("Timeout")
        m.skip("dup", 2)
        m.retry()
        assert m.processed == 4 and m.succeeded == 3 and m.failed == 1
        assert m.skipped == 2 and m.retried == 1
        assert m.success_rate == 75.0

    def test_stage_timing(self):
        m = RunMetrics("t")
        with m.stage("s"):
            time.sleep(0.01)
        assert m.stages["s"] >= 0.01

    def test_writes_summary_files(self, tmp_path):
        m = RunMetrics("t", output_dir=tmp_path, run_id="r1")
        m.success()
        m.finish(log=False)
        assert (tmp_path / "t-r1.json").exists()
        assert (tmp_path / "t-latest.json").exists()
        assert read_json_safe(tmp_path / "t-latest.json")["succeeded"] == 1

    def test_prune_keeps_recent(self, tmp_path):
        for i in range(5):
            RunMetrics("t", output_dir=tmp_path, run_id=f"r{i}", keep=2).finish(log=False)
        files = [p for p in tmp_path.glob("t-*.json") if "latest" not in p.name]
        assert len(files) <= 2

    def test_context_manager_records_error(self, tmp_path):
        with pytest.raises(ValueError):
            with RunMetrics("t", output_dir=tmp_path, run_id="r") as m:
                m.success()
                raise ValueError("boom")
        assert "boom" in read_json_safe(tmp_path / "t-r.json")["extra"]["error"]


# ──────────────────────────────────────────────────────────────────────────
# cron
# ──────────────────────────────────────────────────────────────────────────


class TestCron:
    def test_exact_time(self):
        s = CronSchedule("0 7 * * *")
        assert s.matches(datetime(2026, 8, 8, 7, 0)) is True
        assert s.matches(datetime(2026, 8, 8, 7, 1)) is False

    def test_step_and_range_and_list(self):
        assert sorted(CronSchedule("*/15 * * * *").minutes) == [0, 15, 30, 45]
        assert sorted(CronSchedule("0 9-11 * * *").hours) == [9, 10, 11]
        assert sorted(CronSchedule("0 1,5,9 * * *").hours) == [1, 5, 9]

    def test_weekday(self):
        s = CronSchedule("30 9 * * 1-5")
        assert s.next_after(datetime(2026, 8, 8, 10, 0)) == datetime(2026, 8, 10, 9, 30), (
            "2026-08-08 은 토요일이므로 다음 평일은 월요일"
        )

    def test_sunday_seven_is_zero(self):
        assert CronSchedule("0 0 * * 7").weekdays == CronSchedule("0 0 * * 0").weekdays

    def test_aliases(self):
        assert CronSchedule("@daily").next_after(datetime(2026, 8, 8, 10, 0)) == datetime(
            2026, 8, 9, 0, 0
        )
        assert CronSchedule("@hourly").matches(datetime(2026, 8, 8, 3, 0)) is True

    def test_invalid_expressions(self):
        for bad in ("0 7 * *", "99 * * * *", "* * * * 9", "a * * * *", "*/0 * * * *"):
            with pytest.raises(CronError):
                CronSchedule(bad)

    def test_seconds_until_next(self):
        s = CronSchedule("*/5 * * * *")
        assert 0 <= s.seconds_until_next() <= 300

    def test_interval_schedule(self):
        s = IntervalSchedule(10, run_at_start=True)
        assert s.seconds_until_next() == 0
        s.mark_ran()
        assert 9 < s.seconds_until_next() <= 10

    def test_interval_skips_missed_rounds(self):
        s = IntervalSchedule(0.01, run_at_start=True)
        s.seconds_until_next()
        time.sleep(0.05)
        s.mark_ran()
        assert s.seconds_until_next() > 0, "밀린 회차를 따라잡으려 연속 실행하지 않는다"

    def test_build_schedule(self):
        assert isinstance(build_schedule("0 7 * * *", None), CronSchedule)
        assert isinstance(build_schedule(None, 60), IntervalSchedule)
        with pytest.raises(CronError):
            build_schedule(None, None)
        with pytest.raises(CronError):
            build_schedule("0 7 * * *", 60)


# ──────────────────────────────────────────────────────────────────────────
# 시크릿
# ──────────────────────────────────────────────────────────────────────────


class TestSecrets:
    def test_mask(self):
        assert mask("abcdefgh1234") == "...1234"
        assert mask("ab") == "***"
        assert mask(None) == "***"

    def test_from_env(self, clean_env):
        clean_env.setenv("MY_TOKEN", "abc")
        assert resolve_secret("MY_TOKEN") == "abc"

    def test_from_env_file(self, tmp_path, clean_env):
        p = tmp_path / "secret.txt"
        p.write_text("filevalue\n", encoding="utf-8")
        clean_env.setenv("MY_TOKEN_FILE", str(p))
        assert resolve_secret("MY_TOKEN") == "filevalue"

    def test_from_secrets_dir(self, tmp_path, clean_env):
        (tmp_path / "MY_TOKEN").write_text("dirvalue", encoding="utf-8")
        clean_env.setenv("SECRETS_DIR", str(tmp_path))
        assert resolve_secret("MY_TOKEN") == "dirvalue"

    def test_from_secrets_json(self, tmp_path, clean_env):
        write_json_atomic(tmp_path / "secrets.json", {"KEYS": ["a", "b"]})
        clean_env.setenv("SECRETS_DIR", str(tmp_path))
        assert resolve_secret_list("KEYS") == ["a", "b"]

    def test_missing_required_raises_with_guidance(self, clean_env):
        clean_env.setenv("SECRETS_DIR", "/nonexistent")
        with pytest.raises(SecretNotFound) as info:
            resolve_secret("NOPE_TOKEN")
        assert "환경변수 NOPE_TOKEN" in str(info.value)

    def test_optional_returns_none(self, clean_env):
        clean_env.setenv("SECRETS_DIR", "/nonexistent")
        assert resolve_secret("NOPE_TOKEN", required=False) is None

    def test_list_split(self, clean_env):
        clean_env.setenv("KEYS", "a, b ,, c")
        assert resolve_secret_list("KEYS") == ["a", "b", "c"]

    def test_expand_secrets_in_config(self, clean_env):
        clean_env.setenv("DB_PASSWORD", "pw123")
        cfg = {"db": {"password": "secret://DB_PASSWORD", "host": "localhost"}, "n": [1]}
        assert expand_secrets(cfg)["db"]["password"] == "pw123"
        assert expand_secrets(cfg)["db"]["host"] == "localhost"
