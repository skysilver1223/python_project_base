"""
병렬 처리 테스트 (옵션 기능)

**핵심 보장**

  - 결정성      — workers 를 바꿔도 산출물이 같다
  - 크래시 안전 — 워커가 죽어도 항목이 재배정되고 유실이 없다
  - 중복 배정 방지 — 각 항목이 정확히 한 번만 처리된다
  - 자원 격리   — 워커끼리 tmp/포트/출력/디스플레이를 뺏지 않는다
  - 옵션 계약   — enabled: false 면 아무것도 달라지지 않는다
"""

from __future__ import annotations

import json
import multiprocessing
import time
from pathlib import Path

import pytest

from src.parallel.adaptive import AdaptiveConcurrency
from src.parallel.config import load_parallel_config, validate_parallel
from src.parallel.resources import WorkerResources
from src.parallel.shape import WorkloadShape, check_memory_budget, cpu_count, suggest_workers
from src.parallel.shard import ShardSpec, distribution, report_balance, shard_of
from src.parallel.sink import ShardSink, find_shards, merge_shards, shard_counts
from src.parallel.workqueue import WorkQueue
from src.runtime.ratelimit import ProcessConcurrencyLimiter

# ──────────────────────────────────────────────────────────────────────────
# 워크로드 형태
# ──────────────────────────────────────────────────────────────────────────


class TestShape:
    def test_parse(self):
        assert WorkloadShape.parse("cpu") is WorkloadShape.CPU_BOUND
        assert WorkloadShape.parse(" QUOTA ") is WorkloadShape.QUOTA_BOUND
        with pytest.raises(ValueError, match="알 수 없는"):
            WorkloadShape.parse("bogus")

    def test_quota_bound_always_one(self):
        """쿼터 바운드는 병렬화해도 처리량이 늘지 않는다."""
        assert suggest_workers(WorkloadShape.QUOTA_BOUND, max_workers=16, warn=False) == 1

    def test_cpu_bound_respects_max(self):
        assert suggest_workers(WorkloadShape.CPU_BOUND, max_workers=2) == 2

    def test_cpu_bound_respects_memory(self):
        """메모리가 모자라면 코어 수보다 적게 잡아야 한다."""
        n = suggest_workers(WorkloadShape.CPU_BOUND, max_workers=64, per_worker_mem_gb=10_000)
        assert n == 1

    def test_io_bound_can_exceed_cores(self):
        n = suggest_workers(WorkloadShape.IO_BOUND, max_workers=1000, io_pool_size=64)
        assert n == 64

    def test_always_at_least_one(self):
        assert suggest_workers(WorkloadShape.CPU_BOUND, max_workers=0) >= 1

    def test_memory_budget_check(self):
        ok, msg = check_memory_budget(1000, 100.0)
        assert ok is False and "가용 메모리" in msg
        ok, _ = check_memory_budget(1, 0.001)
        assert ok is True

    def test_cpu_count_positive(self):
        assert cpu_count() >= 1


# ──────────────────────────────────────────────────────────────────────────
# 정적 샤딩
# ──────────────────────────────────────────────────────────────────────────


def _shard_worker(values, count, index, out_path):
    """별도 프로세스에서 샤딩 결과를 기록한다 (결정성 확인용)."""
    spec = ShardSpec(index, count)
    Path(out_path).write_text(json.dumps([v for v in values if spec.owns(v)]), encoding="utf-8")


class TestShard:
    def test_parse(self):
        spec = ShardSpec.parse("2/7")
        assert spec.index == 2 and spec.count == 7
        with pytest.raises(ValueError):
            ShardSpec.parse("2")
        with pytest.raises(ValueError):
            ShardSpec.parse("7/7")
        with pytest.raises(ValueError):
            ShardSpec(index=-1, count=3)

    def test_partition_is_complete_and_disjoint(self):
        """모든 항목이 정확히 한 샤드에만 속해야 한다."""
        items = list(range(500))
        shards = [ShardSpec(i, 5).select(items) for i in range(5)]
        merged = sorted(x for s in shards for x in s)
        assert merged == items, "누락 또는 중복이 있으면 안 된다"

    def test_single_shard_takes_everything(self):
        items = [1, 2, 3]
        assert ShardSpec(0, 1).select(items) == items
        assert ShardSpec(0, 1).is_whole is True

    def test_deterministic_within_process(self):
        assert shard_of("key-abc", 7) == shard_of("key-abc", 7)

    @pytest.mark.slow
    def test_deterministic_across_processes(self, tmp_path):
        """**핵심 보장** — 워커들이 같은 분배 결과를 봐야 한다.

        파이썬 `hash()` 는 프로세스마다 시드가 달라 쓸 수 없다.
        """
        values = [f"key-{i}" for i in range(200)]
        paths = [str(tmp_path / f"s{i}.json") for i in range(3)]
        procs = [
            multiprocessing.Process(target=_shard_worker, args=(values, 3, i, paths[i]))
            for i in range(3)
        ]
        for p in procs:
            p.start()
        for p in procs:
            p.join(timeout=60)

        collected = []
        for path in paths:
            collected.extend(json.loads(Path(path).read_text(encoding="utf-8")))
        assert sorted(collected) == sorted(values), (
            "프로세스마다 분배가 달라지면 항목이 누락되거나 중복 처리된다"
        )

    def test_select_with_key(self):
        items = [{"id": i} for i in range(100)]
        shards = [ShardSpec(i, 4).select(items, key=lambda x: x["id"]) for i in range(4)]
        assert sum(len(s) for s in shards) == 100

    def test_suffix(self):
        assert ShardSpec(3, 10).suffix() == "-shard-03"

    def test_distribution_and_balance_report(self):
        counts = distribution(list(range(300)), 3)
        assert sum(counts) == 300
        assert "편차" in report_balance(list(range(300)), 3)


# ──────────────────────────────────────────────────────────────────────────
# 작업 큐
# ──────────────────────────────────────────────────────────────────────────


def _queue_worker(db_path: str, out_path: str, worker_id: int) -> None:
    """별도 프로세스에서 큐를 소비한다."""
    queue = WorkQueue(db_path, lease_sec=60, max_attempts=3)
    processed = []
    while True:
        item = queue.claim(owner=f"w{worker_id}")
        if item is None:
            break
        processed.append(item.key)
        queue.complete(item)
    Path(out_path).write_text(json.dumps(processed), encoding="utf-8")
    queue.close()


class TestWorkQueue:
    def test_enqueue_is_idempotent(self, tmp_path):
        """리더가 여러 번 실행돼도 중복 적재되지 않아야 한다."""
        q = WorkQueue(tmp_path / "w.db")
        items = [{"key": str(i), "payload": {"n": i}} for i in range(10)]
        assert q.enqueue_many(items) == 10
        assert q.enqueue_many(items) == 0

    def test_claim_returns_distinct_items(self, tmp_path):
        q = WorkQueue(tmp_path / "w.db")
        q.enqueue_many([{"key": str(i)} for i in range(5)])
        keys = {q.claim().key for _ in range(5)}
        assert len(keys) == 5
        assert q.claim() is None, "더 줄 항목이 없으면 None"

    def test_payload_roundtrip(self, tmp_path):
        q = WorkQueue(tmp_path / "w.db")
        q.enqueue("k", {"nested": {"list": [1, 2]}})
        assert q.claim().payload == {"nested": {"list": [1, 2]}}

    def test_priority_order(self, tmp_path):
        q = WorkQueue(tmp_path / "w.db")
        q.enqueue("low", priority=0)
        q.enqueue("high", priority=10)
        assert q.claim().key == "high"

    def test_complete_and_stats(self, tmp_path):
        q = WorkQueue(tmp_path / "w.db")
        q.enqueue_many([{"key": str(i)} for i in range(3)])
        item = q.claim()
        assert q.complete(item) is True
        assert q.stats()["done"] == 1

    def test_fail_requeues_until_max_attempts(self, tmp_path):
        q = WorkQueue(tmp_path / "w.db", max_attempts=2)
        q.enqueue("k")

        first = q.claim()
        q.fail(first, "일시 오류")
        assert q.stats()["pending"] == 1, "상한 전에는 다시 시도 대상"

        second = q.claim()
        q.fail(second, "또 실패")
        assert q.stats()["failed"] == 1
        assert q.claim() is None, "상한 도달 후에는 배정하지 않는다"

    def test_permanent_failure_skips_retries(self, tmp_path):
        q = WorkQueue(tmp_path / "w.db", max_attempts=10)
        q.enqueue("k")
        q.fail(q.claim(), "삭제됨", permanent=True)
        assert q.stats()["failed"] == 1
        assert q.claim() is None

    def test_expired_lease_is_reclaimed(self, tmp_path):
        """**핵심 보장** — 워커가 죽어도 항목이 유실되지 않는다."""
        q = WorkQueue(tmp_path / "w.db", lease_sec=0.05)
        q.enqueue("k")
        q.claim(owner="dead-worker")
        assert q.claim(owner="other") is None, "만료 전에는 회수하지 않는다"
        time.sleep(0.15)
        reclaimed = q.claim(owner="alive-worker")
        assert reclaimed is not None and reclaimed.key == "k"

    def test_stale_completion_is_rejected(self, tmp_path):
        """리스가 회수된 뒤의 완료 보고는 무시해야 한다."""
        q = WorkQueue(tmp_path / "w.db", lease_sec=0.05)
        q.enqueue("k")
        stale = q.claim(owner="slow")
        time.sleep(0.15)
        q.claim(owner="fast")  # 다른 워커가 회수
        assert q.complete(stale) is False

    def test_renew_extends_lease(self, tmp_path):
        # renew 는 지금부터 lease_sec 만큼 연장한다.
        # 검증이 성립하려면 대기 시간이 연장 폭보다 짧아야 한다.
        q = WorkQueue(tmp_path / "w.db", lease_sec=0.5)
        q.enqueue("k")
        item = q.claim()
        time.sleep(0.2)
        assert q.renew(item) is True
        time.sleep(0.4)
        assert q.claim() is None, "연장했으므로 아직 회수되면 안 된다"

    def test_renew_rejects_stale_token(self, tmp_path):
        q = WorkQueue(tmp_path / "w.db", lease_sec=0.05)
        q.enqueue("k")
        stale = q.claim(owner="slow")
        time.sleep(0.15)
        q.claim(owner="fast")
        assert q.renew(stale) is False, "회수된 리스는 연장할 수 없다"

    def test_release_restores_attempts(self, tmp_path):
        q = WorkQueue(tmp_path / "w.db")
        q.enqueue("k")
        item = q.claim()
        assert item.attempts == 1
        q.release(item)
        assert q.claim().attempts == 1, "반납한 시도는 카운트하지 않는다"

    def test_reset_failed(self, tmp_path):
        q = WorkQueue(tmp_path / "w.db", max_attempts=1)
        q.enqueue("k")
        q.fail(q.claim(), "실패")
        assert q.reset_failed() == 1
        assert q.claim() is not None

    def test_run_id_change_clears(self, tmp_path):
        WorkQueue(tmp_path / "w.db", run_id="r1").enqueue("k")
        q2 = WorkQueue(tmp_path / "w.db", run_id="r2")
        assert q2.stats()["total"] == 0

    def test_failed_items_report(self, tmp_path):
        q = WorkQueue(tmp_path / "w.db", max_attempts=1)
        q.enqueue("bad")
        q.fail(q.claim(), "이유 있음")
        failed = q.failed_items()
        assert failed[0]["key"] == "bad" and "이유 있음" in failed[0]["last_error"]

    @pytest.mark.slow
    def test_no_duplicate_across_processes(self, tmp_path):
        """**핵심 보장** — 여러 프로세스가 소비해도 각 항목이 정확히 한 번만."""
        db = str(tmp_path / "w.db")
        total = 200
        WorkQueue(db).enqueue_many([{"key": str(i)} for i in range(total)])

        outs = [str(tmp_path / f"out{i}.json") for i in range(4)]
        procs = [
            multiprocessing.Process(target=_queue_worker, args=(db, outs[i], i)) for i in range(4)
        ]
        for p in procs:
            p.start()
        for p in procs:
            p.join(timeout=120)

        processed = []
        for path in outs:
            processed.extend(json.loads(Path(path).read_text(encoding="utf-8")))

        assert len(processed) == total, f"중복 또는 누락 (처리 {len(processed)}, 기대 {total})"
        assert len(set(processed)) == total, "같은 항목이 두 번 처리되었다"
        assert WorkQueue(db).stats()["done"] == total


# ──────────────────────────────────────────────────────────────────────────
# 워커 자원 격리
# ──────────────────────────────────────────────────────────────────────────


class TestWorkerResources:
    def test_ports_and_displays_differ(self, tmp_path):
        r0 = WorkerResources(0, root=tmp_path, isolate=["port", "display"])
        r1 = WorkerResources(1, root=tmp_path, isolate=["port", "display"])
        assert r0.port != r1.port
        assert r0.display != r1.display

    def test_tmpdirs_differ_and_cleanup(self, tmp_path):
        r0 = WorkerResources(0, root=tmp_path, isolate=["tmpdir"])
        r1 = WorkerResources(1, root=tmp_path, isolate=["tmpdir"])
        assert r0.tmpdir != r1.tmpdir
        assert r0.tmpdir.exists()
        r0.cleanup()
        assert not r0.tmpdir.exists()

    def test_output_paths_differ(self, tmp_path):
        r0 = WorkerResources(0, root=tmp_path, isolate=["output"])
        r1 = WorkerResources(1, root=tmp_path, isolate=["output"])
        assert r0.output_path("out/res.jsonl") != r1.output_path("out/res.jsonl")

    def test_output_not_isolated_when_disabled(self, tmp_path):
        r = WorkerResources(0, root=tmp_path, isolate=["tmpdir"])
        assert r.output_path("out/res.jsonl") == Path("out/res.jsonl")

    def test_state_and_lock_keys_differ(self, tmp_path):
        r0 = WorkerResources(0, root=tmp_path, name="t")
        r1 = WorkerResources(1, root=tmp_path, name="t")
        assert r0.state_key != r1.state_key
        assert r0.lock_name != r1.lock_name

    def test_env_applied_in_context(self, tmp_path, monkeypatch):
        import os

        with WorkerResources(2, root=tmp_path, isolate=["display", "tmpdir"]):
            assert os.environ["DISPLAY"] == ":101"

    def test_unknown_resource_ignored(self, tmp_path):
        r = WorkerResources(0, root=tmp_path, isolate=["tmpdir", "bogus"])
        assert "bogus" not in r.isolate

    def test_negative_index_rejected(self, tmp_path):
        with pytest.raises(ValueError):
            WorkerResources(-1, root=tmp_path)


# ──────────────────────────────────────────────────────────────────────────
# 샤드 출력 / 병합
# ──────────────────────────────────────────────────────────────────────────


class TestSink:
    def test_shards_do_not_overwrite_each_other(self, tmp_path):
        """**핵심 보장** — 워커들이 서로의 결과를 지우면 안 된다."""
        base = tmp_path / "out" / "res.jsonl"
        for w in range(3):
            with ShardSink(base, shard_index=w) as sink:
                for i in range(w, 30, 3):
                    sink.write({"id": i})

        assert len(find_shards(base)) == 3
        assert merge_shards(base) == 30

    def test_merge_dedupes(self, tmp_path):
        """리스 회수로 같은 항목이 두 번 처리됐을 수 있다."""
        base = tmp_path / "res.jsonl"
        with ShardSink(base, shard_index=0) as s:
            s.write({"id": 1})
            s.write({"id": 2})
        with ShardSink(base, shard_index=1) as s:
            s.write({"id": 2})  # 중복
            s.write({"id": 3})
        assert merge_shards(base, dedupe_key="id") == 3

    def test_merge_sorted(self, tmp_path):
        base = tmp_path / "res.jsonl"
        with ShardSink(base, shard_index=0) as s:
            s.write({"id": 3})
        with ShardSink(base, shard_index=1) as s:
            s.write({"id": 1})
        merge_shards(base, sort_key=lambda r: r["id"])
        ids = [json.loads(line)["id"] for line in base.read_text(encoding="utf-8").splitlines()]
        assert ids == [1, 3]

    def test_partial_write_survives_crash(self, tmp_path):
        """append 는 이미 쓴 줄을 잃지 않는다."""
        base = tmp_path / "res.jsonl"
        sink = ShardSink(base, shard_index=0, buffer_size=1)
        sink.write({"id": 1})
        sink.write({"id": 2})
        # close 하지 않고 버림 (크래시 흉내)
        del sink
        assert merge_shards(base) == 2

    def test_cleanup_removes_shards(self, tmp_path):
        base = tmp_path / "res.jsonl"
        with ShardSink(base, shard_index=0) as s:
            s.write({"id": 1})
        merge_shards(base, cleanup=True)
        assert find_shards(base) == []

    def test_shard_counts(self, tmp_path):
        base = tmp_path / "res.jsonl"
        with ShardSink(base, shard_index=0) as s:
            s.write_many([{"i": i} for i in range(5)])
        assert sum(shard_counts(base).values()) == 5

    def test_merge_without_shards_returns_zero(self, tmp_path):
        assert merge_shards(tmp_path / "nothing.jsonl") == 0


# ──────────────────────────────────────────────────────────────────────────
# 적응형 병렬도
# ──────────────────────────────────────────────────────────────────────────


class TestAdaptive:
    def test_throttle_halves_immediately(self):
        ctl = AdaptiveConcurrency(initial=8, max_workers=16, window_sec=0)
        ctl.record_error(1, throttled=True)
        change = ctl.adjust(force=True)
        assert change.current == 4, "레이트리밋은 즉시 감속 신호"

    def test_high_error_rate_halves(self):
        ctl = AdaptiveConcurrency(initial=8, window_sec=0, min_samples=2)
        ctl.record_success(1)
        ctl.record_error(4)
        assert ctl.adjust(force=True).current == 4

    def test_clean_windows_increase_slowly(self):
        ctl = AdaptiveConcurrency(
            initial=2, max_workers=8, window_sec=0, increase_after=2, min_samples=1
        )
        for _ in range(2):
            ctl.record_success(5)
            ctl.adjust(force=True)
        assert ctl.current == 3, "가산 증가 (2배가 아니라 +1)"

    def test_never_below_min_or_above_max(self):
        ctl = AdaptiveConcurrency(
            initial=1, min_workers=1, max_workers=2, window_sec=0, min_samples=1, increase_after=1
        )
        ctl.record_error(10, throttled=True)
        assert ctl.adjust(force=True).current == 1
        for _ in range(5):
            ctl.record_success(5)
            ctl.adjust(force=True)
        assert ctl.current <= 2

    def test_rejects_bad_bounds(self):
        with pytest.raises(ValueError):
            AdaptiveConcurrency(initial=1, min_workers=0)
        with pytest.raises(ValueError):
            AdaptiveConcurrency(initial=1, min_workers=4, max_workers=2)

    def test_snapshot(self):
        ctl = AdaptiveConcurrency(initial=4)
        ctl.record_success(3)
        ctl.record_error(1)
        snap = ctl.snapshot()
        assert snap["current"] == 4 and snap["window_error_rate"] == 0.25


# ──────────────────────────────────────────────────────────────────────────
# 설정
# ──────────────────────────────────────────────────────────────────────────


class TestParallelConfig:
    def test_disabled_by_default(self):
        cfg = load_parallel_config({})
        assert cfg.enabled is False
        assert cfg.workers == 1
        assert cfg.is_active is False

    def test_disabled_forces_single_worker(self):
        cfg = load_parallel_config({"parallel": {"enabled": False, "workers": 8}})
        assert cfg.workers == 1, "꺼져 있으면 워커 수 설정은 무시되어야 한다"

    def test_auto_workers(self):
        cfg = load_parallel_config(
            {"parallel": {"enabled": True, "workers": "auto", "max_workers": 3}}
        )
        assert 1 <= cfg.workers <= 3

    def test_explicit_workers(self):
        cfg = load_parallel_config({"parallel": {"enabled": True, "workers": 4}})
        assert cfg.workers == 4 and cfg.is_active is True

    def test_invalid_strategy_rejected(self):
        with pytest.raises(ValueError, match="strategy"):
            load_parallel_config({"parallel": {"enabled": True, "strategy": "bogus"}})

    def test_invalid_output_mode_rejected(self):
        with pytest.raises(ValueError, match="output.mode"):
            load_parallel_config({"parallel": {"enabled": True, "output": {"mode": "bogus"}}})

    def test_overrides_applied(self):
        cfg = load_parallel_config(
            {"parallel": {"enabled": False}}, overrides={"enabled": True, "workers": 2}
        )
        assert cfg.enabled is True and cfg.workers == 2


class TestParallelValidation:
    def _errors(self, cfg):
        return [m for lvl, m in validate_parallel(cfg) if lvl == "error"]

    def _warnings(self, cfg):
        return [m for lvl, m in validate_parallel(cfg) if lvl == "warning"]

    def test_no_problems_when_disabled(self):
        assert validate_parallel({"parallel": {"enabled": False, "workers": 8}}) == []

    def test_no_parallel_section_is_fine(self):
        assert validate_parallel({}) == []

    def test_single_output_with_many_workers_is_error(self):
        """각 워커가 전체 결과 파일을 덮어쓰면 서로를 지운다."""
        errors = self._errors(
            {"parallel": {"enabled": True, "workers": 4, "output": {"mode": "single"}}}
        )
        assert any("서로를 지웁니다" in m for m in errors)

    def test_quota_shape_with_many_workers_warns(self):
        warnings = self._warnings({"parallel": {"enabled": True, "workers": 4, "shape": "quota"}})
        assert any("처리량이 늘지 않고" in m for m in warnings)

    def test_strategy_none_with_many_workers_is_error(self):
        errors = self._errors({"parallel": {"enabled": True, "workers": 4, "strategy": "none"}})
        assert any("분배 수단이 없어" in m for m in errors)

    def test_memory_budget_exceeded_is_error(self):
        errors = self._errors(
            {
                "parallel": {
                    "enabled": True,
                    "workers": 100,
                    "max_workers": 100,
                    "per_worker_mem_gb": 500,
                }
            }
        )
        assert any("가용 메모리" in m for m in errors)

    def test_shard_with_adaptive_warns(self):
        warnings = self._warnings(
            {
                "parallel": {
                    "enabled": True,
                    "workers": 2,
                    "strategy": "shard",
                    "adaptive": {"enabled": True},
                }
            }
        )
        assert any("적응 제어가 동작하지 않습니다" in m for m in warnings)

    def test_short_lease_warns(self):
        warnings = self._warnings(
            {
                "parallel": {
                    "enabled": True,
                    "workers": 2,
                    "strategy": "queue",
                    "queue": {"lease_sec": 5},
                }
            }
        )
        assert any("중복 처리" in m for m in warnings)

    def test_clean_config_passes(self):
        assert (
            validate_parallel({"parallel": {"enabled": True, "workers": 2, "strategy": "queue"}})
            == []
        )


# ──────────────────────────────────────────────────────────────────────────
# 시계 불연속
# ──────────────────────────────────────────────────────────────────────────


class TestClockDiscontinuity:
    """**핵심 보장** — 시계가 튀어도 리스 판정이 무너지지 않는다.

    `time.time()`(벽시계)은 NTP 동기화·VM 재개·가상화 보정으로 뒤로 갈 수
    있습니다. 실제로 WSL2 에서 1초 이상 역행이 관측됩니다.

    벽시계로 리스를 재면:
      - 뒤로 감 → 리스가 만료되지 않아 죽은 워커의 항목이 회수되지 않는다 (작업 정지)
      - 앞으로 튐 → 리스가 일찍 만료돼 처리 중인 항목이 중복 처리된다

    둘 다 로그에 아무것도 남지 않습니다.
    """

    def test_expired_lease_detected(self):
        from src.runtime.clock import is_expired

        assert is_expired(expires_at=100.0, lease_sec=10, now=101.0) is True
        assert is_expired(expires_at=100.0, lease_sec=10, now=99.0) is False

    def test_far_future_lease_treated_as_stale(self):
        """재부팅으로 단조 시계가 리셋되면 옛 만료 시각이 먼 미래로 보인다.

        그대로 두면 리스가 영원히 풀리지 않아 큐가 멈춘다.
        """
        from src.runtime.clock import is_expired

        assert is_expired(expires_at=999_999.0, lease_sec=10, now=100.0) is True

    def test_elapsed_never_negative(self):
        from src.runtime.clock import elapsed_since

        assert elapsed_since(start=100.0, now=90.0) == 0.0
        assert elapsed_since(start=100.0, now=105.0) == 5.0

    def test_limiter_uses_monotonic_not_wall_clock(self, tmp_path, monkeypatch):
        """벽시계를 뒤로 돌려도 리스 회수가 정상 동작해야 한다."""
        import time as time_module

        limiter = ProcessConcurrencyLimiter(tmp_path / "l.db", "dl", limit=1, lease_sec=0.2)
        assert limiter.try_acquire() is not None

        # 벽시계를 1시간 뒤로 되돌린다 (NTP 역행 흉내)
        real_time = time_module.time
        monkeypatch.setattr(time_module, "time", lambda: real_time() - 3600)

        time_module.sleep(0.35)
        assert limiter.try_acquire() is not None, (
            "벽시계 역행이 리스 회수를 막으면 안 된다 (단조 시계를 써야 한다)"
        )

    def test_workqueue_uses_monotonic_not_wall_clock(self, tmp_path, monkeypatch):
        import time as time_module

        queue = WorkQueue(tmp_path / "w.db", lease_sec=0.2, max_attempts=9)
        queue.enqueue("k")
        queue.claim(owner="dead")

        real_time = time_module.time
        monkeypatch.setattr(time_module, "time", lambda: real_time() - 3600)

        time_module.sleep(0.35)
        assert queue.claim(owner="alive") is not None, (
            "벽시계 역행이 죽은 워커의 항목 회수를 막으면 안 된다"
        )
