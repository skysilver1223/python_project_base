# API 레퍼런스

공개 API의 시그니처 모음입니다. 상세한 설명과 배경은 각 모듈의 독스트링에 있습니다.

---

## src.cli

```bash
python -m src.cli run [--mode MODE] [--task NAME]...   # 실행
python -m src.cli once [--task NAME]...                # 1회 실행
python -m src.cli status                               # 상태 요약
python -m src.cli validate-config                      # 설정 검증
python -m src.cli list-tasks                           # 태스크 목록

# 공통 옵션 (서브커맨드 앞뒤 어디에나)
  --config-dir DIR
  --set KEY.PATH=VALUE      # 여러 번 지정 가능
```

```python
from src.cli import main
exit_code = main(["once", "--task", "collector"])
```

---

## src.core.errors

| 예외 | 상속 | 의미 |
|---|---|---|
| `BaseProjectError` | Exception | 최상위 |
| `ConfigError` | BaseProjectError | 설정 불량 |
| `TaskLoadError` | BaseProjectError | 태스크 로드 실패 |
| `FatalError` | BaseProjectError | 재시도 무의미, 즉시 중단 |
| `RetryableError` | BaseProjectError | 일시적 실패 (`retry_after` 속성) |
| `OperationTimeout` | RetryableError | 제한 시간 초과 |
| `RateLimited` | RetryableError | 429 등 |
| `QuotaExceeded` | BaseProjectError | 쿼터 소진 (`reset_at`, `key_hint`) |
| `PermanentFailure` | BaseProjectError | 이 항목만 영구 실패 (`item_id`) |
| `GracefulExit` | **BaseException** | 중단 신호 |

```python
is_retryable(exc) -> bool
```

---

## src.core.lifecycle

### `ExitCode` (IntEnum)

`OK=0` `RUNTIME_ERROR=1` `CONFIG_ERROR=2` `PARTIAL_FAILURE=3` `INTERRUPTED=130`

### `ShutdownContext`

```python
ShutdownContext(name="", signals=None, install_handlers=True)
```

| 멤버 | 설명 |
|---|---|
| `.stopping` → bool | 중단이 요청되었는가 |
| `.reason` → str \| None | 중단 사유 |
| `.sleep(seconds)` → bool | `time.sleep` 대체. True=다 잠, False=중단됨 |
| `.wait(timeout=None)` → bool | 중단 신호 대기 |
| `.checkpoint()` | 중단 중이면 `GracefulExit` |
| `.request_stop(reason)` | 외부에서 중단 요청 |
| `.on_stop(callback)` | 중단 시 콜백 (블로킹 클라이언트 끊기 용) |
| `.install()` / `.uninstall()` | 시그널 핸들러 |

```python
exit_code_for(exc) -> ExitCode
```

---

## src.core.config

```python
load_config(config_dir="./config", config_filename="config.yaml",
            env_var="APP_ENV", overrides=None, expand_env=True) -> dict
get_config() -> Mapping          # 읽기 전용 뷰 (캐시됨)
get_config_mutable() -> dict     # deepcopy
get_value(key_path, default=None) -> Any
dig(data, key_path, default=None) -> Any
validate(config=None) -> list[tuple[str, str]]   # [("error"|"warning", 메시지)]
set_config(data)  /  reset()  /  is_loaded() -> bool
apply_override(target, key_path, value)          # 숫자 키는 리스트 인덱스
collect_env_overrides(prefix="APP__") -> dict   # APP__A__B=x → {"a.b": x}
```

설정 우선순위: `config.yaml` → `config.{APP_ENV}.yaml` → `${VAR}` 치환
→ `APP__*` 환경변수 → CLI `--set`

---

## src.core.logger

```python
setup_logging(log_dir="./logs", log_level="INFO", log_filename="run.log",
              max_bytes=10*1024*1024, backup_count=20, when="midnight",
              interval=1, use_timed_rotation=True, multi_process=True,
              console=True, to_file=True, queue_size=10000,
              context=None) -> Queue

setup_logging_from_config(config, *, multi_process=True,
                          context=None, log_dir_override=None) -> Queue

setup_worker_logging(log_queue, log_level="INFO", context=None)
shutdown_logging()
is_configured() -> bool
get_log_queue() -> Queue | None
new_run_id() -> str
```

| 클래스 | 설명 |
|---|---|
| `ContextFilter(context)` | 레코드에 `task`/`worker` 등을 붙임 |
| `BoundedQueueHandler(queue)` | 큐가 차면 드롭하고 카운트 (`.dropped`) |

---

## src.core.health

### `HealthReporter` (워커용)

```python
HealthReporter(health_dir, name, min_interval=5.0, enabled=True)
.beat(force=False)                                   # stale 판정 옵트인
.progress(done=None, total=None, stage=None, force=False)
.increment(n=1, force=False)
.note(force=False, **fields)
.close(status="stopped")
```

### `HealthRegistry` (슈퍼바이저용)

```python
HealthRegistry(health_dir, stale_after=0.0)
.read_worker(name) -> dict | None
.is_stale(name, grace=0.0) -> bool
.stale_workers(names) -> list[str]
.snapshot(names) -> dict
.forget(name)
.write_summary(data)  /  .read_summary() -> dict | None
```

```python
format_summary(summary) -> str      # CLI status 출력용

evaluate(summary, *, max_age_sec=60.0, now=None) -> (status, reason)
# status: "healthy" | "degraded" | "unhealthy" | "unknown"
# 컨테이너 healthcheck 가 쓰는 판정
```

---

## src.core.process_manager

```python
ProcessManager(log_queue=None, health_check_path=None, max_restart_count=10,
               restart_delay=3.0, *, health_dir=None, max_restart_delay=300.0,
               healthy_uptime_sec=300.0, stale_after=0.0,
               shutdown_grace_sec=20.0, project_name="", mode="daemon",
               restart_policy="always")     # always | on-failure

.add_worker(name, target, args=(), kwargs=None)
.add_worker_group(name, factory, replicas=1) -> list[str]
.start_all()
.supervise(check_interval=5.0)        # 블로킹
.stop_all()
.all_finished() -> bool
.exit_codes() -> dict[str, int | None]
.worker_names -> list[str]
.stopping -> bool
```

```python
configure_start_method(method=None) -> str    # fork | spawn | forkserver
```

---

## src.core.export

```python
export_project(source, target, config, *, new_name=None, keep_git=False,
               keep_venv=False, dry_run=False, force=False) -> ExportPlan
reset_project(source, config, *, dry_run=False, include_caches=True) -> ResetResult
resolve_runtime_dirs(config, source) -> list[Path]   # 설정에서 읽는다

ExportPlan:  .copied_files .copied_bytes .excluded_secrets
             .excluded_runtime .excluded_artifacts .summary()
ResetResult: .removed .freed_bytes .skipped_running .summary()

render_dockerignore(config, source=".") -> str   # export 패턴에서 생성
write_dockerignore(config, source=".", *, dry_run=False) -> str

SECRET_PATTERNS       # 절대 복사 금지 (secrets/ .env *.pem …)
ARTIFACT_PATTERNS     # export 제외 + reset 삭제 (캐시·빌드)
EXPORT_ONLY_PATTERNS  # export 만 제외 (graphify-out 등 재생성 비용 큰 것)
VENV_PATTERNS
```

제외 대상은 **설정의 `paths.*` 에서 해석**합니다. 고정 목록이 아니므로
`paths.state` 를 바꿔도 따라갑니다.

---

## src.core.registry

```python
register_mode(name)                    # 데코레이터
get_mode(name) -> Callable | None
available_modes() -> list[str]

register_log_handler(factory)          # (config) -> Handler | None
build_extra_log_handlers(config) -> list

register_config_source(loader)         # (config) -> dict
apply_config_sources(config) -> dict

hooks.before_task(fn)                  # (task_name)
hooks.after_task(fn)                   # (task_name, exit_code)
hooks.on_error(fn)                     # (task_name, exc)

load_extensions(module_paths) -> list[str]
reset()
```

---

## src.core.loader / bootstrap / context

```python
# loader
TaskSpec(name, module, class_name, enabled, mode, schedule, every,
         replicas, timeout_sec, options, task_class)
parse_specs(config, only=None) -> list[TaskSpec]
load_specs(config, only=None) -> list[TaskSpec]      # 클래스 임포트까지
make_task(spec, config, **kwargs) -> BaseTask

# bootstrap
bootstrap(*, config_dir, overrides, mode, only_tasks,
          cli_options, need_shared_data) -> RunContext
load_and_validate(config_dir, overrides, strict=True) -> (dict, problems)
resolve_paths(config) -> dict          # logs / health / state
shutdown(context)

# context
RunContext(config, specs, log_queue, shared_data, health_dir,
           project_name, mode, log_level, cli_options, mode_forced=False)
.mode_for(spec) -> str      # CLI 강제 > 태스크 설정 > 전역
.make_task(spec, worker_index=0, worker_count=1)
.task_factory(spec)
.build_manager(mode_name=None)
```

---

## src.tasks.base_task

```python
BaseTask(name, config, shared_data=None, log_queue=None, *,
         options=None, worker_index=0, worker_count=1,
         health_dir=None, log_level="INFO", run_mode="daemon")
```

**프레임워크가 호출** (직접 호출 금지)

| 메서드 | 설명 |
|---|---|
| `run()` → int | 워커 진입점. 종료 코드 반환 |
| `run_as_process()` | `Process` target 용 래퍼 |

**구현 지점**

| 메서드 | 필수 | 설명 |
|---|---|---|
| `task_start()` | ✅ | 본체 |
| `setup()` | | 1회 초기화 |
| `teardown()` | | 정리 (반드시 실행됨) |
| `on_error(exc)` | | 실패 훅 |
| `add_arguments(parser)` | | 태스크 전용 CLI 인자 (classmethod) |

**속성·헬퍼**

| 이름 | 설명 |
|---|---|
| `self.logger` | 로거 |
| `self.config` | 전체 설정 (읽기 전용) |
| `self.options` | 태스크 전용 설정 |
| `self.shared_data` | 프로세스 간 공유 저장소 |
| `self.stop` | `ShutdownContext` |
| `self.health` | `HealthReporter` |
| `self.worker_index` / `self.worker_count` | 워커 그룹 정보 |
| `self.run_mode` | 실효 실행 모드 (설정이 아니라 **실제 적용된** 모드) |
| `self.stopping` → bool | 중단 요청 여부 |
| `self.option(key, default)` | 옵션 조회 (options → config → default) |
| `self.sleep(seconds)` → bool | heartbeat + 중단 가능한 대기 |

---

## src.tasks.batch_task

```python
class BatchTask(BaseTask):
    UNRECOVERABLE_MARKERS: Sequence[str] = ()

    def load_items(self) -> Iterable      # 필수
    def process(self, item) -> Any        # 필수
    def item_id(self, item) -> Any        # 선택 (기본: dict 의 id/key/name)
    def on_batch_start(self, items)       # 선택
    def on_batch_end(self, metrics)       # 선택
```

**옵션** (`active_tasks[].options`)

| 키 | 기본 | 설명 |
|---|---|---|
| `concurrency` | 1 | 동시 처리 수 |
| `retry_attempts` | 1 | 항목별 시도 횟수 |
| `retry_base_delay` | 1.0 | 재시도 첫 대기 |
| `max_failures` | 0 | 이 수만큼 실패하면 중단 (0=끝까지) |
| `resume` | true | 체크포인트 사용 |
| `ledger` | true | 실패 원장 사용 |
| `ledger_max_retries` | 3 | 영구 실패 판정 임계 |
| `item_timeout_sec` | 0 | 항목별 결과 대기 상한 |
| `run_id` | None | 회차 식별자 |

**속성**: `self.checkpoint`, `self.ledger`, `self.metrics`, `self.concurrency`

---

## src.runtime.state

```python
open_state(path, backend="auto", table="state") -> BaseStateStore
# auto: .json → 파일 / 그 외 → SQLite (멀티프로세스 안전)

.get(key, default=None)  /  .set(key, value)  /  .delete(key) -> bool
.keys() -> list  /  .all() -> dict  /  .clear()
.update(key, fn, default=None) -> Any      # 원자적 read-modify-write
.increment(key, amount=1) -> int
.setdefault(key, default) -> Any
.reset_if_new_day(tz=None) -> bool
.close()

state_path(config, filename) -> Path
kst() -> timezone
```

---

## src.runtime.checkpoint

```python
Checkpoint(path=None, run_id=None, store=None)
.mark(item_id, value=True)  /  .mark_many(ids) -> int  /  .unmark(id) -> bool
.done(item_id) -> bool  /  .result(item_id, default=None)
.pending(item_ids) -> list          # 순서 유지
.completed_ids() -> list  /  .completed_count -> int
.progress(total=None) -> dict
.finish()      # 회차 완료 (전부 성공했을 때만)
.reset()  /  .close()
```

---

## src.runtime.ledger

```python
FailureLedger(path=None, max_retries=3, unrecoverable_markers=None, store=None)
.should_skip(item_id) -> bool
.record_failure(item_id, reason="", exc=None) -> bool   # True=permanent 됨
.record_success(item_id)
.mark_permanent(item_id, reason="")  /  .forget(item_id) -> bool
.fail_count(item_id) -> int  /  .reason(item_id) -> str | None
.permanent_ids() -> list  /  .pending_ids() -> list
.filter_pending(item_ids) -> list
.reset_permanent() -> int
.summary() -> dict
.add_unrecoverable_markers(markers)
```

---

## src.runtime.quota

```python
QuotaManager(path=None, service="default", keys=None, daily_limit=0,
             tz=None, store=None)
.acquire(required=True) -> str | None       # 라운드로빈
.record_use(api_key, count=1) -> int
.mark_exhausted(api_key, reset_at=None, reason="")   # 사용량은 보존됨
.release(api_key)
.is_available(api_key) -> bool  /  .used(api_key) -> int
.available_keys() -> list  /  .headroom() -> int | None
.summary() -> dict                          # 키 원문 미포함

KeyRotator(keys).next() -> str
```

---

## src.runtime.retry

```python
retry_call(fn, *args, attempts=3, base_delay=1.0, max_delay=60.0,
           jitter=0.25, retry_on=RetryableError, on_retry=None,
           sleep=None, **kwargs) -> Any

@retry(attempts=3, base_delay=1.0, max_delay=60.0, jitter=0.25,
       retry_on=RetryableError, on_retry=None)

compute_delay(attempt, base_delay, max_delay, jitter) -> float
parse_retry_after(value) -> float | None

RetryExhausted(RetryableError)      # .attempts, .last_error
```

---

## src.runtime.ratelimit

```python
TokenBucket(rate, burst=None)
.try_acquire(tokens=1.0) -> bool
.acquire(tokens=1.0, timeout=None, sleep=None) -> bool

ConcurrencyLimiter(limit)
.acquire(timeout=None) -> bool  /  .release()

ProcessConcurrencyLimiter(path, name, limit, lease_sec=600.0)
.try_acquire() -> str | None        # 토큰
.acquire(timeout=None, poll_interval=0.2, sleep=None) -> str | None
.release(token)  /  .renew(token) -> bool  /  .in_use() -> int

ProcessTokenBucket(path, name, rate, burst=None)
.try_acquire(tokens=1.0) -> bool  /  .acquire(...) -> bool

build_limiter(config, name, state_dir=None) -> ProcessConcurrencyLimiter | None
```

모두 컨텍스트 매니저로 쓸 수 있습니다.

---

## src.runtime.pool

```python
map_concurrent(fn, items, *, workers=4, key=None, retry_attempts=1,
               retry_base_delay=1.0, retry_on=RetryableError,
               per_item_timeout=None, total_timeout=None,
               on_progress=None, on_result=None, on_error=None,
               stop=None, stop_on_error=False, limiter=None) -> MapResult

MapResult: .results .errors .timed_out .skipped .duration .stopped_early
           .succeeded .failed .total .summary() .raise_if_all_failed()

chunked(items, size) -> Iterable
```

> `per_item_timeout` 은 **결과 대기를 포기**하는 것이지 실행 중인 함수를
> 중단시키지 못합니다. 진짜 중단이 필요하면 프로세스 격리가 필요합니다.

---

## src.runtime.metrics

```python
RunMetrics(name, output_dir=None, run_id=None, keep=30)
.success(n=1)  /  .failure(reason="미상", n=1)  /  .skip(reason, n=1)  /  .retry(n=1)
.set(**fields)
.stage(name)                  # 컨텍스트 매니저
.start_stage(name)  /  .end_stage(name)
.finish(log=True) -> dict
.to_dict() -> dict  /  .log_summary()
.duration -> float  /  .success_rate -> float | None
```

---

## src.parallel  (옵션 기능)

기본 비활성입니다. `parallel.enabled: false` 면 import 되지 않습니다.

### shape — 워크로드 형태

```python
WorkloadShape.CPU_BOUND | IO_BOUND | QUOTA_BOUND
WorkloadShape.parse(value) -> WorkloadShape

suggest_workers(shape, *, max_workers=None, per_worker_mem_gb=None,
                io_pool_size=None, warn=True) -> int
check_memory_budget(workers, per_worker_mem_gb) -> (bool, str)
cpu_count() -> int
available_memory_gb() -> float | None
describe_host() -> str
```

### shard — 정적 샤딩

```python
shard_of(value, shard_count) -> int          # 결정적 (프로세스 간 동일)

ShardSpec(index, count)
ShardSpec.parse("2/7") -> ShardSpec
.owns(value) -> bool
.select(items, key=None) -> list             # 순서 유지
.suffix() -> str                             # "-shard-02"
.is_whole -> bool

distribution(items, shard_count, key=None) -> list[int]
report_balance(items, shard_count, key=None) -> str
```

### workqueue — 동적 작업 큐

```python
WorkQueue(path, lease_sec=900.0, max_attempts=3, run_id=None)

.enqueue(key, payload=None, priority=0) -> bool        # 멱등
.enqueue_many(items) -> int                            # [{"key","payload","priority"}]
.claim(owner=None) -> WorkItem | None                  # 원자적 배정 + 만료 회수
.claim_batch(size, owner=None) -> list[WorkItem]
.renew(item) -> bool                                   # 리스 연장
.complete(item, result=None) -> bool
.fail(item, reason="", permanent=False) -> bool
.release(item) -> bool                                 # 반납 (시도 횟수 복원)
.stats() -> dict  /  .remaining() -> int  /  .is_empty() -> bool
.failed_items(limit=100) -> list  /  .reset_failed() -> int
.reclaim_expired() -> int  /  .clear()  /  .close()

WorkItem: .id .key .payload .attempts .priority .lease_token
```

### resources — 워커 자원 격리

```python
WorkerResources(index, root="./state", name="worker", isolate=None, *,
                port_base=8080, display_base=99, cleanup_tmp=True)
.port -> int  /  .display -> str  /  .tmpdir -> Path  /  .profile_dir -> Path
.output_path(base, suffix=".jsonl") -> Path
.slot -> str  /  .state_key -> str  /  .lock_name -> str
.env() -> dict  /  .apply_env() -> dict  /  .cleanup()  /  .describe() -> str

KNOWN_RESOURCES = ("tmpdir","output","port","display","profile","state","lock")
```

### sink — 샤드 출력·병합

```python
ShardSink(base_path, shard_index=0, *, buffer_size=100, truncate=False)
.write(record)  /  .write_many(records) -> int  /  .flush()  /  .close()
.count -> int

shard_path(base, shard_index, width=2) -> Path
find_shards(base) -> list[Path]
iter_all_shards(base) -> Iterator
merge_shards(base, *, dedupe_key=None, sort_key=None,
             output_format="jsonl", cleanup=False) -> int
shard_counts(base) -> dict[str, int]
```

### adaptive — 병렬도 자동 조절

```python
AdaptiveConcurrency(initial=4, *, max_workers=16, min_workers=1,
                    window_sec=60.0, error_rate_threshold=0.2,
                    increase_after=3, min_samples=5, memory_floor_gb=None)
.current -> int
.record_success(n=1)  /  .record_error(n=1, throttled=False)
.should_adjust() -> bool  /  .adjust(force=False) -> ConcurrencyChange
.snapshot() -> dict
```

### config — 병렬 설정

```python
load_parallel_config(config, *, overrides=None) -> ParallelConfig
validate_parallel(config) -> list[tuple[str, str]]

ParallelConfig: .enabled .strategy .shape .workers .max_workers
                .per_worker_mem_gb .isolate .queue .adaptive .output
                .is_active -> bool  .describe() -> str
```

---

## src.tasks.parallel_batch_task

```python
class ParallelBatchTask(BatchTask):
    def load_items(self) -> Iterable       # 필수 (또는 produce)
    def process(self, item) -> Any         # 필수
    def produce(self) -> Iterable          # 선택 (기본: load_items)
    def reduce(self, output_path, shard_files)   # 선택 (기본: merge_shards)
    def should_write_output(self, item, result) -> bool   # 선택
```

**속성**: `self.parallel`(ParallelConfig), `self.resources`, `self.sink`, `self.queue`

---

## src.tasks.consumer_task

```python
class ConsumerTask(BaseTask):
    def handle(self, message: WorkItem) -> Any   # 필수. **멱등해야 함**
    def make_source(self) -> QueueLike           # 선택 (기본: 내장 SQLite 큐)
    def on_dead_letter(self, message, reason)    # 선택
```

**옵션**

| 키 | 기본 | 설명 |
|---|---|---|
| `source` | — | 큐 경로 (필수, 또는 `make_source()` 구현) |
| `dlq` | None | 회복 불가 메시지 격리 경로 |
| `prefetch` | 1 | 한 번에 받는 메시지 수 (백프레셔) |
| `max_attempts` | 3 | 초과 시 DLQ |
| `idle_sleep` | 1.0 | 큐가 비었을 때 대기 |
| `drain` | oneshot이면 true | 큐가 비면 종료 |
| `max_messages` | 0 | 이만큼 처리하면 종료 (0=무제한) |
| `max_runtime_sec` | 0 | 이 시간이 지나면 종료 |

---

## src.clients.base

```python
# typing.Protocol — 상속 없이 시그니처만 맞으면 만족한다
HttpLike        .get .post .put .delete .close
StoreLike       .fetch_all .fetch_one .execute .close
BulkStoreLike   + .bulk_insert
CacheLike       .get .set .delete .close
QueueLike       .receive .ack .nack .close
Closeable       .close

close_quietly(*resources)      # teardown 에서 조용히 정리
```

---

## src.utils.atomic_io

```python
write_json_atomic(path, obj, *, indent=2, ensure_ascii=False,
                  sort_keys=False, fsync=False, default=str)
write_text_atomic(path, text, *, encoding="utf-8", fsync=False)
write_bytes_atomic(path, data, *, fsync=False)
read_json_safe(path, default=None) -> Any
append_jsonl(path, obj, *, ensure_ascii=False)
iter_jsonl(path) -> Iterator
```

> 파일 교체만 원자적입니다. 멀티프로세스 read-modify-write 에는
> `runtime.state` 를 쓰십시오.

---

## src.utils.secrets

```python
resolve_secret(name, default=None, required=True) -> str | None
resolve_secret_list(name, separator=",", required=True) -> list[str]
expand_secrets(value) -> Any          # "secret://NAME" 치환
mask(value, keep=4) -> str

SecretNotFound(ConfigError)
```

찾는 순서: 환경변수 → `<NAME>_FILE` → `secrets/<NAME>` → `secrets/secrets.json`

---

## src.utils.cron

```python
CronSchedule(expression)              # "분 시 일 월 요일", @daily 등 별칭
.matches(dt) -> bool
.next_after(dt) -> datetime | None
.seconds_until_next(now=None) -> float | None

IntervalSchedule(seconds, run_at_start=True)
.seconds_until_next(now=None) -> float  /  .mark_ran()

build_schedule(cron_expression=None, every_seconds=None)
CronError(ValueError)
```

---

## src.utils.timestamp

| 함수 | 반환 | 설명 |
|---|---|---|
| `get_now()` | datetime | 현재 로컬 시간 |
| `get_now_timestamp()` | float | POSIX timestamp |
| `get_utc_now()` | datetime | UTC (aware) |
| `get_utc_now_string(fmt)` | str | UTC 문자열 |
| `get_file_date(fmt)` | str | 파일명용 날짜 |
| `unix_to_utc_string(ts, fmt)` | str | Unix → UTC |
| `time_gap_seconds(t1, t2, fmt)` | float | 두 시간 차 |
| `format_duration(seconds)` | str | "1시간 2분 3초" |

---

## src.clients

```python
HttpClient(timeout=30.0 | (connect, read), max_retries=3, backoff_factor=0.5,
           default_headers=None, *, pool_connections=10, pool_maxsize=20,
           raise_on_error=True, raise_for_status=True)
.get/.post/.put/.patch/.delete(url, **kw) -> Response
.request(method, url, **kw) -> Response
.close()

# 실패를 분류해 던진다 (raise_on_error=True 기본)
#   429 → RateLimited(retry_after=...)   5xx/타임아웃/연결실패 → RetryableError
#   그 외 4xx → FatalError
RETRYABLE_STATUS = (408, 425, 429, 500, 502, 503, 504)

DbClient(db_config, *, pool_size=0, autocommit=True, raise_on_error=True)
.connect()  /  .close()
.fetch_all(query, params=None) -> list[dict]
.fetch_one(query, params=None) -> dict | None
.fetch_iter(query, params=None, batch_size=1000) -> Iterator[dict]   # 스트리밍
.execute(query, params=None) -> int                                  # 영향 행 수
.execute_many(query, param_list) -> int
.bulk_insert(table, rows, *, on_conflict=None, page_size=1000) -> int
with db.transaction(): ...                                           # 원자적 묶음
```

> 선택적 의존성입니다 — `pip install -e ".[http,db]"`.
> `raise_on_error=False` 로 옛 동작(None/빈 결과)을 유지할 수 있습니다.
