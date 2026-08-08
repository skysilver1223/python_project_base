# 대용량 병렬 처리 가이드 (옵션 기능)

무거운 작업을 여러 프로세스로 나눠 처리하는 방법입니다.

> **기본 비활성입니다.** `parallel.enabled: false`(기본)이면 실행 경로·성능·
> 산출물이 켜지 않았을 때와 **완전히 동일**하고, `src/parallel` 은 import 되지도
> 않습니다. 추가 의존성도 없습니다 (`multiprocessing` + `sqlite3` 만 사용).

---

## 0. 켜기 전에 — 멀티프로세스에서 조용히 깨지는 3가지

단일 프로세스에서 잘 도는 코드가 프로세스를 나누는 순간 망가지는 대표 패턴입니다.
**예외도 로그도 남지 않기 때문에** 켜기 전에 반드시 확인하세요.

| 패턴 | 무슨 일이 벌어지는가 | 해법 |
|---|---|---|
| `threading.Lock` / `Semaphore` | **무효화.** 프로세스 경계를 넘지 못해 상한이 실질 N배가 된다 | `ProcessConcurrencyLimiter` |
| JSON 상태 파일 읽기-수정-쓰기 | **갱신 유실.** `os.replace` 는 *파일 교체*만 원자적이다 | `runtime.state` (SQLite) |
| 결과 파일 전체 덮어쓰기 | **상호 삭제.** 각 워커가 자기 몫만 담긴 목록으로 서로를 지운다 | `parallel.sink` (샤드 append) |

```python
# ❌ 프로세스를 나누면 갱신이 사라진다
data = read_json_safe(path)
data["count"] += 1
write_json_atomic(path, data)

# ✅ 트랜잭션으로 보호된다
state.update("count", lambda v: (v or 0) + 1)
```

---

## 1. 무엇을 나눌지부터 정한다

무거운 작업이라고 다 같은 방식으로 나누면 안 됩니다.

| 형태 | 병목 | 병렬 단위 | 상한 결정자 |
|---|---|---|---|
| **CPU 바운드** | CPU·RAM | 프로세스 | `nproc`, 가용RAM ÷ 워커당 사용량 |
| **I/O 바운드** | 네트워크·디스크 대기 | 스레드/async | 커넥션 풀, 상대 서버 허용치 |
| **쿼터 바운드** | 외부 일일·분당 상한 | — | **총 쿼터** |

### 쿼터 바운드는 병렬화의 대상이 아닙니다

외부 API 에 일일 상한이 있다면 워커를 4배로 늘려도 **하루 처리량은 늘지 않습니다.**
늘어나는 것은 429 발생률과 키 소진 속도뿐입니다.

"느리니까 워커를 늘리자"가 가장 하기 쉬운 오판이므로,
설정 검증이 경고합니다.

```yaml
parallel:
  shape: quota
  workers: 4        # ⚠️ validate-config 가 경고합니다
```

진짜 해법은 쿼터를 늘리거나, 실행 시각을 분산하거나, 캐시로 호출 자체를 줄이는 것입니다.

### 워커당 메모리를 반드시 보세요

CPU 코어 수만 보고 워커를 띄우면, 메모리를 많이 쓰는 워크로드에서
스왑에 빠져 **오히려 느려집니다.**

```yaml
parallel:
  workers: auto
  per_worker_mem_gb: 1.5    # 이 값으로 가용 메모리 기준 상한이 계산된다
```

---

## 2. 분배 전략 고르기

| strategy | 동작 | 언제 쓰나 | 한계 |
|---|---|---|---|
| `shard` | 안정 해시로 N등분 | 작업량이 고른 경우 | 스트래글러 보정 불가 |
| `queue` | SQLite lease 큐 | 작업량 편차가 큰 경우 | 큐 파일 I/O |

### shard — 조정 비용 0

```bash
python -m src.cli once --task etl --shard 0/2 &
python -m src.cli once --task etl --shard 1/2 &
```

프로세스 간 통신이 전혀 없습니다. 컨테이너·cron·k8s Job 어디에나 그대로 맞습니다.

분배가 고른지 확인하세요:

```python
from src.parallel.shard import report_balance
print(report_balance(items, 3, key=lambda x: x["id"]))
# #0=98, #1=101, #2=101 (편차 3%)
```

편차가 크면 큐로 바꾸라고 알려줍니다.

### queue — 동적 분배 + 크래시 안전

```yaml
parallel:
  strategy: queue
  queue:
    path: ./state/work.db
    lease_sec: 900        # ★ 항목 하나의 최대 처리 시간보다 넉넉히
    max_attempts: 3
```

핵심은 이 한 쿼리입니다.

```sql
BEGIN IMMEDIATE;
UPDATE work_items
   SET status='running', lease_owner=?, lease_until=?, attempts=attempts+1
 WHERE id = (SELECT id FROM work_items
              WHERE status='pending'
                 OR (status='running' AND lease_until < :now)   -- 죽은 워커 회수
              ORDER BY priority DESC, id LIMIT 1)
RETURNING id, payload;
```

세 가지를 동시에 해결합니다:

1. **원자적 배정** — 두 워커가 같은 항목을 잡을 수 없다
2. **크래시 안전** — 워커가 `kill -9` 로 죽어도 리스 만료 시 자동 회수
3. **동적 부하 분산** — 먼저 끝난 워커가 다음 항목을 즉시 가져간다

> **`lease_sec` 을 짧게 잡지 마세요.** 항목 하나의 최대 처리 시간보다 짧으면,
> 아직 처리 중인 항목을 다른 워커가 회수해 **중복 처리**됩니다.
> 처리가 길어질 수 있다면 중간에 `queue.renew(item)` 을 호출하세요.

---

## 3. ParallelBatchTask

```python
from src.tasks.parallel_batch_task import ParallelBatchTask

class CrawlTask(ParallelBatchTask):
    def load_items(self):
        return [{"id": i, "url": f"https://..."} for i in range(100_000)]

    def item_id(self, item):
        return item["id"]

    def process(self, item):
        return {"id": item["id"], "data": fetch(item["url"])}
        # 반환값은 자동으로 샤드 파일에 기록되고 reduce 에서 병합된다
```

```yaml
parallel:
  enabled: true
  strategy: queue
  shape: io
  workers: 8

active_tasks:
  - name: crawl
    module: src.tasks.crawl
    class: CrawlTask
    mode: oneshot
    replicas: 8
    options:
      output_path: ./out/result.jsonl
```

흐름은 `produce → process×N → reduce` 입니다.

**태스크 코드는 병렬 여부를 몰라도 됩니다.** `parallel.enabled: false` 로 두면
`BatchTask` 와 완전히 동일하게 동작합니다.

---

## 4. 출력 규약 — 전체 덮어쓰기 금지

각 워커는 **자기 샤드 파일에 append 만** 합니다.

```
out/result-shard-00.jsonl   ← 워커 0
out/result-shard-01.jsonl   ← 워커 1
out/result.jsonl            ← reduce 에서 병합
```

서로의 파일을 건드리지 않으므로 락이 필요 없고, 중간에 죽어도 이미 쓴 결과는 남습니다.

```python
from src.parallel.sink import ShardSink, merge_shards

with ShardSink("./out/result.jsonl", shard_index=worker_index) as sink:
    for item in items:
        sink.write(process(item))

# 모든 워커 종료 후 (리더가 1회)
merge_shards("./out/result.jsonl", dedupe_key="id")
```

`dedupe_key` 는 리스 회수로 같은 항목이 두 번 처리됐을 때를 위한 것입니다.

---

## 5. 교차 프로세스 자원 제어

병렬화의 핵심 난점은 **"워커는 늘리되 외부에 가하는 부하는 늘리지 않는 것"**입니다.

```python
from src.runtime.ratelimit import ProcessConcurrencyLimiter

# 워커가 8개든 1개든 동시 다운로드는 전체 합으로 2개를 넘지 않는다
slots = ProcessConcurrencyLimiter("./state/limits.db", "downloads", limit=2)

with slots:
    download(url)
```

리스 방식이라 워커가 갑자기 죽어도 슬롯이 영구히 잠기지 않습니다.

속도 제한도 마찬가지입니다:

```python
from src.runtime.ratelimit import ProcessTokenBucket

bucket = ProcessTokenBucket("./state/limits.db", "api", rate=1.5, burst=3)
bucket.acquire(sleep=task.stop.sleep)   # 중단 가능하게
```

쿼터도 같은 원리로 프로세스 간에 집계가 하나로 유지됩니다 (`runtime.quota`).

---

## 6. 워커 자원 격리

**병렬 사고의 단일 최대 원인은 "두 워커가 같은 전역 자원을 배타 제어 없이 잡는 것"입니다.**

```yaml
parallel:
  isolate: [tmpdir, output, state, port, display]
```

| 자원 | 워커 0 | 워커 1 | 격리 안 하면 |
|---|---|---|---|
| 임시 디렉토리 | `tmp/t-00/` | `tmp/t-01/` | 중간 파일 상호 덮어쓰기 |
| 출력 | `res-00.jsonl` | `res-01.jsonl` | 결과 상호 삭제 |
| 포트 | `8080` | `8081` | 바인드 실패 |
| 디스플레이 | `:99` | `:100` | 서버 충돌 → 렌더링 이상 → **데이터 오염** |
| 상태 키 | `t#0` | `t#1` | 상태 상호 덮어쓰기 |

```python
from src.parallel.resources import WorkerResources

with WorkerResources(index=1, root="./state", isolate=["tmpdir", "display"]) as res:
    driver = make_browser(user_data_dir=res.profile_dir)   # DISPLAY 는 자동 적용
```

`ParallelBatchTask` 는 이걸 자동으로 합니다.

---

## 7. 적응형 병렬도 (선택)

고정 병렬도는 항상 틀립니다. AIMD 로 자동 수렴시킵니다.

```yaml
parallel:
  adaptive:
    enabled: true
    window_sec: 60
    error_rate_threshold: 0.2
```

```
관측 창 에러율 > 임계     →  동시성 ÷ 2   (즉시 감속)
에러 없는 창 3회 연속     →  동시성 + 1   (완만 증가)
가용 메모리 부족          →  동시성 - 1   (OOM 방어)
```

레이트리밋(429)은 표본 수와 무관하게 즉시 감속 신호로 봅니다.

> `strategy: shard` 에서는 동작하지 않습니다 — 정적 샤딩은 실행 중 분배를
> 바꿀 수 없기 때문입니다. `validate-config` 가 경고합니다.

---

## 8. 설정 검증이 잡아주는 모순

```bash
python -m src.cli validate-config
```

| 조합 | 수준 | 이유 |
|---|---|---|
| `workers > 1` + `output.mode: single` | ❌ 에러 | 워커들이 결과 파일을 서로 덮어쓴다 |
| `strategy: none` + `workers > 1` | ❌ 에러 | 분배 수단이 없어 모두 같은 항목을 처리한다 |
| `workers × per_worker_mem_gb > 가용 RAM` | ❌ 에러 | 스왑에 빠져 오히려 느려진다 |
| `shape: quota` + `workers > 1` | ⚠️ 경고 | 처리량이 늘지 않는다 |
| `strategy: shard` + `adaptive` | ⚠️ 경고 | 정적 샤딩은 조절할 수 없다 |
| `queue.lease_sec < 30` | ⚠️ 경고 | 처리 중 항목이 회수돼 중복 처리된다 |

---

## 9. 검증 — 반드시 확인할 두 가지

성능은 덜 나와도 되지만, 아래 둘이 깨지면 **조용한 데이터 손실**이 됩니다.

### 결정성 — 워커 수를 바꿔도 결과가 같은가

```bash
python -m src.cli once --task etl --set parallel.enabled=false
mv out/result.jsonl out/result-single.jsonl

python -m src.cli once --task etl --set parallel.enabled=true --set parallel.workers=8
diff <(sort out/result-single.jsonl) <(sort out/result.jsonl) && echo "결정성 OK"
```

### 크래시 안전 — 워커를 죽여도 유실이 없는가

```bash
python -m src.cli once --task etl --set parallel.workers=4 &
sleep 5 && pkill -9 -f "etl#2"      # 워커 하나를 강제 종료
wait
python -m src.cli once --task etl   # 재실행하면 남은 것만 처리한다
```

큐 상태로 확인:

```python
from src.parallel.workqueue import WorkQueue
q = WorkQueue("./state/work.db")
print(q.stats())          # pending/running/done/failed
print(q.failed_items())   # 실패 원인
```

---

## 10. 성능 함정

| 함정 | 내용 | 대응 |
|---|---|---|
| **fork COW 무효화** | 부모가 큰 자료구조를 들고 fork 하면 CPython 은 refcount 를 건드려 읽기만 해도 페이지가 복사된다 | 큰 데이터를 워커에 물려주지 말 것. 각자 큐·DB 에서 필요한 만큼만 로드 |
| **적재 측 역병목** | 워커 N개가 동시에 DB·검색엔진에 쓰면 그쪽이 병목이 된다 | `ProcessConcurrencyLimiter` 로 적재 동시성 제한 |
| **진행률 집계 비용** | `SharedData` 는 호출당 IPC 왕복. 워커 N개가 초당 갱신하면 그 자체가 병목 | health 는 이미 스로틀링됨. 카운터는 SQLite 집계 |
| **로그 큐 포화** | 워커 N배 → 로그 N배 | `logging.queue_size` 상한, 워커 로그 레벨 조정 |
| **재시도 증폭** | 워커 N개 × 재시도 3회 = 외부에 3N배 부하 | 재시도도 limiter 아래에서. 지터 필수 |
| **`lease_sec` 과소 설정** | 처리 중 항목이 회수돼 중복 처리 | 최대 처리 시간의 2~3배로. 길어지면 `renew()` |

---

## 11. 단계적 도입 권장

한 번에 켜지 마세요.

```
1. parallel.enabled: false 로 정상 동작 확인 (기준선 확보)
2. workers: 2 로 켜고 결정성 확인 (산출물이 같은가)
3. 워커를 죽여 보고 크래시 안전 확인
4. 외부 부하 상한(limiter) 설정 후 실측
5. workers 를 조금씩 올리며 처리량 실측 — 안 늘면 거기가 상한이다
```

특히 5번이 중요합니다. **워커를 늘려도 처리량이 안 늘면 병목이 다른 곳에 있습니다**
(적재 대상, 외부 API, 디스크). 그 상태에서 더 늘리면 상황만 나빠집니다.
