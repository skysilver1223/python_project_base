# 태스크 구현 가이드

## 어떤 기반 클래스를 쓸 것인가

```
항목 목록을 하나씩 처리하는가?
   ├─ 예  → BatchTask     (재개·원장·재시도·동시처리가 딸려온다)
   └─ 아니오 → BaseTask   (루프·구독·서버 등)
```

---

## BaseTask

### 최소 형태

```python
from src.tasks.base_task import BaseTask

class MyTask(BaseTask):
    def task_start(self):
        self.logger.info("한 번 실행하고 끝")
```

### 생명주기

```
setup()  →  task_start()  →  teardown()
                 ↓ 예외
            on_error(exc)  →  teardown()
```

`teardown()` 은 성공·실패·중단 어느 경우에도 실행됩니다.

### 중단 신호를 반드시 처리하세요

```python
def task_start(self):
    while not self.stopping:            # ① 루프 조건
        self.do_work()
        if not self.sleep(60):          # ② time.sleep 대신
            break                       #    False = 중단 신호
```

`time.sleep(60)` 을 쓰면 종료에 최대 60초가 더 걸리고,
유예 시간을 넘기면 SIGKILL 로 강제 종료되어 **작업 중이던 쓰기가 파손**됩니다.

긴 루프 안에서는 중단 지점을 명시할 수 있습니다.

```python
for item in items:
    self.stop.checkpoint()      # 중단 중이면 여기서 빠져나감
    process(item)
```

### 진행 상태 보고

```python
self.health.beat()                                  # 살아 있음
self.health.progress(done=120, total=980, stage="parse")
self.health.note(last_error="ES timeout")
```

`beat()`/`progress()` 를 호출하는 태스크만 "응답 없음" 감지 대상이 됩니다.
`runtime.stale_after_sec` 를 켜두면 멈춘 워커가 자동 재시작됩니다.

### 설정 읽기

```python
interval = self.option("interval", 10)     # options → config → 기본값
```

```yaml
active_tasks:
  - name: my_task
    options:
      interval: 30
```

**하드코딩하지 마세요.** 설정으로 빼야 재배포 없이 조정할 수 있습니다.

---

## 구현 패턴

### 패턴 1: 주기 실행

프로세스 내 스케줄러를 쓰는 편이 낫습니다 — 대기 중 자원을 붙들지 않습니다.

```python
class PollerTask(BaseTask):
    def setup(self):
        self.client = ApiClient(**self.config.get("api", {}))

    def task_start(self):
        self.health.beat()
        data = self.client.fetch()
        self.save(data)

    def teardown(self):
        self.client.close()
```

```yaml
  - name: poller
    module: src.tasks.poller
    class: PollerTask
    mode: schedule
    every: 300              # 또는 schedule: "*/5 * * * *"
    timeout_sec: 240
```

직접 루프를 돌려야 한다면:

```python
def task_start(self):
    while not self.stopping:
        try:
            self._do_work()
        except Exception:
            self.logger.exception("작업 실패")   # 한 회차 실패로 죽지 않게
        if not self.sleep(self.option("interval", 60)):
            break
```

### 패턴 2: 이벤트 구독 (블로킹 클라이언트)

자체 블로킹 루프를 가진 클라이언트를 쓸 때.
`on_stop` 콜백으로 중단 시 연결을 끊습니다.

```python
class EventListenerTask(BaseTask):
    def setup(self):
        cfg = self.config.get("broker", {})
        self._client = SomeBrokerClient(host=cfg["host"])
        self._client.subscribe("events/#", callback=self._on_message)
        # 중단 신호가 오면 블로킹 루프를 끊는다
        self.stop.on_stop(lambda reason: self._client.disconnect())

    def task_start(self):
        self._client.loop_forever()

    def _on_message(self, topic, payload):
        self.health.beat()
        self.logger.info("수신: %s", topic)

    def teardown(self):
        self._client.disconnect()
```

### 패턴 3: DB 폴링

```python
from src.clients.db_client import DbClient

class DbPollerTask(BaseTask):
    def setup(self):
        self.db_config = dict(self.config.get("db", {}))

    def task_start(self):
        while not self.stopping:
            with DbClient(self.db_config) as db:
                rows = db.fetch_all(
                    "SELECT * FROM jobs WHERE status = %s LIMIT %s",
                    ("pending", self.option("batch_size", 100)),
                )
                for row in rows:
                    self.stop.checkpoint()
                    self._handle(row)
                self.health.progress(done=len(rows), stage="poll")
            if not self.sleep(self.option("poll_interval", 30)):
                break
```

### 패턴 4: 외부 API 수집 (쿼터·레이트리밋)

```python
from src.core.errors import RateLimited, RetryableError
from src.runtime.quota import QuotaManager
from src.runtime.ratelimit import TokenBucket
from src.runtime.retry import retry_call
from src.utils.secrets import resolve_secret_list

class ApiCollectorTask(BaseTask):
    def setup(self):
        self.quota = QuotaManager(
            self.option("state_path", "./state/quota.db"),
            service="myapi",
            keys=resolve_secret_list("MYAPI_KEYS"),
            daily_limit=self.option("daily_limit", 1000),
        )
        self.bucket = TokenBucket(rate=self.option("rps", 2))

    def task_start(self):
        for item in self.load_targets():
            self.stop.checkpoint()
            self.bucket.acquire(sleep=self.stop.sleep)
            retry_call(self._fetch, item, attempts=3, sleep=self.stop.sleep)

    def _fetch(self, item):
        key = self.quota.acquire()
        try:
            resp = self.client.get(item.url, api_key=key)
        except TooManyRequests as e:
            self.quota.mark_exhausted(key, reason="429")
            raise RateLimited("쿼터 소진", retry_after=e.retry_after) from e
        self.quota.record_use(key)
        return resp
```

### 패턴 5: 워커 다중화

CPU·I/O 를 많이 쓰는 작업을 여러 프로세스로 나눌 때.

```yaml
  - name: heavy
    module: src.tasks.heavy
    class: HeavyTask
    replicas: 4
```

각 워커는 `self.worker_index` / `self.worker_count` 로 자기 몫을 압니다.
`BatchTask` 는 이 분배를 자동으로 합니다.

**주의** — 워커를 늘려도 외부에 가하는 부하는 늘리면 안 되는 경우,
`ProcessConcurrencyLimiter` 로 **전체 합** 상한을 거세요.
`threading.Semaphore` 는 프로세스 경계를 넘지 못합니다.

```python
from src.runtime.ratelimit import ProcessConcurrencyLimiter

class HeavyTask(BaseTask):
    def setup(self):
        # 워커가 몇 개든 동시 다운로드는 2개를 넘지 않는다
        self.slots = ProcessConcurrencyLimiter(
            "./state/limits.db", "downloads", limit=2
        )

    def task_start(self):
        for item in self.items():
            with self.slots:
                self.download(item)
```

---

## BatchTask

항목 목록을 처리하는 작업의 표준형입니다.

```python
from src.tasks.batch_task import BatchTask
from src.core.errors import FatalError, PermanentFailure, RetryableError

class CollectorTask(BatchTask):
    UNRECOVERABLE_MARKERS = ("not found", "deleted")

    def setup(self):
        self.client = ApiClient()

    def load_items(self):
        return self.client.list_ids()

    def item_id(self, item):
        return item["id"]              # 체크포인트·원장의 키

    def process(self, item):
        resp = self.client.fetch(item["id"])
        if resp.status == 503:
            raise RetryableError("일시적 장애")
        if resp.status == 404:
            raise PermanentFailure("없는 항목", item_id=item["id"])
        if resp.status == 401:
            raise FatalError("인증 실패")     # 배치 전체 중단
        self.save(resp.data)

    def teardown(self):
        self.client.close()
```

### 예외로 의사를 표현하세요

| 예외 | 프레임워크 동작 |
|---|---|
| `RetryableError` | `retry_attempts` 만큼 재시도 |
| `PermanentFailure` | 원장에 영구 실패로 기록, 다음 항목으로 |
| `FatalError` | 배치 전체 중단, 종료 코드 1 |
| 기타 예외 | 실패로 기록, 원장 카운트 증가, 다음 항목으로 |

### 재개 동작

```
1회차: 20건 처리 → 16건 성공, 4건 실패        → exit 3
2회차: 성공 16건 체크포인트로 스킵
       실패 4건 재시도 → 또 실패, 원장 카운트 2 → exit 1
3회차: 원장 상한 도달분 영구 제외 → 할 일 없음  → exit 0
```

전부 성공했을 때만 체크포인트를 비웁니다.
중간에 멈췄다면 남겨야 다음 실행이 이어서 합니다.

### 옵션

```yaml
    options:
      concurrency: 4          # 동시 처리 (기본 1 = 순차)
      retry_attempts: 3
      retry_base_delay: 1.0
      max_failures: 0         # 이 수만큼 실패하면 중단 (0 = 끝까지)
      resume: true            # 체크포인트 사용
      ledger: true            # 실패 원장 사용
      ledger_max_retries: 3
      item_timeout_sec: 0
```

---

## 태스크 전용 CLI 인자

코어는 도메인을 모릅니다. 도메인 인자는 태스크가 선언합니다.

```python
    @classmethod
    def add_arguments(cls, parser):
        parser.add_argument("--region", action="append")
        parser.add_argument("--since")

    def task_start(self):
        regions = self.option("region") or []
```

```bash
python -m src.cli once --task collector --region 서울 --region 부산
```

---

## 등록

`config/config.yaml` 에 추가하면 끝입니다 (`main.py` 수정 금지).

```yaml
active_tasks:
  - name: collector             # 워커 이름 (고유)
    module: src.tasks.collector # 모듈 경로
    class: CollectorTask        # 클래스 이름
    enabled: true
    mode: oneshot               # 선택: daemon | oneshot | schedule
    schedule: "0 7 * * *"       # mode: schedule 일 때
    every: 300                  # 또는 초 단위 주기
    replicas: 4                 # 선택: 워커 다중화
    timeout_sec: 3600           # 선택: 최대 실행 시간
    options:
      batch_size: 500
```

등록 후 반드시 검증하세요.

```bash
python -m src.cli validate-config
```

---

## 체크리스트

**필수**

- [ ] `BaseTask` 또는 `BatchTask` 를 상속했는가?
- [ ] `task_start()` (또는 `load_items`/`process`) 를 구현했는가?
- [ ] `run()` 을 오버라이드하지 **않았는가**?
- [ ] `config.yaml` 의 `active_tasks` 에 등록했는가?
- [ ] `validate-config` 가 통과하는가?

**중단 처리**

- [ ] 루프 조건에 `self.stopping` 을 썼는가?
- [ ] `time.sleep()` 대신 `self.sleep()` 을 썼는가?
- [ ] 블로킹 클라이언트가 있다면 `self.stop.on_stop()` 으로 끊는가?
- [ ] 정리 로직을 `teardown()` 에 넣었는가?

**견고성**

- [ ] 한 회차 실패로 프로세스가 죽지 않게 예외를 잡는가?
- [ ] 재시도 가능한 실패에 `RetryableError` 를 쓰는가?
- [ ] 회복 불가 항목에 `PermanentFailure` 를 쓰는가?
- [ ] 초기화를 `setup()` 으로, 정리를 `teardown()` 으로 분리했는가?

**운영**

- [ ] 로깅은 `self.logger` 를 쓰는가? (`logging.getLogger` 직접 호출 금지)
- [ ] 설정값을 하드코딩하지 않고 `self.option()` 으로 읽는가?
- [ ] 시크릿을 코드나 설정 파일에 평문으로 쓰지 않았는가? (`secrets.py` 사용)
- [ ] 오래 걸리는 작업이라면 `self.health.progress()` 로 진행률을 보고하는가?
- [ ] 새 의존성을 `requirements.txt` 에 추가했는가?

**멀티프로세스** (`replicas > 1` 이거나 여러 프로세스로 실행할 때)

- [ ] 상태 저장에 `runtime.state` (SQLite) 를 쓰는가? (JSON 파일은 갱신이 유실됨)
- [ ] 외부 부하 상한에 `ProcessConcurrencyLimiter` 를 쓰는가?
- [ ] 결과 파일을 전체 덮어쓰지 않고 워커별로 나눠 쓰는가?
