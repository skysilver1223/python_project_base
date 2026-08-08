# 새 기능 추가 워크플로우

## 🤖 1. AI 코딩 어시스턴트에게 명령할 때

### ✅ 좋은 프롬프트

```
src/tasks/__template__.py를 복사해서 매 시간 외부 API에서 주문 목록을 가져와
DB에 적재하는 OrderSyncTask를 만들어줘.
- 항목 리스트를 처리하니까 BatchTask를 상속할 것
- config.yaml의 active_tasks에 등록하고 mode는 schedule, schedule은 "0 * * * *"
- API가 503이면 RetryableError, 404면 PermanentFailure를 던질 것
- 작업 후 validate-config로 검증할 것
```

### ❌ 피해야 할 프롬프트

```
API 연동 기능 추가해줘                    ← 어디에, 어떤 형태로?
main.py에 새 워커 등록하는 코드 넣어줘      ← main.py는 수정 금지
로그 남기는 코드 직접 만들어줘             ← 프레임워크가 이미 제공
sleep 걸어서 5분마다 돌게 해줘             ← schedule 모드를 쓸 것
```

---

## 💻 2. 코드 추가 4단계

### 1단계: 태스크 작성 (`src/tasks/`)

```bash
cp src/tasks/__template__.py src/tasks/order_sync.py
```

항목 리스트를 처리한다면 `BatchTask` 를 상속하세요.
재개·실패원장·재시도·동시처리·실행요약이 이미 들어 있습니다.

```python
# src/tasks/order_sync.py
from src.core.errors import PermanentFailure, RetryableError
from src.tasks.batch_task import BatchTask


class OrderSyncTask(BatchTask):
    def setup(self):
        self.client = OrderApiClient(**self.config.get("order_api", {}))

    def load_items(self):
        return self.client.list_order_ids(since=self.option("since"))

    def process(self, order_id):
        resp = self.client.fetch(order_id)
        if resp.status == 503:
            raise RetryableError("일시적 장애")
        if resp.status == 404:
            raise PermanentFailure("주문 없음", item_id=order_id)
        self.save(resp.data)

    def teardown(self):
        self.client.close()
```

그 외 형태(루프, 구독, 서버)라면 `BaseTask` 를 상속합니다.

```python
class PollerTask(BaseTask):
    def task_start(self):
        while not self.stopping:          # ← time.sleep/while True 금지
            self._do_work()
            if not self.sleep(self.option("interval", 60)):
                break
```

### 2단계: 설정에 등록 (`config/config.yaml`)

**`src/main.py` 는 수정하지 않습니다.** 설정에 추가하면 자동 로드됩니다.

```yaml
active_tasks:
  - name: order_sync
    module: src.tasks.order_sync
    class: OrderSyncTask
    enabled: true
    mode: schedule
    schedule: "0 * * * *"        # 매시 정각
    timeout_sec: 3000
    options:
      concurrency: 4
      retry_attempts: 3

order_api:
  base_url: "${ORDER_API_URL:-https://api.example.com}"
  token: "secret://ORDER_API_TOKEN"
```

환경별로 다르게 하려면 `config/config.prod.yaml` 에 덮어쓸 값만 씁니다.

```yaml
# config/config.prod.yaml
active_tasks:
  - name: order_sync
    options:
      concurrency: 8
```

### 3단계: 의존성 추가 (`requirements.txt`)

```bash
echo "httpx>=0.27" >> requirements.txt
pip install -r requirements.txt
```

> 베이스 자체의 의존성(`PyYAML`)과 프로젝트 고유 의존성을 섞지 마세요.
> 주석으로 구분해 두면 나중에 베이스를 갱신할 때 충돌이 줄어듭니다.

### 4단계: 검증 및 실행

```bash
# 1. 설정 검증 — 기동 전에 항상
python -m src.cli validate-config

# 2. 태스크 목록 확인
python -m src.cli list-tasks

# 3. 1회 실행해 보기 (가장 빠른 피드백)
python -m src.cli once --task order_sync

# 4. 로그 레벨을 올려 자세히 보기
python -m src.cli once --task order_sync --set logging.level=DEBUG

# 5. 기존 테스트가 깨지지 않았는지
python -m pytest tests/ -q

# 6. 상주 실행
./scripts/run.sh restart
./scripts/run.sh status
```

---

## 🔧 3. 실행 형태 고르기

| 상황 | 모드 | 설정 |
|---|---|---|
| cron 으로 하루 한 번 | `oneshot` | crontab 에 `run.sh once <태스크>` |
| 프로세스 안에서 주기 실행 | `schedule` | `schedule: "0 3 * * *"` 또는 `every: 300` |
| 계속 떠 있어야 함 | `daemon` | (기본값) |
| 무거워서 나눠 처리 | 아무거나 + `replicas` | `replicas: 4` |

```bash
# cron 등록 — 실패하면 0이 아닌 코드가 나오므로 감시 도구가 안다
0 7 * * * cd /path/to/project && ./scripts/run.sh once order_sync
```

---

## 🆕 4. 새 클라이언트 추가

```python
# src/clients/cache_client.py
import logging
from typing import Any, Optional

logger = logging.getLogger(__name__)

try:
    import redis
except ImportError:            # 선택적 의존성
    redis = None


class CacheClient:
    def __init__(self, host: str = "localhost", port: int = 6379, **kwargs: Any):
        if redis is None:
            raise ImportError("redis 가 필요합니다. pip install redis")
        self._client = redis.Redis(host=host, port=port, **kwargs)

    def get(self, key: str) -> Optional[bytes]:
        return self._client.get(key)

    def close(self) -> None:
        self._client.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
```

원칙:

- 선택적 의존성은 `try/except ImportError` 로 감싸고, 없을 때 **명확한 메시지**로 실패.
- 실패를 `None` 이나 `[]` 로 삼키지 말 것 — `RetryableError` / `FatalError` 로 분류.
- 컨텍스트 매니저를 제공할 것.
- 태스크의 `setup()` 에서 만들고 `teardown()` 에서 닫을 것.

---

## ⚠️ 5. 트러블슈팅

### 설정 변경이 반영되지 않을 때

```bash
python -m src.cli validate-config      # 먼저 검증
python -m src.cli list-tasks           # 태스크가 활성인지 확인
echo $APP_ENV                          # 환경별 파일이 덮어쓰고 있지 않은지
```

`--set` 으로 즉석 확인:

```bash
python -m src.cli once --task order_sync --set logging.level=DEBUG
```

### 프로세스가 stop 후에도 남아있을 때

```bash
./scripts/run.sh status                # PGID 확인
ps -e -o pid=,pgid=,args= | awk '$2 == <PGID>'
kill -9 -<PGID>                        # 프로세스 그룹째 정리
rm -f pid/run.pid pid/run.pgid
```

### 워커가 계속 크래시되며 재시작될 때

```bash
grep -E "재시작|예외|ERROR" logs/run.log | tail -30
python -m src.cli status                # restart_count 확인
```

연속 실패가 `max_restart_count` 를 넘으면 재시작을 포기하고
`gave_up` 상태가 됩니다. 원인을 고친 뒤 재기동하세요.

### 워커가 살아 있는데 아무 일도 안 할 때

`runtime.stale_after_sec` 를 켜면 heartbeat 가 끊긴 워커를 자동 재시작합니다.
단 태스크가 `self.health.beat()` 을 호출해야 동작합니다.

```yaml
runtime:
  stale_after_sec: 300
```

### 배치가 같은 항목을 계속 재시도할 때

```bash
python -m src.cli status                # 진행률·최근 오류 확인
```

실패 원장을 확인·초기화하려면:

```python
from src.runtime.ledger import FailureLedger
ledger = FailureLedger("./state/order_sync.ledger.db")
print(ledger.summary())
ledger.reset_permanent()      # 원인을 고친 뒤 재시도 허용
```

### 처음부터 다시 실행하고 싶을 때

```bash
rm -rf state/<태스크명>.checkpoint.db
```

---

## 📋 체크리스트

- [ ] `src/tasks/` 에 태스크를 만들었는가? (`main.py` 수정 안 함)
- [ ] `BaseTask` / `BatchTask` 중 맞는 것을 상속했는가?
- [ ] `config.yaml` 의 `active_tasks` 에 등록했는가?
- [ ] `validate-config` 가 통과하는가?
- [ ] `once` 로 1회 실행해 확인했는가?
- [ ] 루프에 `self.stopping` 과 `self.sleep()` 을 썼는가?
- [ ] 설정값을 하드코딩하지 않았는가?
- [ ] 시크릿을 평문으로 두지 않았는가?
- [ ] 새 의존성을 `requirements.txt` 에 추가했는가?
- [ ] `pytest tests/` 가 통과하는가?
