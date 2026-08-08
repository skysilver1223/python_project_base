# 확장 지점

`AGENTS.md` 는 `src/core/` 수정을 금지합니다. 그 규칙이 지켜지려면
**코어를 고치지 않고도 동작을 바꿀 수 있어야** 합니다.
이 문서는 코어가 공식적으로 제공하는 확장 지점을 정리합니다.

확장 지점이 없으면 규칙은 반드시 깨집니다 — 필요한 기능이 생겼는데
바꿀 방법이 없으면 결국 코어를 고치게 되고, 그때부터 그 프로젝트는
베이스에서 갈라져 나갑니다.

## 확장 코드는 어디에 두는가

`config.yaml` 의 `runtime.extensions` 에 모듈 경로를 나열하면
기동 시 임포트되어 등록 코드가 실행됩니다.

```yaml
runtime:
  extensions:
    - src.extensions.reporting
    - src.extensions.remote_config
```

---

## 1. 태스크 등록

가장 기본적인 확장입니다. `main.py` 를 건드리지 않습니다.

```yaml
active_tasks:
  - name: my_task
    module: src.tasks.my_task
    class: MyTask
    enabled: true
```

---

## 2. 실행 모드

`daemon` / `oneshot` / `schedule` 외의 실행 형태가 필요할 때.

```python
# src/extensions/my_mode.py
from src.core.registry import register_mode

@register_mode("drain")
def run_drain(context) -> int:
    """큐가 빌 때까지만 처리하고 종료하는 모드."""
    for spec in context.specs:
        task = context.make_task(spec)
        code = task.run()
        if code != 0:
            return code
    return 0
```

```yaml
runtime:
  mode: drain
  extensions: [src.extensions.my_mode]
```

`context` 는 `RunContext` 입니다 — `config`, `specs`, `log_queue`,
`shared_data`, `health_dir` 와 `make_task()`, `build_manager()`,
`task_factory()` 를 제공합니다.

---

## 3. 로그 싱크

원격 로깅, JSON 출력, 알림 연동 등 핸들러를 추가할 때.

```python
from src.core.registry import register_log_handler

@register_log_handler
def make_alert_handler(config):
    """ERROR 이상만 알림으로 보내는 핸들러."""
    if not config.get("alerts", {}).get("enabled"):
        return None            # None 을 반환하면 등록하지 않는다
    handler = MyAlertHandler(config["alerts"]["webhook"])
    handler.setLevel(logging.ERROR)
    return handler
```

---

## 4. 설정 소스

시크릿 매니저, 원격 설정 저장소 등에서 설정을 가져올 때.
반환한 딕셔너리가 기존 설정 위에 병합됩니다.

```python
from src.core.registry import register_config_source

@register_config_source
def load_from_vault(config):
    if not config.get("vault", {}).get("enabled"):
        return {}
    return {"db": {"password": vault.read("db/password")}}
```

설정 소스는 확장 모듈이 임포트된 **직후** 실행되며,
그 결과가 검증 대상에 포함됩니다.

---

## 5. 태스크 훅

계측, 에러 리포팅, 트레이싱을 태스크 코드 **밖으로** 빼냅니다.

```python
from src.core.registry import hooks

@hooks.before_task
def on_start(task_name):
    metrics.counter("task.started", tags={"task": task_name})

@hooks.after_task
def on_end(task_name, exit_code):
    metrics.counter("task.finished", tags={"task": task_name, "code": exit_code})

@hooks.on_error
def report(task_name, exc):
    notifier.send(f"{task_name} 실패: {exc}")
```

훅에서 예외가 나도 작업은 계속됩니다 — 계측이 작업을 망가뜨리면 안 됩니다.

---

## 6. 클라이언트 교체

클라이언트는 프로토콜 뒤에 두고 주입합니다.
테스트에서 목으로 갈아끼울 수 있어야 합니다.

```python
class MyTask(BaseTask):
    def setup(self):
        # 설정으로 구현을 고른다
        self.store = build_store(self.config)
```

---

## 7. 상태 백엔드

`runtime.state` 는 파일과 SQLite 백엔드를 제공합니다.
Redis 등 다른 백엔드가 필요하면 `BaseStateStore` 를 구현하고 주입하세요.

```python
from src.runtime.state import BaseStateStore

class RedisStateStore(BaseStateStore):
    def get(self, key, default=None): ...
    def set(self, key, value): ...
    def update(self, key, fn, default=None):
        """읽기-수정-쓰기가 원자적이어야 한다 (WATCH/MULTI 또는 Lua)."""
```

`Checkpoint`, `FailureLedger`, `QuotaManager` 는 모두 `store=` 인자로
저장소를 주입받으므로, 백엔드를 바꾸면 전부 따라옵니다.

```python
ledger = FailureLedger(store=RedisStateStore(...), max_retries=3)
```

---

## 8. 태스크 CLI 인자

코어는 도메인을 모릅니다. `--region`, `--since` 같은 인자는
태스크가 직접 선언합니다.

```python
class MyTask(BaseTask):
    @classmethod
    def add_arguments(cls, parser):
        parser.add_argument("--region", action="append")
        parser.add_argument("--since", type=str)

    def task_start(self):
        regions = self.option("region") or []
```

```bash
python -m src.cli once --task my_task --region 서울 --region 부산
```

---

## 확장 지점을 늘려야 할 때

여기에 없는 것을 바꾸고 싶다면, **코어를 고치기 전에** 그것이
확장 지점이 되어야 하는지 먼저 판단하세요.

- 이 프로젝트만의 필요 → 태스크나 확장 모듈 안에서 해결
- 여러 프로젝트가 같은 필요를 가질 것 → 베이스에 확장 지점을 추가

"혹시 필요할까봐" 미리 만들지는 않습니다. 두 번째 프로젝트가
같은 것을 요구할 때 추가하는 것이 적당합니다.
