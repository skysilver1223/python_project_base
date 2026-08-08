# 아키텍처 문서

## 시스템 개요

백엔드 작업을 **여러 실행 형태로** 돌릴 수 있게 하는 파이썬 프레임워크입니다.
태스크 코드는 하나이고, 실행 방식만 설정으로 바뀝니다.

```
                          ┌─────────────────┐
                          │  config.yaml     │
                          │  runtime.mode    │
                          └────────┬────────┘
                                   │
    ┌──────────────┬───────────────┼───────────────┐
    ▼              ▼               ▼               ▼
 daemon        oneshot         schedule      (사용자 정의)
 상주 워커      1회 실행         주기 실행       registry 등록
 + 슈퍼바이저   + 종료 코드      + 프로세스 회수
```

## 실행 모드

| 모드 | 용도 | 종료 조건 | 프로세스 |
|---|---|---|---|
| `daemon` | 장기 상주 워커 | 중단 신호 | 워커 상주, 크래시 시 재시작 |
| `oneshot` | cron 배치, ETL, CI 잡 | 모든 태스크 1회 완료 | 끝나면 종료, 재시작 없음 |
| `schedule` | 주기 작업 | 중단 신호 | 실행 시각에만 생성 후 회수 |
| `service` | HTTP API, 웹훅 | 중단 신호 | 워커마다 포트 분리, graceful drain |
| `consumer` | 큐·스트림 소비 | 중단 신호 | ack/nack·DLQ, 종료는 이상 신호로 보고 재시작 |

**모드 우선순위**: CLI 강제(`--mode`, `once`) > 태스크 설정 > 전역 설정.
`cli once` 는 "지금 한 번 돌려라"는 명시 지시이므로 태스크에 선언된 mode 를 이깁니다.

```yaml
runtime:
  mode: daemon              # 전역 기본
active_tasks:
  - name: etl
    mode: oneshot           # 태스크별 오버라이드
  - name: nightly
    mode: schedule
    schedule: "0 3 * * *"
```

### oneshot 의 실행 방식 결정

```
워커 1개 & 타임아웃 없음  → 인프로세스 (fork 없음, 트레이스백이 직접 보임)
그 외                    → 워커 프로세스로 격리
```

타임아웃이 지정되면 반드시 프로세스로 격리합니다.
파이썬은 다른 스레드의 블로킹 호출을 끊을 수 없으므로,
**프로세스를 죽이는 것만이 확실한 타임아웃 수단**입니다.

## 프로세스 구조 (daemon)

```
┌──────────────────────────────────────────────────────┐
│              run.sh (PGID 관리, setsid)               │
└──────────────────┬───────────────────────────────────┘
                   ▼
┌──────────────────────────────────────────────────────┐
│                 Main Process                          │
│                                                       │
│  bootstrap()                                          │
│    1. 설정 로드 + 검증      ← 문제 있으면 여기서 중단   │
│    2. 태스크 클래스 임포트   ← 실패하면 여기서 중단      │
│    3. 로깅 초기화                                      │
│    4. start_method 고정                                │
│    5. SharedData 준비                                  │
│                                                       │
│  mode.run(context) → ProcessManager.supervise()       │
│                                                       │
│  ┌─────────────────────────────────────────────┐     │
│  │  QueueListener (로그 소비 스레드)             │     │
│  │  Queue → [StreamHandler, FileHandler]        │     │
│  └─────────────────────────────────────────────┘     │
└──────────┬────────────┬──────────────┬───────────────┘
           │ fork       │ fork         │ fork
           ▼            ▼              ▼
    ┌───────────┐ ┌───────────┐ ┌──────────────┐
    │ Worker 0  │ │ Worker 1  │ │ Manager 서버  │
    │ ShutdownCtx│ │ShutdownCtx│ │ (SharedData) │
    │ Health     │ │Health     │ └──────────────┘
    │ QueueHdlr  │ │QueueHdlr  │
    └─────┬──────┘ └─────┬─────┘
          │ heartbeat    │
          ▼              ▼
    pid/workers/*.json  →  슈퍼바이저가 읽어 stale 판정
```

## 컴포넌트

### 1. 로깅 (`src/core/logger.py`)

```
모든 프로세스 → QueueHandler → [Queue] → QueueListener → 파일/콘솔
```

- **왜 필요한가**: 여러 프로세스가 같은 파일에 직접 쓰면 로그가 섞입니다.
- **큐 상한**: `logging.queue_size`. 가득 차면 드롭하고 드롭 수를 경고합니다.
  무제한 큐는 소비가 밀릴 때 메모리를 계속 먹습니다.
- **컨텍스트**: 모든 레코드에 `task`, `worker` 가 붙습니다.

#### fork 안전성 (중요)

리스너 스레드가 도는 상태에서 워커를 fork 하므로 **잠금 상속 위험**이 있습니다.

`fork()` 는 호출한 스레드만 복제합니다. 다른 스레드가 쥐고 있던 잠금은
**잠긴 채, 풀어줄 주인 없이** 자식에게 복사됩니다.
하필 fork 순간 리스너가 `sys.stdout` 의 내부 잠금을 쥐고 있으면,
자식은 종료 시 그 잠금을 기다리며 **영구 대기**합니다
(로그도 예외도 남지 않고 프로세스는 살아 있어 보입니다).

대응: `os.register_at_fork` 로 **fork 직전에 리스너를 멈추고 표준 스트림을 비웁니다.**
fork 후 부모에서 재개하며, 큐에 쌓인 레코드는 그대로 처리되므로 유실이 없습니다.

> Python 3.12+ 는 멀티스레드 프로세스의 fork 에 경고를 냅니다.
> 3.14 부터 리눅스 기본 start method 가 `forkserver` 로 바뀌므로,
> 동작을 고정하려면 `runtime.start_method` 를 명시하세요.

### 2. 생명주기 (`src/core/lifecycle.py`)

`ShutdownContext` 가 SIGTERM/SIGINT 를 **협조적 중단**으로 바꿉니다.

```python
while not self.stopping:
    self.do_work()
    if not self.sleep(60):     # 중단 신호가 오면 즉시 깨어남
        break
```

`GracefulExit` 은 `BaseException` 을 상속합니다.
태스크 루프의 `except Exception:` 이 중단 신호를 삼키면
워커가 SIGKILL 될 때까지 살아남기 때문입니다.

**시그널 핸들러 상속 차단** — fork 된 자식은 부모의 시그널 핸들러를
물려받습니다. 슈퍼바이저의 핸들러는 프로세스 간 공유 이벤트를 세팅하므로,
워커 하나만 terminate 해도 애플리케이션 전체가 종료될 수 있습니다.
워커는 기동 직후 자기 핸들러로 덮어써 이 경로를 끊습니다.

### 3. Health (`src/core/health.py`)

```
워커                              슈퍼바이저
HealthReporter.beat()            HealthRegistry
  → pid/workers/<name>.json        → 읽어서 stale 판정
                                   → pid/health.json 집계
```

- `is_alive()` 만 보면 **무한 대기에 빠진 워커가 영원히 정상으로 보입니다.**
- heartbeat 는 **옵트인**입니다. `beat()`/`progress()` 를 호출하는 태스크만
  stale 판정 대상이 됩니다. 그렇지 않으면 heartbeat 를 쓰지 않는 태스크가
  재시작 루프에 빠집니다.
- 프로세스 간 통신 대신 **파일**을 쓰는 이유: IPC 왕복 비용이 없고,
  fork/spawn/별도 컨테이너 어디서든 동작하며, 죽어도 마지막 상태가 남습니다.

### 4. 슈퍼바이저 (`src/core/process_manager.py`)

```python
add_worker_group(name, factory, replicas)  → 워커 N개 등록
start_all()                                → 시작
supervise()                                → 감시 루프 (논블로킹)
  ├── 죽음 감지        → 재시작 예약
  ├── heartbeat 끊김   → 재시작 예약
  └── 중단 신호        → graceful shutdown
```

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `check_interval_sec` | 5 | 점검 주기 |
| `max_restart_count` | 10 | 연속 실패 허용 횟수 |
| `restart_delay_sec` | 3 | 첫 재시작 대기. 이후 지수 증가 + 지터 |
| `max_restart_delay_sec` | 300 | 백오프 상한 |
| `healthy_uptime_sec` | 300 | 이 시간 이상 가동하면 실패 카운터 리셋 |
| `stale_after_sec` | 0 | heartbeat 끊김 판정 (0 = 사용 안 함) |

**감시 루프는 절대 블록되지 않습니다.** 재시작은 `next_restart_at` 으로
예약만 하고 즉시 반환합니다. 루프 안에서 `sleep` 하면 워커 여러 개가
동시에 죽었을 때 감시도 종료 처리도 함께 멈춥니다.

**카운터 리셋이 필요한 이유** — 리셋이 없으면 몇 달에 걸쳐 10번 크래시한
워커가 이후 영원히 재시작되지 않습니다.

### 5. 태스크 (`src/tasks/`)

```
run()                        ← 프레임워크가 호출
  ├─ _bootstrap()            시그널·로깅·health 준비
  ├─ _pre_setup()            기반 클래스 초기화 (BatchTask 등)
  ├─ setup()                 사용자 초기화
  ├─ task_start()            본체
  ├─ on_error(exc)           실패 시
  └─ teardown()              정리 (반드시 실행)
```

`BatchTask` 는 `load_items()` / `process(item)` 만 구현하면
재개·실패원장·재시도·동시처리·진행률·실행요약을 제공합니다.

**예외로 의사를 표현합니다.**

| 예외 | 의미 |
|---|---|
| `RetryableError` | 재시도한다 |
| `PermanentFailure` | 이 항목만 영구 제외, 배치는 계속 |
| `FatalError` | 배치 전체 중단 |
| `QuotaExceeded` | 쿼터 소진, 리셋까지 재시도 무의미 |

### 6. 런타임 (`src/runtime/`)

서로 독립적이며 필요한 것만 import 합니다.

| 모듈 | 역할 |
|---|---|
| `state` | 영속 상태. SQLite 백엔드는 **멀티프로세스 read-modify-write 안전** |
| `checkpoint` | 재개 커서 |
| `ledger` | 실패 원장 (재시도 상한, 영구 실패) |
| `quota` | API 키 로테이션·소진 추적 |
| `retry` | 지수 백오프 + 지터 |
| `ratelimit` | 속도·동시성 제한 (프로세스 간 포함) |
| `pool` | 동시 처리 map |
| `metrics` | 실행 요약 |

#### 왜 상태 저장에 SQLite 인가

`os.replace` 는 **파일 교체**의 원자성만 보장합니다.
"읽고 → 고치고 → 쓰기"는 보호하지 못합니다.

```
프로세스 A, B 가 동시에:
  data = load()       둘 다 {"count": 5} 를 읽고
  data["count"] += 1  둘 다 6 으로 만들고
  save(data)          나중에 쓴 쪽이 이김 → 6 (7이어야 함)
```

예외도 로그도 없이 갱신이 사라집니다.
SQLite 백엔드의 `update()` 는 `BEGIN IMMEDIATE` 로 이 구간을 보호합니다.
데몬이 필요 없고, 파일 하나이며, 표준 라이브러리라 추가 의존성이 없습니다.

## 시그널 처리 흐름

```
SIGTERM/SIGINT
    │
    ├─→ 메인: ShutdownContext → supervise 루프 탈출
    │            │
    │            └─→ _graceful_shutdown()
    │                  1. 전 워커에 SIGTERM
    │                  2. shutdown_grace_sec 동안 대기
    │                  3. 남은 워커 SIGKILL
    │
    └─→ 워커: ShutdownContext → self.stopping = True
                 │
                 ├─→ self.sleep() 즉시 반환
                 ├─→ self.stop.checkpoint() → GracefulExit
                 └─→ teardown() 실행 후 종료
```

**핵심**: 워커가 진행 중인 작업을 마무리하고 상태를 저장한 뒤 나갑니다.
중단 신호가 워커 내부까지 전파되지 않으면 쓰기 도중에 끊겨 데이터가 파손됩니다.

## 종료 코드

| 코드 | 의미 | 언제 |
|---|---|---|
| 0 | 정상 | |
| 1 | 실행 오류 | 처리하지 못한 예외, 시도한 항목이 전부 실패 |
| 2 | 설정 오류 | 설정 불량, 태스크 로드 실패, 활성 태스크 0개 |
| 3 | 부분 실패 | 일부 태스크·항목만 실패 |
| 130 | 중단 | SIGINT |

기동 단계에서 조기 실패시키는 것이 중요합니다.
과거에는 태스크 로드에 실패해도 진행해서, **워커 0개짜리 슈퍼바이저가
정상인 척 도는** 상태가 만들어졌습니다.

## 설정 로드 순서

```
1. config.yaml
2. config.{APP_ENV}.yaml       (있으면 병합)
3. ${VAR} / ${VAR:-기본값} 치환
4. 확장 모듈이 등록한 설정 소스
5. CLI --set key=value
6. 스키마 검증                  ← 오류가 있으면 기동 중단
```
