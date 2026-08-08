# Python Base Project

여러 백엔드 프로젝트의 공통 기반으로 쓰는 파이썬 템플릿입니다.
배치, 수집기, 주기 작업, 상주 워커를 **같은 태스크 코드로** 돌릴 수 있습니다.

## 특징

**실행**
- **실행 모드 5종** — 상주 데몬 / 1회 실행(cron) / 스케줄러 / HTTP 서비스 / 큐 컨슈머.
  태스크 코드는 그대로 두고 설정만 바꿉니다.
- **종료 코드 규약** — 실패를 0이 아닌 코드로 알려 cron·systemd·CI 가 감지할 수 있습니다.
- **협조적 중단** — SIGTERM 시 진행 중 작업을 마무리하고 상태를 남긴 뒤 종료합니다.
- **응답 없는 워커 감지** — heartbeat 가 끊긴 워커를 크래시와 동일하게 재시작합니다.
- **재시작 백오프** — 지수 백오프 + 지터, 정상 가동 시 실패 카운터 리셋.
- **워커 다중화** — 같은 태스크를 N개 워커로 (`replicas`).

**런타임**
- **재개 가능한 배치** — 체크포인트로 중단 지점부터 이어서.
- **실패 원장** — 재시도 상한과 회복 불가 항목 영구 제외.
- **재시도** — 지수 백오프, `Retry-After` 존중.
- **레이트리밋** — 프로세스 간에도 유효한 동시성·속도 제한.
- **쿼터 관리** — API 키 로테이션과 소진 추적 (프로세스 간 집계 일원화).
- **영속 상태** — SQLite 기반, 멀티프로세스에서 갱신 유실 없음.
- **실행 요약** — 처리/실패/스킵/소요를 로그와 JSON 으로.

**대용량 병렬 처리** (옵션, 기본 비활성)
- **작업 분배** — 정적 샤딩 또는 SQLite lease 큐 (크래시 안전, 동적 부하 분산).
- **교차 프로세스 자원 제어** — 워커를 늘려도 외부 부하 상한은 전체 합으로 유지.
- **워커 자원 격리** — tmp·포트·디스플레이·출력을 자동 분리.
- **적응형 병렬도** — 에러율 기반 자동 조절 (AIMD).
- 추가 의존성 0 (`multiprocessing` + `sqlite3` 만 사용).

**배포**
- **Docker** — 멀티스테이지, 비루트, tini(PID 1), 종료 코드 기반 healthcheck.
- **깨끗한 이식** — `export` 가 시크릿·런타임 상태를 빼고 사본을 만듭니다.
- **설정 주입** — `APP__*` 환경변수로 이미지 재빌드 없이 덮어쓰기.

**기반**
- **멀티프로세스 안전 로깅** — QueueHandler/QueueListener + fork 안전성 보장.
- **설정 계층** — YAML + 환경별 + `${VAR}` 치환 + `APP__*` 환경변수 + CLI 오버라이드 + 스키마 검증.
- **확장 지점** — 코어를 고치지 않고 모드·로그싱크·설정소스·훅을 추가.
- **패키지 설치** — `pip install -e .`, extras 로 선택적 의존성 분리.

## 빠른 시작

```bash
# 1. 설치
pip install -e .                 # 코어만
pip install -e ".[http,db]"      # 선택적 클라이언트 포함
pip install -e ".[dev]"          # 개발·테스트 도구

# 2. 설정 검증 (기동 전에 항상)
python -m src.cli validate-config

# 3. 실행
python -m src.cli run                      # config 의 runtime.mode 대로
python -m src.cli once --task sample_task   # 1회 실행 후 종료 (cron 용)
python -m src.cli status                    # 실행 상태 확인
python -m src.cli list-tasks                # 등록된 태스크 목록
python -m src.cli export <경로>             # 깨끗한 사본 (배포·이식)
python -m src.cli reset                     # 런타임 산출물 초기화
python -m src.cli health                    # 건강 상태 → 종료 코드
python -m src.cli dockerignore              # .dockerignore 생성

# 4. 스크립트로 (백그라운드, 권장)
./scripts/run.sh start
./scripts/run.sh status
./scripts/run.sh stop
./scripts/run.sh once sample_task    # cron 용

# 5. 환경별 실행
APP_ENV=prod python -m src.cli run
```

### 종료 코드

| 코드 | 의미 |
|---|---|
| 0 | 정상 |
| 1 | 실행 중 오류 |
| 2 | 설정 오류 / 태스크 로드 실패 / 활성 태스크 없음 |
| 3 | 일부 태스크·항목 실패 |
| 130 | SIGINT 로 중단 |

```bash
# cron: 실패하면 0이 아닌 코드가 나오므로 감시 도구가 알 수 있다
0 7 * * * cd /path/to/project && ./scripts/run.sh once collector
```

## 디렉토리 구조

```
├── src/
│   ├── main.py              # 진입점 (cli run 으로 위임)
│   ├── cli.py               # 통합 CLI
│   ├── core/                # 핵심 프레임워크 (수정 불필요)
│   │   ├── config.py        #   설정 로드·검증
│   │   ├── logger.py        #   멀티프로세스 로깅
│   │   ├── lifecycle.py     #   중단 신호·종료 코드
│   │   ├── health.py        #   heartbeat·stale 판정
│   │   ├── process_manager.py  # 슈퍼바이저
│   │   ├── loader.py        #   태스크 동적 로딩
│   │   ├── bootstrap.py     #   기동 절차
│   │   ├── registry.py      #   확장 지점
│   │   └── errors.py        #   예외 계층
│   ├── modes/               # 실행 모드 5종
│   │   ├── daemon.py        #   상주 워커 + 슈퍼바이저
│   │   ├── oneshot.py       #   1회 실행 + 종료 코드
│   │   ├── schedule.py      #   프로세스 내 스케줄러
│   │   ├── service.py       #   HTTP/ASGI      [extras: serve]
│   │   └── consumer.py      #   큐·스트림 소비
│   ├── runtime/             # 선택 조립 — 필요한 것만 import
│   │   ├── state.py         #   영속 상태 (SQLite)
│   │   ├── checkpoint.py    #   재개 커서
│   │   ├── ledger.py        #   실패 원장
│   │   ├── quota.py         #   API 쿼터·키 로테이션
│   │   ├── retry.py         #   지수 백오프
│   │   ├── ratelimit.py     #   속도·동시성 제한
│   │   ├── pool.py          #   동시 처리
│   │   └── metrics.py       #   실행 요약
│   ├── parallel/            # 대용량 분산 (옵션, 기본 비활성)
│   │   ├── shape.py         #   워크로드 형태 판별·워커 수 산정
│   │   ├── shard.py         #   정적 샤딩
│   │   ├── workqueue.py     #   동적 작업 큐 (lease/claim)
│   │   ├── resources.py     #   워커 자원 격리
│   │   ├── sink.py          #   샤드 출력·병합
│   │   └── adaptive.py      #   병렬도 자동 조절
│   ├── tasks/
│   │   ├── base_task.py     #   태스크 기반 클래스
│   │   ├── batch_task.py    #   배치 (재개·원장·재시도)
│   │   ├── parallel_batch_task.py  # 병렬 배치
│   │   ├── consumer_task.py #   큐 컨슈머 (ack/nack·DLQ)
│   │   └── __template__.py  #   새 태스크 템플릿
│   ├── clients/             # 외부 서비스 클라이언트
│   └── utils/               # atomic_io, secrets, cron, timestamp
├── docker/                  # Dockerfile · compose · entrypoint
├── config/                  # 설정 파일 (config.docker.yaml 포함)
├── scripts/                 # 운영 스크립트
├── tests/                   # 테스트
├── docs/                    # 상세 문서
├── logs/                    # 로그 (자동 생성)
├── state/                   # 상태 파일 (자동 생성)
└── pid/                     # PID·health (자동 생성)
```

## 태스크 추가

**1) 템플릿 복사**

```bash
cp src/tasks/__template__.py src/tasks/my_task.py
```

**2) 구현**

```python
from src.tasks.base_task import BaseTask

class MyTask(BaseTask):
    def setup(self):                      # 1회 초기화
        self.client = SomeClient()

    def task_start(self):                 # 본체
        while not self.stopping:
            self.health.beat()
            self.do_work()
            if not self.sleep(self.option("interval", 10)):
                break                     # 중단 신호

    def teardown(self):                   # 정리 (실패해도 호출됨)
        self.client.close()
```

**3) 등록** — `config/config.yaml` 에 추가하면 끝입니다 (`main.py` 수정 불필요).

```yaml
active_tasks:
  - name: my_task
    module: src.tasks.my_task
    class: MyTask
    enabled: true
    options:
      interval: 30
```

### 항목 리스트를 처리하는 배치라면

`BatchTask` 를 상속하면 재개·실패원장·재시도·동시처리·진행률·실행요약이 딸려옵니다.

```python
from src.tasks.batch_task import BatchTask
from src.core.errors import RetryableError, PermanentFailure

class CollectorTask(BatchTask):
    def load_items(self):
        return self.api.list_ids()

    def process(self, item):
        resp = self.api.fetch(item)
        if resp.status == 503:
            raise RetryableError("일시적 장애")     # 재시도한다
        if resp.status == 404:
            raise PermanentFailure("없는 항목")     # 영구 제외한다
        self.save(resp.data)
```

```yaml
  - name: collector
    module: src.tasks.collector
    class: CollectorTask
    mode: oneshot
    options:
      concurrency: 4
      retry_attempts: 3
```

## Docker 배포

```bash
./scripts/docker.sh build          # 이미지 빌드 (build http,db 로 extras)
./scripts/docker.sh up             # 상주 실행
./scripts/docker.sh once collector # 1회 실행 (종료 코드 전달)
./scripts/docker.sh status         # 워커 상태
./scripts/docker.sh down
```

컨테이너에서 이 프레임워크의 전제가 깨지기 쉬운 지점 4가지를 이미 처리해 두었습니다 —
PID 1 좀비 회수(tini), 종료 유예 시간(`stop_grace_period` > `shutdown_grace_sec`),
상태 볼륨(`/data`), 시크릿 미포함(`.dockerignore` 자동 생성).
자세한 내용은 [DOCKER_GUIDE.md](docs/DOCKER_GUIDE.md).

## 프로젝트 생성 · 배포

운영 중이던 프로젝트를 다른 곳에 이식할 때, **런타임 산출물과 시크릿은
따라가면 안 됩니다.** `export` 가 설정(`paths.*`)을 읽어 판단합니다.

```bash
# 무엇이 빠지는지 먼저 확인
./scripts/init_project.sh --check /tmp/preview

# 새 프로젝트 생성 (이름 변경 + 샘플 제거 + git 초기화)
./scripts/init_project.sh my_new_project /path/to/target

# 같은 이름으로 깨끗한 사본 배포
./scripts/init_project.sh --deploy /mnt/prod/my_project

# 현재 프로젝트의 런타임 산출물만 지우기 (제자리 초기화)
python -m src.cli reset
```

복사되지 **않는** 것:

| 분류 | 대상 | 이유 |
|---|---|---|
| 시크릿 | `secrets/` `.env` `api_keys.json` `*.pem` `*.key` | 유출 방지. 대상에서 다시 설정 |
| 런타임 상태 | `paths.logs` / `paths.health` / `paths.state` | 체크포인트·원장·쿼터가 새 환경을 오염시킴 |
| 캐시·빌드 | `__pycache__` `build/` `*.egg-info` … | 새 환경에서 다시 만들어짐 |
| 분석 산출물 | `graphify-out/` `repomix-output.*` | 새 프로젝트에 맞지 않음 |
| 가상환경 | `venv/` `node_modules/` | 경로가 박혀 있어 못 씀 |

> 제외 목록을 스크립트에 하드코딩하지 않습니다.
> `paths.state` 를 바꾸면 고정 목록은 어긋나 **상태 파일이 딸려갑니다.**
> CLI 가 설정을 읽으므로 경로를 바꿔도 따라갑니다.
>
> `reset` 은 실행 중이면 거부하고, `graphify-out/` 처럼 재생성 비용이
> 큰 산출물은 지우지 않습니다.

## 상세 문서

| 문서 | 설명 |
|---|---|
| [AGENTS.md](AGENTS.md) | AI 코딩 어시스턴트용 프로젝트 가이드 |
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | 프로세스 구조, 실행 모드, 컴포넌트 상세 |
| [docs/TASK_GUIDE.md](docs/TASK_GUIDE.md) | 태스크 구현 패턴 + 체크리스트 |
| [docs/WORKFLOW_GUIDE.md](docs/WORKFLOW_GUIDE.md) | 새 기능 추가 워크플로우 |
| [docs/API_REFERENCE.md](docs/API_REFERENCE.md) | 모든 공개 API 시그니처 |
| [docs/EXTENSION_POINTS.md](docs/EXTENSION_POINTS.md) | 코어를 고치지 않고 확장하는 방법 |
| [docs/PARALLEL_GUIDE.md](docs/PARALLEL_GUIDE.md) | 대용량 병렬 처리 (옵션 기능) |
| [docs/DOCKER_GUIDE.md](docs/DOCKER_GUIDE.md) | 컨테이너 배포 (함정 4가지 포함) |

> `docs/internal/` 은 파생 프로젝트의 운영 정보를 인용한 문서라
> 공개 사본에는 포함되지 않습니다.

## 라이선스

[MIT](LICENSE) — 자유롭게 쓰고 고치고 배포할 수 있습니다.
