# Docker 배포 가이드

```bash
./scripts/docker.sh build          # 이미지 빌드
./scripts/docker.sh up             # 상주 실행
./scripts/docker.sh logs           # 로그
./scripts/docker.sh status         # 워커 상태
./scripts/docker.sh once collector # 1회 실행 (종료 코드 전달)
./scripts/docker.sh down           # 정지
```

---

## 0. 이 프레임워크를 컨테이너에 올릴 때의 4가지 함정

컨테이너화 자체는 쉽지만, **이 프레임워크의 전제 4가지가 컨테이너에서 깨지기 쉽습니다.**
넷 다 조용히 깨집니다 — 로그에 아무것도 남지 않습니다.

### ① PID 1 이 좀비를 거두지 않는다

이 프레임워크는 워커를 `fork` 합니다. 컨테이너의 PID 1 은 일반 프로세스와 달리
**고아 프로세스를 거두지 않습니다.** init 없이 돌리면 종료된 워커가 좀비로 쌓여
결국 PID 를 고갈시킵니다.

대응: 이미지에 `tini` 를 넣고 `ENTRYPOINT` 로 삼습니다. compose 에도 `init: true`.

```bash
docker exec <컨테이너> ps -p 1 -o comm=    # → tini 여야 한다
docker exec <컨테이너> ps -eo stat= | grep -c '^Z'   # → 0
```

### ② `docker stop` 이 graceful shutdown 을 기다려주지 않는다

`docker stop` 기본 타임아웃은 **10초**인데, 프레임워크 기본
`runtime.shutdown_grace_sec` 는 **20초**입니다.
그대로 두면 워커가 정리를 마치기 전에 SIGKILL 되어 **쓰기 도중이던 상태가 파손**됩니다.

```
docker stop timeout  >  runtime.shutdown_grace_sec     ← 이 부등호가 지켜져야 한다
```

이 저장소의 기본값:

| 항목 | 값 |
|---|---|
| `config.docker.yaml` 의 `shutdown_grace_sec` | 25초 |
| compose 의 `stop_grace_period` | 40초 |

`docker run` 으로 직접 띄운다면 `--stop-timeout 40` 을 잊지 마세요.
`entrypoint.sh` 가 기동 시 현재 유예 시간을 알려줍니다.

> 테스트가 이 부등호를 검사합니다 (`tests/test_docker.py`).
> 값을 바꾸면 테스트가 알려줍니다.

### ③ 상태가 컨테이너와 함께 사라진다

체크포인트·실패원장·쿼터가 컨테이너 안에 있으면, 컨테이너를 갈아치울 때
함께 사라집니다. 그러면:

- 배치가 **처음부터 다시** 처리한다
- 영구 실패로 걸러 두었던 항목을 **다시 시도**한다
- 쿼터 소진 마킹이 사라져 **차단된 키를 계속 두들긴다**

대응: `config.docker.yaml` 이 `paths.*` 를 `/data` 로 옮기고, `/data` 를 볼륨으로 답니다.

```yaml
paths:
  logs: /data/logs
  health: /data/pid
  state: /data/state
```

### ④ 시크릿이 이미지에 굽힌다

이미지는 배포 대상 모두가 받습니다. `secrets/`, `.env`, `api_keys.json` 이
이미지 레이어에 들어가면 **되돌릴 수 없습니다.**

대응: `.dockerignore` 를 손으로 쓰지 않고 **생성**합니다.

```bash
python -m src.cli dockerignore
```

`export` 와 **같은 상수**에서 만들어지므로 두 목록이 갈라질 수 없습니다.
손으로 고치면 테스트가 실패합니다.

---

## 1. 빌드

빌드 컨텍스트는 **프로젝트 루트**입니다 (`docker/` 가 아닙니다).

```bash
docker build -f docker/Dockerfile -t my-project .

# 선택적 의존성 포함
docker build -f docker/Dockerfile --build-arg EXTRAS="http,db" -t my-project .
```

| extras | 포함 |
|---|---|
| (없음) | 코어만 — PyYAML |
| `http` | requests |
| `db` | psycopg2-binary |
| `serve` | uvicorn (service 모드) |
| `http,db,serve` | 전부 |

`parallel` 패키지는 표준 라이브러리만 쓰므로 extras 가 필요 없습니다.

**멀티스테이지**입니다 — 빌드 도구(`build-essential`)는 최종 이미지에 남지 않습니다.
기준 크기: 코어만 약 134MB.

---

## 2. 실행

이미지는 CLI 를 그대로 받습니다.

```bash
# 상주 (설정의 runtime.mode 대로)
docker run -d --init --stop-timeout 40 -v app-data:/data my-project run

# 1회 실행 — 종료 코드가 그대로 나온다
docker run --rm -v app-data:/data my-project once --task collector
echo $?     # 0 정상 / 1 오류 / 2 설정 오류 / 3 부분 실패

# 모드 강제
docker run -d my-project run --mode schedule

# 진단
docker run --rm my-project validate-config
docker run --rm my-project list-tasks
```

### cron 에서

컨테이너의 종료 코드가 그대로 전달되므로 감시 도구가 실패를 알 수 있습니다.

```bash
0 7 * * * docker run --rm -v app-data:/data my-project once --task collector
```

Kubernetes CronJob 이라면 `restartPolicy: Never` + `backoffLimit` 과 맞습니다.

---

## 3. 설정 주입 — 이미지를 다시 굽지 않고

`APP__*` 환경변수가 설정 키를 덮어씁니다 (이중 밑줄이 경로 구분자).

```bash
docker run -d \
  -e APP__LOGGING__LEVEL=DEBUG \
  -e APP__RUNTIME__STALE_AFTER_SEC=300 \
  -e APP__PARALLEL__ENABLED=true \
  -e APP__PARALLEL__WORKERS=4 \
  -e APP__ACTIVE_TASKS__0__OPTIONS__INTERVAL=30 \
  my-project run
```

우선순위: `config.yaml` → `config.docker.yaml`(APP_ENV=docker) → `${VAR}` 치환
→ `APP__*` → CLI `--set`

### 시크릿

이미지에 굽지 말고 주입하세요.

```bash
# 1) 환경변수
docker run -e GEMINI_API_KEYS="k1,k2" my-project run

# 2) 파일 마운트 (docker secret 관례)
docker run -v /run/secrets:/project/secrets:ro my-project run

# 3) *_FILE 규약
docker run -e GEMINI_API_KEY_FILE=/run/secrets/gemini my-project run
```

`src/utils/secrets.py` 가 환경변수 → `<NAME>_FILE` → `secrets/<NAME>`
→ `secrets/secrets.json` 순으로 찾습니다.

---

## 4. Healthcheck

컨테이너 healthcheck 는 **종료 코드만** 봅니다. 그래서 `status`(사람용)와 별개로
`health`(기계용)를 둡니다.

```bash
python -m src.cli health --allow-degraded --quiet
```

| 상태 | 판정 근거 | 종료 코드 |
|---|---|---|
| `healthy` | 워커가 돌고 있고 요약이 신선하다 | 0 |
| `degraded` | 응답 없는/재시작 중인 워커가 있다 | 3 (`--allow-degraded` 면 0) |
| `unhealthy` | 슈퍼바이저 멈춤 / 재시작 포기 / 동작 워커 없음 | 1 |
| `unknown` | 상태 파일이 아직 없다 (기동 중) | 1 |

`--allow-degraded` 를 쓰는 이유: 워커 하나가 재시작 중이라고 컨테이너 전체를
갈아치우면, 슈퍼바이저가 하려던 부분 복구를 방해합니다.

`start_period: 40s` 는 기동 중 `unknown` 구간을 덮습니다.

**stale 감지를 켜려면** 태스크가 `self.health.beat()` 을 호출해야 합니다.

```yaml
runtime:
  stale_after_sec: 300
```

---

## 5. compose

```bash
docker compose -f docker/docker-compose.yml up -d app
docker compose -f docker/docker-compose.yml --profile batch run --rm batch once --task x
EXTRAS=serve docker compose -f docker/docker-compose.yml --profile serve up -d api
```

| 서비스 | 용도 | 프로파일 |
|---|---|---|
| `app` | 상주 (daemon/schedule/consumer) | 기본 |
| `batch` | 1회 실행 (cron·ETL) | `batch` |
| `api` | HTTP 서비스 | `serve` |

`restart: on-failure:5` 는 종료 코드 규약과 맞습니다 — 정상 종료(0)는 재시작하지
않고, 설정 오류(2)는 5회 후 멈춰 무한 루프를 막습니다.

로컬 개발용 오버라이드:

```bash
cp docker/docker-compose.override.yml.example docker/docker-compose.override.yml
```

---

## 6. 병렬 처리와 컨테이너

컨테이너 CPU/메모리 상한과 `parallel` 설정을 맞추세요.

```yaml
# compose
deploy:
  resources:
    limits:
      cpus: "4.0"
      memory: 6g
```

```bash
-e APP__PARALLEL__ENABLED=true
-e APP__PARALLEL__WORKERS=4
-e APP__PARALLEL__PER_WORKER_MEM_GB=1.5    # 4 × 1.5 = 6GB ≤ 상한
```

`suggest_workers()` 는 `os.sched_getaffinity` 를 쓰므로 **컨테이너에 허용된
CPU 수**를 봅니다(호스트 코어 수가 아닙니다).

> **여러 컨테이너로 나눠 돌린다면** 프로세스 간 상한이 필요합니다.
> `ProcessConcurrencyLimiter` 는 SQLite 파일을 공유해야 동작하므로,
> **같은 볼륨을 공유**해야 합니다. 볼륨이 다르면 상한이 컨테이너 수만큼 곱해집니다.
> 자세한 내용은 [PARALLEL_GUIDE.md](PARALLEL_GUIDE.md).

---

## 7. 트러블슈팅

### 컨테이너가 계속 재시작된다

```bash
docker logs <컨테이너> 2>&1 | head -40
docker run --rm my-project validate-config     # 설정 문제인가
docker inspect <컨테이너> --format '{{.State.ExitCode}}'
```

종료 코드 2 = 설정 오류. 재시작해도 같으므로 설정을 고쳐야 합니다.

### healthcheck 가 계속 실패한다

```bash
docker inspect <컨테이너> --format '{{json .State.Health}}' | python -m json.tool
docker exec <컨테이너> python -m src.cli health      # 사유가 나온다
docker exec <컨테이너> python -m src.cli status      # 워커별 상태
```

### 볼륨 권한 오류

이미지는 UID 10001(`app`)로 돕니다. 호스트 바인드 마운트의 소유자가 다르면
쓸 수 없습니다. `entrypoint.sh` 가 기동 시 알려줍니다.

```bash
sudo chown -R 10001:10001 /host/data
# 또는
docker run --user $(id -u):$(id -g) ...
```

### 종료가 오래 걸리거나 강제 종료된다

```bash
docker inspect <컨테이너> --format '{{.State.ExitCode}}'   # 137 = SIGKILL
```

137 이면 `stop_grace_period` 를 `shutdown_grace_sec` 보다 크게 잡으세요.

### 재시작할 때마다 처음부터 처리한다

`/data` 볼륨이 마운트되지 않았습니다.

```bash
docker inspect <컨테이너> --format '{{json .Mounts}}' | python -m json.tool
```

### 좀비 프로세스가 쌓인다

```bash
docker exec <컨테이너> ps -eo stat= | grep -c '^Z'
docker exec <컨테이너> ps -p 1 -o comm=      # tini 가 아니면 init 미적용
```

`--init` 을 쓰거나 이미지의 ENTRYPOINT(tini)를 덮어쓰지 마세요.

---

## 8. 배포 체크리스트

- [ ] `python -m src.cli dockerignore` 로 `.dockerignore` 를 갱신했는가
- [ ] 이미지에 시크릿이 없는가 (`docker run --rm img ls -a /project`)
- [ ] `stop_grace_period` > `shutdown_grace_sec` 인가
- [ ] `/data` 볼륨을 마운트했는가
- [ ] `init: true` (또는 `--init`) 인가
- [ ] healthcheck 가 통과하는가
- [ ] 자원 상한과 `parallel.workers × per_worker_mem_gb` 가 맞는가
- [ ] 로그 로테이션(`max-size`)을 설정했는가
- [ ] 컨테이너를 지웠다 다시 띄워도 상태가 이어지는가
