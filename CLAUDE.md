# 프로젝트 규칙 (AI 어시스턴트용)

상세 스펙은 `docs/` 를 참조하세요.

## ❌ 수정 금지

```
src/main.py       진입점 (CLI 로 위임)
src/cli.py        통합 CLI
src/core/         핵심 프레임워크
src/modes/        실행 모드
```

**기능을 바꾸고 싶다면 코어를 고치지 말고 확장 지점을 쓰세요.**
→ `docs/EXTENSION_POINTS.md` (실행 모드, 로그 싱크, 설정 소스, 태스크 훅,
   상태 백엔드, 클라이언트 교체, 태스크 CLI 인자 — 7종)

여기에 없는 확장이 필요하면 먼저 그것이 확장 지점이 되어야 하는지 판단하세요.

## ✅ 태스크 생성

1. `src/tasks/__template__.py` 를 복사해 `src/tasks/` 에 새 파일을 만듭니다.
   - 항목 목록을 처리하는 배치라면 `BatchTask` 를 상속하세요
     (재개·실패원장·재시도·동시처리·실행요약이 이미 들어 있습니다).
2. `config/config.yaml` 의 `active_tasks` 에 등록하면 자동 로드됩니다.
   **`main.py` 를 임포트하거나 수정할 필요가 없습니다.**
3. `python -m src.cli validate-config` 로 검증합니다.

## 📋 태스크 작성 규칙

- `run()` 을 오버라이드하지 마세요. `task_start()` 를 구현합니다.
- `time.sleep()` 대신 `self.sleep()` — 중단 신호에 즉시 반응해야 합니다.
- 루프 조건은 `while not self.stopping:`
- 로깅은 `self.logger` — `logging.getLogger()` 직접 호출 금지.
- 설정값은 `self.option("key", 기본값)` — 하드코딩 금지.
- 시크릿은 `src.utils.secrets.resolve_secret()` — 코드·설정에 평문 금지.
- 초기화는 `setup()`, 정리는 `teardown()`.
- 실패는 삼키지 말고 분류: `RetryableError` / `PermanentFailure` / `FatalError`.

## 🔀 멀티프로세스 주의

`replicas > 1` 이거나 여러 프로세스로 실행한다면:

- 상태 저장은 **반드시** `src.runtime.state` (SQLite 백엔드).
  JSON 파일 read-modify-write 는 갱신이 조용히 유실됩니다.
- 외부 부하 상한은 `ProcessConcurrencyLimiter`.
  `threading.Semaphore` 는 프로세스 경계를 넘지 못합니다.
- 결과 파일을 통째로 덮어쓰지 마세요. 워커별로 나눠 쓰고 나중에 병합합니다.

## 실행

```bash
python -m src.cli validate-config     # 기동 전 검증
python -m src.cli run                 # config 의 runtime.mode 대로
python -m src.cli once --task <name>  # 1회 실행 (cron 용)
python -m src.cli status              # 상태 확인
python -m src.cli list-tasks          # 태스크 목록
```

종료 코드: 0 정상 / 1 실행 오류 / 2 설정 오류 / 3 부분 실패 / 130 중단

## 프로젝트 이식

```bash
python -m src.cli export <경로> --dry-run    # 무엇이 빠지는지 확인
python -m src.cli export <경로>              # 깨끗한 사본
python -m src.cli reset                      # 런타임 산출물 초기화
```

시크릿(`secrets/` `.env` `api_keys.json`)과 런타임 상태(설정의 `paths.*`)는
복사되지 않습니다. **제외 목록을 스크립트에 하드코딩하지 마세요** —
설정 경로를 바꾸면 어긋나 상태 파일이 딸려갑니다.

## Docker

```bash
./scripts/docker.sh build / up / logs / status / once <태스크> / down
python -m src.cli dockerignore     # .dockerignore 갱신 (손으로 고치지 말 것)
```

컨테이너에서 지켜야 할 것 (자세한 내용: `docs/DOCKER_GUIDE.md`):
- `init: true` — 워커를 fork 하므로 PID 1 이 좀비를 거두어야 합니다
- `stop_grace_period` > `runtime.shutdown_grace_sec` — 아니면 SIGKILL 로 상태 파손
- `/data` 볼륨 — 체크포인트·원장·쿼터가 컨테이너와 함께 사라지면 안 됩니다
- 시크릿은 이미지에 굽지 말고 환경변수·마운트로 주입

## 테스트

```bash
python -m pytest tests/ -q
python -m pytest tests/ -q -m "not slow"   # 느린 테스트 제외
```
