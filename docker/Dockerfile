# ==============================================================================
# base_project_python — 컨테이너 이미지
# ==============================================================================
# 빌드 (컨텍스트는 **프로젝트 루트**):
#   docker build -f docker/Dockerfile -t my-project .
#   docker build -f docker/Dockerfile --build-arg EXTRAS="http,db" -t my-project .
#
# 실행:
#   docker run --rm my-project validate-config
#   docker run -d --init --stop-timeout 40 my-project run
#   docker run --rm my-project once --task collector
#
# ------------------------------------------------------------------------------
# 이 이미지가 신경 쓰는 것
# ------------------------------------------------------------------------------
# 1. **PID 1 문제** — 컨테이너의 PID 1 은 좀비를 거두지 않습니다.
#    이 프레임워크는 워커를 fork 하므로, init 없이 돌리면 종료된 워커가
#    좀비로 쌓입니다. `--init`(또는 compose 의 `init: true`)을 쓰거나
#    이미지에 포함된 tini 가 처리합니다.
#
# 2. **종료 유예 시간** — `docker stop` 기본 타임아웃은 10초인데
#    프레임워크 기본 `runtime.shutdown_grace_sec` 는 20초입니다.
#    그대로 두면 graceful shutdown 이 끝나기 전에 SIGKILL 되어
#    **쓰기 도중 상태가 파손**됩니다. `--stop-timeout` 을 반드시 더 크게.
#
# 3. **상태 보존** — 체크포인트·실패원장·쿼터는 컨테이너 재시작을 넘어
#    살아남아야 합니다. `/data` 를 볼륨으로 마운트하세요.
#    안 하면 재시작마다 처음부터 다시 처리합니다.
#
# 4. **시크릿** — 이미지에 굽지 않습니다. 환경변수나 마운트로 주입하세요.
# ==============================================================================

# ------------------------------------------------------------------------------
# 1단계: 의존성 빌드
# ------------------------------------------------------------------------------
FROM python:3.12-slim AS builder

# 선택적 의존성 (extras). 예: "http,db" / "http,db,serve"
ARG EXTRAS=""

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /build

# 컴파일이 필요한 패키지(psycopg2 등)를 위한 최소 빌드 도구.
# 이 단계의 산출물만 다음 단계로 넘기므로 최종 이미지에는 남지 않습니다.
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
    && rm -rf /var/lib/apt/lists/*

# 의존성 정의만 먼저 복사 — 소스가 바뀌어도 이 레이어는 재사용됩니다.
COPY pyproject.toml README.md ./
COPY src/__init__.py ./src/__init__.py

RUN python -m venv /opt/venv \
    && /opt/venv/bin/pip install --upgrade pip \
    && if [ -n "$EXTRAS" ]; then \
           /opt/venv/bin/pip install ".[${EXTRAS}]"; \
       else \
           /opt/venv/bin/pip install "."; \
       fi

# ------------------------------------------------------------------------------
# 2단계: 실행 이미지
# ------------------------------------------------------------------------------
FROM python:3.12-slim AS runtime

# tini    — PID 1 로 동작하며 시그널을 전달하고 좀비를 거둡니다.
#           `--init` 없이 실행되는 경우에도 안전하도록 이미지에 포함합니다.
# procps  — `ps`. scripts/run.sh 가 PGID 로 프로세스를 관리할 때 쓰고,
#           장애 시 컨테이너에 들어가 워커 상태를 보려면 필요합니다.
#           (없으면 `docker exec ... ps` 도, run.sh status 도 동작하지 않습니다)
RUN apt-get update && apt-get install -y --no-install-recommends \
        tini \
        procps \
    && rm -rf /var/lib/apt/lists/*

# 루트로 돌리지 않습니다.
ARG APP_UID=10001
ARG APP_GID=10001
RUN groupadd --gid "$APP_GID" app \
    && useradd --uid "$APP_UID" --gid "$APP_GID" --create-home --shell /bin/bash app

ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONFAULTHANDLER=1 \
    APP_ENV=docker \
    APP_DATA_DIR=/data

COPY --from=builder /opt/venv /opt/venv

WORKDIR /project
COPY --chown=app:app . .

# 런타임 디렉토리. 볼륨을 마운트하지 않아도 동작은 하되,
# 그 경우 컨테이너가 사라지면 상태도 사라집니다.
RUN mkdir -p /data/logs /data/pid /data/state \
    && chown -R app:app /data /project \
    && chmod +x docker/entrypoint.sh

USER app

VOLUME ["/data"]

# 컨테이너 상태 판정은 `cli health` 의 **종료 코드**로 합니다.
#   start-period: 기동 중에는 unknown 이므로 판정을 미룹니다.
#   --allow-degraded: 워커 하나가 재시작 중이라고 컨테이너를 죽이지는 않습니다.
HEALTHCHECK --interval=30s --timeout=10s --start-period=40s --retries=3 \
    CMD ["python", "-m", "src.cli", "health", "--allow-degraded", "--quiet"]

# tini 가 PID 1 — 시그널을 전달하고 좀비를 거둡니다.
ENTRYPOINT ["/usr/bin/tini", "--", "docker/entrypoint.sh"]

# 기본은 설정의 runtime.mode 대로 실행.
# `docker run <image> once --task x` 처럼 덮어쓸 수 있습니다.
CMD ["run"]
