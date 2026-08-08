# Python Backend Base

A production-oriented Python project template for backend workloads —
batch jobs, collectors, scheduled tasks, HTTP services, and queue consumers —
**all from the same task code**, switching only configuration.

[![CI](https://github.com/skysilver1223/python_project_base/actions/workflows/ci.yml/badge.svg)](https://github.com/skysilver1223/python_project_base/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)

> Korean documentation: [README.md](README.md) · [docs/](docs/)

---

## Why

Most Python "project templates" give you a directory layout and a logger.
The hard parts show up later, in production:

- A worker hangs. `is_alive()` says it is fine. Nobody notices for days.
- `SIGTERM` arrives mid-write. The state file is now truncated.
- Two processes update the same JSON state file. One update silently vanishes.
- A cron job fails but exits `0`, so nothing alerts.
- A worker crashes 10 times over a month and is never restarted again.

This template addresses those, and each fix is documented with the failure it prevents.

---

## Features

**Execution** — one task, five run modes

| Mode | Use case | Ends on |
|---|---|---|
| `daemon` | long-running workers | signal |
| `oneshot` | cron batch, ETL, CI jobs | all tasks done |
| `schedule` | periodic work (in-process cron) | signal |
| `service` | HTTP/ASGI API | signal |
| `consumer` | queue/stream consumption | signal |

- **Exit-code contract** — `0` ok, `1` error, `2` config error, `3` partial failure, `130` interrupted.
  cron, systemd and CI can actually detect failures.
- **Cooperative shutdown** — `SIGTERM` lets in-flight work finish and checkpoint before exit.
- **Hang detection** — a worker that stops sending heartbeats is restarted like a crash.
- **Restart backoff** — exponential with jitter; the failure counter resets after healthy uptime.
- **Worker replicas** — run the same task as N workers.

**Runtime** — compose only what you need

`state` (SQLite, multiprocess-safe) · `checkpoint` (resume) · `ledger` (retry cap,
permanent-failure marking) · `quota` (API key rotation) · `retry` (backoff, `Retry-After`) ·
`ratelimit` (cross-process limits) · `pool` (concurrent map) · `metrics` (run summary)

**Parallelism** — optional, off by default, zero extra dependencies

SQLite lease queue (crash-safe, dynamic balancing) · stable-hash sharding ·
per-worker resource isolation · shard output + merge · AIMD concurrency control.

**Foundation**

Fork-safe multiprocess logging · layered config (YAML + env-specific + `${VAR}` +
`APP__*` env overrides + CLI) with schema validation · 7 documented extension points ·
Docker with the container pitfalls already handled.

---

## Quick start

```bash
pip install -e .                  # core only
pip install -e ".[http,db]"       # optional clients
pip install -e ".[dev]"           # dev tooling

python -m src.cli validate-config # always validate before starting
python -m src.cli run             # run per runtime.mode
python -m src.cli once --task x   # one-shot (for cron)
python -m src.cli status          # worker status
```

Write a task:

```python
from src.tasks.batch_task import BatchTask
from src.core.errors import RetryableError, PermanentFailure

class CollectorTask(BatchTask):
    def load_items(self):
        return self.api.list_ids()

    def process(self, item):
        resp = self.api.fetch(item)
        if resp.status == 503:
            raise RetryableError("transient")      # retried with backoff
        if resp.status == 404:
            raise PermanentFailure("gone")         # excluded from future runs
        self.save(resp.data)
```

Register it — no code changes to `main.py`:

```yaml
active_tasks:
  - name: collector
    module: src.tasks.collector
    class: CollectorTask
    mode: oneshot
    options:
      concurrency: 4
      retry_attempts: 3
```

Resume behaviour comes for free:

```
run 1: 20 items → 16 ok, 4 failed                → exit 3
run 2: 16 skipped via checkpoint, 4 retried      → exit 1
run 3: failures now permanent, nothing to do     → exit 0
```

---

## Docker

```bash
./scripts/docker.sh build
./scripts/docker.sh up
./scripts/docker.sh once collector    # exit code propagates
```

Four container pitfalls are handled, because each breaks silently:

1. **PID 1 does not reap zombies** — this framework forks workers. `tini` is the entrypoint.
2. **`docker stop` default timeout (10s) is shorter than the shutdown grace period** —
   graceful shutdown gets `SIGKILL`ed mid-write. `stop_grace_period` is set above it,
   and a test enforces the inequality.
3. **State dies with the container** — checkpoints, ledgers and quota live on `/data`.
4. **Secrets baked into the image** — `.dockerignore` is *generated* from the same
   patterns the export tool uses, so the two lists cannot drift.

See [docs/DOCKER_GUIDE.md](docs/DOCKER_GUIDE.md).

---

## Project export

Moving a running project elsewhere should not carry runtime state or secrets:

```bash
python -m src.cli export /path/to/target --dry-run
python -m src.cli export /path/to/target --name new_project
python -m src.cli reset                        # clean runtime artifacts in place
```

Exclusions are resolved **from configuration** (`paths.logs` / `health` / `state`),
not a hardcoded list — change `paths.state` and the exclusion follows.

---

## Documentation

| Doc | Contents |
|---|---|
| [ARCHITECTURE](docs/ARCHITECTURE.md) | process model, run modes, components |
| [TASK_GUIDE](docs/TASK_GUIDE.md) | task patterns and checklist |
| [API_REFERENCE](docs/API_REFERENCE.md) | all public signatures |
| [EXTENSION_POINTS](docs/EXTENSION_POINTS.md) | extend without touching core |
| [PARALLEL_GUIDE](docs/PARALLEL_GUIDE.md) | large-scale parallelism (optional) |
| [DOCKER_GUIDE](docs/DOCKER_GUIDE.md) | container deployment |

Documentation is primarily in Korean; this file summarises it in English.

---

## Development

```bash
pytest tests/ -q          # 327 tests
ruff check src tests
ruff format --check src tests
```

## License

[MIT](LICENSE)
