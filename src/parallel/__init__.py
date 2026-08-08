"""
대용량 작업 분산 (옵션 기능)

무거운 작업을 여러 프로세스로 나눠 처리하기 위한 패키지입니다.

**기본 비활성입니다.** `parallel.enabled: false`(기본)이면 이 패키지는
import 조차 되지 않고, 실행 경로·성능·산출물이 켜지 않았을 때와 동일합니다.

추가 의존성이 없습니다 — `multiprocessing` 과 `sqlite3` 만 씁니다.

| 모듈 | 역할 |
|---|---|
| `shape` | 워크로드 형태 판별 + 워커 수 산정 |
| `shard` | 정적 샤딩 (안정 해시) |
| `workqueue` | 동적 작업 큐 (lease/claim/reclaim) |
| `resources` | 워커별 자원 격리 (tmp/포트/디스플레이/출력) |
| `sink` | 샤드 출력 + 병합 |
| `adaptive` | 에러율 기반 병렬도 조절 |
| `config` | `parallel.*` 설정 해석 |

**병렬화의 3요소** — 셋 중 하나라도 빠지면 병렬화가 곧 데이터 오염이 됩니다.

1. **작업 분배** (`shard` / `workqueue`) — 누가 무엇을 하는가
2. **교차 프로세스 자원 제어** (`src.runtime.ratelimit`) — 외부 부하는 늘리지 않는가
3. **워커 자원 격리** (`resources`) — 전역 자원을 서로 뺏지 않는가

**멀티프로세스에서 조용히 깨지는 3대 패턴**

| 패턴 | 결과 |
|---|---|
| `threading.Lock`/`Semaphore` | 무효화 — 상한이 실질 N배 |
| JSON 상태 파일 읽기-수정-쓰기 | 갱신 유실 (`os.replace` 는 파일 교체만 원자적) |
| 결과 파일 전체 덮어쓰기 | 상호 삭제 — 예외도 로그도 없이 데이터가 사라짐 |

그래서 상태는 `src.runtime.state`(SQLite), 출력은 `sink`(샤드 append),
상한은 `ratelimit.ProcessConcurrencyLimiter` 를 씁니다.
"""

from __future__ import annotations

from src.parallel.config import ParallelConfig, load_parallel_config
from src.parallel.resources import WorkerResources
from src.parallel.shape import WorkloadShape, suggest_workers
from src.parallel.shard import ShardSpec, shard_of
from src.parallel.sink import ShardSink, merge_shards
from src.parallel.workqueue import WorkItem, WorkQueue

__all__ = [
    "ParallelConfig",
    "load_parallel_config",
    "WorkerResources",
    "WorkloadShape",
    "suggest_workers",
    "ShardSpec",
    "shard_of",
    "ShardSink",
    "merge_shards",
    "WorkItem",
    "WorkQueue",
]
