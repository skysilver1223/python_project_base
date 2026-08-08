"""
테스트 공통 픽스처

과거 테스트는 모듈 전역을 직접 조작해(`config_module._is_loaded = False`)
상태를 되돌렸습니다. 그 방식은 테스트 간 오염을 만들고 병렬 실행을 막습니다.
지금은 각 모듈이 제공하는 공식 `reset()` 을 씁니다.
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

import pytest

_PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))


@pytest.fixture(autouse=True)
def clean_state():
    """각 테스트 전후로 전역 상태를 초기화한다."""
    from src.core import config as config_module
    from src.core import logger as logger_module
    from src.core import registry

    config_module.reset()
    logger_module.shutdown_logging()
    logging.getLogger().handlers.clear()
    registry.reset()

    yield

    config_module.reset()
    logger_module.shutdown_logging()
    logging.getLogger().handlers.clear()
    registry.reset()


@pytest.fixture
def clean_env(monkeypatch):
    """설정에 영향을 주는 환경변수를 비운다."""
    for name in ("APP_ENV", "SECRETS_DIR"):
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


@pytest.fixture
def config_dir(tmp_path: Path) -> Path:
    """최소 설정 디렉토리를 만든다."""
    d = tmp_path / "config"
    d.mkdir()
    (d / "config.yaml").write_text(
        """
project:
  name: test_project
paths:
  logs: ./logs
  health: ./pid
  state: ./state
logging:
  level: INFO
  console: false
  file: false
runtime:
  mode: oneshot
active_tasks:
  - name: t1
    module: tests.fixtures_tasks
    class: OkTask
    enabled: true
""",
        encoding="utf-8",
    )
    return d


@pytest.fixture
def project_root() -> Path:
    return _PROJECT_ROOT


def pytest_configure(config):
    config.addinivalue_line("markers", "slow: 실행에 시간이 걸리는 테스트")
