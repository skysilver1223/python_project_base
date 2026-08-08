"""
시크릿 해석

**해결하는 문제**

베이스에 시크릿 개념이 없으면 각 프로젝트가 제각각 만듭니다 — 어떤 곳은 JSON 파일,
어떤 곳은 환경변수, 어떤 곳은 `.env` 3단 fallback. 그러다 결국 저장소에
API 키가 평문으로 들어갑니다.

이 모듈은 **찾는 순서를 하나로 고정**하고, 못 찾으면 조용히 넘어가지 않고
명시적으로 실패합니다.

찾는 순서:
    1. 환경변수                       GEMINI_API_KEY=...
    2. `<name>_FILE` 환경변수가 가리키는 파일   (docker/k8s secret 관례)
    3. 시크릿 디렉토리의 동명 파일     ./secrets/GEMINI_API_KEY
    4. 시크릿 JSON 파일의 동명 키      ./secrets/secrets.json

**로그에 원문을 남기지 않습니다.** 값을 로그로 확인해야 할 때는 `mask()` 를 쓰십시오.

사용법:
    from src.utils.secrets import resolve_secret, resolve_secret_list, mask

    token = resolve_secret("API_TOKEN")                    # 없으면 SecretNotFound
    token = resolve_secret("API_TOKEN", required=False)    # 없으면 None
    keys  = resolve_secret_list("GEMINI_API_KEYS")         # 콤마 구분 → list
    logger.info("키 사용: %s", mask(token))                # "...ab12"
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any

from src.core.errors import ConfigError

logger = logging.getLogger(__name__)

# 시크릿 파일을 찾을 기본 디렉토리 (환경변수 SECRETS_DIR 로 변경 가능)
DEFAULT_SECRETS_DIR = "./secrets"
DEFAULT_SECRETS_JSON = "secrets.json"


class SecretNotFound(ConfigError):
    """필수 시크릿을 찾지 못함."""


def mask(value: str | None, keep: int = 4) -> str:
    """시크릿을 로그에 남길 수 있는 형태로 마스킹한다.

    >>> mask("abcdefgh1234")
    '...1234'
    """
    s = str(value or "")
    if len(s) <= keep:
        return "***"
    return f"...{s[-keep:]}"


def _secrets_dir() -> Path:
    return Path(os.environ.get("SECRETS_DIR", DEFAULT_SECRETS_DIR))


def _from_env(name: str) -> str | None:
    v = os.environ.get(name)
    return v if v else None


def _from_env_file(name: str) -> str | None:
    """`<NAME>_FILE` 환경변수가 가리키는 파일 (docker secret 관례)."""
    path = os.environ.get(f"{name}_FILE")
    if not path:
        return None
    try:
        text = Path(path).read_text(encoding="utf-8").strip()
        return text or None
    except OSError as e:
        logger.warning("시크릿 파일을 읽지 못했습니다: %s (%s)", path, e)
        return None


def _from_secrets_dir(name: str) -> str | None:
    p = _secrets_dir() / name
    try:
        text = p.read_text(encoding="utf-8").strip()
        return text or None
    except OSError:
        return None


def _from_secrets_json(name: str) -> str | None:
    p = _secrets_dir() / DEFAULT_SECRETS_JSON
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except OSError:
        return None
    except json.JSONDecodeError as e:
        logger.warning("시크릿 JSON 이 손상되었습니다: %s (%s)", p, e)
        return None
    if not isinstance(data, dict):
        return None
    v = data.get(name)
    if v is None:
        return None
    if isinstance(v, (list, tuple)):
        return ",".join(str(x) for x in v)
    return str(v)


def resolve_secret(
    name: str,
    default: str | None = None,
    required: bool = True,
) -> str | None:
    """시크릿 하나를 해석한다.

    Args:
        name: 시크릿 이름 (환경변수 이름과 동일하게 쓰는 것을 권장)
        default: 어디서도 못 찾았을 때의 값
        required: True 이고 값도 default 도 없으면 `SecretNotFound` 를 던진다

    Raises:
        SecretNotFound: 필수인데 찾지 못한 경우
    """
    for source in (_from_env, _from_env_file, _from_secrets_dir, _from_secrets_json):
        value = source(name)
        if value:
            logger.debug("시크릿 '%s' 해석 완료 (%s)", name, source.__name__)
            return value

    if default is not None:
        return default
    if required:
        raise SecretNotFound(
            f"시크릿 '{name}' 을 찾지 못했습니다. 다음 중 하나로 제공하세요:\n"
            f"  - 환경변수 {name}\n"
            f"  - 환경변수 {name}_FILE (값이 든 파일 경로)\n"
            f"  - 파일 {_secrets_dir() / name}\n"
            f"  - {_secrets_dir() / DEFAULT_SECRETS_JSON} 의 '{name}' 키"
        )
    return None


def resolve_secret_list(
    name: str,
    separator: str = ",",
    required: bool = True,
) -> list[str]:
    """콤마 등으로 구분된 시크릿을 리스트로 해석한다 (API 키 여러 개 등).

    Returns:
        비어 있지 않은 항목들의 리스트. 못 찾고 required=False 면 빈 리스트.
    """
    raw = resolve_secret(name, required=required)
    if not raw:
        return []
    return [part.strip() for part in raw.split(separator) if part.strip()]


def expand_secrets(value: Any) -> Any:
    """설정 값 안의 `secret://NAME` 참조를 실제 값으로 치환한다.

    중첩된 dict/list 를 재귀적으로 처리합니다.

        db:
          password: "secret://DB_PASSWORD"
    """
    if isinstance(value, str):
        if value.startswith("secret://"):
            return resolve_secret(value[len("secret://") :])
        return value
    if isinstance(value, dict):
        return {k: expand_secrets(v) for k, v in value.items()}
    if isinstance(value, list):
        return [expand_secrets(v) for v in value]
    return value
