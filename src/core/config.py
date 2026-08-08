"""
설정 관리 모듈

YAML 기반 설정을 로드하고 환경별(dev/prod) 설정을 병합합니다.

로드 순서 (뒤에 오는 것이 앞을 덮어씀):
    1. config.yaml                  기본 설정
    2. config.{APP_ENV}.yaml        환경별 설정
    3. ${VAR} 치환                  값 안의 환경변수 참조 해석
    4. APP__* 환경변수               설정 키를 직접 덮어쓰기
    5. 명시적 오버라이드             CLI `--set key=value`

컨테이너·12-factor 배포에서는 설정 파일을 고치지 않고 환경변수로 덮어씁니다:

    APP__LOGGING__LEVEL=DEBUG          →  logging.level = "DEBUG"
    APP__RUNTIME__MODE=oneshot         →  runtime.mode = "oneshot"
    APP__RUNTIME__STALE_AFTER_SEC=300  →  runtime.stale_after_sec = 300

설정 값 안에서 환경변수를 참조할 수 있습니다:

    elasticsearch:
      host: "${ES_HOST}"                  # 없으면 빈 문자열
      port: "${ES_PORT:-9200}"            # 기본값 지정
    db:
      password: "secret://DB_PASSWORD"    # src.utils.secrets 참조

사용법:
    from src.core.config import load_config, get_config, get_value

    load_config(config_dir="./config")    # 초기화 (1회)
    cfg = get_config()                    # 읽기 전용 뷰
    level = get_value("logging.level", "INFO")
"""

from __future__ import annotations

import copy
import logging
import os
import re
from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import Any

from src.core.errors import ConfigError

logger = logging.getLogger(__name__)

# 전역 설정 저장소
_config: dict[str, Any] = {}
_readonly_view: Mapping[str, Any] | None = None
_is_loaded: bool = False

#: 설정 키를 직접 덮어쓰는 환경변수 접두사 (`APP__LOGGING__LEVEL=DEBUG`)
ENV_OVERRIDE_PREFIX = "APP__"

# ${VAR} 또는 ${VAR:-default}
_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


# ──────────────────────────────────────────────────────────────────────────
# 로드
# ──────────────────────────────────────────────────────────────────────────


def _load_yaml(file_path: str) -> dict[str, Any]:
    """YAML 파일을 로드한다."""
    try:
        import yaml
    except ImportError as e:
        raise ConfigError("PyYAML 이 설치되지 않았습니다. pip install pyyaml 을 실행하세요.") from e

    try:
        with open(file_path, encoding="utf-8") as f:
            data = yaml.safe_load(f)
    except FileNotFoundError as e:
        raise ConfigError(f"설정 파일을 찾을 수 없습니다: {file_path}") from e
    except yaml.YAMLError as e:
        raise ConfigError(f"설정 파일 문법 오류: {file_path}\n{e}") from e
    except OSError as e:
        raise ConfigError(f"설정 파일을 읽지 못했습니다: {file_path} ({e})") from e

    if data is None:
        return {}
    if not isinstance(data, dict):
        raise ConfigError(
            f"설정 파일의 최상위는 매핑이어야 합니다: {file_path} (실제: {type(data).__name__})"
        )
    return data


def _expand_env(value: Any) -> Any:
    """설정 값 안의 `${VAR}` / `${VAR:-default}` 를 치환한다 (재귀)."""
    if isinstance(value, str):

        def repl(m: re.Match[str]) -> str:
            name, default = m.group(1), m.group(2)
            env = os.environ.get(name)
            if env is not None:
                return env
            if default is not None:
                return default
            logger.warning(
                "설정에서 참조한 환경변수 '%s' 가 정의되지 않아 빈 값으로 치환합니다. "
                "기본값이 필요하면 ${%s:-기본값} 형식을 쓰세요.",
                name,
                name,
            )
            return ""

        return _ENV_PATTERN.sub(repl, value)
    if isinstance(value, dict):
        return {k: _expand_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_expand_env(v) for v in value]
    return value


def _deep_merge(base: dict, override: Mapping) -> dict:
    """딕셔너리를 재귀적으로 병합한다 (override 가 base 를 덮어씀)."""
    for key, value in override.items():
        if key in base and isinstance(base[key], dict) and isinstance(value, Mapping):
            _deep_merge(base[key], value)
        else:
            base[key] = copy.deepcopy(value) if isinstance(value, (dict, list)) else value
    return base


def _coerce(text: str) -> Any:
    """CLI 오버라이드 문자열을 적절한 타입으로 변환한다."""
    low = text.strip().lower()
    if low in ("true", "yes", "on"):
        return True
    if low in ("false", "no", "off"):
        return False
    if low in ("null", "none", "~"):
        return None
    try:
        return int(text)
    except ValueError:
        pass
    try:
        return float(text)
    except ValueError:
        pass
    return text


def apply_override(target: dict[str, Any], key_path: str, value: Any) -> None:
    """`a.b.c` 경로에 값을 설정한다.

    숫자 키는 리스트 인덱스로 해석합니다 —
    `active_tasks.0.options.interval=5` 처럼 목록 안의 항목도 지정할 수 있습니다.
    중간 딕셔너리는 자동 생성되지만, **리스트는 자동 확장하지 않습니다**
    (존재하지 않는 인덱스는 오류로 알려주는 편이 안전합니다).
    """
    keys = key_path.split(".")
    node: Any = target
    for key in keys[:-1]:
        if isinstance(node, list):
            node = _list_child(node, key, key_path)
        else:
            nxt = node.get(key)
            if not isinstance(nxt, (dict, list)):
                nxt = {}
                node[key] = nxt
            node = nxt
        if node is None:
            raise ConfigError(f"오버라이드 경로를 해석할 수 없습니다: {key_path}")

    last = keys[-1]
    if isinstance(node, list):
        idx = _list_index(last, key_path)
        if idx >= len(node):
            raise ConfigError(
                f"오버라이드 인덱스가 범위를 벗어났습니다: {key_path} (항목 수 {len(node)})"
            )
        node[idx] = value
    else:
        node[last] = value


def _list_index(key: str, key_path: str) -> int:
    try:
        return int(key)
    except ValueError:
        raise ConfigError(
            f"리스트에는 숫자 인덱스가 필요합니다: {key_path} (받은 값: {key!r})"
        ) from None


def _list_child(node: list, key: str, key_path: str) -> Any:
    idx = _list_index(key, key_path)
    if idx >= len(node):
        raise ConfigError(
            f"오버라이드 인덱스가 범위를 벗어났습니다: {key_path} (항목 수 {len(node)})"
        )
    return node[idx]


def collect_env_overrides(prefix: str = ENV_OVERRIDE_PREFIX) -> dict[str, Any]:
    """`APP__A__B=값` 형태의 환경변수를 `{"a.b": 값}` 으로 모은다.

    이중 밑줄(`__`)이 경로 구분자입니다. 단일 밑줄은 키 이름의 일부로
    남습니다 (`APP__RUNTIME__STALE_AFTER_SEC` → `runtime.stale_after_sec`).

    Returns:
        `{점_경로: 변환된_값}`
    """
    overrides: dict[str, Any] = {}
    for name, raw in os.environ.items():
        if not name.startswith(prefix) or len(name) <= len(prefix):
            continue
        path = ".".join(part.lower() for part in name[len(prefix) :].split("__") if part)
        if not path:
            continue
        overrides[path] = _coerce(raw)
    return overrides


def load_config(
    config_dir: str = "./config",
    config_filename: str = "config.yaml",
    env_var: str = "APP_ENV",
    overrides: Sequence[str] | None = None,
    expand_env: bool = True,
    env_overrides: bool = True,
) -> dict[str, Any]:
    """설정 파일을 로드한다.

    Args:
        config_dir: 설정 파일 디렉토리
        config_filename: 기본 설정 파일명
        env_var: 환경 선택 환경변수 이름
        overrides: `"key.path=value"` 형태의 오버라이드 목록 (CLI `--set`)
        expand_env: 값 안의 `${VAR}` 치환 수행 여부
        env_overrides: `APP__*` 환경변수로 설정 키를 덮어쓸지 여부

    Returns:
        로드된 설정의 복사본

    Raises:
        ConfigError: 파일이 없거나 문법이 잘못된 경우
    """
    global _config, _is_loaded, _readonly_view

    base_path = os.path.join(config_dir, config_filename)
    merged = _load_yaml(base_path)
    logger.debug("기본 설정 로드: %s", base_path)

    app_env = os.environ.get(env_var, "").strip().lower()
    if app_env:
        env_path = os.path.join(config_dir, f"config.{app_env}.yaml")
        if os.path.exists(env_path):
            _deep_merge(merged, _load_yaml(env_path))
            logger.debug("환경별 설정 병합: %s (%s=%s)", env_path, env_var, app_env)
        else:
            logger.warning(
                "%s=%s 이지만 환경별 설정 파일이 없습니다: %s", env_var, app_env, env_path
            )

    if expand_env:
        merged = _expand_env(merged)

    if env_overrides:
        for key_path, value in collect_env_overrides().items():
            try:
                apply_override(merged, key_path, value)
                logger.debug("환경변수 오버라이드: %s=%r", key_path, value)
            except ConfigError as e:
                # 오타 난 환경변수 하나 때문에 기동이 막히면 곤란하다.
                # 다만 조용히 무시하면 "왜 안 먹지"로 시간을 날리므로 경고한다.
                logger.warning(
                    "환경변수 오버라이드를 적용하지 못했습니다 (%s%s): %s",
                    ENV_OVERRIDE_PREFIX,
                    key_path.upper().replace(".", "__"),
                    e,
                )

    for item in overrides or ():
        if "=" not in item:
            raise ConfigError(f"오버라이드 형식이 잘못되었습니다 (key=value 필요): {item!r}")
        key_path, _, raw = item.partition("=")
        apply_override(merged, key_path.strip(), _coerce(raw))
        logger.debug("설정 오버라이드: %s=%s", key_path.strip(), raw)

    _config = merged
    _readonly_view = None
    _is_loaded = True
    return copy.deepcopy(_config)


def set_config(data: dict[str, Any]) -> None:
    """설정을 직접 주입한다 (테스트·임베딩 용)."""
    global _config, _is_loaded, _readonly_view
    _config = copy.deepcopy(data)
    _readonly_view = None
    _is_loaded = True


def reset() -> None:
    """설정 상태를 초기화한다 (테스트 용)."""
    global _config, _is_loaded, _readonly_view
    _config = {}
    _readonly_view = None
    _is_loaded = False


def is_loaded() -> bool:
    """설정이 로드되었는가."""
    return _is_loaded


# ──────────────────────────────────────────────────────────────────────────
# 조회
# ──────────────────────────────────────────────────────────────────────────


def _freeze(value: Any) -> Any:
    """중첩 매핑을 읽기 전용 뷰로 감싼다 (복사 없음)."""
    if isinstance(value, dict):
        return MappingProxyType({k: _freeze(v) for k, v in value.items()})
    if isinstance(value, list):
        return tuple(_freeze(v) for v in value)
    return value


def get_config() -> Mapping[str, Any]:
    """현재 설정의 **읽기 전용 뷰**를 반환한다.

    과거에는 호출할 때마다 전체를 deepcopy 했습니다. 설정은 기동 후 바뀌지 않으므로
    복사는 불필요한 비용이었고, 루프 안에서 호출하면 그대로 부담이 됐습니다.
    지금은 한 번 만든 불변 뷰를 재사용합니다.

    수정 가능한 사본이 필요하면 `get_config_mutable()` 을 쓰십시오.

    Raises:
        ConfigError: 설정이 아직 로드되지 않은 경우
    """
    global _readonly_view
    if not _is_loaded:
        raise ConfigError("설정이 아직 로드되지 않았습니다. load_config() 를 먼저 호출하세요.")
    if _readonly_view is None:
        _readonly_view = _freeze(_config)
    return _readonly_view


def get_config_mutable() -> dict[str, Any]:
    """수정 가능한 설정 사본을 반환한다 (deepcopy)."""
    if not _is_loaded:
        raise ConfigError("설정이 아직 로드되지 않았습니다. load_config() 를 먼저 호출하세요.")
    return copy.deepcopy(_config)


def get_value(key_path: str, default: Any = None) -> Any:
    """점(.)으로 구분된 중첩 설정 값을 조회한다.

    Examples:
        get_value("project.name")
        get_value("db.host", "localhost")
    """
    if not _is_loaded:
        raise ConfigError("설정이 아직 로드되지 않았습니다. load_config() 를 먼저 호출하세요.")
    return dig(_config, key_path, default)


def dig(data: Mapping[str, Any], key_path: str, default: Any = None) -> Any:
    """임의의 매핑에서 `a.b.c` 경로를 조회한다."""
    node: Any = data
    for key in key_path.split("."):
        if isinstance(node, Mapping) and key in node:
            node = node[key]
        else:
            return default
    return node


# ──────────────────────────────────────────────────────────────────────────
# 검증
# ──────────────────────────────────────────────────────────────────────────

# 코어가 이해하는 최상위 키. 여기 없는 키는 프로젝트 고유 설정으로 간주한다.
_KNOWN_TOP_LEVEL = {
    "project",
    "logging",
    "runtime",
    "paths",
    "parallel",
    "active_tasks",
}


def validate(config: Mapping[str, Any] | None = None) -> list:
    """설정을 검증하고 문제 목록을 반환한다.

    치명적 문제는 `ConfigError` 로 던지지 않고 목록으로 돌려줍니다.
    호출자(`cli validate-config`, 기동 경로)가 무엇을 에러로 볼지 정합니다.

    Returns:
        `[("error"|"warning", 메시지), ...]`
    """
    cfg = config if config is not None else _config
    problems: list = []

    # --- project ---
    if not dig(cfg, "project.name"):
        problems.append(("warning", "project.name 이 없습니다. 기본값 'base_project' 를 씁니다."))

    # --- logging ---
    level = dig(cfg, "logging.level", "INFO")
    if str(level).upper() not in ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"):
        problems.append(("error", f"logging.level 값이 올바르지 않습니다: {level!r}"))
    if not dig(cfg, "logging.console", True) and not dig(cfg, "logging.file", True):
        problems.append(
            ("warning", "logging.console 과 logging.file 이 모두 꺼져 있어 로그가 사라집니다.")
        )

    # --- runtime ---
    mode = dig(cfg, "runtime.mode", "daemon")
    known_modes = ("daemon", "oneshot", "schedule", "service", "consumer")
    if mode not in known_modes:
        problems.append(
            (
                "error",
                f"runtime.mode 가 올바르지 않습니다: {mode!r} (가능: {', '.join(known_modes)})",
            )
        )

    policy = dig(cfg, "runtime.restart_policy", "always")
    if policy not in ("always", "on-failure"):
        problems.append(
            (
                "error",
                f"runtime.restart_policy 가 올바르지 않습니다: {policy!r} (always | on-failure)",
            )
        )

    # --- active_tasks ---
    tasks = cfg.get("active_tasks")
    if tasks is None:
        problems.append(("error", "active_tasks 가 정의되지 않았습니다."))
    elif not isinstance(tasks, (list, tuple)):
        problems.append(
            ("error", f"active_tasks 는 리스트여야 합니다 (실제: {type(tasks).__name__})")
        )
    else:
        enabled = [t for t in tasks if isinstance(t, Mapping) and t.get("enabled", True)]
        if not enabled:
            problems.append(
                ("error", "활성화된 태스크가 하나도 없습니다 (enabled: true 인 항목 필요).")
            )
        seen = set()
        for i, spec in enumerate(tasks):
            if not isinstance(spec, Mapping):
                problems.append(("error", f"active_tasks[{i}] 가 매핑이 아닙니다."))
                continue
            name = spec.get("name")
            for field in ("name", "module", "class"):
                if not spec.get(field):
                    problems.append(("error", f"active_tasks[{i}] 에 '{field}' 가 없습니다."))
            if name:
                if name in seen:
                    problems.append(("error", f"태스크 이름이 중복됩니다: {name!r}"))
                seen.add(name)
            t_mode = spec.get("mode")
            if t_mode is not None and t_mode not in known_modes:
                problems.append(
                    ("error", f"태스크 {name!r} 의 mode 가 올바르지 않습니다: {t_mode!r}")
                )
            replicas = spec.get("replicas", 1)
            if not isinstance(replicas, int) or replicas < 1:
                problems.append(
                    (
                        "error",
                        f"태스크 {name!r} 의 replicas 는 1 이상의 정수여야 합니다: {replicas!r}",
                    )
                )
            is_scheduled = t_mode == "schedule" or (t_mode is None and mode == "schedule")
            if is_scheduled and not spec.get("schedule") and not spec.get("every"):
                problems.append(
                    (
                        "error",
                        f"태스크 {name!r} 은 schedule 모드인데 'schedule' 또는 'every' 가 없습니다.",
                    )
                )

    # --- 병렬 설정 (옵션 기능) ---
    # parallel 이 없거나 enabled: false 면 아무것도 검사하지 않는다.
    if cfg.get("parallel"):
        try:
            from src.parallel.config import validate_parallel

            problems.extend(validate_parallel(cfg))
        except ImportError:
            problems.append(
                ("error", "parallel 설정이 있으나 src/parallel 패키지를 찾을 수 없습니다.")
            )

    # --- 오타 의심 최상위 키 ---
    for key in cfg:
        if key in _KNOWN_TOP_LEVEL:
            continue
        for known in _KNOWN_TOP_LEVEL:
            if key != known and _similar(key, known):
                problems.append(
                    ("warning", f"최상위 키 {key!r} 가 {known!r} 의 오타처럼 보입니다.")
                )
                break

    return problems


def _similar(a: str, b: str) -> bool:
    """오타 판정용 간단한 편집거리 1 이하 검사."""
    if abs(len(a) - len(b)) > 1:
        return False
    if a == b:
        return False
    if len(a) == len(b):
        return sum(x != y for x, y in zip(a, b, strict=True)) == 1
    short, long = (a, b) if len(a) < len(b) else (b, a)
    return any(long[:i] + long[i + 1 :] == short for i in range(len(long)))
