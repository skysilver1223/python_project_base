"""
통합 CLI

    python -m src.cli run                      # config 의 runtime.mode 대로 실행
    python -m src.cli run --mode daemon        # 모드 강제
    python -m src.cli once --task collector    # 태스크 1회 실행 (cron 용)
    python -m src.cli status                   # 실행 상태 요약
    python -m src.cli validate-config          # 기동하지 않고 설정만 검증
    python -m src.cli list-tasks               # 등록된 태스크 목록
    python -m src.cli export <경로>             # 깨끗한 사본 만들기 (배포·이식)
    python -m src.cli reset                    # 런타임 산출물 초기화
    python -m src.cli health                   # 건강 상태 → 종료 코드 (healthcheck)

**종료 코드**

    0   정상
    1   실행 중 오류
    2   설정 오류 / 태스크 로드 실패 / 활성 태스크 없음
    3   일부 태스크 실패 (원샷)
    130 SIGINT 로 중단

cron 등록 예:

    # 매일 07:00 — 실패하면 0이 아닌 코드가 나오므로 감시 도구가 알 수 있다
    0 7 * * * cd /path/to/project && python -m src.cli once --task collector

**도메인 인자**

코어는 도메인을 모릅니다. `--region`, `--since` 같은 인자는 태스크가
`add_arguments()` 로 직접 선언하고, `self.options` 로 받습니다.

    class MyTask(BaseTask):
        @classmethod
        def add_arguments(cls, parser):
            parser.add_argument("--region", action="append")

        def task_start(self):
            regions = self.option("region") or []
"""

from __future__ import annotations

import argparse
import logging
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

# 직접 실행(`python src/cli.py`)도 되도록 프로젝트 루트를 경로에 넣는다.
# `pip install -e .` 후에는 불필요하지만, 설치 없이 쓰는 경우를 위해 남긴다.
_PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from src.core import bootstrap as bootstrap_module  # noqa: E402
from src.core.errors import ConfigError, TaskLoadError  # noqa: E402
from src.core.lifecycle import ExitCode  # noqa: E402
from src.core.registry import available_modes, get_mode  # noqa: E402

logger = logging.getLogger(__name__)

# 실행 모드 등록 (import 부수효과)
import src.modes  # noqa: E402,F401


def _common_options() -> argparse.ArgumentParser:
    """모든 서브커맨드가 공유하는 전역 옵션.

    부모 파서로 공유하므로 서브커맨드 **앞뒤 어디에 써도** 동작합니다
    (`cli --set x=1 run` 과 `cli run --set x=1` 이 모두 유효).
    """
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--config-dir",
        default=bootstrap_module.DEFAULT_CONFIG_DIR,
        help="설정 디렉토리 (기본: ./config)",
    )
    common.add_argument(
        "--set",
        dest="overrides",
        action="append",
        metavar="KEY=VALUE",
        help="설정 오버라이드 (예: --set logging.level=DEBUG). 여러 번 지정 가능",
    )
    return common


def build_parser() -> argparse.ArgumentParser:
    common = _common_options()
    parser = argparse.ArgumentParser(
        prog="python -m src.cli",
        description="프로젝트 실행 CLI",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
        parents=[common],
    )

    sub = parser.add_subparsers(dest="command", required=True)

    p_run = sub.add_parser("run", help="config 의 runtime.mode 대로 실행", parents=[common])
    p_run.add_argument(
        "--mode",
        choices=sorted(
            set(available_modes()) | {"daemon", "oneshot", "schedule", "service", "consumer"}
        ),
        help="실행 모드 강제 (기본: runtime.mode)",
    )
    p_run.add_argument(
        "--task", action="append", dest="tasks", help="이 태스크만 실행 (여러 번 지정 가능)"
    )

    p_once = sub.add_parser("once", help="태스크를 1회 실행하고 종료 (cron 용)", parents=[common])
    p_once.add_argument(
        "--task",
        action="append",
        dest="tasks",
        help="실행할 태스크 이름. 생략하면 활성화된 태스크 전부",
    )

    p_export = sub.add_parser(
        "export",
        help="런타임 산출물·시크릿을 빼고 깨끗한 사본을 만든다",
        parents=[common],
    )
    p_export.add_argument("target", help="대상 디렉토리")
    p_export.add_argument("--name", help="프로젝트 이름 변경 (신규 프로젝트 생성 시)")
    p_export.add_argument(
        "--public",
        action="store_true",
        help="공개 저장소용 — docs/internal 등 내부 문서까지 제외",
    )
    p_export.add_argument("--dry-run", action="store_true", help="복사하지 않고 계획만 출력")
    p_export.add_argument("--force", action="store_true", help="대상이 비어 있지 않아도 진행")
    p_export.add_argument("--keep-git", action="store_true", help=".git 도 함께 복사")
    p_export.add_argument(
        "--keep-venv", action="store_true", help="가상환경도 복사 (경로가 박혀 있어 권장하지 않음)"
    )

    p_dockerignore = sub.add_parser(
        "dockerignore",
        help=".dockerignore 를 생성한다 (export 제외 목록과 동일하게 유지)",
        parents=[common],
    )
    p_dockerignore.add_argument(
        "--dry-run", action="store_true", help="파일을 쓰지 않고 내용만 출력"
    )

    p_reset = sub.add_parser(
        "reset",
        help="현재 프로젝트의 런타임 산출물을 지운다 (로그·상태·PID)",
        parents=[common],
    )
    p_reset.add_argument("--dry-run", action="store_true", help="지우지 않고 대상만 출력")
    p_reset.add_argument("--yes", action="store_true", help="확인 없이 진행")

    sub.add_parser("status", help="실행 상태 요약 출력", parents=[common])

    p_health = sub.add_parser(
        "health",
        help="건강 상태를 종료 코드로 알린다 (컨테이너 healthcheck 용)",
        parents=[common],
    )
    p_health.add_argument(
        "--max-age",
        type=float,
        default=60.0,
        help="상태 갱신이 이 시간(초)보다 오래되면 unhealthy (기본 60)",
    )
    p_health.add_argument(
        "--allow-degraded",
        action="store_true",
        help="degraded 를 정상으로 본다 (일부 워커가 재시작 중이어도 통과)",
    )
    p_health.add_argument("--quiet", action="store_true", help="출력 없이 종료 코드만")
    sub.add_parser("validate-config", help="기동하지 않고 설정만 검증", parents=[common])
    sub.add_parser("list-tasks", help="등록된 태스크 목록 출력", parents=[common])

    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI 진입점. 종료 코드를 반환한다."""
    argv = list(sys.argv[1:] if argv is None else argv)

    # 태스크가 선언한 도메인 인자는 코어 파서가 모른다.
    # 알려진 인자만 먼저 파싱하고, 나머지는 태스크 파서로 넘긴다.
    parser = build_parser()
    args, unknown = parser.parse_known_args(argv)

    command = args.command
    if command == "status":
        return _cmd_status(args)
    if command == "validate-config":
        return _cmd_validate(args)
    if command == "list-tasks":
        return _cmd_list_tasks(args)
    if command == "health":
        return _cmd_health(args)
    if command == "dockerignore":
        return _cmd_dockerignore(args)
    if command == "export":
        return _cmd_export(args)
    if command == "reset":
        return _cmd_reset(args)
    if command in ("run", "once"):
        return _cmd_run(args, unknown, force_oneshot=(command == "once"))

    parser.error(f"알 수 없는 명령: {command}")
    return int(ExitCode.CONFIG_ERROR)


# ──────────────────────────────────────────────────────────────────────────
# run / once
# ──────────────────────────────────────────────────────────────────────────


def _cmd_run(args: argparse.Namespace, unknown: list[str], force_oneshot: bool) -> int:
    context = None
    try:
        mode = "oneshot" if force_oneshot else getattr(args, "mode", None)
        context = bootstrap_module.bootstrap(
            config_dir=args.config_dir,
            overrides=args.overrides,
            mode=mode,
            only_tasks=getattr(args, "tasks", None),
        )

        # 태스크가 선언한 도메인 인자를 여기서 파싱한다.
        cli_options = _parse_task_arguments(context, unknown)
        if cli_options is None:
            return int(ExitCode.CONFIG_ERROR)
        context.cli_options = cli_options

        runner = get_mode(context.mode)
        if runner is None:
            logger.error(
                "알 수 없는 실행 모드: %s (사용 가능: %s)",
                context.mode,
                ", ".join(available_modes()),
            )
            return int(ExitCode.CONFIG_ERROR)

        return runner(context)

    except (ConfigError, TaskLoadError) as e:
        _emit_startup_error(e)
        return int(ExitCode.CONFIG_ERROR)
    except KeyboardInterrupt:
        logger.warning("사용자 중단(SIGINT)")
        return int(ExitCode.INTERRUPTED)
    except Exception:
        logger.exception("실행 중 처리하지 못한 예외가 발생했습니다")
        return int(ExitCode.RUNTIME_ERROR)
    finally:
        bootstrap_module.shutdown(context)


def _parse_task_arguments(context: Any, unknown: list[str]) -> dict[str, Any] | None:
    """태스크가 `add_arguments()` 로 선언한 인자를 파싱한다."""
    task_parser = argparse.ArgumentParser(prog="task options", add_help=False, allow_abbrev=False)
    declared = False
    for spec in context.specs:
        cls = spec.task_class
        if cls is None:
            continue
        try:
            before = len(task_parser._actions)  # noqa: SLF001
            cls.add_arguments(task_parser)
            declared = declared or len(task_parser._actions) > before  # noqa: SLF001
        except argparse.ArgumentError as e:
            # 두 태스크가 같은 인자를 선언한 경우 — 뒤엣것은 무시한다.
            logger.debug("태스크 %s 의 인자 선언 충돌(무시): %s", spec.name, e)
        except Exception:
            logger.exception("태스크 %s 의 add_arguments() 실패", spec.name)

    if not unknown:
        return {}

    if not declared:
        logger.error(
            "알 수 없는 인자입니다: %s\n"
            "도메인 인자를 쓰려면 태스크에 add_arguments() 를 구현하세요.",
            " ".join(unknown),
        )
        return None

    try:
        parsed, still_unknown = task_parser.parse_known_args(unknown)
    except SystemExit:
        return None

    if still_unknown:
        logger.error("알 수 없는 인자입니다: %s", " ".join(still_unknown))
        return None

    return {k: v for k, v in vars(parsed).items() if v is not None}


def _emit_startup_error(exc: BaseException) -> None:
    """로깅이 아직 안 켜졌을 수도 있으므로 stderr 로도 알린다."""
    from src.core.logger import is_configured

    if is_configured():
        logger.error("%s", exc)
    else:
        print(f"[기동 실패] {exc}", file=sys.stderr)


# ──────────────────────────────────────────────────────────────────────────
# status / validate-config / list-tasks
# ──────────────────────────────────────────────────────────────────────────


def _cmd_status(args: argparse.Namespace) -> int:
    """health 요약을 출력한다 (프로세스를 기동하지 않는다)."""
    from src.core import config as config_module
    from src.core.health import HealthRegistry, format_summary

    try:
        config_module.load_config(config_dir=args.config_dir, overrides=args.overrides)
    except ConfigError as e:
        print(f"[설정 오류] {e}", file=sys.stderr)
        return int(ExitCode.CONFIG_ERROR)

    paths = bootstrap_module.resolve_paths(config_module.get_config())
    registry = HealthRegistry(paths["health"])
    summary = registry.read_summary()
    print(format_summary(summary))
    return int(ExitCode.OK) if summary else int(ExitCode.OK)


def _cmd_validate(args: argparse.Namespace) -> int:
    """설정을 검증하고 결과를 출력한다."""
    from src.core.loader import load_specs

    try:
        config, problems = bootstrap_module.load_and_validate(
            args.config_dir, args.overrides, strict=False
        )
    except ConfigError as e:
        print(f"❌ {e}", file=sys.stderr)
        return int(ExitCode.CONFIG_ERROR)

    errors = [m for lvl, m in problems if lvl == "error"]
    warnings = [m for lvl, m in problems if lvl == "warning"]

    for msg in warnings:
        print(f"⚠️  {msg}")
    for msg in errors:
        print(f"❌ {msg}", file=sys.stderr)

    # 태스크 클래스까지 실제로 임포트해 본다 — 기동 시점에야 터지는 문제를 미리 잡는다.
    if not errors:
        try:
            specs = load_specs(config)
            print(f"✅ 태스크 {len(specs)}개 로드 확인:")
            for spec in specs:
                extra = []
                if spec.mode:
                    extra.append(f"mode={spec.mode}")
                if spec.replicas > 1:
                    extra.append(f"replicas={spec.replicas}")
                if spec.schedule:
                    extra.append(f"schedule={spec.schedule!r}")
                if spec.every:
                    extra.append(f"every={spec.every}s")
                suffix = f" ({', '.join(extra)})" if extra else ""
                print(f"   • {spec.name} → {spec.qualified}{suffix}")
        except TaskLoadError as e:
            print(f"❌ {e}", file=sys.stderr)
            return int(ExitCode.CONFIG_ERROR)

    if errors:
        print(f"\n설정 오류 {len(errors)}건 — 이 상태로는 기동할 수 없습니다.", file=sys.stderr)
        return int(ExitCode.CONFIG_ERROR)

    print(f"\n✅ 설정 검증 통과 (경고 {len(warnings)}건)")
    return int(ExitCode.OK)


def _cmd_health(args: argparse.Namespace) -> int:
    """건강 상태를 **종료 코드**로 알린다.

    컨테이너 healthcheck 는 종료 코드만 봅니다 (0 = 정상, 그 외 = 비정상).
    `status` 는 사람이 읽는 출력이고, 이 명령은 기계가 읽는 신호입니다.

    종료 코드:
        0  정상 (또는 --allow-degraded 와 함께 degraded)
        1  비정상 — 슈퍼바이저 멈춤, 재시작 포기, 동작 중인 워커 없음
        2  설정 오류
        3  degraded — 응답 없는/재시작 중인 워커가 있다
    """
    from src.core import config as config_module
    from src.core.health import (
        HEALTH_DEGRADED,
        HEALTH_OK,
        HEALTH_UNKNOWN,
        HealthRegistry,
        evaluate,
    )

    try:
        config_module.load_config(config_dir=args.config_dir, overrides=args.overrides)
    except ConfigError as e:
        if not args.quiet:
            print(f"[설정 오류] {e}", file=sys.stderr)
        return int(ExitCode.CONFIG_ERROR)

    paths = bootstrap_module.resolve_paths(config_module.get_config())
    summary = HealthRegistry(paths["health"]).read_summary()
    status, reason = evaluate(summary, max_age_sec=args.max_age)

    if not args.quiet:
        icon = {"healthy": "✅", "degraded": "⚠️ ", "unhealthy": "❌", "unknown": "❔"}
        stream = sys.stdout if status == HEALTH_OK else sys.stderr
        print(f"{icon.get(status, '')} {status}: {reason}", file=stream)

    if status == HEALTH_OK:
        return int(ExitCode.OK)
    if status == HEALTH_DEGRADED:
        return int(ExitCode.OK) if args.allow_degraded else int(ExitCode.PARTIAL_FAILURE)
    if status == HEALTH_UNKNOWN:
        # 아직 기동 중일 수 있다. healthcheck 의 start_period 가 이 구간을 덮는다.
        return int(ExitCode.RUNTIME_ERROR)
    return int(ExitCode.RUNTIME_ERROR)


def _cmd_dockerignore(args: argparse.Namespace) -> int:
    """`.dockerignore` 를 export 제외 목록에서 생성한다."""
    from src.core import config as config_module
    from src.core.export import write_dockerignore

    try:
        config_module.load_config(config_dir=args.config_dir, overrides=args.overrides)
    except ConfigError as e:
        print(f"❌ {e}", file=sys.stderr)
        return int(ExitCode.CONFIG_ERROR)

    content = write_dockerignore(
        config_module.get_config_mutable(), _PROJECT_ROOT, dry_run=args.dry_run
    )
    if args.dry_run:
        print(content)
    else:
        print(f"✅ {_PROJECT_ROOT / '.dockerignore'} 생성 ({len(content.splitlines())}줄)")
        print("   시크릿·상태·캐시가 이미지에 굽히지 않습니다.")
    return int(ExitCode.OK)


def _cmd_export(args: argparse.Namespace) -> int:
    """런타임 산출물·시크릿을 빼고 깨끗한 사본을 만든다."""
    from src.core import config as config_module
    from src.core.export import export_project

    try:
        config_module.load_config(config_dir=args.config_dir, overrides=args.overrides)
        plan = export_project(
            source=_PROJECT_ROOT,
            target=args.target,
            config=config_module.get_config_mutable(),
            new_name=args.name,
            keep_git=args.keep_git,
            keep_venv=args.keep_venv,
            public=args.public,
            dry_run=args.dry_run,
            force=args.force,
        )
    except ConfigError as e:
        print(f"❌ {e}", file=sys.stderr)
        return int(ExitCode.CONFIG_ERROR)
    except OSError as e:
        print(f"❌ 복사 실패: {e}", file=sys.stderr)
        return int(ExitCode.RUNTIME_ERROR)

    print(("[dry-run] " if args.dry_run else "") + plan.summary())

    if args.dry_run:
        print("\n(실제로 복사하지 않았습니다)")
        return int(ExitCode.OK)

    # 사본이 실제로 기동 가능한지 확인한다 — 복사만 되고 못 뜨면 의미가 없다.
    print("\n대상 설정 검증 중...")
    verified = subprocess.run(
        [sys.executable, "-m", "src.cli", "validate-config"],
        cwd=str(plan.target),
        capture_output=True,
        text=True,
        env={**os.environ, "PYTHONPATH": str(plan.target)},
        check=False,
    )
    if verified.returncode != 0:
        print("⚠️  사본의 설정 검증이 실패했습니다:", file=sys.stderr)
        print(verified.stdout + verified.stderr, file=sys.stderr)
        return int(ExitCode.PARTIAL_FAILURE)

    print("✅ 사본이 정상적으로 기동 가능합니다.")
    print(f"\n다음 단계:\n  cd {plan.target}\n  pip install -e .")
    if plan.excluded_secrets:
        print("  # 시크릿을 다시 설정하세요 (위 목록 참조)")
    return int(ExitCode.OK)


def _cmd_reset(args: argparse.Namespace) -> int:
    """현재 프로젝트의 런타임 산출물을 지운다."""
    from src.core import config as config_module
    from src.core.export import reset_project

    try:
        config_module.load_config(config_dir=args.config_dir, overrides=args.overrides)
        config = config_module.get_config_mutable()
    except ConfigError as e:
        print(f"❌ {e}", file=sys.stderr)
        return int(ExitCode.CONFIG_ERROR)

    preview = reset_project(_PROJECT_ROOT, config, dry_run=True)
    if preview.skipped_running:
        print("❌ 실행 중인 프로세스가 있습니다. 먼저 중지하세요:", file=sys.stderr)
        print("     ./scripts/run.sh stop", file=sys.stderr)
        return int(ExitCode.RUNTIME_ERROR)

    if not preview.removed:
        print("지울 런타임 산출물이 없습니다 (이미 깨끗합니다).")
        return int(ExitCode.OK)

    print(preview.summary())
    if args.dry_run:
        print("\n(실제로 지우지 않았습니다)")
        return int(ExitCode.OK)

    if not args.yes:
        print(
            "\n로그·상태·체크포인트·원장·쿼터가 지워집니다. "
            "진행 중이던 배치는 처음부터 다시 시작합니다."
        )
        answer = input("계속할까요? [y/N] ").strip().lower()
        if answer not in ("y", "yes"):
            print("취소했습니다.")
            return int(ExitCode.OK)

    result = reset_project(_PROJECT_ROOT, config)
    print(result.summary())
    return int(ExitCode.OK)


def _cmd_list_tasks(args: argparse.Namespace) -> int:
    """설정에 선언된 태스크 목록을 출력한다."""
    from src.core import config as config_module
    from src.core.loader import parse_specs

    try:
        config_module.load_config(config_dir=args.config_dir, overrides=args.overrides)
        all_specs = parse_specs(config_module.get_config_mutable())
    except (ConfigError, TaskLoadError) as e:
        print(f"❌ {e}", file=sys.stderr)
        return int(ExitCode.CONFIG_ERROR)

    raw = config_module.get_config().get("active_tasks") or ()
    enabled_names = {s.name for s in all_specs}

    print(f"{'태스크':<22} {'상태':<10} {'모드':<10} 클래스")
    print("-" * 80)
    for item in raw:
        name = item.get("name", "?")
        state = "활성" if name in enabled_names else "비활성"
        mode = item.get("mode") or "(전역)"
        print(f"{name:<22} {state:<10} {mode:<10} {item.get('module')}.{item.get('class')}")
    return int(ExitCode.OK)


if __name__ == "__main__":
    sys.exit(main())
