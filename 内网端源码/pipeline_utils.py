from __future__ import annotations

import importlib.util
import json
import os
import shutil
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Iterable, List, Tuple


DEFAULT_CONFIG_FILENAME = "表格计算配置.json"
DEFAULT_CONFIG_TEMPLATE_FILENAME = "表格计算配置.template.json"
DEFAULT_CALC_FILENAME = "表格计算部分代码.py"
DEFAULT_DOWNLOAD_FILENAME = "下载动环表格.py"
DEFAULT_WEBHOOK_KEYWORD = "事件"
RELEASE_CODE_DIR_NAME = "QJPT_V3_code"
PERSISTENT_USER_DATA_DIR_NAME = "user_data"


def get_app_dir() -> Path:
    if getattr(sys, "frozen", False):
        return Path(sys.executable).resolve().parent
    return Path(__file__).resolve().parent


def get_bundle_dir() -> Path:
    meipass = getattr(sys, "_MEIPASS", None)
    if meipass:
        return Path(str(meipass)).resolve()
    return Path(__file__).resolve().parent


def is_release_code_dir(app_dir: Path | None = None) -> bool:
    candidate = Path(app_dir).resolve() if app_dir is not None else get_app_dir()
    return candidate.name == RELEASE_CODE_DIR_NAME


def get_app_root_dir(app_dir: Path | None = None) -> Path:
    candidate = Path(app_dir).resolve() if app_dir is not None else get_app_dir()
    if is_release_code_dir(candidate):
        return candidate.parent
    return candidate


def get_persistent_user_data_dir(app_dir: Path | None = None) -> Path:
    return get_app_root_dir(app_dir) / PERSISTENT_USER_DATA_DIR_NAME


def _expand_candidate_path(raw_path: str | Path) -> List[Path]:
    path = Path(raw_path)
    if path.is_absolute():
        return [path]
    return [
        Path.cwd() / path,
        get_app_dir() / path,
        get_bundle_dir() / path,
    ]


def _pick_first_existing(candidates: Iterable[Path]) -> Path | None:
    seen: set[str] = set()
    for candidate in candidates:
        key = str(candidate.resolve()) if candidate.exists() else str(candidate)
        if key in seen:
            continue
        seen.add(key)
        if candidate.exists():
            return candidate
    return None


def _resolve_single_config_target() -> Path:
    app_dir = get_app_dir()
    if is_release_code_dir(app_dir):
        return get_persistent_user_data_dir(app_dir) / DEFAULT_CONFIG_FILENAME
    return app_dir / DEFAULT_CONFIG_FILENAME


def _legacy_root_config_candidates(target: Path) -> List[tuple[Path, str]]:
    app_dir = get_app_dir()
    bundle_dir = get_bundle_dir()
    candidates: List[tuple[Path, str]] = []
    app_root_config = app_dir / DEFAULT_CONFIG_FILENAME
    if app_root_config != target:
        candidates.append((app_root_config, "legacy_root"))
    candidates.append((app_dir / "config" / DEFAULT_CONFIG_FILENAME, "legacy"))
    candidates.append((app_dir / "config" / DEFAULT_CONFIG_TEMPLATE_FILENAME, "template"))
    if getattr(sys, "frozen", False):
        bundle_root_config = bundle_dir / DEFAULT_CONFIG_FILENAME
        if bundle_root_config != target:
            candidates.append((bundle_root_config, "legacy_root"))
        candidates.append((bundle_dir / "config" / DEFAULT_CONFIG_FILENAME, "legacy"))
        candidates.append((bundle_dir / "config" / DEFAULT_CONFIG_TEMPLATE_FILENAME, "template"))
    return candidates


def _migrate_legacy_segment_dir_if_needed(target: Path) -> None:
    segment_target = target.parent / "config_segments"
    if segment_target.exists():
        return
    candidate_roots = [get_app_dir(), get_bundle_dir()]
    for root in candidate_roots:
        segment_source = root / "config_segments"
        if not segment_source.exists() or not segment_source.is_dir():
            continue
        segment_target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(segment_source, segment_target, dirs_exist_ok=True)
        print(f"[配置迁移] 已迁移交接班分段配置: {segment_source} -> {segment_target}")
        return


def _migrate_legacy_config_if_needed(target: Path) -> Path | None:
    if target.exists():
        return target

    candidates = _legacy_root_config_candidates(target)

    legacy = None
    source_kind = ""
    for candidate, kind in candidates:
        if candidate.exists():
            legacy = candidate
            source_kind = kind
            break

    if legacy is None:
        return None

    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(legacy, target)
    _migrate_legacy_segment_dir_if_needed(target)
    if source_kind == "template":
        print(f"[配置初始化] 已根据模板生成默认配置: {legacy} -> {target}")
    else:
        print(f"[配置迁移] 已迁移旧配置: {legacy} -> {target}")
    return target


def resolve_config_path(config_path: str | Path | None = None) -> Path:
    if config_path is not None:
        candidates = _expand_candidate_path(config_path)
        resolved = _pick_first_existing(candidates)
        if resolved is None:
            probed = "\n".join(str(p) for p in candidates)
            raise FileNotFoundError(f"Config file not found. Tried:\n{probed}")
        return resolved

    env_path = os.getenv("MONTHLY_REPORT_CONFIG", "").strip()
    if env_path:
        candidates = _expand_candidate_path(env_path)
        resolved = _pick_first_existing(candidates)
        if resolved is None:
            probed = "\n".join(str(p) for p in candidates)
            raise FileNotFoundError(f"Config file not found. Tried:\n{probed}")
        return resolved

    target = _resolve_single_config_target()
    if target.exists():
        return target

    migrated = _migrate_legacy_config_if_needed(target)
    if migrated is not None and migrated.exists():
        return migrated

    raise FileNotFoundError(
        "Config file not found. Expected single config at:\n"
        f"{target}\n"
        "Legacy/template checked for one-time migration or initialization:\n"
        f"{get_app_dir() / 'config' / DEFAULT_CONFIG_FILENAME}\n"
        f"{get_app_dir() / 'config' / DEFAULT_CONFIG_TEMPLATE_FILENAME}\n"
        f"{get_bundle_dir() / 'config' / DEFAULT_CONFIG_FILENAME}\n"
        f"{get_bundle_dir() / 'config' / DEFAULT_CONFIG_TEMPLATE_FILENAME}"
    )


def resolve_calc_path(calc_path: str | Path | None = None) -> Path:
    candidates: List[Path] = []
    if calc_path is not None:
        candidates.extend(_expand_candidate_path(calc_path))

    env_path = os.getenv("MONTHLY_REPORT_CALC", "").strip()
    if env_path:
        candidates.extend(_expand_candidate_path(env_path))

    candidates.extend(
        [
            get_app_dir() / DEFAULT_CALC_FILENAME,
            Path.cwd() / DEFAULT_CALC_FILENAME,
            get_bundle_dir() / DEFAULT_CALC_FILENAME,
        ]
    )

    resolved = _pick_first_existing(candidates)
    if resolved is None:
        probed = "\n".join(str(p) for p in candidates)
        raise FileNotFoundError(f"Calculation script not found. Tried:\n{probed}")
    return resolved


def resolve_download_path(download_path: str | Path | None = None) -> Path:
    candidates: List[Path] = []
    if download_path is not None:
        candidates.extend(_expand_candidate_path(download_path))

    env_path = os.getenv("MONTHLY_REPORT_PIPELINE", "").strip()
    if env_path:
        candidates.extend(_expand_candidate_path(env_path))

    candidates.extend(
        [
            get_app_dir() / DEFAULT_DOWNLOAD_FILENAME,
            Path.cwd() / DEFAULT_DOWNLOAD_FILENAME,
            get_bundle_dir() / DEFAULT_DOWNLOAD_FILENAME,
        ]
    )

    resolved = _pick_first_existing(candidates)
    if resolved is None:
        probed = "\n".join(str(p) for p in candidates)
        raise FileNotFoundError(f"Pipeline script not found. Tried:\n{probed}")
    return resolved


def load_pipeline_config(config_path: str | Path | None = None) -> Dict[str, Any]:
    resolved = resolve_config_path(config_path)
    try:
        # Use utf-8-sig so config files saved with BOM can still be parsed.
        with resolved.open("r", encoding="utf-8-sig") as f:
            return json.load(f)
    except json.JSONDecodeError as exc:
        raise ValueError(f"配置文件解析失败: {resolved} ({exc})") from exc


def _load_module(module_name: str, source_path: Path):
    spec = importlib.util.spec_from_file_location(module_name, str(source_path))
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load module: {source_path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def load_calc_module(calc_path: str | Path | None = None):
    return _load_module("monthly_calc_runtime_module", resolve_calc_path(calc_path))


def load_download_module(download_path: str | Path | None = None):
    return _load_module("monthly_pipeline_runtime_module", resolve_download_path(download_path))


def get_last_month_window(now: datetime | None = None) -> Tuple[str, str]:
    now = now or datetime.now()
    this_month_start = datetime(now.year, now.month, 1, 0, 0, 0)
    if this_month_start.month == 1:
        prev_month_start = datetime(this_month_start.year - 1, 12, 1, 0, 0, 0)
    else:
        prev_month_start = datetime(this_month_start.year, this_month_start.month - 1, 1, 0, 0, 0)
    return (
        prev_month_start.strftime("%Y-%m-%d %H:%M:%S"),
        this_month_start.strftime("%Y-%m-%d %H:%M:%S"),
    )


def ensure_keyword(text: str, keyword: str) -> str:
    if not keyword:
        return text
    if keyword in text:
        return text
    return f"{keyword}：{text}"


def send_feishu_webhook(
    webhook_url: str,
    text: str,
    keyword: str = DEFAULT_WEBHOOK_KEYWORD,
    timeout: int = 10,
) -> Tuple[bool, str]:
    return False, "内网端已禁用飞书机器人通知"
    if not webhook_url:
        return False, "Webhook is not configured."
    payload = {"msg_type": "text", "content": {"text": ensure_keyword(text, keyword)}}
    try:
        import requests

        response = requests.post(webhook_url, json=payload, timeout=timeout)
        response.raise_for_status()
        body = response.json()
        code = body.get("code")
        if code not in (0, "0", None):
            return False, f"Webhook returned error: {body}"
        return True, "ok"
    except Exception as exc:  # noqa: BLE001
        return False, str(exc)


def build_event_text(stage: str, detail: str, building: str | None = None) -> str:
    now_text = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    building_text = f"楼栋: {building}\n" if building else ""
    return (
        "事件：全景月报任务异常\n"
        f"时间: {now_text}\n"
        f"阶段: {stage}\n"
        f"{building_text}"
        f"详情: {detail}\n"
        "处理建议: 可在《全景助手控制台》中选择对应功能进行补传。"
    )


def configure_playwright_environment(config: Dict[str, Any] | None = None) -> Path | None:
    env_existing = os.getenv("PLAYWRIGHT_BROWSERS_PATH", "").strip()
    if env_existing:
        path = Path(env_existing)
        if path.exists():
            return path

    candidates: List[Path] = []
    if config is not None:
        raw = str(config.get("download", {}).get("playwright_browsers_path", "")).strip()
        if raw:
            candidates.extend(_expand_candidate_path(raw))

    app_dir = get_app_dir()
    bundle_dir = get_bundle_dir()
    candidates.extend(
        [
            app_dir / "ms-playwright",
            app_dir.parent / "ms-playwright",
            Path.cwd() / "ms-playwright",
            bundle_dir / "ms-playwright",
        ]
    )

    path = _pick_first_existing(candidates)
    if path is None:
        return None
    os.environ["PLAYWRIGHT_BROWSERS_PATH"] = str(path)
    return path


def chromium_launch_options(options: Dict[str, Any], playwright_executable: str) -> Dict[str, Any]:
    """Prefer the configured or cached browser, then a local Windows browser."""
    if options.get("channel") or options.get("executable_path"):
        return options

    chromium = Path(playwright_executable)
    if os.name != "nt" or chromium.parent.parent.name.rsplit("-", 1)[0] != "chromium":
        return options

    browser_root = chromium.parent.parent.parent
    revision = chromium.parent.parent.name.rsplit("-", 1)[-1]
    if options.get("headless"):
        shell = browser_root / f"chromium_headless_shell-{revision}" / "chrome-win" / "headless_shell.exe"
        if shell.is_file():
            return options
        if chromium.is_file():
            return {**options, "channel": "chromium"}
    elif chromium.is_file():
        return options

    for program in ("Microsoft/Edge/Application/msedge.exe", "Google/Chrome/Application/chrome.exe"):
        for name in ("ProgramFiles(x86)", "ProgramFiles", "LOCALAPPDATA"):
            folder = os.getenv(name)
            if folder:
                executable = Path(folder) / program
                if executable.is_file():
                    return {**options, "executable_path": str(executable)}
    return options
