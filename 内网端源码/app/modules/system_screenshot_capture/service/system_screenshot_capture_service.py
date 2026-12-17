from __future__ import annotations

import argparse
import asyncio
import json
import mimetypes
import os
import re
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Tuple
from uuid import uuid4

from PIL import Image, UnidentifiedImageError
from playwright.async_api import TimeoutError as PlaywrightTimeoutError

from app.modules.alarm_rule_export.service.alarm_rule_export_service import (
    SiteConfig,
    _ensure_main_page_loaded,
    _extract_sites,
    _goto_with_retries,
    _resolve_browser_executable,
)
from app.modules.shared_bridge.service.internal_download_browser_pool import BuildingBrowserBusyError
from app.shared.runtime.building_browser_locks import (
    acquire_building_browser_lock,
    release_building_browser_lock,
)
from app.shared.runtime.internal_download_browser_pool_runtime import get_internal_download_browser_pool
from app.shared.utils.atomic_file import atomic_write_text
from pipeline_utils import chromium_launch_options, get_app_dir


DEFAULT_RUNTIME_ROOT = Path(".runtime")
DEFAULT_STATE_FILE = DEFAULT_RUNTIME_ROOT / "system_screenshot_capture" / "capture_records.json"
DEFAULT_SCREENSHOT_DIR_NAME = "系统截图源文件"
DEFAULT_SITE_BUILDING = ""
_STATE_LOCK = threading.Lock()
DEFAULT_TARGETS: tuple[dict[str, str], ...] = (
    {
        "key": "power_distribution",
        "label": "供配电系统图",
        "span_id": "CBB7E9721D900001F67E8580D274179E",
        "text": "供电配电",
    },
    {
        "key": "hvac_a",
        "label": "暖通系统图-A区",
        "span_id": "CBB7E9721D900001F2AF182011D110A1",
        "text": "暖通系统",
        "text_aliases": ["暖通系统", "暖通系统总览图"],
        "sub_span_id": "CBB9036E766000014850653CCD681281",
        "sub_text_aliases": ["A区系统图", "西区系统图"],
        "partition": "A区",
    },
    {
        "key": "hvac_b",
        "label": "暖通系统图-B区",
        "span_id": "CBB7E9721D900001F2AF182011D110A1",
        "text": "暖通系统",
        "text_aliases": ["暖通系统", "暖通系统总览图"],
        "sub_span_id": "CBB903698CF00001863AB62019C0C560",
        "sub_text_aliases": ["B区系统图", "东区系统图"],
        "partition": "B区",
    },
    {
        "key": "fuel",
        "label": "燃油系统图",
        "span_id": "CBB7E9721D9000015C121B3067A0105D",
        "text": "燃油系统",
    },
    {
        "key": "generator",
        "label": "柴发系统图",
        "span_id": "CBB7E9721D8000019D742851B0D016C4",
        "text": "柴发系统",
    },
    {
        "key": "weak_current",
        "label": "弱电系统图",
        "span_id": "CBB7E9721D900001DE5A26BA6862EDC0",
        "text": "动环自监控系统",
    },
)


@dataclass(frozen=True)
class ScreenshotTarget:
    key: str
    label: str
    span_id: str
    text: str
    text_aliases: Tuple[str, ...] = ()
    sub_span_id: str = ""
    sub_text_aliases: Tuple[str, ...] = ()
    partition: str = ""


def _dict(value: Any) -> Dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _list(value: Any) -> List[Any]:
    return value if isinstance(value, list) else []


def _feature_cfg(config: Dict[str, Any]) -> Dict[str, Any]:
    features = _dict(config.get("features"))
    if "system_screenshot_capture" in features:
        return _dict(features.get("system_screenshot_capture"))
    return _dict(config.get("system_screenshot_capture"))


def _paths_cfg(config: Dict[str, Any]) -> Dict[str, Any]:
    common = _dict(config.get("common"))
    paths = _dict(common.get("paths"))
    if paths:
        return paths
    return _dict(config.get("paths"))


def _shared_bridge_cfg(config: Dict[str, Any]) -> Dict[str, Any]:
    common = _dict(config.get("common"))
    shared = _dict(common.get("shared_bridge"))
    if shared:
        return shared
    return _dict(config.get("shared_bridge"))


def _runtime_root(config: Dict[str, Any]) -> Path:
    root_text = str(_paths_cfg(config).get("runtime_state_root", "") or "").strip()
    root = Path(root_text) if root_text else DEFAULT_RUNTIME_ROOT
    if not root.is_absolute():
        root = get_app_dir() / root
    return root


def _download_root(config: Dict[str, Any], configured: str | None = None) -> Path:
    if configured:
        return Path(configured)
    feature = _feature_cfg(config)
    configured_root = str(feature.get("download_root", "") or "").strip()
    if configured_root:
        return Path(configured_root)
    shared = _shared_bridge_cfg(config)
    shared_root = str(shared.get("root_dir") or shared.get("internal_root_dir") or "").strip()
    if shared_root:
        return Path(shared_root)
    paths = _paths_cfg(config)
    fallback = str(paths.get("business_root_dir") or paths.get("download_save_dir") or "").strip()
    return Path(fallback) if fallback else Path(r"D:\QLDownload")


def _resolve_path(config: Dict[str, Any], value: str | None, default_path: Path) -> Path:
    text = str(value or "").strip()
    path = Path(text) if text else default_path
    if path.is_absolute():
        return path
    return _runtime_root(config) / path


def _capture_date(value: str | None = None) -> str:
    text = str(value or "").strip()
    if text:
        if not re.fullmatch(r"20\d{2}-\d{2}-\d{2}", text):
            raise ValueError("capture_date 必须是 YYYY-MM-DD")
        return text
    return datetime.now().strftime("%Y-%m-%d")


def _capture_hour(value: str | None = None) -> str:
    text = str(value or "").strip()
    if text:
        if re.fullmatch(r"\d{1,2}", text):
            hour = int(text)
            if 0 <= hour <= 23:
                return f"{hour:02d}"
        if re.fullmatch(r"\d{2}:\d{2}(?::\d{2})?", text):
            hour = int(text[:2])
            if 0 <= hour <= 23:
                return f"{hour:02d}"
        raise ValueError("capture_hour 必须是 00-23")
    return datetime.now().strftime("%H")


def _safe_file_part(value: str) -> str:
    text = re.sub(r"[\\/:*?\"<>|\s]+", "_", str(value or "").strip())
    text = re.sub(r"_+", "_", text).strip("_")
    return text or "系统截图"


def _string_list(value: Any) -> Tuple[str, ...]:
    values = value if isinstance(value, list) else []
    output: list[str] = []
    for item in values:
        text = str(item or "").strip()
        if text and text not in output:
            output.append(text)
    return tuple(output)


def _with_primary_alias(primary: str, aliases: Tuple[str, ...]) -> Tuple[str, ...]:
    output: list[str] = []
    primary_text = str(primary or "").strip()
    if primary_text:
        output.append(primary_text)
    for item in aliases:
        text = str(item or "").strip()
        if text and text not in output:
            output.append(text)
    return tuple(output)


def _expand_legacy_hvac_target(item: Dict[str, Any]) -> list[Dict[str, Any]]:
    key = str(item.get("key", "") or "").strip()
    partition = str(item.get("partition", "") or "").strip()
    sub_span_id = str(item.get("sub_span_id", "") or "").strip()
    sub_aliases = _string_list(item.get("sub_text_aliases") or item.get("sub_texts"))
    if key != "hvac" or partition or sub_span_id or sub_aliases:
        return [item]
    base = dict(item)
    main_aliases = list(_with_primary_alias(str(base.get("text", "") or ""), _string_list(base.get("text_aliases"))))
    for alias in ("暖通系统", "暖通系统总览图"):
        if alias not in main_aliases:
            main_aliases.append(alias)
    base["text_aliases"] = main_aliases
    return [
        {
            **base,
            "key": "hvac_a",
            "label": "暖通系统图-A区",
            "sub_span_id": "CBB9036E766000014850653CCD681281",
            "sub_text_aliases": ["A区系统图", "西区系统图"],
            "partition": "A区",
        },
        {
            **base,
            "key": "hvac_b",
            "label": "暖通系统图-B区",
            "sub_span_id": "CBB903698CF00001863AB62019C0C560",
            "sub_text_aliases": ["B区系统图", "东区系统图"],
            "partition": "B区",
        },
    ]


def _normalize_targets(raw_targets: Any = None) -> list[ScreenshotTarget]:
    raw = raw_targets if isinstance(raw_targets, list) and raw_targets else list(DEFAULT_TARGETS)
    targets: list[ScreenshotTarget] = []
    seen: set[str] = set()
    for item in raw:
        if not isinstance(item, dict):
            continue
        for expanded in _expand_legacy_hvac_target(item):
            key = str(expanded.get("key", "") or "").strip()
            label = str(expanded.get("label", "") or "").strip()
            span_id = str(expanded.get("span_id", "") or "").strip()
            text = str(expanded.get("text", "") or "").strip()
            text_aliases = list(_with_primary_alias(text, _string_list(expanded.get("text_aliases") or expanded.get("texts"))))
            if key in {"hvac", "hvac_a", "hvac_b"}:
                for alias in ("暖通系统", "暖通系统总览图"):
                    if alias not in text_aliases:
                        text_aliases.append(alias)
            sub_span_id = str(expanded.get("sub_span_id", "") or "").strip()
            sub_text_aliases = list(_string_list(expanded.get("sub_text_aliases") or expanded.get("sub_texts")))
            partition = str(expanded.get("partition", "") or "").strip()
            if key == "hvac_a":
                for alias in ("A区系统图", "西区系统图"):
                    if alias not in sub_text_aliases:
                        sub_text_aliases.append(alias)
                partition = partition or "A区"
            if key == "hvac_b":
                for alias in ("B区系统图", "东区系统图"):
                    if alias not in sub_text_aliases:
                        sub_text_aliases.append(alias)
                partition = partition or "B区"
            if not key or not label or (not span_id and not text_aliases) or key in seen:
                continue
            seen.add(key)
            targets.append(
                ScreenshotTarget(
                    key=key,
                    label=label,
                    span_id=span_id,
                    text=text,
                    text_aliases=tuple(text_aliases),
                    sub_span_id=sub_span_id,
                    sub_text_aliases=tuple(sub_text_aliases),
                    partition=partition,
                )
            )
    return targets


def _state_path(config: Dict[str, Any], state_file: str | None = None) -> Path:
    feature = _feature_cfg(config)
    configured = state_file or str(feature.get("state_file", "") or "").strip()
    return _resolve_path(config, configured, DEFAULT_STATE_FILE)


def _load_state(path: Path) -> Dict[str, Any]:
    if not path.exists():
        return {"records": []}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {"records": []}
    if not isinstance(payload, dict):
        return {"records": []}
    records = payload.get("records")
    if not isinstance(records, list):
        payload["records"] = []
    return payload


def _save_state(path: Path, state: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(
        path,
        json.dumps(state, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def _save_capture_batch(path: Path, batch: Dict[str, Any]) -> None:
    with _STATE_LOCK:
        state = _load_state(path)
        state["capture_batch"] = dict(batch)
        _save_state(path, state)


def _raise_if_capture_cancelled(args: argparse.Namespace) -> None:
    event = getattr(args, "cancel_event", None)
    if event is not None and event.is_set():
        raise asyncio.CancelledError("系统截图采集已取消")


def submit_system_screenshot_capture(
    *,
    container: Any,
    config: Dict[str, Any],
    capture_date: str | None = None,
    capture_hour: str | None = None,
    site_building: str | None = None,
    force: bool = False,
    wait: bool = False,
    request_id: str = "",
    emit_log: Callable[[str], None] | None = None,
) -> Dict[str, Any]:
    date_text = _capture_date(capture_date)
    lock = container._system_screenshot_capture_run_lock
    if not lock.acquire(blocking=False):
        batch = dict(getattr(container, "_system_screenshot_capture_batch", {}) or {})
        return {"ok": True, **batch, "status": "running", "message": "复用正在执行的截图批次"}
    log = emit_log if callable(emit_log) else lambda _message: None
    batch = {
        "batch_id": uuid4().hex,
        "capture_date": date_text,
        "capture_hour": str(capture_hour or ""),
        "site_building": str(site_building or ""),
        "force": bool(force),
        "started_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "status": "running",
    }
    cancel_event = threading.Event()
    try:
        state_path = _state_path(config)
        previous = _load_state(state_path).get("capture_batch", {})
    except BaseException:
        lock.release()
        raise
    if (request_id and isinstance(previous, dict) and previous.get("request_id") == request_id
            and previous.get("batch_id")
            and previous.get("capture_date") == date_text
            and previous.get("site_building", "") == str(site_building or "")
            and previous.get("capture_hour", "") == str(capture_hour or "")):
        batch["batch_id"] = previous["batch_id"]
        batch["started_at"] = previous.get("started_at", batch["started_at"])
    batch["request_id"] = request_id
    container._system_screenshot_capture_batch = batch
    container._system_screenshot_capture_cancel_event = cancel_event

    def run() -> Dict[str, Any]:
        try:
            result = run_system_screenshot_capture(
                config=config, capture_date=date_text, capture_hour=capture_hour,
                site_building=site_building, force=force, emit_log=log,
                batch_id=batch["batch_id"], cancel_event=cancel_event,
            )
            batch["status"] = result.get("status", "success")
            log(f"[系统截图采集] 后台检查完成: date={date_text}, batch_id={batch['batch_id']}, status={batch['status']}")
            return {"ok": True, **batch, **result}
        except asyncio.CancelledError:
            batch["status"] = "cancelled"
            log(f"[系统截图采集] 批次已取消: batch_id={batch['batch_id']}")
            return {"ok": True, **batch}
        except Exception as exc:
            batch.update(status="failed", error=str(exc))
            log(f"[系统截图采集] 后台检查失败: date={date_text}, error={exc}")
            if wait:
                raise
            return {"ok": False, **batch}
        finally:
            batch["finished_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            try:
                _save_capture_batch(state_path, batch)
            finally:
                lock.release()

    try:
        _save_capture_batch(state_path, batch)
        if wait:
            return run()
        thread = threading.Thread(target=run, name="system-screenshot-capture", daemon=True)
        thread.start()
    except BaseException:
        if lock.locked() and "finished_at" not in batch:
            lock.release()
        raise
    return {"ok": True, **batch, "status": "accepted", "accepted_at": batch["started_at"]}


def cancel_system_screenshot_capture(container: Any, batch_id: str) -> Dict[str, Any]:
    batch = dict(getattr(container, "_system_screenshot_capture_batch", {}) or {})
    event = getattr(container, "_system_screenshot_capture_cancel_event", None)
    if batch_id and batch.get("batch_id") == batch_id and batch.get("status") == "running" and event is not None:
        event.set()
        return {"ok": True, "status": "cancelling", "batch_id": batch_id}
    return {"ok": True, "status": "skipped", "reason": "batch_not_active"}


def _upsert_record(path: Path, record: Dict[str, Any]) -> None:
    with _STATE_LOCK:
        state = _load_state(path)
        records = state.get("records", [])
        if not isinstance(records, list):
            records = []
        key = (
            str(record.get("capture_date", "") or ""),
            str(record.get("capture_hour", "") or ""),
            str(record.get("site_building", "") or ""),
            str(record.get("target_key", "") or ""),
        )
        replaced = False
        output: list[Dict[str, Any]] = []
        for item in records:
            if not isinstance(item, dict):
                continue
            item_key = (
                str(item.get("capture_date", "") or ""),
                str(item.get("capture_hour", "") or ""),
                str(item.get("site_building", "") or ""),
                str(item.get("target_key", "") or ""),
            )
            if item_key == key:
                output.append(record)
                replaced = True
            else:
                output.append(item)
        if not replaced:
            output.append(record)
        state["records"] = output
        _save_state(path, state)


def _record_file_exists(item: Dict[str, Any]) -> bool:
    file_path = Path(str(item.get("file_path", "") or ""))
    if not file_path.exists() or not file_path.is_file():
        return False
    try:
        return file_path.stat().st_size > 0
    except OSError:
        return False


def list_system_screenshot_files(
    *,
    config: Dict[str, Any],
    capture_date: str | None = None,
    capture_hour: str | None = None,
    state_file: str | None = None,
    building: str = "",
    target_key: str = "",
) -> Dict[str, Any]:
    date_text = _capture_date(capture_date)
    hour_text = _capture_hour(capture_hour) if str(capture_hour or "").strip() else ""
    building_text = str(building or "").strip()
    state_path = _state_path(config, state_file)
    state = _load_state(state_path)
    files: list[Dict[str, Any]] = []
    for item in state.get("records", []):
        if not isinstance(item, dict):
            continue
        if str(item.get("capture_date", "") or "") != date_text:
            continue
        if hour_text and str(item.get("capture_hour", "") or "") != hour_text:
            continue
        if building_text and str(item.get("site_building", "") or "") != building_text:
            continue
        if target_key and str(item.get("target_key", "") or "") != str(target_key or "").strip():
            continue
        entry = dict(item)
        entry["file_exists"] = _record_file_exists(entry)
        if entry["file_exists"]:
            try:
                stat = Path(str(entry.get("file_path", "") or "")).stat()
                entry["size_bytes"] = stat.st_size
                entry["modified_at"] = datetime.fromtimestamp(stat.st_mtime).strftime("%Y-%m-%d %H:%M:%S")
            except OSError:
                entry["size_bytes"] = 0
        files.append(entry)
    latest_by_target: Dict[str, Dict[str, Any]] = {}
    for item in files:
        key = f"{str(item.get('site_building', '') or '')}|{str(item.get('target_key', '') or '')}"
        previous = latest_by_target.get(key)
        item_exists = item.get("file_exists") is True
        previous_exists = previous is not None and previous.get("file_exists") is True
        if previous is None:
            latest_by_target[key] = item
        elif item_exists and not previous_exists:
            latest_by_target[key] = item
        elif item_exists == previous_exists and max(
            str(item.get("captured_at", "") or ""), str(item.get("modified_at", "") or "")
        ) >= max(str(previous.get("captured_at", "") or ""), str(previous.get("modified_at", "") or "")):
            latest_by_target[key] = item
    files = list(latest_by_target.values())
    files.sort(
        key=lambda row: (
            str(row.get("site_building", "") or ""),
            str(row.get("target_key", "") or ""),
            str(row.get("capture_hour", "") or ""),
        )
    )
    return {
        "capture_date": date_text,
        "capture_hour": hour_text,
        "state_file": str(state_path),
        "capture_batch": state.get("capture_batch", {}),
        "files": files,
    }


def resolve_system_screenshot_file(
    *,
    config: Dict[str, Any],
    capture_date: str,
    target_key: str,
    file_name: str = "",
    building: str = "",
    state_file: str | None = None,
) -> Tuple[Path, Dict[str, Any]]:
    listing = list_system_screenshot_files(
        config=config,
        capture_date=capture_date,
        state_file=state_file,
        building=building,
        target_key=target_key,
    )
    wanted_name = str(file_name or "").strip()
    for item in listing.get("files", []):
        if not isinstance(item, dict):
            continue
        if wanted_name and str(item.get("file_name", "") or "") != wanted_name:
            continue
        if item.get("file_exists") is not True:
            continue
        path = Path(str(item.get("file_path", "") or ""))
        return path, item
    detail = f"{capture_date}/{building or '-'}/{target_key}"
    if wanted_name:
        detail += f"/{wanted_name}"
    raise FileNotFoundError(f"系统截图文件不存在: {detail}")


def _select_site(config: Dict[str, Any], site_building: str = "") -> SiteConfig:
    sites = _extract_sites(config)
    if not sites:
        raise RuntimeError("没有可用楼栋配置，请检查 common.internal_source_sites")
    preferred = str(site_building or _feature_cfg(config).get("site_building", "") or DEFAULT_SITE_BUILDING).strip()
    if preferred:
        for site in sites:
            if site.building == preferred:
                return site
    return sites[0]


def _select_sites(config: Dict[str, Any], site_building: str = "") -> list[SiteConfig]:
    sites = _extract_sites(config)
    if not sites:
        raise RuntimeError("没有可用楼栋配置，请检查 common.internal_source_sites")
    preferred = str(site_building or "").strip()
    if preferred:
        selected = [site for site in sites if site.building == preferred]
        if selected:
            return selected
        raise RuntimeError(f"未找到启用的截图楼栋配置: {preferred}")
    return sites


def _output_dir(config: Dict[str, Any], date_text: str, download_root: str | None = None) -> Path:
    compact = date_text.replace("-", "")
    root = _download_root(config, download_root)
    return root / DEFAULT_SCREENSHOT_DIR_NAME / compact[:6] / f"{compact}--系统截图"


def _relative_path_or_name(file_path: Path, root: Path) -> str:
    try:
        return str(file_path.relative_to(root))
    except Exception:
        return file_path.name


def _css_id_selector(value: str) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    return "#" + re.sub(r"([ #.;?+*~':\"!^$[\]()=>|/@])", r"\\\1", text)


def _validate_capture_image(page: Any, path: Path) -> None:
    url = str(getattr(page, "url", "") or "").lower()
    if url.startswith(("chrome-error:", "edge-error:", "about:neterror")):
        raise RuntimeError("系统图页面打开失败，未保存截图")
    if not path.is_file() or path.stat().st_size <= 0:
        raise RuntimeError(f"截图文件为空: {path}")
    try:
        with Image.open(path) as image:
            if image.format != "PNG":
                raise RuntimeError("截图文件不是有效的 PNG 图片")
            image.load()
            if image.mode in ("RGBA", "LA") and image.getchannel("A").getextrema() == (0, 0):
                raise RuntimeError("截图内容完全透明")
            if image.mode in ("RGB", "RGBA"):
                extrema = image.getextrema()[:3]
            elif image.mode in ("L", "LA"):
                extrema = (image.getchannel("L").getextrema(),)
            else:
                with image.convert("RGB") as rgb:
                    extrema = rgb.getextrema()
            if all(low == high for low, high in extrema):
                raise RuntimeError("截图内容为空白")
    except (UnidentifiedImageError, OSError, ValueError) as exc:
        raise RuntimeError("截图文件无效或不完整") from exc


async def _click_target_and_capture(
    page: Any,
    target: ScreenshotTarget,
    path: Path,
    args: argparse.Namespace,
    emit_log: Callable[[str], None] | None = None,
) -> None:
    async def _click_first(label: str, span_id: str, texts: Tuple[str, ...]) -> None:
        selectors: list[tuple[str, str]] = []
        if span_id:
            selector = _css_id_selector(span_id)
            if selector:
                selectors.append((f"id={span_id}", selector))
        for text in texts:
            if text:
                selectors.append((f"text={text}", f"text={text}"))
        last_error: Exception | None = None
        last_desc = ""
        frames: list[Any] = []
        deadline = time.monotonic() + max(1.0, int(args.menu_timeout_ms) / 1000.0)
        while True:
            _raise_if_capture_cancelled(args)
            frames = list(getattr(page, "frames", []) or [])
            if page.main_frame not in frames:
                frames.insert(0, page.main_frame)
            for desc, selector in selectors:
                for frame in frames:
                    try:
                        last_desc = desc
                        locator = frame.locator(selector).first
                        if not await locator.is_visible(timeout=min(int(args.action_timeout_ms), 1000)):
                            continue
                        await locator.evaluate(
                            """element => {
                                element.scrollIntoView({ block: "center", inline: "center" });
                                element.click();
                            }""",
                            timeout=args.action_timeout_ms,
                        )
                        return
                    except Exception as exc:
                        last_error = exc
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            await asyncio.sleep(min(0.25, remaining))
        frame_labels = [
            str(getattr(frame, "url", "") or getattr(frame, "name", "") or f"frame-{index}")[-120:]
            for index, frame in enumerate(frames)
        ]
        raise RuntimeError(
            f"未找到系统入口: {label}，frames={len(frames)}, 尝试={last_desc or '-'}, "
            f"frame_urls={frame_labels[:8]}，{last_error}"
        ) from last_error

    await _click_first(target.label, target.span_id, target.text_aliases)
    try:
        await page.wait_for_load_state("networkidle", timeout=args.network_idle_timeout_ms)
    except Exception:
        await asyncio.sleep(max(0.5, float(args.settle_sec)))
    await asyncio.sleep(max(0.0, float(args.settle_sec)))
    if target.sub_span_id or target.sub_text_aliases:
        await _click_first(f"{target.label}/{target.partition or '分区'}", target.sub_span_id, target.sub_text_aliases)
        try:
            await page.wait_for_load_state("networkidle", timeout=args.network_idle_timeout_ms)
        except Exception:
            await asyncio.sleep(max(0.5, float(args.settle_sec)))
        await asyncio.sleep(max(0.0, float(args.settle_sec)))
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        await page.screenshot(path=str(path), full_page=bool(args.full_page))
    except (PlaywrightTimeoutError, TimeoutError):
        _raise_if_capture_cancelled(args)
        path.unlink(missing_ok=True)
        if emit_log is not None:
            emit_log(f"[系统截图采集] 截图超时，保持当前页面并重试: {target.label}")
        await page.screenshot(path=str(path), full_page=bool(args.full_page), animations="disabled", timeout=90000)
    _validate_capture_image(page, path)


async def _capture_building_targets(
    *,
    page: Any,
    site: SiteConfig,
    building_targets: list[ScreenshotTarget],
    args: argparse.Namespace,
    state_path: Path,
    download_root_path: Path,
    output_dir: Path,
    compact_date: str,
    hour_text: str,
    emit_log: Callable[[str], None],
) -> list[Dict[str, Any]]:
    records: list[Dict[str, Any]] = []
    for target in building_targets:
        _raise_if_capture_cancelled(args)
        # 每张图都重新回到主页，避免停留在上一张系统图后找不到下一个入口。
        await _goto_with_retries(page, site.target_url, args, site.building)
        await _ensure_main_page_loaded(page, site, args)
        prefix = f"{compact_date}{hour_text}" if hour_text else compact_date
        file_name = f"{prefix}--系统截图--{_safe_file_part(site.building)}--{_safe_file_part(target.label)}.png"
        file_path = output_dir / site.building / file_name
        temp_path = file_path.with_name(f".{file_path.stem}.{getattr(args, 'batch_id', '')}.tmp.png")
        try:
            await _click_target_and_capture(page, target, temp_path, args, emit_log)
            _raise_if_capture_cancelled(args)
            os.replace(temp_path, file_path)
        finally:
            temp_path.unlink(missing_ok=True)
        record = {
            "capture_batch_id": getattr(args, "batch_id", ""),
            "capture_date": _capture_date(args.capture_date),
            "capture_hour": hour_text,
            "target_key": target.key,
            "target_label": target.label,
            "entry_text": target.text,
            "span_id": target.span_id,
            "partition": target.partition,
            "status": "captured",
            "site_building": site.building,
            "file_name": file_name,
            "file_path": str(file_path),
            "relative_path": _relative_path_or_name(file_path, download_root_path),
            "size_bytes": file_path.stat().st_size,
            "content_type": mimetypes.guess_type(file_name)[0] or "image/png",
            "captured_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
        _upsert_record(state_path, record)
        records.append(record)
        emit_log(f"[系统截图采集] 已截图: {site.building} {target.label} -> {file_path}")
    return records


async def _capture_with_browser_pool(
    *,
    plan_by_building: Dict[str, list[ScreenshotTarget]],
    site_by_building: Dict[str, SiteConfig],
    args: argparse.Namespace,
    state_path: Path,
    download_root_path: Path,
    output_dir: Path,
    compact_date: str,
    hour_text: str,
    emit_log: Callable[[str], None],
) -> list[Dict[str, Any]]:
    browser_pool = get_internal_download_browser_pool()
    submit = getattr(browser_pool, "submit_building_job", None)
    is_running = getattr(browser_pool, "is_running", None)
    if browser_pool is None or not callable(submit) or (callable(is_running) and not bool(is_running())):
        raise RuntimeError("内网下载浏览器池未启动")

    async def capture_building(building: str, building_targets: list[ScreenshotTarget]) -> list[Dict[str, Any]]:
        site = site_by_building[building]
        records: list[Dict[str, Any]] = []
        busy_waits = 0
        for target in building_targets:
            _raise_if_capture_cancelled(args)
            async def runner(page: Any, _target: ScreenshotTarget = target) -> list[Dict[str, Any]]:
                return await asyncio.wait_for(
                    _capture_building_targets(
                        page=page, site=site, building_targets=[_target], args=args,
                        state_path=state_path, download_root_path=download_root_path,
                        output_dir=output_dir, compact_date=compact_date,
                        hour_text=hour_text, emit_log=emit_log,
                    ), timeout=120,
                )
            while True:
                _raise_if_capture_cancelled(args)
                future = submit(building, runner, owner="system_screenshot_capture")
                wrapped = asyncio.wrap_future(future)
                try:
                    while not wrapped.done():
                        _raise_if_capture_cancelled(args)
                        await asyncio.wait({wrapped}, timeout=0.5)
                    records.extend(await wrapped)
                    break
                except BuildingBrowserBusyError as exc:
                    future.cancel()
                    busy_waits += 1
                    if busy_waits >= 6:
                        raise
                    emit_log(f"[系统截图采集][{building}] 页面暂忙，保留当前批次继续等待 ({busy_waits}/6): {exc}")
                    await asyncio.sleep(1)
                except BaseException:
                    future.cancel()
                    raise
        return records

    buildings = list(plan_by_building)
    results = await asyncio.gather(
        *(capture_building(building, plan_by_building[building]) for building in buildings),
        return_exceptions=True,
    )
    captured: list[Dict[str, Any]] = []
    errors: list[str] = []
    for building, result in zip(buildings, results):
        if isinstance(result, asyncio.CancelledError):
            raise result
        if isinstance(result, Exception):
            errors.append(f"{building}: {result}")
            continue
        if isinstance(result, list):
            captured.extend(item for item in result if isinstance(item, dict))
    if errors:
        raise RuntimeError("系统截图采集部分楼栋失败: " + "；".join(errors))
    return captured


async def _capture_with_dedicated_browsers(
    *,
    plan_by_building: Dict[str, list[ScreenshotTarget]],
    site_by_building: Dict[str, SiteConfig],
    args: argparse.Namespace,
    state_path: Path,
    download_root_path: Path,
    output_dir: Path,
    compact_date: str,
    hour_text: str,
    emit_log: Callable[[str], None],
) -> list[Dict[str, Any]]:
    try:
        from playwright.async_api import async_playwright
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError("缺少 playwright，无法执行系统截图采集") from exc

    async def _capture_one_building(p: Any, building: str, building_targets: list[ScreenshotTarget]) -> list[Dict[str, Any]]:
        site = site_by_building[building]
        resource_acquired = False
        deadline = time.monotonic() + max(0.0, float(args.browser_resource_wait_sec))
        while not resource_acquired:
            _raise_if_capture_cancelled(args)
            resource_acquired = acquire_building_browser_lock(
                site.building, owner="system_screenshot_capture", timeout_sec=0,
            )
            if resource_acquired or time.monotonic() >= deadline:
                break
            await asyncio.sleep(0.1)
        if not resource_acquired:
            raise RuntimeError(f"{site.building} 浏览器资源正在被其他任务占用，等待超时")
        try:
            launch_options: dict[str, Any] = {
                "headless": bool(args.headless),
                "slow_mo": int(args.slow_mo_ms),
                "args": ["--start-maximized"],
            }
            browser_executable = None if bool(args.use_playwright_chromium) else _resolve_browser_executable(args.browser_executable)
            if browser_executable:
                launch_options["executable_path"] = str(browser_executable)
            browser = await p.chromium.launch(**chromium_launch_options(launch_options, p.chromium.executable_path))
            try:
                context = await browser.new_context(
                    ignore_https_errors=True,
                    viewport={"width": int(args.viewport_width), "height": int(args.viewport_height)},
                    accept_downloads=False,
                )
                page = await context.new_page()
                records = await _capture_building_targets(
                    page=page,
                    site=site,
                    building_targets=building_targets,
                    args=args,
                    state_path=state_path,
                    download_root_path=download_root_path,
                    output_dir=output_dir,
                    compact_date=compact_date,
                    hour_text=hour_text,
                    emit_log=emit_log,
                )
                if int(args.keep_open_sec) > 0:
                    await asyncio.sleep(int(args.keep_open_sec))
                return records
            finally:
                await browser.close()
        finally:
            await asyncio.to_thread(release_building_browser_lock, site.building)

    async with async_playwright() as p:
        results = await asyncio.gather(
            *[
                _capture_one_building(p, building, building_targets)
                for building, building_targets in plan_by_building.items()
            ],
            return_exceptions=True,
        )
    captured: list[Dict[str, Any]] = []
    errors: list[str] = []
    for building, result in zip(plan_by_building.keys(), results):
        if isinstance(result, Exception):
            errors.append(f"{building}: {result}")
            continue
        if isinstance(result, list):
            captured.extend(item for item in result if isinstance(item, dict))
    if errors:
        raise RuntimeError("系统截图采集部分楼栋失败: " + "；".join(errors))
    return captured


async def _capture_once(config: Dict[str, Any], args: argparse.Namespace, emit_log: Callable[[str], None]) -> Dict[str, Any]:
    _raise_if_capture_cancelled(args)
    date_text = _capture_date(args.capture_date)
    raw_hour = str(getattr(args, "capture_hour", "") or "").strip()
    hour_text = _capture_hour(raw_hour) if raw_hour else ""
    targets = _normalize_targets(args.targets)
    if not targets:
        raise RuntimeError("系统截图目标为空")
    sites = _select_sites(config, str(args.site_building or ""))
    state_path = _state_path(config, args.state_file)

    def _ready_keys_from_listing(payload: Dict[str, Any]) -> set[tuple[str, str]]:
        return {
            (str(item.get("site_building", "") or ""), str(item.get("target_key", "") or ""))
            for item in payload.get("files", [])
            if isinstance(item, dict) and item.get("file_exists") is True and str(item.get("status", "") or "") == "captured"
        }

    def _missing_labels(ready_keys: set[tuple[str, str]]) -> list[str]:
        return [
            f"{site.building}/{target.label}"
            for site in sites
            for target in targets
            if (site.building, target.key) not in ready_keys
        ]

    listing = list_system_screenshot_files(
        config=config,
        capture_date=date_text,
        capture_hour=hour_text or None,
        state_file=str(state_path),
    )
    ready_keys = _ready_keys_from_listing(listing)
    batch_ready_keys = {
        (item.get("site_building"), item.get("target_key"))
        for item in listing.get("files", [])
        if item.get("file_exists") is True and item.get("capture_batch_id") == getattr(args, "batch_id", "")
    }
    capture_plan: list[tuple[SiteConfig, ScreenshotTarget]] = []
    for site in sites:
        for target in targets:
            if (site.building, target.key) not in ready_keys or (
                bool(args.force) and (site.building, target.key) not in batch_ready_keys
            ):
                capture_plan.append((site, target))
    total_expected = len(sites) * len(targets)
    if not capture_plan:
        emit_log(f"[系统截图采集] {date_text} 当天截图已齐全 {total_expected}/{total_expected}，跳过重复采集")
        return {
            "status": "skipped",
            "capture_date": date_text,
            "capture_hour": hour_text,
            "skipped_reason": "already_captured",
            "files": listing.get("files", []),
        }

    download_root_path = _download_root(config, args.download_root)
    output_dir = _output_dir(config, date_text, args.download_root)
    compact = date_text.replace("-", "")
    scope_text = f"hour={hour_text}" if hour_text else "scope=day"
    emit_log(
        f"[系统截图采集] 开始: date={date_text}, {scope_text}, sites={','.join(site.building for site in sites)}, "
        f"targets={len(capture_plan)}/{total_expected}"
    )

    plan_by_building: Dict[str, list[ScreenshotTarget]] = {}
    site_by_building: Dict[str, SiteConfig] = {}
    for site, target in capture_plan:
        plan_by_building.setdefault(site.building, []).append(target)
        site_by_building[site.building] = site

    captured: list[Dict[str, Any]]
    if bool(args.use_browser_pool):
        emit_log("[系统截图采集] 复用内网下载浏览器池，逐张排队；源文件下载优先")
        captured = await _capture_with_browser_pool(
            plan_by_building=plan_by_building, site_by_building=site_by_building,
            args=args, state_path=state_path, download_root_path=download_root_path,
            output_dir=output_dir, compact_date=compact, hour_text=hour_text,
            emit_log=emit_log,
        )
    else:
        captured = await _capture_with_dedicated_browsers(
            plan_by_building=plan_by_building,
            site_by_building=site_by_building,
            args=args,
            state_path=state_path,
            download_root_path=download_root_path,
            output_dir=output_dir,
            compact_date=compact,
            hour_text=hour_text,
            emit_log=emit_log,
        )

    _raise_if_capture_cancelled(args)
    final_listing = list_system_screenshot_files(
        config=config,
        capture_date=date_text,
        capture_hour=hour_text or None,
        state_file=str(state_path),
    )
    final_ready_keys = _ready_keys_from_listing(final_listing)
    if bool(args.force) and getattr(args, "batch_id", ""):
        final_ready_keys = {
            (item.get("site_building"), item.get("target_key"))
            for item in final_listing.get("files", [])
            if item.get("file_exists") is True and item.get("capture_batch_id") == args.batch_id
        }
    missing_after = _missing_labels(final_ready_keys)
    if missing_after:
        raise RuntimeError(
            "系统截图采集后仍不完整: "
            + ",".join(missing_after)
            + f"，ready={len(final_ready_keys)}/{total_expected}"
        )

    return {
        "status": "success",
        "capture_date": date_text,
        "capture_hour": hour_text,
        "site_building": ",".join(site.building for site in sites),
        "state_file": str(state_path),
        "output_dir": str(output_dir),
        "captured_count": len(captured),
        "ready_count": len(final_ready_keys),
        "expected_count": total_expected,
        "files": final_listing.get("files", []),
    }


def _build_args(
    *,
    config: Dict[str, Any],
    capture_date: str | None = None,
    capture_hour: str | None = None,
    state_file: str | None = None,
    download_root: str | None = None,
    site_building: str | None = None,
    headless: bool | None = None,
    force: bool = False,
) -> argparse.Namespace:
    cfg = _feature_cfg(config)
    return argparse.Namespace(
        capture_date=_capture_date(capture_date),
        capture_hour=_capture_hour(capture_hour) if str(capture_hour or "").strip() else "",
        state_file=state_file or str(cfg.get("state_file", "") or ""),
        download_root=download_root or str(cfg.get("download_root", "") or ""),
        # 默认检查全部楼栋。site_building 只作为显式单楼调试入口，避免旧配置默认 A楼 导致启动只截一栋楼。
        site_building=str(site_building or "").strip(),
        targets=cfg.get("targets") if isinstance(cfg.get("targets"), list) else list(DEFAULT_TARGETS),
        browser_executable=str(cfg.get("browser_executable", "") or ""),
        use_playwright_chromium=bool(cfg.get("use_playwright_chromium", False)),
        use_browser_pool=bool(cfg.get("use_browser_pool", True)),
        headless=bool(cfg.get("headless", False)) if headless is None else bool(headless),
        slow_mo_ms=int(cfg.get("slow_mo_ms", 0) or 0),
        keep_open_sec=int(cfg.get("keep_open_sec", 1) or 1),
        navigation_timeout_ms=int(cfg.get("navigation_timeout_ms", 30000) or 30000),
        navigation_retries=int(cfg.get("navigation_retries", 2) or 2),
        login_detect_timeout_ms=int(cfg.get("login_detect_timeout_ms", 5000) or 5000),
        action_timeout_ms=int(cfg.get("action_timeout_ms", 10000) or 10000),
        menu_timeout_ms=int(cfg.get("menu_timeout_ms", 20000) or 20000),
        network_idle_timeout_ms=int(cfg.get("network_idle_timeout_ms", 12000) or 12000),
        settle_sec=float(cfg.get("settle_sec", 3) or 3),
        viewport_width=int(cfg.get("viewport_width", 1920) or 1920),
        viewport_height=int(cfg.get("viewport_height", 1080) or 1080),
        full_page=bool(cfg.get("full_page", True)),
        browser_resource_wait_sec=float(cfg.get("browser_resource_wait_sec", 300) or 300),
        force=bool(force),
    )


async def run_system_screenshot_capture_async(
    *,
    config: Dict[str, Any],
    capture_date: str | None = None,
    capture_hour: str | None = None,
    state_file: str | None = None,
    download_root: str | None = None,
    site_building: str | None = None,
    headless: bool | None = None,
    force: bool = False,
    emit_log: Callable[[str], None] | None = None,
    batch_id: str = "",
    cancel_event: threading.Event | None = None,
) -> Dict[str, Any]:
    log = emit_log if callable(emit_log) else (lambda text: print(text, flush=True))
    args = _build_args(
        config=config,
        capture_date=capture_date,
        capture_hour=capture_hour,
        state_file=state_file,
        download_root=download_root,
        site_building=site_building,
        headless=headless,
        force=force,
    )
    args.batch_id = batch_id
    args.cancel_event = cancel_event
    return await _capture_once(config, args, log)


def run_system_screenshot_capture(
    *,
    config: Dict[str, Any],
    capture_date: str | None = None,
    capture_hour: str | None = None,
    state_file: str | None = None,
    download_root: str | None = None,
    site_building: str | None = None,
    headless: bool | None = None,
    force: bool = False,
    emit_log: Callable[[str], None] | None = None,
    batch_id: str = "",
    cancel_event: threading.Event | None = None,
) -> Dict[str, Any]:
    return asyncio.run(
        run_system_screenshot_capture_async(
            config=config,
            capture_date=capture_date,
            capture_hour=capture_hour,
            state_file=state_file,
            download_root=download_root,
            site_building=site_building,
            headless=headless,
            force=force,
            emit_log=emit_log,
            batch_id=batch_id,
            cancel_event=cancel_event,
        )
    )
