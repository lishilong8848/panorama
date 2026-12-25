from __future__ import annotations

import ast
import concurrent.futures
import copy
import hashlib
import json
import re
import shutil
import threading
import time
from datetime import datetime, time as dt_time, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Callable, Dict, List

import openpyxl

from app.modules.shared_bridge.service.alarm_event_page_export_service import (
    build_alarm_event_json_document,
    collect_alarm_event_rows,
    daily_scheduled_bucket_for_time,
    load_alarm_event_json,
    stream_alarm_event_json_document,
    write_alarm_event_json,
)
from app.modules.shared_bridge.service.alarm_external_selection import build_alarm_external_selection
from app.modules.shared_bridge.service.report_api_transform import ReportNoSamples
from app.modules.shared_bridge.service.report_missing_notice import enqueue_empty_report_notice
from app.modules.shared_bridge.service.bridge_status_presenter import (
    present_alarm_event_family,
    present_current_hour_refresh_overview,
    present_external_source_cache_overview,
    present_external_source_cache_family,
    present_latest_selection_overview,
    present_internal_source_cache_overview,
    present_source_cache_family,
)
from app.modules.feishu.service.bitable_target_resolver import BitableTargetResolver, build_bitable_url
from app.modules.feishu.service.bitable_client_runtime import FeishuBitableClient
from app.config.config_adapter import normalize_role_mode, resolve_shared_bridge_paths
from app.config.energy_report_download_config import (
    ENERGY_REPORT_LABELS,
    FAMILY_PUE_CONFIRMATION,
    FAMILY_UTILITY_FEEDER_DEVIATION,
    energy_report_period,
)
from app.shared.utils.xlsx_archive import validate_xlsx_archive
from app.modules.shared_bridge.service.handover_excel_source import HANDOVER_FAMILIES, handover_excel_payload, handover_sample_times
from app.shared.utils.report_source_json import REPORT_JSON_FAMILIES, load_report_source_json, validate_report_source_json
from app.config.inspection_data_config import (
    FAMILY_ELECTRICAL_INSPECTION,
    FAMILY_HVAC_INSPECTION,
    INSPECTION_FAMILY_LABELS,
    INSPECTION_REPORT_TEMPLATES,
    inspection_hour_bucket,
    normalize_inspection_point_overrides,
)
from app.modules.shared_bridge.service.shared_bridge_store import SharedBridgeStore
from app.modules.report_pipeline.core.metrics_math import date_text_to_timestamp_ms
from app.modules.sheet_import.core.field_value_converter import parse_timestamp_ms
from app.shared.utils.atomic_file import atomic_copy_file, atomic_write_text, validate_excel_workbook_file
from app.shared.utils.artifact_naming import build_source_artifact_path
from handover_log_module.api.facade import load_handover_config
from handover_log_module.repository.excel_reader import load_rows
from handover_log_module.service.handover_download_service import HandoverDownloadService
from pipeline_utils import load_download_module


_DEFAULT_BUILDINGS = ["A楼", "B楼", "C楼", "D楼", "E楼"]
FAMILY_HANDOVER_LOG = "handover_log_family"
FAMILY_HANDOVER_CAPACITY_REPORT = "handover_capacity_report_family"
FAMILY_MONTHLY_REPORT = "monthly_report_family"
FAMILY_TOP5_MONTHLY_REPORT = "top5_monthly_report_family"
FAMILY_ALARM_EVENT = "alarm_event_family"
FAMILY_BRANCH_POWER = "branch_power_family"
FAMILY_BRANCH_CURRENT = "branch_current_family"
FAMILY_BRANCH_SWITCH = "branch_switch_family"
FAMILY_BUILDING_FULL_CABINET_POWER = "building_full_cabinet_power_family"
FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY = "air_conditioner_temperature_humidity_family"
FAMILY_CHILLER_MODE_SWITCH = "chiller_mode_switch_family"
LEGACY_FAMILY_ALIASES = {
    FAMILY_HANDOVER_LOG: ("handover_family",),
    FAMILY_MONTHLY_REPORT: ("monthly_family",),
}
FAMILY_DIR_NAMES = {
    FAMILY_ELECTRICAL_INSPECTION: "electrical_inspection",
    FAMILY_HVAC_INSPECTION: "hvac_inspection",
    FAMILY_HANDOVER_LOG: "handover_log",
    FAMILY_HANDOVER_CAPACITY_REPORT: "handover_capacity_report",
    FAMILY_MONTHLY_REPORT: "monthly_report",
    FAMILY_TOP5_MONTHLY_REPORT: "top5_monthly_report",
    FAMILY_ALARM_EVENT: "alarm_event",
    FAMILY_BRANCH_POWER: "branch_power",
    FAMILY_BRANCH_CURRENT: "branch_current",
    FAMILY_BRANCH_SWITCH: "branch_switch",
    FAMILY_BUILDING_FULL_CABINET_POWER: "building_full_cabinet_power",
    FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY: "air_conditioner_temperature_humidity",
    FAMILY_CHILLER_MODE_SWITCH: "chiller_mode_switch",
}
FAMILY_LABELS = {
    **ENERGY_REPORT_LABELS,
    **INSPECTION_FAMILY_LABELS,
    FAMILY_HANDOVER_LOG: "交接班日志源文件",
    FAMILY_HANDOVER_CAPACITY_REPORT: "交接班容量报表源文件",
    FAMILY_MONTHLY_REPORT: "全景平台月报源文件",
    FAMILY_TOP5_MONTHLY_REPORT: "TOP5月报源文件",
    FAMILY_ALARM_EVENT: "告警信息源文件",
    FAMILY_BRANCH_POWER: "支路功率源文件",
    FAMILY_BRANCH_CURRENT: "支路电流源文件",
    FAMILY_BRANCH_SWITCH: "支路开关源文件",
    FAMILY_BUILDING_FULL_CABINET_POWER: "楼栋全机柜功率源文件",
    FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY: "空调温湿度源文件",
    FAMILY_CHILLER_MODE_SWITCH: "制冷单元模式切换参数源文件",
}
DAILY_AUTO_SOURCE_FAMILIES = (
    FAMILY_BRANCH_POWER,
    FAMILY_BRANCH_CURRENT,
    FAMILY_BRANCH_SWITCH,
    FAMILY_BUILDING_FULL_CABINET_POWER,
)
# 巡检实时采集强制补采：仅巡检族可用。
# INSPECTION_FORCE_REFRESH_KWARGS 传给对外 fill_electrical/hvac_inspection_latest 包装函数（参数名 force_refresh）；
# INSPECTION_FORCE_FILL_KWARGS 传给 _fill_inspection_latest 本体（跳过对象级已有缓存短路）。
INSPECTION_FORCE_REFRESH_KWARGS: Dict[str, bool] = {"force_refresh": True}
INSPECTION_FORCE_FILL_KWARGS: Dict[str, bool] = {"force_refresh_existing": True}

ALARM_EVENT_BITABLE_TARGET_FIELDS = {
    "level": "等级",
    "building": "楼栋",
    "content": "告警内容",
    "position": "具体位置",
    "object": "监控对象",
    "event_time": "产生时间",
    "accept_time": "受理时间",
    "is_accept": "处理状态",
    "accept_by": "受理人",
    "accept_content": "受理描述",
    "recover_time": "恢复时间",
    "is_recover": "恢复状态",
    "event_suggest": "处理建议",
    "event_type": "告警类型",
    "trigger_value": "触发值",
    "confirm_type": "告警分类",
    "confirm_time": "确认时间",
    "confirm_by": "确认人",
    "confirm_description": "确认描述",
}
ALARM_EVENT_ALLOWED_UPLOAD_KEYS = tuple(ALARM_EVENT_BITABLE_TARGET_FIELDS.keys())

ALARM_EVENT_HEADER_ALIASES = {
    "level": {"级别", "等级", "level"},
    "content": {"内容", "告警内容", "content"},
    "position": {"位置", "具体位置", "position"},
    "object": {"对象", "监控对象", "object"},
    "event_time": {"告警时间", "产生时间", "event_time"},
    "accept_time": {"接警时间", "受理时间", "accept_time"},
    "is_accept": {"处理状态", "is_accept"},
    "accept_by": {"处理人", "受理人", "accept_by"},
    "accept_content": {"处理内容", "受理描述", "accept_content"},
    "recover_time": {"恢复时间", "recover_time"},
    "is_recover": {"恢复状态", "is_recover"},
    "event_suggest": {"建议", "处理建议", "event_suggest"},
    "event_type": {"事件类型", "告警类型", "event_type"},
    "confirm_type": {"确认类型", "告警分类", "confirm_type"},
    "confirm_time": {"确认时间", "confirm_time"},
    "confirm_by": {"确认人", "confirm_by"},
    "confirm_description": {"确认说明", "确认描述", "confirm_description"},
    "trigger_value": {"触发值", "实时值", "当前值", "real_value", "trigger_value"},
}

ALARM_EVENT_BITABLE_DATETIME_FIELDS = {
    "event_time",
    "accept_time",
    "recover_time",
    "confirm_time",
}
ALARM_EVENT_BITABLE_NUMBER_FIELDS = {
    "trigger_value",
}


def _now_text() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _now_dt() -> datetime:
    return datetime.now()


def is_accessible_cached_file_path(path: Path | str | None) -> bool:
    if path is None:
        return False
    candidate = path if isinstance(path, Path) else Path(str(path or "").strip())
    try:
        if not candidate.exists():
            return False
        if not candidate.is_file():
            return False
        candidate.stat()
    except OSError:
        return False
    return True


def _is_accessible_cached_file(path: Path | None) -> bool:
    return is_accessible_cached_file_path(path)


def _parse_hour_bucket(bucket_key: str) -> datetime | None:
    text = str(bucket_key or "").strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d %H", "%Y%m%d%H"):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    digits = "".join(ch for ch in text if ch.isdigit())
    if len(digits) >= 10:
        try:
            return datetime.strptime(digits[:10], "%Y%m%d%H")
        except ValueError:
            return None
    return None


def _parse_datetime_text(value: Any) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    normalized = text.replace("/", "-")
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(normalized, fmt)
        except ValueError:
            continue
    return None


def _normalize_nullable_text(value: Any) -> str:
    text = str(value or "").strip()
    if text.lower() in {"none", "null", "undefined"}:
        return ""
    return text


class SharedSourceCacheService:
    EXTERNAL_FULL_SNAPSHOT_MAX_AGE_SEC = 15.0
    REFRESHING_ENTRY_TIMEOUT_SEC = 600.0
    REPAIR_SWEEP_COOLDOWN_SEC = 30.0
    FAILED_ENTRY_RETRY_COOLDOWN_SEC = 90.0
    ORPHAN_FILE_RETENTION_DAYS = 60

    def __init__(
        self,
        *,
        runtime_config: Dict[str, Any],
        store: SharedBridgeStore | None,
        download_browser_pool: Any | None = None,
        emit_log: Callable[[str], None] | None = None,
    ) -> None:
        self.runtime_config = copy.deepcopy(runtime_config if isinstance(runtime_config, dict) else {})
        self.store = store
        self.download_browser_pool = download_browser_pool
        self.emit_log = emit_log
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._scheduled_refresh_threads: Dict[str, threading.Thread] = {}
        self._current_hour_refresh_thread: threading.Thread | None = None
        self._last_error = ""
        self._last_run_at = ""
        self._last_success_at = ""
        self._current_hour_bucket = ""
        self._active_latest_downloads: Dict[tuple[str, str, str, str], str] = {}
        self._alarm_window_locks: Dict[str, threading.Lock] = {}
        self._building_latest_refresh_threads: Dict[tuple[str, str, str, str], threading.Thread] = {}
        self._manual_alarm_refresh_thread: threading.Thread | None = None
        self._manual_alarm_refresh: Dict[str, Any] = {
            "running": False,
            "last_run_at": "",
            "last_success_at": "",
            "last_error": "",
            "bucket_key": "",
            "successful_buildings": [],
            "failed_buildings": [],
            "blocked_buildings": [],
            "total_row_count": 0,
            "building_row_counts": {},
            "query_start": "",
            "query_end": "",
        }
        self._monthly_download_module: Any | None = None
        self._monthly_download_module_lock = threading.Lock()
        self._family_status: Dict[str, Dict[str, Any]] = {
            **{family: {"ready_count": 0, "failed_buildings": [], "blocked_buildings": [], "last_success_at": ""}
               for family in INSPECTION_REPORT_TEMPLATES},
            FAMILY_HANDOVER_LOG: {"ready_count": 0, "failed_buildings": [], "blocked_buildings": [], "last_success_at": ""},
            FAMILY_HANDOVER_CAPACITY_REPORT: {"ready_count": 0, "failed_buildings": [], "blocked_buildings": [], "last_success_at": ""},
            FAMILY_MONTHLY_REPORT: {"ready_count": 0, "failed_buildings": [], "blocked_buildings": [], "last_success_at": ""},
            FAMILY_TOP5_MONTHLY_REPORT: {"ready_count": 0, "failed_buildings": [], "blocked_buildings": [], "last_success_at": ""},
            FAMILY_ALARM_EVENT: {"ready_count": 0, "failed_buildings": [], "blocked_buildings": [], "last_success_at": ""},
            FAMILY_BRANCH_POWER: {"ready_count": 0, "failed_buildings": [], "blocked_buildings": [], "last_success_at": ""},
            FAMILY_BRANCH_CURRENT: {"ready_count": 0, "failed_buildings": [], "blocked_buildings": [], "last_success_at": ""},
            FAMILY_BRANCH_SWITCH: {"ready_count": 0, "failed_buildings": [], "blocked_buildings": [], "last_success_at": ""},
            FAMILY_BUILDING_FULL_CABINET_POWER: {"ready_count": 0, "failed_buildings": [], "blocked_buildings": [], "last_success_at": ""},
            FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY: {"ready_count": 0, "failed_buildings": [], "blocked_buildings": [], "last_success_at": ""},
            FAMILY_CHILLER_MODE_SWITCH: {"ready_count": 0, "failed_buildings": [], "blocked_buildings": [], "last_success_at": ""},
        }
        self._light_building_status: Dict[str, Dict[str, Dict[str, Any]]] = {
            **{family: {} for family in INSPECTION_REPORT_TEMPLATES},
            FAMILY_HANDOVER_LOG: {},
            FAMILY_HANDOVER_CAPACITY_REPORT: {},
            FAMILY_MONTHLY_REPORT: {},
            FAMILY_TOP5_MONTHLY_REPORT: {},
            FAMILY_ALARM_EVENT: {},
            FAMILY_BRANCH_POWER: {},
            FAMILY_BRANCH_CURRENT: {},
            FAMILY_BRANCH_SWITCH: {},
            FAMILY_BUILDING_FULL_CABINET_POWER: {},
            FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY: {},
            FAMILY_CHILLER_MODE_SWITCH: {},
        }
        self._current_hour_refresh: Dict[str, Any] = {
            "running": False,
            "last_run_at": "",
            "last_success_at": "",
            "last_error": "",
            "failed_buildings": [],
            "blocked_buildings": [],
            "running_buildings": [],
            "completed_buildings": [],
            "scope_text": "当前小时 / 最近定时",
        }
        self._daily_source_refresh: Dict[str, Any] = {
            "running": False,
            "last_attempt_business_date": "",
            "last_success_business_date": "",
            "last_run_at": "",
            "last_success_at": "",
            "last_error": "",
            "failed_units": [],
            "blocked_units": [],
            "running_units": [],
            "completed_units": [],
            "scope_text": "每日整日源文件",
        }
        self._monthly_source_refresh: Dict[str, Any] = {
            "running": False,
            "last_attempt_business_date": "",
            "last_success_business_date": "",
            "last_run_at": "",
            "last_success_at": "",
            "last_error": "",
            "failed_buildings": [],
            "blocked_buildings": [],
            "running_buildings": [],
            "completed_buildings": [],
            "scope_text": "每日全景平台月报源文件",
        }
        self._top5_monthly_source_refresh: Dict[str, Any] = {
            "running": False,
            "last_attempt_period": "",
            "last_success_period": "",
            "last_run_at": "",
            "last_success_at": "",
            "last_error": "",
            "failed_buildings": [],
            "blocked_buildings": [],
            "running_buildings": [],
            "completed_buildings": [],
            "scope_text": "每月TOP5月报源文件",
        }
        self._last_monthly_source_run_monotonic = 0.0
        self._last_top5_monthly_source_run_monotonic = 0.0
        self._energy_report_attempt: tuple[str, float] = ("", 0.0)
        self._energy_report_ready_period = ""
        self._last_daily_source_run_monotonic = 0.0
        self._last_temperature_humidity_run_monotonic = 0.0
        self._temperature_humidity_last_attempt_bucket = ""
        self._temperature_humidity_last_success_bucket = ""
        self._last_scheduler_log_signature = ""
        self._last_chiller_mode_switch_run_monotonic = 0.0
        self._chiller_mode_switch_interval_sec = 600
        self._monthly_source_download_enabled = True
        self._monthly_source_download_time = dt_time(hour=1, minute=0)
        self._monthly_source_retry_interval_sec = 300
        self._top5_monthly_source_download_enabled = True
        self._top5_monthly_source_download_day = 2
        self._top5_monthly_source_download_time = dt_time(hour=2, minute=0)
        self._top5_monthly_source_retry_interval_sec = 300
        self._daily_source_download_enabled = True
        self._daily_source_download_time = dt_time(hour=0, minute=30)
        self._daily_source_retry_interval_sec = 300
        self._daily_source_families: tuple[str, ...] = DAILY_AUTO_SOURCE_FAMILIES
        self._temperature_humidity_download_enabled = True
        self._temperature_humidity_download_time = dt_time(hour=0, minute=30)
        self._temperature_humidity_retry_interval_sec = 300
        self._alarm_external_upload_state: Dict[str, Any] = {
            "running": False,
            "started_at": "",
            "current_mode": "",
            "current_scope": "",
            "last_run_at": "",
            "last_success_at": "",
            "last_error": "",
            "last_mode": "",
            "last_scope": "",
            "uploaded_record_count": 0,
            "uploaded_file_count": 0,
            "consumed_count": 0,
            "failed_entries": [],
            "deleted_before_upload_count": 0,
        }
        self._external_full_snapshot_cache: Dict[str, Any] = {}
        self._external_full_snapshot_dirty = True
        self._external_full_snapshot_built_monotonic = 0.0
        self._last_refreshing_repair_monotonic = 0.0
        self._refresh_config()
        with self._lock:
            self._reset_light_building_state_unlocked()

    def _mark_external_full_snapshot_dirty(self) -> None:
        with self._lock:
            self._external_full_snapshot_dirty = True

    def _log_source_cache_event(self, message: str) -> None:
        line = str(message or "").strip()
        if line:
            self._emit(f"[共享缓存] {line}")

    def _repair_entry_to_failed(
        self,
        entry: Dict[str, Any] | None,
        *,
        error_text: str,
        log_reason: str,
    ) -> Dict[str, Any] | None:
        if self.store is None or not isinstance(entry, dict):
            return None
        entry_id = str(entry.get("entry_id", "") or "").strip()
        if not entry_id:
            return None
        metadata_update = {
            "error": str(error_text or "").strip() or "共享文件缺失或不可访问",
            "failed_at": _now_text(),
        }
        updated = self.store.update_source_cache_entry_status(
            entry_id,
            status="failed",
            metadata_update=metadata_update,
        )
        if updated is not None:
            self._mark_external_full_snapshot_dirty()
            if str(updated.get("bucket_kind", "") or "").strip().lower() == "latest":
                with self._lock:
                    self._ensure_light_family_cache_unlocked(
                        source_family=str(updated.get("source_family", "") or "").strip(),
                        bucket_key=str(updated.get("bucket_key", "") or "").strip(),
                        buildings=[str(updated.get("building", "") or "").strip()],
                    )
                    self._set_light_building_status_unlocked(
                        source_family=str(updated.get("source_family", "") or "").strip(),
                        building=str(updated.get("building", "") or "").strip(),
                        bucket_key=str(updated.get("bucket_key", "") or "").strip(),
                        payload={
                            "status": "failed",
                            "ready": False,
                            "downloaded_at": str(updated.get("downloaded_at", "") or "").strip(),
                            "last_error": metadata_update["error"],
                            "relative_path": str(updated.get("relative_path", "") or "").strip(),
                            "resolved_file_path": "",
                            "started_at": "",
                            "blocked": False,
                            "blocked_reason": "",
                            "next_probe_at": "",
                        },
                    )
            self._log_source_cache_event(
                f"{log_reason}: family={updated.get('source_family', '')}, "
                f"building={updated.get('building', '')}, bucket={updated.get('bucket_kind', '')}/"
                f"{updated.get('bucket_key', '')}, relative_path={updated.get('relative_path', '')}, "
                f"error={metadata_update['error']}"
            )
        return updated

    def _delete_entry_for_missing_file(
        self,
        entry: Dict[str, Any] | None,
        *,
        log_reason: str,
    ) -> bool:
        if self.store is None or not isinstance(entry, dict):
            return False
        entry_id = str(entry.get("entry_id", "") or "").strip()
        if not entry_id:
            return False
        deleted = self.store.delete_source_cache_entry(entry_id)
        if deleted:
            self._mark_external_full_snapshot_dirty()
            self._log_source_cache_event(
                f"{log_reason}: family={entry.get('source_family', '')}, "
                f"building={entry.get('building', '')}, bucket={entry.get('bucket_kind', '')}/"
                f"{entry.get('bucket_key', '')}, relative_path={entry.get('relative_path', '')}, "
                "error=共享文件缺失或不可访问"
            )
        return deleted

    def _entry_reference_datetime(self, entry: Dict[str, Any] | None) -> datetime | None:
        if not isinstance(entry, dict):
            return None
        metadata = entry.get("metadata", {}) if isinstance(entry.get("metadata", {}), dict) else {}
        for candidate in (
            metadata.get("refreshing_at"),
            entry.get("updated_at"),
            entry.get("downloaded_at"),
            entry.get("created_at"),
        ):
            parsed = _parse_datetime_text(candidate)
            if parsed is not None:
                return parsed
        return None

    def _repair_stale_refreshing_entries(
        self,
        *,
        force: bool = False,
        limit: int = 2000,
    ) -> int:
        if self.role_mode != "internal":
            return 0
        if self.store is None:
            return 0
        now_monotonic = time.monotonic()
        with self._lock:
            if (
                not force
                and self._last_refreshing_repair_monotonic > 0
                and (now_monotonic - self._last_refreshing_repair_monotonic) < self.REPAIR_SWEEP_COOLDOWN_SEC
            ):
                return 0
            self._last_refreshing_repair_monotonic = now_monotonic
        rows = self.store.list_source_cache_entries(status="refreshing", limit=max(1, int(limit or 1)))
        if not rows:
            return 0
        now_dt = _now_dt()
        repaired = 0
        for row in rows:
            if not isinstance(row, dict):
                continue
            reference_dt = self._entry_reference_datetime(row)
            if reference_dt is None:
                continue
            age_sec = max(0.0, (now_dt - reference_dt).total_seconds())
            if age_sec < self.REFRESHING_ENTRY_TIMEOUT_SEC:
                continue
            if self._repair_entry_to_failed(
                row,
                error_text="共享文件刷新超时",
                log_reason="refreshing 条目超时已转失败",
            ):
                repaired += 1
        return repaired

    def _repair_inaccessible_ready_entries(
        self,
        *,
        source_family: str,
        limit: int = 2000,
    ) -> int:
        if self.store is None or self.shared_root is None:
            return 0
        repaired = 0
        for family_name in self._source_family_candidates(source_family):
            rows = self.store.list_source_cache_entries(
                source_family=family_name,
                status="ready",
                limit=max(1, int(limit or 1)),
            )
            for row in rows:
                if not isinstance(row, dict):
                    continue
                relative_path = str(row.get("relative_path", "") or "").strip()
                file_path = self._resolve_relative_path_under_shared_root(relative_path)
                if file_path is not None and _is_accessible_cached_file(file_path):
                    continue
                if self._repair_entry_to_failed(
                    row,
                    error_text="共享文件缺失或不可访问",
                    log_reason="ready 条目已修复为 failed",
                ):
                    repaired += 1
        return repaired

    def _default_light_building_status(self, *, building: str, bucket_key: str) -> Dict[str, Any]:
        return {
            "building": str(building or "").strip(),
            "bucket_key": str(bucket_key or "").strip(),
            "status": "waiting",
            "ready": False,
            "downloaded_at": "",
            "last_error": "",
            "relative_path": "",
            "resolved_file_path": "",
            "started_at": "",
            "blocked": False,
            "blocked_reason": "",
            "next_probe_at": "",
        }

    def _reset_light_building_state_unlocked(self) -> None:
        current_bucket = self._current_hour_bucket or self.current_hour_bucket()
        monthly_bucket = self._monthly_report_business_date()
        top5_monthly_bucket = self._top5_monthly_report_period_date()
        branch_bucket = self.branch_power_day_bucket()
        branch_current_bucket = self.branch_power_day_bucket()
        branch_switch_bucket = self.branch_power_day_bucket()
        building_full_cabinet_power_bucket = self.building_full_cabinet_power_day_bucket()
        air_conditioner_temperature_humidity_bucket = self.air_conditioner_temperature_humidity_day_bucket()
        chiller_mode_switch_bucket = (
            str(self._family_status.get(FAMILY_CHILLER_MODE_SWITCH, {}).get("current_bucket", "") or "").strip()
            or self.current_chiller_mode_switch_bucket()
        )
        alarm_bucket = (
            str(self._family_status.get(FAMILY_ALARM_EVENT, {}).get("current_bucket", "") or "").strip()
            or self.current_alarm_bucket()
        )
        self._family_status.setdefault(FAMILY_HANDOVER_LOG, {})["current_bucket"] = current_bucket
        self._family_status.setdefault(FAMILY_HANDOVER_CAPACITY_REPORT, {})["current_bucket"] = current_bucket
        self._family_status.setdefault(FAMILY_MONTHLY_REPORT, {})["current_bucket"] = monthly_bucket
        self._family_status.setdefault(FAMILY_TOP5_MONTHLY_REPORT, {})["current_bucket"] = top5_monthly_bucket
        self._family_status.setdefault(FAMILY_ALARM_EVENT, {})["current_bucket"] = alarm_bucket
        self._family_status.setdefault(FAMILY_BRANCH_POWER, {})["current_bucket"] = branch_bucket
        self._family_status.setdefault(FAMILY_BRANCH_CURRENT, {})["current_bucket"] = branch_current_bucket
        self._family_status.setdefault(FAMILY_BRANCH_SWITCH, {})["current_bucket"] = branch_switch_bucket
        self._family_status.setdefault(FAMILY_BUILDING_FULL_CABINET_POWER, {})["current_bucket"] = building_full_cabinet_power_bucket
        self._family_status.setdefault(FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY, {})[
            "current_bucket"
        ] = air_conditioner_temperature_humidity_bucket
        self._family_status.setdefault(FAMILY_CHILLER_MODE_SWITCH, {})["current_bucket"] = chiller_mode_switch_bucket
        for family_name, bucket_key in (
            (FAMILY_ELECTRICAL_INSPECTION, inspection_hour_bucket()),
            (FAMILY_HVAC_INSPECTION, inspection_hour_bucket()),
            (FAMILY_HANDOVER_LOG, current_bucket),
            (FAMILY_HANDOVER_CAPACITY_REPORT, current_bucket),
            (FAMILY_MONTHLY_REPORT, monthly_bucket),
            (FAMILY_TOP5_MONTHLY_REPORT, top5_monthly_bucket),
            (FAMILY_ALARM_EVENT, alarm_bucket),
            (FAMILY_BRANCH_POWER, branch_bucket),
            (FAMILY_BRANCH_CURRENT, branch_current_bucket),
            (FAMILY_BRANCH_SWITCH, branch_switch_bucket),
            (FAMILY_BUILDING_FULL_CABINET_POWER, building_full_cabinet_power_bucket),
            (FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY, air_conditioner_temperature_humidity_bucket),
            (FAMILY_CHILLER_MODE_SWITCH, chiller_mode_switch_bucket),
        ):
            family_cache = self._light_building_status.setdefault(family_name, {})
            for building in self._family_buildings(family_name):
                family_cache.setdefault(
                    building,
                    self._default_light_building_status(building=building, bucket_key=bucket_key),
                )

    def _ensure_light_family_cache_unlocked(
        self,
        *,
        source_family: str,
        bucket_key: str,
        buildings: List[str] | None = None,
    ) -> None:
        normalized_family = self._normalize_source_family(source_family)
        current = str(self._family_status.get(normalized_family, {}).get("current_bucket", "") or "")
        if self._older_hourly_bucket(bucket_key, current):
            return
        family_cache = self._light_building_status.setdefault(normalized_family, {})
        allowed_buildings = self._family_buildings(normalized_family)
        for building in (buildings if buildings is not None else allowed_buildings):
            building_name = str(building or "").strip()
            if not building_name or building_name not in allowed_buildings:
                continue
            current = family_cache.get(building_name)
            current_bucket = str(current.get("bucket_key", "") or "").strip() if isinstance(current, dict) else ""
            if current_bucket != str(bucket_key or "").strip():
                family_cache[building_name] = self._default_light_building_status(
                    building=building_name,
                    bucket_key=bucket_key,
                )
        self._family_status.setdefault(normalized_family, {})["current_bucket"] = str(bucket_key or "").strip()

    def _set_light_building_status_unlocked(
        self,
        *,
        source_family: str,
        building: str,
        bucket_key: str,
        payload: Dict[str, Any],
    ) -> None:
        normalized_family = self._normalize_source_family(source_family)
        current = str(self._family_status.get(normalized_family, {}).get("current_bucket", "") or "")
        if self._older_hourly_bucket(bucket_key, current):
            return
        building_name = str(building or "").strip()
        effective_bucket = str(bucket_key or "").strip()
        base = self._default_light_building_status(building=building_name, bucket_key=effective_bucket)
        base.update(payload if isinstance(payload, dict) else {})
        base["building"] = building_name
        base["bucket_key"] = effective_bucket
        status_text = str(base.get("status", "") or "").strip().lower() or "waiting"
        base["status"] = status_text
        base["ready"] = bool(base.get("ready", False) or status_text == "ready")
        self._light_building_status.setdefault(normalized_family, {})[building_name] = base
        self._family_status.setdefault(normalized_family, {})["current_bucket"] = effective_bucket

    def _recompute_family_status_from_light_unlocked(
        self,
        *,
        source_family: str,
        bucket_key: str = "",
    ) -> Dict[str, Any]:
        normalized_family = self._normalize_source_family(source_family)
        current = str(self._family_status.get(normalized_family, {}).get("current_bucket", "") or "")
        if self._older_hourly_bucket(bucket_key, current):
            bucket_key = current
        effective_bucket = str(
            bucket_key
            or self._family_status.get(normalized_family, {}).get("current_bucket", "")
            or ""
        ).strip()
        family_cache = self._light_building_status.setdefault(normalized_family, {})
        rows: List[Dict[str, Any]] = []
        for building in self._family_buildings(normalized_family):
            row = family_cache.get(building)
            if not isinstance(row, dict):
                row = self._default_light_building_status(building=building, bucket_key=effective_bucket)
                family_cache[building] = row
            rows.append(row)
        ready_count = sum(
            1
            for item in rows
            if str(item.get("status", "") or "").strip().lower() == "ready" and bool(item.get("ready", False))
        )
        failed_buildings = [
            str(item.get("building", "") or "").strip()
            for item in rows
            if str(item.get("status", "") or "").strip().lower() == "failed"
        ]
        blocked_buildings = [
            str(item.get("building", "") or "").strip()
            for item in rows
            if bool(item.get("blocked", False))
        ]
        last_success_candidates = [
            str(item.get("downloaded_at", "") or "").strip()
            for item in rows
            if str(item.get("downloaded_at", "") or "").strip()
        ]
        family_status = self._family_status.setdefault(normalized_family, {})
        family_status["ready_count"] = ready_count
        family_status["failed_buildings"] = failed_buildings
        family_status["blocked_buildings"] = blocked_buildings
        family_status["last_success_at"] = (
            max(last_success_candidates)
            if last_success_candidates
            else str(family_status.get("last_success_at", "") or "").strip()
        )
        family_status["current_bucket"] = effective_bucket
        return family_status

    @staticmethod
    def _older_hourly_bucket(bucket_key: str, current_bucket: str) -> bool:
        # Only compare canonical time buckets of matching precision.
        pattern = r"\d{4}-\d{2}-\d{2} \d{2}(?::\d{2})?"
        return bool(re.fullmatch(pattern, bucket_key or "") and re.fullmatch(pattern, current_bucket or "")
                    and len(bucket_key) == len(current_bucket) and bucket_key < current_bucket)

    def _set_light_building_status_from_entry_unlocked(
        self,
        *,
        source_family: str,
        building: str,
        bucket_key: str,
        entry: Dict[str, Any],
        file_path: Path | None,
    ) -> None:
        metadata = entry.get("metadata", {}) if isinstance(entry.get("metadata", {}), dict) else {}
        status_text = str(entry.get("status", "") or "").strip().lower() or "waiting"
        resolved_path = str(file_path) if file_path is not None and status_text == "ready" else ""
        downloaded_at = ""
        if status_text == "consumed":
            downloaded_at = str(metadata.get("consumed_at", "") or entry.get("downloaded_at", "") or "").strip()
        else:
            downloaded_at = str(entry.get("downloaded_at", "") or "").strip()
        self._set_light_building_status_unlocked(
            source_family=source_family,
            building=building,
            bucket_key=bucket_key,
            payload={
                "status": status_text,
                "ready": status_text == "ready",
                "downloaded_at": downloaded_at,
                "last_error": str(metadata.get("error", "") or "").strip() if status_text == "failed" else "",
                "relative_path": str(entry.get("relative_path", "") or "").strip(),
                "resolved_file_path": resolved_path,
                "started_at": "",
                "blocked": False,
                "blocked_reason": "",
                "next_probe_at": "",
            },
        )

    def _hydrate_internal_light_status_from_store(
        self,
        *,
        source_family: str,
        building: str,
        bucket_key: str,
    ) -> Dict[str, Any] | None:
        status_row = self._build_building_cache_status(
            source_family=source_family,
            building=building,
            bucket_key=bucket_key,
        )
        status_text = str(status_row.get("status", "") or "").strip().lower()
        if status_text in {"ready", "failed", "consumed", "downloading"} or bool(status_row.get("blocked", False)):
            payload = {
                key: value
                for key, value in status_row.items()
                if key not in {"building", "bucket_key"}
            }
            with self._lock:
                self._set_light_building_status_unlocked(
                    source_family=source_family,
                    building=building,
                    bucket_key=bucket_key,
                    payload=payload,
                )
            return status_row
        return None

    def _build_internal_light_family_snapshot(
        self,
        *,
        source_family: str,
        current_bucket: str,
        cached_rows: Dict[str, Dict[str, Any]],
        active_downloads: Dict[tuple[str, str, str, str], str],
    ) -> Dict[str, Any]:
        normalized_family = self._normalize_source_family(source_family)
        buildings = self._family_buildings(normalized_family)
        building_rows: List[Dict[str, Any]] = []
        for building in buildings:
            cached = copy.deepcopy(cached_rows.get(building) or self._default_light_building_status(building=building, bucket_key=current_bucket))
            if str(cached.get("bucket_key", "") or "").strip() != str(current_bucket or "").strip():
                cached = self._default_light_building_status(building=building, bucket_key=current_bucket)
            active_key = (normalized_family, building, "latest", current_bucket)
            active_started_at = str(active_downloads.get(active_key, "") or "").strip()
            if active_started_at:
                cached = {
                    **self._default_light_building_status(building=building, bucket_key=current_bucket),
                    "status": "downloading",
                    "started_at": active_started_at,
                }
            if not active_started_at and str(cached.get("status", "") or "").strip().lower() in {"", "waiting"}:
                hydrated = self._hydrate_internal_light_status_from_store(
                    source_family=normalized_family,
                    building=building,
                    bucket_key=current_bucket,
                )
                if hydrated is not None:
                    cached = hydrated
            pause_info = (
                self.download_browser_pool.get_building_pause_info(building)
                if self._uses_browser_pool(normalized_family)
                and self.download_browser_pool is not None and hasattr(self.download_browser_pool, "get_building_pause_info")
                else {}
            )
            if bool(pause_info.get("suspended", False)) and str(cached.get("status", "") or "").strip().lower() not in {"ready", "consumed", "failed"}:
                blocked_reason = str(
                    pause_info.get("suspend_reason", "") or pause_info.get("pending_issue_summary", "") or ""
                ).strip()
                cached = {
                    **self._default_light_building_status(building=building, bucket_key=current_bucket),
                    "status": "waiting",
                    "last_error": blocked_reason,
                    "blocked": True,
                    "blocked_reason": blocked_reason,
                    "next_probe_at": str(pause_info.get("next_probe_at", "") or "").strip(),
                }
            building_rows.append(cached)
        ready_count = sum(1 for item in building_rows if bool(item.get("ready")))
        failed_buildings = [str(item.get("building", "") or "").strip() for item in building_rows if str(item.get("status", "") or "").strip().lower() == "failed"]
        blocked_buildings = [str(item.get("building", "") or "").strip() for item in building_rows if bool(item.get("blocked", False))]
        last_success_candidates = [str(item.get("downloaded_at", "") or "").strip() for item in building_rows if str(item.get("downloaded_at", "") or "").strip()]
        raw_family = {
            "ready_count": ready_count,
            "failed_buildings": failed_buildings,
            "blocked_buildings": blocked_buildings,
            "last_success_at": max(last_success_candidates) if last_success_candidates else "",
            "current_bucket": current_bucket,
            "buildings": building_rows,
            "latest_selection": {},
        }
        family_key = self._normalize_source_family(source_family)
        if family_key in {
            FAMILY_BRANCH_POWER,
            FAMILY_BRANCH_CURRENT,
            FAMILY_BRANCH_SWITCH,
            FAMILY_BUILDING_FULL_CABINET_POWER,
            FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY,
        }:
            bucket_scope_text = "整日"
        elif family_key == FAMILY_MONTHLY_REPORT:
            bucket_scope_text = "业务日"
        elif family_key == FAMILY_TOP5_MONTHLY_REPORT or family_key in ENERGY_REPORT_LABELS:
            bucket_scope_text = "月份"
        elif family_key in INSPECTION_REPORT_TEMPLATES:
            bucket_scope_text = "巡检时段"
        elif family_key in {FAMILY_ALARM_EVENT, FAMILY_CHILLER_MODE_SWITCH}:
            bucket_scope_text = "本次定时"
        else:
            bucket_scope_text = "本小时"
        return present_source_cache_family(
            raw_family,
            key=family_key,
            title=FAMILY_LABELS.get(family_key, ""),
            fallback_bucket=current_bucket,
            bucket_scope_text=bucket_scope_text,
        )

    def _build_external_full_snapshot(self) -> Dict[str, Any]:
        with self._lock:
            current_bucket = self._current_hour_bucket or self.current_hour_bucket()
            families = copy.deepcopy(self._family_status)
            current_hour_refresh = copy.deepcopy(self._current_hour_refresh)
            daily_source_refresh = copy.deepcopy(self._daily_source_refresh)
            monthly_source_refresh = copy.deepcopy(self._monthly_source_refresh)
            top5_monthly_source_refresh = copy.deepcopy(self._top5_monthly_source_refresh)
            last_run_at = self._last_run_at
            last_success_at = self._last_success_at
            last_error = self._last_error
            alarm_external_upload = copy.deepcopy(self._alarm_external_upload_state)
        include_latest_selection = True
        alarm_bucket = str(families.get(FAMILY_ALARM_EVENT, {}).get("current_bucket", "") or "").strip() or self.current_alarm_bucket()
        branch_bucket = self.branch_power_day_bucket()
        air_conditioner_temperature_humidity_bucket = (
            self.air_conditioner_temperature_humidity_day_bucket()
        )
        chiller_mode_switch_bucket = (
            str(families.get(FAMILY_CHILLER_MODE_SWITCH, {}).get("current_bucket", "") or "").strip()
            or self.current_chiller_mode_switch_bucket()
        )
        snapshot_error = ""
        for family in INSPECTION_REPORT_TEMPLATES:
            try:
                families[family] = self._build_family_health_snapshot(
                    source_family=family, current_bucket=inspection_hour_bucket(),
                    include_latest_selection=include_latest_selection,
                )
            except Exception as exc:  # noqa: BLE001
                families[family] = {"current_bucket": inspection_hour_bucket(), "buildings": []}
                snapshot_error = snapshot_error or str(exc)
        try:
            handover_family = self._build_family_health_snapshot(
                source_family=FAMILY_HANDOVER_LOG,
                current_bucket=current_bucket,
                include_latest_selection=include_latest_selection,
            )
        except Exception as exc:  # noqa: BLE001
            handover_family = {"current_bucket": current_bucket, "buildings": []}
            snapshot_error = str(exc)
        try:
            handover_capacity_family = self._build_family_health_snapshot(
                source_family=FAMILY_HANDOVER_CAPACITY_REPORT,
                current_bucket=current_bucket,
                include_latest_selection=include_latest_selection,
            )
        except Exception as exc:  # noqa: BLE001
            handover_capacity_family = {"current_bucket": current_bucket, "buildings": []}
            snapshot_error = snapshot_error or str(exc)
        try:
            monthly_family = self._build_family_health_snapshot(
                source_family=FAMILY_MONTHLY_REPORT,
                current_bucket=current_bucket,
                include_latest_selection=include_latest_selection,
            )
        except Exception as exc:  # noqa: BLE001
            monthly_family = {"current_bucket": current_bucket, "buildings": []}
            snapshot_error = snapshot_error or str(exc)
        try:
            top5_monthly_family = self._build_family_health_snapshot(
                source_family=FAMILY_TOP5_MONTHLY_REPORT,
                current_bucket=current_bucket,
                include_latest_selection=include_latest_selection,
            )
        except Exception as exc:  # noqa: BLE001
            top5_monthly_family = {"current_bucket": current_bucket, "buildings": []}
            snapshot_error = snapshot_error or str(exc)
        try:
            alarm_family = self._build_alarm_external_health_snapshot()
        except Exception as exc:  # noqa: BLE001
            alarm_family = {"current_bucket": alarm_bucket, "buildings": []}
            snapshot_error = snapshot_error or str(exc)
        try:
            branch_power_family = self._build_family_health_snapshot(
                source_family=FAMILY_BRANCH_POWER,
                current_bucket=branch_bucket,
                include_latest_selection=include_latest_selection,
            )
        except Exception as exc:  # noqa: BLE001
            branch_power_family = {"current_bucket": branch_bucket, "buildings": []}
            snapshot_error = snapshot_error or str(exc)
        try:
            branch_current_family = self._build_family_health_snapshot(
                source_family=FAMILY_BRANCH_CURRENT,
                current_bucket=branch_bucket,
                include_latest_selection=include_latest_selection,
            )
        except Exception as exc:  # noqa: BLE001
            branch_current_family = {"current_bucket": branch_bucket, "buildings": []}
            snapshot_error = snapshot_error or str(exc)
        try:
            branch_switch_family = self._build_family_health_snapshot(
                source_family=FAMILY_BRANCH_SWITCH,
                current_bucket=branch_bucket,
                include_latest_selection=include_latest_selection,
            )
        except Exception as exc:  # noqa: BLE001
            branch_switch_family = {"current_bucket": branch_bucket, "buildings": []}
            snapshot_error = snapshot_error or str(exc)
        try:
            building_full_cabinet_power_family = self._build_family_health_snapshot(
                source_family=FAMILY_BUILDING_FULL_CABINET_POWER,
                current_bucket=branch_bucket,
                include_latest_selection=include_latest_selection,
            )
        except Exception as exc:  # noqa: BLE001
            building_full_cabinet_power_family = {"current_bucket": branch_bucket, "buildings": []}
            snapshot_error = snapshot_error or str(exc)
        try:
            air_conditioner_temperature_humidity_family = self._build_family_health_snapshot(
                source_family=FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY,
                current_bucket=air_conditioner_temperature_humidity_bucket,
                include_latest_selection=include_latest_selection,
            )
        except Exception as exc:  # noqa: BLE001
            air_conditioner_temperature_humidity_family = {
                "current_bucket": air_conditioner_temperature_humidity_bucket,
                "buildings": [],
            }
            snapshot_error = snapshot_error or str(exc)
        try:
            chiller_mode_switch_family = self._build_family_health_snapshot(
                source_family=FAMILY_CHILLER_MODE_SWITCH,
                current_bucket=chiller_mode_switch_bucket,
                include_latest_selection=False,
            )
        except Exception as exc:  # noqa: BLE001
            chiller_mode_switch_family = {"current_bucket": chiller_mode_switch_bucket, "buildings": []}
            snapshot_error = snapshot_error or str(exc)
        families[FAMILY_HANDOVER_LOG] = {**families.get(FAMILY_HANDOVER_LOG, {}), **handover_family}
        families[FAMILY_HANDOVER_CAPACITY_REPORT] = {
            **families.get(FAMILY_HANDOVER_CAPACITY_REPORT, {}),
            **handover_capacity_family,
        }
        families[FAMILY_MONTHLY_REPORT] = {**families.get(FAMILY_MONTHLY_REPORT, {}), **monthly_family}
        families[FAMILY_TOP5_MONTHLY_REPORT] = {**families.get(FAMILY_TOP5_MONTHLY_REPORT, {}), **top5_monthly_family}
        families[FAMILY_ALARM_EVENT] = {
            **families.get(FAMILY_ALARM_EVENT, {}),
            **alarm_family,
            "external_upload": alarm_external_upload,
        }
        families[FAMILY_BRANCH_POWER] = {
            **families.get(FAMILY_BRANCH_POWER, {}),
            **branch_power_family,
        }
        families[FAMILY_BRANCH_CURRENT] = {
            **families.get(FAMILY_BRANCH_CURRENT, {}),
            **branch_current_family,
        }
        families[FAMILY_BRANCH_SWITCH] = {
            **families.get(FAMILY_BRANCH_SWITCH, {}),
            **branch_switch_family,
        }
        families[FAMILY_BUILDING_FULL_CABINET_POWER] = {
            **families.get(FAMILY_BUILDING_FULL_CABINET_POWER, {}),
            **building_full_cabinet_power_family,
        }
        families[FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY] = {
            **families.get(FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY, {}),
            **air_conditioner_temperature_humidity_family,
        }
        families[FAMILY_CHILLER_MODE_SWITCH] = {
            **families.get(FAMILY_CHILLER_MODE_SWITCH, {}),
            **chiller_mode_switch_family,
        }
        snapshot = {
            "enabled": bool(self.enabled and self.role_mode in {"internal", "external"}),
            "scheduler_running": bool(self.role_mode == "internal" and self.is_running()),
            "current_hour_bucket": current_bucket,
            "last_run_at": last_run_at,
            "last_success_at": last_success_at,
            "last_error": last_error or snapshot_error,
            "cache_root": str(self.shared_root) if self.shared_root else "",
            "current_hour_refresh": current_hour_refresh,
            "daily_source_refresh": daily_source_refresh,
            "monthly_source_refresh": monthly_source_refresh,
            "top5_monthly_source_refresh": top5_monthly_source_refresh,
            FAMILY_HANDOVER_LOG: families.get(FAMILY_HANDOVER_LOG, {}),
            **{family: families.get(family, {}) for family in INSPECTION_REPORT_TEMPLATES},
            FAMILY_HANDOVER_CAPACITY_REPORT: families.get(FAMILY_HANDOVER_CAPACITY_REPORT, {}),
            FAMILY_MONTHLY_REPORT: families.get(FAMILY_MONTHLY_REPORT, {}),
            FAMILY_TOP5_MONTHLY_REPORT: families.get(FAMILY_TOP5_MONTHLY_REPORT, {}),
            FAMILY_BRANCH_POWER: families.get(FAMILY_BRANCH_POWER, {}),
            FAMILY_BRANCH_CURRENT: families.get(FAMILY_BRANCH_CURRENT, {}),
            FAMILY_BRANCH_SWITCH: families.get(FAMILY_BRANCH_SWITCH, {}),
            FAMILY_BUILDING_FULL_CABINET_POWER: families.get(FAMILY_BUILDING_FULL_CABINET_POWER, {}),
            FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY: families.get(
                FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY,
                {},
            ),
            FAMILY_CHILLER_MODE_SWITCH: families.get(FAMILY_CHILLER_MODE_SWITCH, {}),
            FAMILY_ALARM_EVENT: families.get(FAMILY_ALARM_EVENT, {}),
        }
        snapshot["display_overview"] = present_external_source_cache_overview(snapshot)
        return snapshot

    def _build_alarm_external_selection(self, *, building: str = "") -> Dict[str, Any]:
        if self.store is None or self.shared_root is None:
            return {
                "selection_policy": "today_latest_else_yesterday_fallback",
                "selection_reference_date": _now_dt().date().isoformat(),
                "used_previous_day_fallback": [],
                "missing_today_buildings": [],
                "missing_both_days_buildings": [],
                "ready_count": 0,
                "failed_buildings": [],
                "blocked_buildings": [],
                "last_success_at": "",
                "current_bucket": _now_dt().date().isoformat(),
                "buildings": [],
                "latest_selection": {},
                "selected_entries": [],
                "selected_by_building": {},
            }
        self._repair_inaccessible_ready_entries(source_family=FAMILY_ALARM_EVENT)
        return build_alarm_external_selection(
            store=self.store,
            shared_root=self.shared_root,
            reference_date=_now_dt().date(),
            enabled_buildings=self.get_enabled_buildings(),
            building=building,
        )

    def get_alarm_event_upload_selection(self, *, building: str = "") -> Dict[str, Any]:
        return self._build_alarm_external_selection(building=building)

    def _build_alarm_external_health_snapshot(self) -> Dict[str, Any]:
        selection = self._build_alarm_external_selection()
        raw_family = {
            "ready_count": int(selection.get("ready_count", 0) or 0),
            "failed_buildings": list(selection.get("failed_buildings", []) or []),
            "blocked_buildings": list(selection.get("blocked_buildings", []) or []),
            "last_success_at": str(selection.get("last_success_at", "") or "").strip(),
            "current_bucket": str(selection.get("selection_reference_date", "") or "").strip(),
            "buildings": list(selection.get("buildings", []) or []),
            "latest_selection": {},
            "selection_policy": str(selection.get("selection_policy", "") or "").strip(),
            "selection_reference_date": str(selection.get("selection_reference_date", "") or "").strip(),
            "used_previous_day_fallback": list(selection.get("used_previous_day_fallback", []) or []),
            "missing_today_buildings": list(selection.get("missing_today_buildings", []) or []),
            "missing_both_days_buildings": list(selection.get("missing_both_days_buildings", []) or []),
        }
        presented = present_alarm_event_family(
            raw_family,
            key=FAMILY_ALARM_EVENT,
            title=FAMILY_LABELS.get(FAMILY_ALARM_EVENT, ""),
        )
        presented["display_overview"] = dict(presented)
        return presented

    def _fast_entry_file_path_text(self, entry: Dict[str, Any]) -> str:
        relative_path = str(entry.get("relative_path", "") or "").strip()
        if not relative_path or self.shared_root is None:
            return ""
        return str(self.shared_root / relative_path)

    def _fast_index_entries_for_family(self, source_family: str, *, status: str = "") -> List[Dict[str, Any]]:
        if self.store is None:
            return []
        rows: List[Dict[str, Any]] = []
        for family_name in self._source_family_candidates(source_family):
            rows.extend(
                row
                for row in self.store.list_source_cache_entries(
                    source_family=family_name,
                    bucket_kind="latest",
                    status=str(status or "").strip().lower(),
                    limit=1000,
                )
                if isinstance(row, dict)
            )
        return rows

    def _fast_ready_entries_for_family(self, source_family: str) -> List[Dict[str, Any]]:
        return self._fast_index_entries_for_family(source_family, status="ready")

    def _build_fast_latest_selection_from_index(
        self,
        *,
        source_family: str,
        buildings: List[str],
        max_version_gap: int = 3,
        max_selection_age_hours: float = 3.0,
    ) -> Dict[str, Any]:
        rows = self._fast_index_entries_for_family(source_family)
        candidates_by_building: Dict[str, Dict[str, Any]] = {}
        failed_by_building: Dict[str, Dict[str, Any]] = {}

        def _entry_sort_key(entry: Dict[str, Any]) -> tuple[datetime, datetime]:
            bucket_dt = _parse_hour_bucket(str(entry.get("bucket_key", "") or "").strip())
            downloaded_dt = _parse_datetime_text(entry.get("downloaded_at", ""))
            return (bucket_dt or datetime.min, downloaded_dt or datetime.min)

        for row in rows:
            building = str(row.get("building", "") or "").strip()
            if building not in buildings:
                continue
            bucket_key = str(row.get("bucket_key", "") or "").strip()
            bucket_dt = _parse_hour_bucket(bucket_key)
            if bucket_dt is None:
                continue
            row_status = str(row.get("status", "") or "").strip().lower()
            if row_status == "ready":
                current = candidates_by_building.get(building)
                if current is None or _entry_sort_key(row) > _entry_sort_key(current):
                    candidates_by_building[building] = row
            elif row_status == "failed":
                current = failed_by_building.get(building)
                if current is None or _entry_sort_key(row) > _entry_sort_key(current):
                    failed_by_building[building] = row

        latest_bucket_dt: datetime | None = None
        latest_bucket_key = ""
        for row in [*candidates_by_building.values(), *failed_by_building.values()]:
            bucket_dt = _parse_hour_bucket(str(row.get("bucket_key", "") or "").strip())
            if bucket_dt is not None and (latest_bucket_dt is None or bucket_dt > latest_bucket_dt):
                latest_bucket_dt = bucket_dt
                latest_bucket_key = str(row.get("bucket_key", "") or "").strip()

        best_bucket_age_hours: float | None = None
        is_best_bucket_too_old = False
        if latest_bucket_dt is not None:
            best_bucket_age_hours = round(max(0.0, (_now_dt() - latest_bucket_dt).total_seconds() / 3600.0), 3)
            is_best_bucket_too_old = best_bucket_age_hours > float(max_selection_age_hours)

        building_rows: List[Dict[str, Any]] = []
        selected_entries: List[Dict[str, Any]] = []
        fallback_buildings: List[str] = []
        missing_buildings: List[str] = []
        stale_buildings: List[str] = []
        failed_buildings: List[str] = []
        for building in buildings:
            row = candidates_by_building.get(building)
            row_status = "ready"
            if row is None:
                row = failed_by_building.get(building)
                row_status = "failed" if row is not None else "waiting"
            if row is None or latest_bucket_dt is None:
                missing_buildings.append(building)
                building_rows.append(
                    {
                        "building": building,
                        "bucket_key": latest_bucket_key,
                        "status": "waiting",
                        "using_fallback": False,
                        "version_gap": None,
                        "downloaded_at": "",
                        "last_error": "",
                        "relative_path": "",
                        "resolved_file_path": "",
                        "blocked": False,
                        "blocked_reason": "",
                        "next_probe_at": "",
                    }
                )
                continue
            bucket_key = str(row.get("bucket_key", "") or "").strip()
            bucket_dt = _parse_hour_bucket(bucket_key)
            version_gap = 0
            if bucket_dt is not None:
                version_gap = max(0, int((latest_bucket_dt - bucket_dt).total_seconds() // 3600))
            status = row_status
            if row_status == "failed":
                failed_buildings.append(building)
            elif version_gap > max_version_gap:
                status = "stale"
                stale_buildings.append(building)
            elif version_gap > 0:
                fallback_buildings.append(building)
            metadata = row.get("metadata", {}) if isinstance(row.get("metadata", {}), dict) else {}
            resolved_path = self._fast_entry_file_path_text(row)
            output_row = {
                "building": building,
                "bucket_key": bucket_key,
                "status": status,
                "using_fallback": row_status == "ready" and version_gap > 0,
                "version_gap": version_gap,
                "downloaded_at": str(row.get("downloaded_at", "") or "").strip(),
                "last_error": str(metadata.get("error", "") or row.get("last_error", "") or "").strip() if row_status == "failed" else "",
                "relative_path": str(row.get("relative_path", "") or "").strip(),
                "resolved_file_path": resolved_path,
                "blocked": False,
                "blocked_reason": "",
                "next_probe_at": "",
            }
            building_rows.append(output_row)
            if status == "ready" and row_status == "ready":
                selected_entries.append({**row, "file_path": resolved_path})

        return {
            "best_bucket_key": latest_bucket_key,
            "best_bucket_age_hours": best_bucket_age_hours,
            "is_best_bucket_too_old": is_best_bucket_too_old,
            "selected_entries": selected_entries,
            "fallback_buildings": fallback_buildings,
            "missing_buildings": missing_buildings,
            "failed_buildings": failed_buildings,
            "stale_buildings": stale_buildings,
            "blocked_buildings": [],
            "buildings": building_rows,
            "can_proceed": bool(buildings)
            and not missing_buildings
            and not stale_buildings
            and not is_best_bucket_too_old
            and len(selected_entries) == len(buildings),
        }

    def _build_fast_external_family_from_index(self, *, source_family: str, current_bucket: str, buildings: List[str]) -> Dict[str, Any]:
        latest_selection = self._build_fast_latest_selection_from_index(
            source_family=source_family,
            buildings=buildings,
        )
        live_rows = [
            {
                "building": row.get("building", ""),
                "bucket_key": row.get("bucket_key", ""),
                "status": row.get("status", "waiting"),
                "ready": row.get("status") == "ready",
                "downloaded_at": row.get("downloaded_at", ""),
                "last_error": row.get("last_error", ""),
                "relative_path": row.get("relative_path", ""),
                "resolved_file_path": row.get("resolved_file_path", ""),
                "blocked": False,
                "blocked_reason": "",
                "next_probe_at": "",
            }
            for row in latest_selection.get("buildings", [])
            if isinstance(row, dict)
        ]
        live_payload = {
            "ready_count": sum(1 for row in live_rows if row.get("status") == "ready"),
            "failed_buildings": [],
            "blocked_buildings": [],
            "last_success_at": max(
                (str(row.get("downloaded_at", "") or "").strip() for row in live_rows if str(row.get("downloaded_at", "") or "").strip()),
                default="",
            ),
            "current_bucket": current_bucket,
            "buildings": live_rows,
            "latest_selection": latest_selection,
        }
        display_overview = present_external_source_cache_family(
            key=self._normalize_source_family(source_family),
            title=FAMILY_LABELS.get(self._normalize_source_family(source_family), ""),
            live_payload=live_payload,
            latest_payload=latest_selection,
        )
        return {**live_payload, "display_overview": display_overview}

    def _build_fast_alarm_external_family_from_index(self, *, buildings: List[str]) -> Dict[str, Any]:
        if self.store is None:
            return present_alarm_event_family(
                {"current_bucket": _now_dt().date().isoformat(), "buildings": []},
                key=FAMILY_ALARM_EVENT,
                title=FAMILY_LABELS.get(FAMILY_ALARM_EVENT, ""),
            )
        reference_date = _now_dt().date()
        yesterday = reference_date - timedelta(days=1)
        rows = self._fast_ready_entries_for_family(FAMILY_ALARM_EVENT)
        by_building: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            building = str(row.get("building", "") or "").strip()
            if building not in buildings:
                continue
            bucket_dt = _parse_hour_bucket(str(row.get("bucket_key", "") or "").strip())
            downloaded_dt = _parse_datetime_text(row.get("downloaded_at", ""))
            candidate_dt = bucket_dt or downloaded_dt
            if candidate_dt is None or candidate_dt.date() not in {reference_date, yesterday}:
                continue
            current = by_building.get(building)
            current_dt = _parse_datetime_text(current.get("selected_downloaded_at", "")) if current else None
            if current is None or current_dt is None or candidate_dt > current_dt:
                scope = "today" if candidate_dt.date() == reference_date else "yesterday_fallback"
                by_building[building] = {
                    "building": building,
                    "bucket_key": str(row.get("bucket_key", "") or "").strip(),
                    "status": "ready",
                    "downloaded_at": str(row.get("downloaded_at", "") or "").strip(),
                    "selected_downloaded_at": str(row.get("downloaded_at", "") or "").strip(),
                    "last_error": "",
                    "relative_path": str(row.get("relative_path", "") or "").strip(),
                    "resolved_file_path": self._fast_entry_file_path_text(row),
                    "blocked": False,
                    "blocked_reason": "",
                    "source_kind": str(row.get("bucket_kind", "") or "latest").strip().lower(),
                    "selection_scope": scope,
                }
        output_rows: List[Dict[str, Any]] = []
        used_previous_day_fallback: List[str] = []
        missing_today_buildings: List[str] = []
        missing_both_days_buildings: List[str] = []
        for building in buildings:
            row = by_building.get(building)
            if row is None:
                missing_today_buildings.append(building)
                missing_both_days_buildings.append(building)
                output_rows.append({"building": building, "status": "waiting", "selection_scope": "missing"})
                continue
            if row.get("selection_scope") == "yesterday_fallback":
                used_previous_day_fallback.append(building)
            output_rows.append(row)
        raw_family = {
            "ready_count": sum(1 for row in output_rows if row.get("status") == "ready"),
            "failed_buildings": [],
            "blocked_buildings": [],
            "last_success_at": max(
                (str(row.get("downloaded_at", "") or "").strip() for row in output_rows if str(row.get("downloaded_at", "") or "").strip()),
                default="",
            ),
            "current_bucket": reference_date.isoformat(),
            "buildings": output_rows,
            "latest_selection": {},
            "selection_policy": "today_latest_else_yesterday_fallback",
            "selection_reference_date": reference_date.isoformat(),
            "used_previous_day_fallback": used_previous_day_fallback,
            "missing_today_buildings": missing_today_buildings,
            "missing_both_days_buildings": missing_both_days_buildings,
        }
        presented = present_alarm_event_family(
            raw_family,
            key=FAMILY_ALARM_EVENT,
            title=FAMILY_LABELS.get(FAMILY_ALARM_EVENT, ""),
        )
        presented["display_overview"] = dict(presented)
        return presented

    def get_external_source_cache_overview_fast(self) -> Dict[str, Any]:
        """Fast external UI snapshot from the cache index only.

        This intentionally avoids network file stat/open/Excel validation so the
        external dashboard can render known status and paths immediately. The
        full shared-bridge snapshot still performs validation in the background.
        """
        buildings = self.get_enabled_buildings()
        current_bucket = self._current_hour_bucket or self.current_hour_bucket()
        snapshot = {
            "enabled": bool(self.enabled and self.role_mode in {"internal", "external"}),
            "scheduler_running": False,
            "current_hour_bucket": current_bucket,
            "last_run_at": self._last_run_at,
            "last_success_at": self._last_success_at,
            "last_error": self._last_error,
            "cache_root": str(self.shared_root) if self.shared_root else "",
            "current_hour_refresh": copy.deepcopy(self._current_hour_refresh),
            **{family: self._build_fast_external_family_from_index(
                source_family=family, current_bucket=inspection_hour_bucket(), buildings=self._family_buildings(family),
            ) for family in INSPECTION_REPORT_TEMPLATES},
            FAMILY_HANDOVER_LOG: self._build_fast_external_family_from_index(
                source_family=FAMILY_HANDOVER_LOG,
                current_bucket=current_bucket,
                buildings=buildings,
            ),
            FAMILY_HANDOVER_CAPACITY_REPORT: self._build_fast_external_family_from_index(
                source_family=FAMILY_HANDOVER_CAPACITY_REPORT,
                current_bucket=current_bucket,
                buildings=buildings,
            ),
            FAMILY_MONTHLY_REPORT: self._build_fast_external_family_from_index(
                source_family=FAMILY_MONTHLY_REPORT,
                current_bucket=current_bucket,
                buildings=buildings,
            ),
            FAMILY_TOP5_MONTHLY_REPORT: self._build_fast_external_family_from_index(
                source_family=FAMILY_TOP5_MONTHLY_REPORT,
                current_bucket=current_bucket,
                buildings=buildings,
            ),
            FAMILY_BRANCH_POWER: self._build_fast_external_family_from_index(
                source_family=FAMILY_BRANCH_POWER,
                current_bucket=self.branch_power_day_bucket(),
                buildings=buildings,
            ),
            FAMILY_BRANCH_CURRENT: self._build_fast_external_family_from_index(
                source_family=FAMILY_BRANCH_CURRENT,
                current_bucket=self.branch_power_day_bucket(),
                buildings=buildings,
            ),
            FAMILY_BRANCH_SWITCH: self._build_fast_external_family_from_index(
                source_family=FAMILY_BRANCH_SWITCH,
                current_bucket=self.branch_power_day_bucket(),
                buildings=buildings,
            ),
            FAMILY_BUILDING_FULL_CABINET_POWER: self._build_fast_external_family_from_index(
                source_family=FAMILY_BUILDING_FULL_CABINET_POWER,
                current_bucket=self.building_full_cabinet_power_day_bucket(),
                buildings=buildings,
            ),
            FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY: self._build_fast_external_family_from_index(
                source_family=FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY,
                current_bucket=self.air_conditioner_temperature_humidity_day_bucket(),
                buildings=buildings,
            ),
            FAMILY_CHILLER_MODE_SWITCH: self._build_fast_external_family_from_index(
                source_family=FAMILY_CHILLER_MODE_SWITCH,
                current_bucket=str(self._family_status.get(FAMILY_CHILLER_MODE_SWITCH, {}).get("current_bucket", "") or "").strip()
                or self.current_chiller_mode_switch_bucket(),
                buildings=buildings,
            ),
            FAMILY_ALARM_EVENT: self._build_fast_alarm_external_family_from_index(buildings=buildings),
        }
        snapshot["display_overview"] = present_external_source_cache_overview(snapshot)
        return copy.deepcopy(snapshot["display_overview"])

    def _get_external_full_snapshot_cached(self) -> Dict[str, Any]:
        with self._lock:
            should_rebuild = self._external_full_snapshot_dirty or not self._external_full_snapshot_cache
            if not should_rebuild:
                age_sec = time.monotonic() - float(self._external_full_snapshot_built_monotonic or 0.0)
                should_rebuild = age_sec >= self.EXTERNAL_FULL_SNAPSHOT_MAX_AGE_SEC
            cached_snapshot = copy.deepcopy(self._external_full_snapshot_cache) if not should_rebuild else {}
        if not should_rebuild:
            return cached_snapshot
        snapshot = self._build_external_full_snapshot()
        with self._lock:
            self._external_full_snapshot_cache = copy.deepcopy(snapshot)
            self._external_full_snapshot_dirty = False
            self._external_full_snapshot_built_monotonic = time.monotonic()
        return snapshot

    def _refresh_config(self) -> None:
        deployment = self.runtime_config.get("deployment", {}) if isinstance(self.runtime_config.get("deployment", {}), dict) else {}
        shared_bridge = self.runtime_config.get("shared_bridge", {}) if isinstance(self.runtime_config.get("shared_bridge", {}), dict) else {}
        source_cache = self.runtime_config.get("internal_source_cache", {}) if isinstance(self.runtime_config.get("internal_source_cache", {}), dict) else {}
        daily_source_cfg = (
            source_cache.get("daily_source_download", {})
            if isinstance(source_cache.get("daily_source_download", {}), dict)
            else {}
        )
        temperature_humidity_cfg = (
            source_cache.get("temperature_humidity_download", {})
            if isinstance(source_cache.get("temperature_humidity_download", {}), dict)
            else {}
        )
        monthly_source_cfg = (
            source_cache.get("monthly_report_download", {})
            if isinstance(source_cache.get("monthly_report_download", {}), dict)
            else {}
        )
        top5_monthly_source_cfg = (
            source_cache.get("top5_monthly_report_download", {})
            if isinstance(source_cache.get("top5_monthly_report_download", {}), dict)
            else {}
        )
        resolved_bridge = resolve_shared_bridge_paths(shared_bridge, deployment.get("role_mode"))
        if isinstance(self.runtime_config, dict):
            self.runtime_config["shared_bridge"] = copy.deepcopy(resolved_bridge)
        self.role_mode = normalize_role_mode(deployment.get("role_mode"))
        self.shared_root = Path(str(resolved_bridge.get("root_dir", "") or "").strip()) if str(resolved_bridge.get("root_dir", "") or "").strip() else None
        self.enabled = bool(source_cache.get("enabled", True)) and bool(resolved_bridge.get("enabled", False)) and self.shared_root is not None
        self.run_on_startup = bool(source_cache.get("run_on_startup", True))
        self.check_interval_sec = max(5, int(source_cache.get("check_interval_sec", 30) or 30))
        self.latest_required = bool(source_cache.get("latest_required", True))
        self.history_fill_timeout_sec = max(60, int(source_cache.get("history_fill_timeout_sec", 1800) or 1800))
        self._monthly_source_download_enabled = bool(monthly_source_cfg.get("enabled", True))
        monthly_run_time = str(monthly_source_cfg.get("run_time", "01:30:00") or "").strip()
        if monthly_run_time in {"01:00", "01:00:00"}:
            monthly_run_time = "01:30:00"
        self._monthly_source_download_time = self._parse_time_text(
            monthly_run_time,
            default=dt_time(hour=1, minute=30),
        )
        self._monthly_source_retry_interval_sec = max(
            60,
            int(monthly_source_cfg.get("retry_interval_sec", 300) or 300),
        )
        self._top5_monthly_source_download_enabled = bool(top5_monthly_source_cfg.get("enabled", True))
        self._top5_monthly_source_download_day = min(
            28,
            max(1, int(top5_monthly_source_cfg.get("day_of_month", 2) or 2)),
        )
        self._top5_monthly_source_download_time = self._parse_time_text(
            top5_monthly_source_cfg.get("run_time", "02:00:00"),
            default=dt_time(hour=2, minute=0),
        )
        self._top5_monthly_source_retry_interval_sec = max(
            60,
            int(top5_monthly_source_cfg.get("retry_interval_sec", 300) or 300),
        )
        self._daily_source_download_enabled = bool(daily_source_cfg.get("enabled", True))
        daily_run_time = str(daily_source_cfg.get("run_time", "03:00:00") or "").strip()
        if daily_run_time in {"00:30", "00:30:00"}:
            daily_run_time = "03:00:00"
        self._daily_source_download_time = self._parse_time_text(
            daily_run_time,
            default=dt_time(hour=3, minute=0),
        )
        self._daily_source_retry_interval_sec = max(
            60,
            int(daily_source_cfg.get("retry_interval_sec", 300) or 300),
        )
        configured_families = daily_source_cfg.get("families", [])
        normalized_daily_families: list[str] = []
        if isinstance(configured_families, list):
            for item in configured_families:
                family = self._normalize_source_family(str(item or ""))
                if family in DAILY_AUTO_SOURCE_FAMILIES and family not in normalized_daily_families:
                    normalized_daily_families.append(family)
        if not normalized_daily_families:
            normalized_daily_families = list(DAILY_AUTO_SOURCE_FAMILIES)
        self._daily_source_families = tuple(normalized_daily_families)
        self._temperature_humidity_download_enabled = bool(temperature_humidity_cfg.get("enabled", True))
        self._temperature_humidity_download_time = self._parse_time_text(
            temperature_humidity_cfg.get("run_time", "00:30:00"),
            default=dt_time(hour=0, minute=30),
        )
        self._temperature_humidity_retry_interval_sec = max(
            60,
            int(temperature_humidity_cfg.get("retry_interval_sec", 300) or 300),
        )
        chiller_mode_switch_cfg = (
            self.runtime_config.get("handover_log", {}).get("chiller_mode_switch", {})
            if isinstance(self.runtime_config.get("handover_log", {}), dict)
            and isinstance(self.runtime_config.get("handover_log", {}).get("chiller_mode_switch", {}), dict)
            else {}
        )
        self._chiller_mode_switch_interval_sec = max(
            60,
            int(chiller_mode_switch_cfg.get("interval_sec", 600) or 600),
        )
        self._handover_cache_root = self.shared_root / FAMILY_LABELS[FAMILY_HANDOVER_LOG] if self.shared_root else None
        self._handover_capacity_cache_root = self.shared_root / FAMILY_LABELS[FAMILY_HANDOVER_CAPACITY_REPORT] if self.shared_root else None
        self._monthly_cache_root = self.shared_root / FAMILY_LABELS[FAMILY_MONTHLY_REPORT] if self.shared_root else None
        self._top5_monthly_cache_root = self.shared_root / FAMILY_LABELS[FAMILY_TOP5_MONTHLY_REPORT] if self.shared_root else None
        self._alarm_cache_root = self.shared_root / FAMILY_LABELS[FAMILY_ALARM_EVENT] if self.shared_root else None
        self._branch_power_cache_root = self.shared_root / FAMILY_LABELS[FAMILY_BRANCH_POWER] if self.shared_root else None
        self._branch_current_cache_root = self.shared_root / FAMILY_LABELS[FAMILY_BRANCH_CURRENT] if self.shared_root else None
        self._branch_switch_cache_root = self.shared_root / FAMILY_LABELS[FAMILY_BRANCH_SWITCH] if self.shared_root else None
        self._building_full_cabinet_power_cache_root = (
            self.shared_root / FAMILY_LABELS[FAMILY_BUILDING_FULL_CABINET_POWER] if self.shared_root else None
        )
        self._air_conditioner_temperature_humidity_cache_root = (
            self.shared_root / FAMILY_LABELS[FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY]
            if self.shared_root
            else None
        )
        self._chiller_mode_switch_cache_root = self.shared_root / FAMILY_LABELS[FAMILY_CHILLER_MODE_SWITCH] if self.shared_root else None
        self._tmp_root = self.shared_root / "tmp" / "source_cache" if self.shared_root else None

    @staticmethod
    def _parse_time_text(value: Any, *, default: dt_time) -> dt_time:
        text = str(value or "").strip()
        for fmt in ("%H:%M:%S", "%H:%M"):
            try:
                return datetime.strptime(text, fmt).time()
            except ValueError:
                continue
        return default

    def update_runtime_config(self, runtime_config: Dict[str, Any]) -> None:
        self.runtime_config = copy.deepcopy(runtime_config if isinstance(runtime_config, dict) else {})
        self._refresh_config()
        self._mark_external_full_snapshot_dirty()
        with self._lock:
            self._reset_light_building_state_unlocked()

    def update_download_browser_pool(self, download_browser_pool: Any | None) -> None:
        self.download_browser_pool = download_browser_pool

    def _emit(self, text: str) -> None:
        line = str(text or "").strip()
        if line and callable(self.emit_log):
            self.emit_log(line)

    def _normalize_source_family(self, source_family: str) -> str:
        text = str(source_family or "").strip().lower()
        if text in {FAMILY_HANDOVER_LOG, "handover_family"}:
            return FAMILY_HANDOVER_LOG
        if text == FAMILY_HANDOVER_CAPACITY_REPORT:
            return FAMILY_HANDOVER_CAPACITY_REPORT
        if text in {FAMILY_MONTHLY_REPORT, "monthly_family"}:
            return FAMILY_MONTHLY_REPORT
        if text in {FAMILY_TOP5_MONTHLY_REPORT, "top5_monthly_report"}:
            return FAMILY_TOP5_MONTHLY_REPORT
        if text in {FAMILY_BRANCH_POWER, "branch_power"}:
            return FAMILY_BRANCH_POWER
        if text in {FAMILY_BRANCH_CURRENT, "branch_current"}:
            return FAMILY_BRANCH_CURRENT
        if text in {FAMILY_BRANCH_SWITCH, "branch_switch"}:
            return FAMILY_BRANCH_SWITCH
        if text in {FAMILY_BUILDING_FULL_CABINET_POWER, "building_full_cabinet_power"}:
            return FAMILY_BUILDING_FULL_CABINET_POWER
        if text in {
            FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY,
            "air_conditioner_temperature_humidity",
        }:
            return FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY
        if text in {FAMILY_CHILLER_MODE_SWITCH, "chiller_mode_switch"}:
            return FAMILY_CHILLER_MODE_SWITCH
        return text

    def _inspection_live_bridge_active(self) -> bool:
        """内网联机模式：仅当本机配置 inspection_data_upload.lighthouse_bridge 已启用且令牌非空时成立。"""
        bridge = self.runtime_config.get("inspection_data_upload")
        if not isinstance(bridge, dict):
            return False
        bridge = bridge.get("lighthouse_bridge")
        if not isinstance(bridge, dict):
            return False
        return bridge.get("enabled") is True and bool(str(bridge.get("token", "") or "").strip())

    def _uses_browser_pool(self, source_family: str) -> bool:
        family = self._normalize_source_family(source_family)
        return (family not in REPORT_JSON_FAMILIES and family not in INSPECTION_REPORT_TEMPLATES
                and family != FAMILY_ALARM_EVENT)

    def _source_family_candidates(self, source_family: str) -> List[str]:
        normalized = self._normalize_source_family(source_family)
        aliases = LEGACY_FAMILY_ALIASES.get(normalized, ())
        return [normalized, *aliases]

    def _family_dir_name(self, source_family: str) -> str:
        normalized = self._normalize_source_family(source_family)
        return FAMILY_DIR_NAMES.get(normalized, normalized or "unknown")

    def current_hour_bucket(self, when: datetime | None = None) -> str:
        now = when or datetime.now()
        return now.strftime("%Y-%m-%d %H")

    def current_chiller_mode_switch_bucket(self, when: datetime | None = None) -> str:
        now = when or datetime.now()
        return now.strftime("%Y-%m-%d %H:%M")

    @staticmethod
    def _parse_chiller_mode_switch_bucket(bucket_key: str, *, fallback: datetime | None = None) -> datetime:
        text = str(bucket_key or "").strip().replace("/", "-")
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y%m%d%H%M%S", "%Y%m%d%H%M"):
            try:
                return datetime.strptime(text, fmt)
            except ValueError:
                continue
        return fallback or datetime.now()

    def _recent_chiller_mode_switch_buckets(self, bucket_key: str, *, lookback_minutes: int = 30) -> List[str]:
        """Return the current and recent minute buckets for the chiller mode report.

        The report is downloaded on a minute bucket, while the external scheduler
        may query the next minute. Checking a bounded recent window avoids
        needlessly re-downloading files that already exist, without scanning the
        whole shared tree.
        """
        base = self._parse_chiller_mode_switch_bucket(
            str(bucket_key or "").strip() or self.current_chiller_mode_switch_bucket(),
            fallback=datetime.now(),
        )
        output: List[str] = []
        seen: set[str] = set()
        for offset in range(max(0, int(lookback_minutes or 0)) + 1):
            key = (base - timedelta(minutes=offset)).strftime("%Y-%m-%d %H:%M")
            if key in seen:
                continue
            seen.add(key)
            output.append(key)
        return output

    def _family_buildings(self, source_family: str) -> List[str]:
        buildings = self.get_enabled_buildings()
        family = self._normalize_source_family(source_family)
        if family == "inspection_data_family":
            return []
        if family in ENERGY_REPORT_LABELS:
            return [building for building in buildings if building in _DEFAULT_BUILDINGS]
        if family in INSPECTION_REPORT_TEMPLATES:
            if self.runtime_config.get("inspection_data", {}).get("enabled") is not True:
                return []
            return [building for building in buildings if building in {"D楼", "E楼"}]
        return buildings

    def get_enabled_buildings(self) -> List[str]:
        configured_sites = self.runtime_config.get("internal_source_sites", [])
        if isinstance(configured_sites, list):
            output = []
            for site in configured_sites:
                if not isinstance(site, dict):
                    continue
                if not bool(site.get("enabled", True)):
                    continue
                building = str(site.get("building", "") or "").strip()
                if building and building not in output:
                    output.append(building)
            if output:
                return output
        try:
            cfg = load_handover_config(self.runtime_config)
        except Exception:
            cfg = {}
        output: List[str] = []
        for site in cfg.get("sites", []) if isinstance(cfg.get("sites", []), list) else []:
            if not isinstance(site, dict):
                continue
            if not bool(site.get("enabled", False)):
                continue
            building = str(site.get("building", "") or "").strip()
            if building and building not in output:
                output.append(building)
        return output or list(_DEFAULT_BUILDINGS)

    def start(self) -> Dict[str, Any]:
        with self._lock:
            if self._thread and self._thread.is_alive():
                return {"started": False, "running": True, "reason": "already_running"}
            if not self.enabled or self.role_mode != "internal" or self.store is None or self.shared_root is None:
                return {"started": False, "running": False, "reason": "disabled"}
            self._stop_event.clear()
            self._thread = threading.Thread(target=self._loop, name="shared-source-cache", daemon=True)
            self._thread.start()
            return {"started": True, "running": True, "reason": "started"}

    def stop(self) -> Dict[str, Any]:
        with self._lock:
            thread = self._thread
            current_hour_refresh_thread = self._current_hour_refresh_thread
            manual_alarm_refresh_thread = self._manual_alarm_refresh_thread
            self._stop_event.set()
        if thread:
            thread.join(timeout=5)
        if current_hour_refresh_thread:
            current_hour_refresh_thread.join(timeout=5)
        if manual_alarm_refresh_thread:
            manual_alarm_refresh_thread.join(timeout=5)
        with self._lock:
            if self._thread is thread and thread and not thread.is_alive():
                self._thread = None
            if self._current_hour_refresh_thread is current_hour_refresh_thread and current_hour_refresh_thread and not current_hour_refresh_thread.is_alive():
                self._current_hour_refresh_thread = None
            if self._manual_alarm_refresh_thread is manual_alarm_refresh_thread and manual_alarm_refresh_thread and not manual_alarm_refresh_thread.is_alive():
                self._manual_alarm_refresh_thread = None
        running = bool(thread and thread.is_alive())
        return {"stopped": bool(thread and not running), "running": running, "reason": "stopping" if running else ("stopped" if thread else "not_running")}

    def is_running(self) -> bool:
        thread = self._thread
        return bool(thread and thread.is_alive())

    def get_health_snapshot(self, *, mode: str = "external_full") -> Dict[str, Any]:
        normalized_mode = str(mode or "external_full").strip().lower() or "external_full"
        if normalized_mode != "internal_light":
            self._repair_stale_refreshing_entries()
        with self._lock:
            current_bucket = self._current_hour_bucket or self.current_hour_bucket()
            families = copy.deepcopy(self._family_status)
            current_hour_refresh = copy.deepcopy(self._current_hour_refresh)
            last_run_at = self._last_run_at
            last_success_at = self._last_success_at
            last_error = self._last_error
            light_building_status = copy.deepcopy(self._light_building_status)
            active_downloads = dict(self._active_latest_downloads)
            alarm_external_upload = copy.deepcopy(self._alarm_external_upload_state)
            manual_alarm_refresh = copy.deepcopy(self._manual_alarm_refresh)
            daily_source_refresh = copy.deepcopy(self._daily_source_refresh)
            monthly_source_refresh = copy.deepcopy(self._monthly_source_refresh)
            top5_monthly_source_refresh = copy.deepcopy(self._top5_monthly_source_refresh)
        if normalized_mode == "internal_light":
            alarm_bucket = str(families.get(FAMILY_ALARM_EVENT, {}).get("current_bucket", "") or "").strip() or self.current_alarm_bucket()
            monthly_bucket = self._monthly_report_business_date()
            top5_monthly_bucket = self._top5_monthly_report_period_date()
            # 整日类源文件按最新业务日展示，不能沿用 _family_status 里的旧桶。
            branch_bucket = self.branch_power_day_bucket()
            branch_current_bucket = branch_bucket
            branch_switch_bucket = branch_bucket
            building_full_cabinet_power_bucket = self.building_full_cabinet_power_day_bucket()
            air_conditioner_temperature_humidity_bucket = (
                self.air_conditioner_temperature_humidity_day_bucket()
            )
            chiller_mode_switch_bucket = (
                str(families.get(FAMILY_CHILLER_MODE_SWITCH, {}).get("current_bucket", "") or "").strip()
                or self.current_chiller_mode_switch_bucket()
            )
            handover_family = self._build_internal_light_family_snapshot(
                source_family=FAMILY_HANDOVER_LOG,
                current_bucket=current_bucket,
                cached_rows=light_building_status.get(FAMILY_HANDOVER_LOG, {}),
                active_downloads=active_downloads,
            )
            handover_capacity_family = self._build_internal_light_family_snapshot(
                source_family=FAMILY_HANDOVER_CAPACITY_REPORT,
                current_bucket=current_bucket,
                cached_rows=light_building_status.get(FAMILY_HANDOVER_CAPACITY_REPORT, {}),
                active_downloads=active_downloads,
            )
            monthly_family = self._build_internal_light_family_snapshot(
                source_family=FAMILY_MONTHLY_REPORT,
                current_bucket=monthly_bucket,
                cached_rows=light_building_status.get(FAMILY_MONTHLY_REPORT, {}),
                active_downloads=active_downloads,
            )
            top5_monthly_family = self._build_internal_light_family_snapshot(
                source_family=FAMILY_TOP5_MONTHLY_REPORT,
                current_bucket=top5_monthly_bucket,
                cached_rows=light_building_status.get(FAMILY_TOP5_MONTHLY_REPORT, {}),
                active_downloads=active_downloads,
            )
            branch_power_family = self._build_internal_light_family_snapshot(
                source_family=FAMILY_BRANCH_POWER,
                current_bucket=branch_bucket,
                cached_rows=light_building_status.get(FAMILY_BRANCH_POWER, {}),
                active_downloads=active_downloads,
            )
            branch_current_family = self._build_internal_light_family_snapshot(
                source_family=FAMILY_BRANCH_CURRENT,
                current_bucket=branch_current_bucket,
                cached_rows=light_building_status.get(FAMILY_BRANCH_CURRENT, {}),
                active_downloads=active_downloads,
            )
            branch_switch_family = self._build_internal_light_family_snapshot(
                source_family=FAMILY_BRANCH_SWITCH,
                current_bucket=branch_switch_bucket,
                cached_rows=light_building_status.get(FAMILY_BRANCH_SWITCH, {}),
                active_downloads=active_downloads,
            )
            building_full_cabinet_power_family = self._build_internal_light_family_snapshot(
                source_family=FAMILY_BUILDING_FULL_CABINET_POWER,
                current_bucket=building_full_cabinet_power_bucket,
                cached_rows=light_building_status.get(FAMILY_BUILDING_FULL_CABINET_POWER, {}),
                active_downloads=active_downloads,
            )
            air_conditioner_temperature_humidity_family = self._build_internal_light_family_snapshot(
                source_family=FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY,
                current_bucket=air_conditioner_temperature_humidity_bucket,
                cached_rows=light_building_status.get(
                    FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY,
                    {},
                ),
                active_downloads=active_downloads,
            )
            chiller_mode_switch_family = self._build_internal_light_family_snapshot(
                source_family=FAMILY_CHILLER_MODE_SWITCH,
                current_bucket=chiller_mode_switch_bucket,
                cached_rows=light_building_status.get(FAMILY_CHILLER_MODE_SWITCH, {}),
                active_downloads=active_downloads,
            )
            alarm_family = self._build_internal_light_family_snapshot(
                source_family=FAMILY_ALARM_EVENT,
                current_bucket=alarm_bucket,
                cached_rows=light_building_status.get(FAMILY_ALARM_EVENT, {}),
                active_downloads=active_downloads,
            )
            families[FAMILY_HANDOVER_LOG] = {**families.get(FAMILY_HANDOVER_LOG, {}), **handover_family}
            families[FAMILY_HANDOVER_CAPACITY_REPORT] = {
                **families.get(FAMILY_HANDOVER_CAPACITY_REPORT, {}),
                **handover_capacity_family,
            }
            families[FAMILY_MONTHLY_REPORT] = {**families.get(FAMILY_MONTHLY_REPORT, {}), **monthly_family}
            families[FAMILY_TOP5_MONTHLY_REPORT] = {**families.get(FAMILY_TOP5_MONTHLY_REPORT, {}), **top5_monthly_family}
            families[FAMILY_BRANCH_POWER] = {
                **families.get(FAMILY_BRANCH_POWER, {}),
                **branch_power_family,
            }
            families[FAMILY_BRANCH_CURRENT] = {
                **families.get(FAMILY_BRANCH_CURRENT, {}),
                **branch_current_family,
            }
            families[FAMILY_BRANCH_SWITCH] = {
                **families.get(FAMILY_BRANCH_SWITCH, {}),
                **branch_switch_family,
            }
            families[FAMILY_BUILDING_FULL_CABINET_POWER] = {
                **families.get(FAMILY_BUILDING_FULL_CABINET_POWER, {}),
                **building_full_cabinet_power_family,
            }
            families[FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY] = {
                **families.get(FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY, {}),
                **air_conditioner_temperature_humidity_family,
            }
            families[FAMILY_CHILLER_MODE_SWITCH] = {
                **families.get(FAMILY_CHILLER_MODE_SWITCH, {}),
                **chiller_mode_switch_family,
            }
            families[FAMILY_ALARM_EVENT] = {
                **families.get(FAMILY_ALARM_EVENT, {}),
                **alarm_family,
                "external_upload": alarm_external_upload,
                "manual_refresh": manual_alarm_refresh,
            }
            snapshot = {
                "enabled": bool(self.enabled and self.role_mode in {"internal", "external"}),
                "scheduler_running": bool(self.role_mode == "internal" and self.is_running()),
                "current_hour_bucket": current_bucket,
                "last_run_at": last_run_at,
                "last_success_at": last_success_at,
                "last_error": last_error,
                "cache_root": str(self.shared_root) if self.shared_root else "",
                "current_hour_refresh": current_hour_refresh,
                "daily_source_refresh": daily_source_refresh,
                "monthly_source_refresh": monthly_source_refresh,
                "top5_monthly_source_refresh": top5_monthly_source_refresh,
                FAMILY_HANDOVER_LOG: families.get(FAMILY_HANDOVER_LOG, {}),
                **{family: self._build_internal_light_family_snapshot(
                    source_family=family,
                    current_bucket=inspection_hour_bucket(),
                    cached_rows=light_building_status.get(family, {}),
                    active_downloads=active_downloads,
                ) for family in INSPECTION_REPORT_TEMPLATES},
                **{family: self._build_internal_light_family_snapshot(
                    source_family=family,
                    current_bucket=energy_report_period(family),
                    cached_rows=light_building_status.get(family, {}),
                    active_downloads=active_downloads,
                ) for family in ENERGY_REPORT_LABELS},
                FAMILY_HANDOVER_CAPACITY_REPORT: families.get(FAMILY_HANDOVER_CAPACITY_REPORT, {}),
                FAMILY_MONTHLY_REPORT: families.get(FAMILY_MONTHLY_REPORT, {}),
                FAMILY_TOP5_MONTHLY_REPORT: families.get(FAMILY_TOP5_MONTHLY_REPORT, {}),
                FAMILY_BRANCH_POWER: families.get(FAMILY_BRANCH_POWER, {}),
                FAMILY_BRANCH_CURRENT: families.get(FAMILY_BRANCH_CURRENT, {}),
                FAMILY_BRANCH_SWITCH: families.get(FAMILY_BRANCH_SWITCH, {}),
                FAMILY_BUILDING_FULL_CABINET_POWER: families.get(FAMILY_BUILDING_FULL_CABINET_POWER, {}),
                FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY: families.get(
                    FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY,
                    {},
                ),
                FAMILY_CHILLER_MODE_SWITCH: families.get(FAMILY_CHILLER_MODE_SWITCH, {}),
                FAMILY_ALARM_EVENT: families.get(FAMILY_ALARM_EVENT, {}),
            }
            snapshot["overview"] = present_internal_source_cache_overview(snapshot)
            snapshot["current_hour_refresh_overview"] = present_current_hour_refresh_overview(current_hour_refresh)
            return snapshot
        return self._get_external_full_snapshot_cached()

    def _get_source_cache_entry(
        self,
        *,
        source_family: str,
        building: str,
        bucket_kind: str,
        bucket_key: str,
        status: str,
    ) -> Dict[str, Any] | None:
        if self.store is None:
            return None
        for family_name in self._source_family_candidates(source_family):
            rows = self.store.list_source_cache_entries(
                source_family=family_name,
                building=building,
                bucket_kind=bucket_kind,
                bucket_key=bucket_key,
                status=status,
                limit=1,
            )
            if rows:
                return rows[0]
        return None

    def _build_building_cache_status(self, *, source_family: str, building: str, bucket_key: str) -> Dict[str, Any]:
        pause_info = (
            self.download_browser_pool.get_building_pause_info(building)
            if self._uses_browser_pool(source_family)
            and self.download_browser_pool is not None and hasattr(self.download_browser_pool, "get_building_pause_info")
            else {}
        )
        active_key = (self._normalize_source_family(source_family), building, "latest", bucket_key)
        with self._lock:
            active_started_at = self._active_latest_downloads.get(active_key, "")
        if active_started_at:
            return {
                "building": building,
                "bucket_key": bucket_key,
                "status": "downloading",
                "ready": False,
                "downloaded_at": "",
                "last_error": "",
                "relative_path": "",
                "resolved_file_path": "",
                "started_at": active_started_at,
                "blocked": False,
                "blocked_reason": "",
                "next_probe_at": "",
            }
        ready_entry = self._get_source_cache_entry(
            source_family=source_family,
            building=building,
            bucket_kind="latest",
            bucket_key=bucket_key,
            status="ready",
        )
        if ready_entry:
            file_path = self._resolve_entry_file_path(ready_entry)
            if file_path is not None:
                return {
                    "building": building,
                    "bucket_key": bucket_key,
                    "status": "ready",
                    "ready": True,
                    "downloaded_at": str(ready_entry.get("downloaded_at", "") or "").strip(),
                    "last_error": "",
                    "relative_path": str(ready_entry.get("relative_path", "") or "").strip(),
                    "resolved_file_path": str(file_path),
                    "blocked": False,
                    "blocked_reason": "",
                    "next_probe_at": "",
                }
        consumed_entry = self._get_source_cache_entry(
            source_family=source_family,
            building=building,
            bucket_kind="latest",
            bucket_key=bucket_key,
            status="consumed",
        )
        if consumed_entry:
            metadata = consumed_entry.get("metadata", {}) if isinstance(consumed_entry.get("metadata", {}), dict) else {}
            return {
                "building": building,
                "bucket_key": bucket_key,
                "status": "consumed",
                "ready": False,
                "downloaded_at": str(metadata.get("consumed_at", "") or consumed_entry.get("downloaded_at", "") or "").strip(),
                "last_error": "",
                "relative_path": str(consumed_entry.get("relative_path", "") or "").strip(),
                "resolved_file_path": "",
                "blocked": False,
                "blocked_reason": "",
                "next_probe_at": "",
            }
        if bool(pause_info.get("suspended", False)):
            blocked_reason = str(pause_info.get("suspend_reason", "") or pause_info.get("pending_issue_summary", "") or "").strip()
            return {
                "building": building,
                "bucket_key": bucket_key,
                "status": "waiting",
                "ready": False,
                "downloaded_at": "",
                "last_error": blocked_reason,
                "relative_path": "",
                "resolved_file_path": "",
                "blocked": True,
                "blocked_reason": blocked_reason,
                "next_probe_at": str(pause_info.get("next_probe_at", "") or "").strip(),
            }
        failed_entry = self._get_source_cache_entry(
            source_family=source_family,
            building=building,
            bucket_kind="latest",
            bucket_key=bucket_key,
            status="failed",
        )
        if failed_entry:
            metadata = failed_entry.get("metadata", {}) if isinstance(failed_entry.get("metadata", {}), dict) else {}
            failed_file_path = self._resolve_relative_path_under_shared_root(
                str(failed_entry.get("relative_path", "") or "").strip()
            )
            return {
                "building": building,
                "bucket_key": bucket_key,
                "status": "failed",
                "ready": False,
                "downloaded_at": str(failed_entry.get("downloaded_at", "") or "").strip(),
                "last_error": str(metadata.get("error", "") or "").strip(),
                "relative_path": str(failed_entry.get("relative_path", "") or "").strip(),
                "resolved_file_path": str(failed_file_path) if failed_file_path is not None else "",
                "blocked": False,
                "blocked_reason": "",
                "next_probe_at": "",
            }
        return {
            "building": building,
            "bucket_key": bucket_key,
            "status": "waiting",
            "ready": False,
            "downloaded_at": "",
            "last_error": "",
            "relative_path": "",
            "resolved_file_path": "",
            "blocked": False,
            "blocked_reason": "",
            "next_probe_at": "",
        }

    def _build_family_health_snapshot(
        self,
        *,
        source_family: str,
        current_bucket: str,
        include_latest_selection: bool,
    ) -> Dict[str, Any]:
        buildings = self._family_buildings(source_family)
        building_rows = [
            self._build_building_cache_status(
                source_family=source_family,
                building=building,
                bucket_key=current_bucket,
            )
            for building in buildings
        ]
        ready_count = sum(1 for item in building_rows if bool(item.get("ready")))
        failed_buildings = [
            str(item.get("building", "") or "").strip()
            for item in building_rows
            if str(item.get("status", "") or "").strip().lower() == "failed"
        ]
        blocked_buildings = [
            str(item.get("building", "") or "").strip()
            for item in building_rows
            if bool(item.get("blocked", False))
        ]
        last_success_candidates = [
            str(item.get("downloaded_at", "") or "").strip()
            for item in building_rows
            if str(item.get("downloaded_at", "") or "").strip()
        ]
        last_success_at = max(last_success_candidates) if last_success_candidates else ""
        latest_selection = (
            self.get_latest_ready_selection(
                source_family=source_family,
                buildings=buildings,
            )
            if include_latest_selection and self._normalize_source_family(source_family) != FAMILY_ALARM_EVENT
            else {}
        )
        raw_family = {
            "ready_count": ready_count,
            "failed_buildings": failed_buildings,
            "blocked_buildings": blocked_buildings,
            "last_success_at": last_success_at,
            "current_bucket": current_bucket,
            "buildings": building_rows,
            "latest_selection": latest_selection,
        }
        presented_live = present_source_cache_family(
            raw_family,
            title=FAMILY_LABELS.get(self._normalize_source_family(source_family), ""),
            fallback_bucket=current_bucket,
            bucket_scope_text="当前桶",
        )
        if latest_selection:
            presented_live["latest_selection"] = present_latest_selection_overview(
                latest_selection,
                key=self._normalize_source_family(source_family),
                title=FAMILY_LABELS.get(self._normalize_source_family(source_family), ""),
            )
            presented_live["display_overview"] = present_external_source_cache_family(
                key=self._normalize_source_family(source_family),
                title=FAMILY_LABELS.get(self._normalize_source_family(source_family), ""),
                live_payload=presented_live,
                latest_payload=presented_live["latest_selection"],
            )
        else:
            presented_live["display_overview"] = present_source_cache_family(
                raw_family,
                title=FAMILY_LABELS.get(self._normalize_source_family(source_family), ""),
                fallback_bucket=current_bucket,
                bucket_scope_text="当前桶",
            )
        return presented_live

    def _ensure_dirs(self) -> None:
        if self.shared_root is None or self._tmp_root is None:
            raise RuntimeError("共享缓存根目录未配置")
        for label in INSPECTION_FAMILY_LABELS.values():
            (self.shared_root / label).mkdir(parents=True, exist_ok=True)
        if self._handover_cache_root is not None:
            self._handover_cache_root.mkdir(parents=True, exist_ok=True)
        if self._handover_capacity_cache_root is not None:
            self._handover_capacity_cache_root.mkdir(parents=True, exist_ok=True)
        if self._monthly_cache_root is not None:
            self._monthly_cache_root.mkdir(parents=True, exist_ok=True)
        if self._top5_monthly_cache_root is not None:
            self._top5_monthly_cache_root.mkdir(parents=True, exist_ok=True)
        if self._alarm_cache_root is not None:
            self._alarm_cache_root.mkdir(parents=True, exist_ok=True)
        if self._branch_power_cache_root is not None:
            self._branch_power_cache_root.mkdir(parents=True, exist_ok=True)
        if self._branch_current_cache_root is not None:
            self._branch_current_cache_root.mkdir(parents=True, exist_ok=True)
        if self._branch_switch_cache_root is not None:
            self._branch_switch_cache_root.mkdir(parents=True, exist_ok=True)
        if self._building_full_cabinet_power_cache_root is not None:
            self._building_full_cabinet_power_cache_root.mkdir(parents=True, exist_ok=True)
        if self._air_conditioner_temperature_humidity_cache_root is not None:
            self._air_conditioner_temperature_humidity_cache_root.mkdir(parents=True, exist_ok=True)
        if self._chiller_mode_switch_cache_root is not None:
            self._chiller_mode_switch_cache_root.mkdir(parents=True, exist_ok=True)
        self._tmp_root.mkdir(parents=True, exist_ok=True)

    def ensure_required_directories(self) -> Dict[str, str]:
        self._ensure_dirs()
        return self.get_required_directory_paths()

    def get_required_directory_paths(self) -> Dict[str, str]:
        return {
            **{family: str(self.shared_root / label) if self.shared_root else ""
               for family, label in INSPECTION_FAMILY_LABELS.items()},
            FAMILY_HANDOVER_LOG: str(self._handover_cache_root) if self._handover_cache_root is not None else "",
            FAMILY_HANDOVER_CAPACITY_REPORT: str(self._handover_capacity_cache_root) if self._handover_capacity_cache_root is not None else "",
            FAMILY_MONTHLY_REPORT: str(self._monthly_cache_root) if self._monthly_cache_root is not None else "",
            FAMILY_TOP5_MONTHLY_REPORT: str(self._top5_monthly_cache_root) if self._top5_monthly_cache_root is not None else "",
            FAMILY_ALARM_EVENT: str(self._alarm_cache_root) if self._alarm_cache_root is not None else "",
            FAMILY_BRANCH_POWER: str(self._branch_power_cache_root) if self._branch_power_cache_root is not None else "",
            FAMILY_BRANCH_CURRENT: str(self._branch_current_cache_root) if self._branch_current_cache_root is not None else "",
            FAMILY_BRANCH_SWITCH: str(self._branch_switch_cache_root) if self._branch_switch_cache_root is not None else "",
            FAMILY_BUILDING_FULL_CABINET_POWER: (
                str(self._building_full_cabinet_power_cache_root)
                if self._building_full_cabinet_power_cache_root is not None
                else ""
            ),
            FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY: (
                str(self._air_conditioner_temperature_humidity_cache_root)
                if self._air_conditioner_temperature_humidity_cache_root is not None
                else ""
            ),
            FAMILY_CHILLER_MODE_SWITCH: str(self._chiller_mode_switch_cache_root) if self._chiller_mode_switch_cache_root is not None else "",
            "tmp_source_cache": str(self._tmp_root) if self._tmp_root is not None else "",
        }

    def _hash_file(self, path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                if not chunk:
                    break
                digest.update(chunk)
        return digest.hexdigest()

    def _validate_handover_source_file(self, path: Path) -> None:
        if path.suffix.lower() == ".json":
            from app.shared.utils.report_source_json import load_report_source_json

            payload = load_report_source_json(path, expected_family=FAMILY_HANDOVER_LOG)
            rows = payload["sheets"][0]["rows"][3:]
            if not any(len(row) > 4 and str(row[3] or "").strip() and row[4] is not None and str(row[4]).strip() for row in rows):
                raise ValueError(f"交接班源数据缺少有效测点值: {path}")
            return
        validate_excel_workbook_file(path)
        cfg = load_handover_config(self.runtime_config)
        parsing_cfg = cfg.get("parsing", {}) if isinstance(cfg.get("parsing", {}), dict) else {}
        normalize_cfg = cfg.get("normalize", {}) if isinstance(cfg.get("normalize", {}), dict) else {}
        rows = load_rows(
            str(path),
            parsing_cfg=copy.deepcopy(parsing_cfg),
            normalize_cfg=copy.deepcopy(normalize_cfg),
        )
        if not rows:
            raise ValueError(f"交接班源文件无有效数据行: {path}")
        has_e_value = any(
            row.e_raw is not None and (not isinstance(row.e_raw, str) or str(row.e_raw).strip() != "")
            for row in rows
        )
        if not has_e_value:
            raise ValueError(f"交接班源文件E列无有效数据: {path}")

    def _validate_cached_source_file(self, *, source_family: str, path: Path) -> None:
        normalized_family = self._normalize_source_family(source_family)
        suffix = str(path.suffix or "").strip().lower()
        if suffix == ".json":
            if normalized_family in REPORT_JSON_FAMILIES:
                validate_report_source_json(path, expected_family=normalized_family)
                return
            payload = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(payload, dict):
                raise ValueError("告警 JSON 文件顶层必须是对象")
            if not isinstance(payload.get("rows"), list):
                raise ValueError("告警 JSON 文件缺少 rows 数组")
            return
        if normalized_family == FAMILY_HANDOVER_LOG:
            self._validate_handover_source_file(path)
            return
        validate_excel_workbook_file(path)

    def _cache_file(self, *, source_family: str, source_path: Path, target_path: Path) -> Dict[str, Any]:
        target_path.parent.mkdir(parents=True, exist_ok=True)
        atomic_copy_file(
            source_path,
            target_path,
            validator=lambda candidate: self._validate_cached_source_file(
                source_family=source_family,
                path=candidate,
            ),
            temp_suffix=".downloading",
            allow_overwrite_fallback=False,
        )
        self._log_source_cache_event(f"共享文件校验成功: target={target_path}")
        return {
            "file_hash": self._hash_file(target_path),
            "size_bytes": int(target_path.stat().st_size),
            "target_path": target_path,
            "relative_path": target_path.relative_to(self.shared_root).as_posix() if self.shared_root else target_path.name,
        }

    def _cache_file_compat(self, *, source_family: str, source_path: Path, target_path: Path) -> Dict[str, Any]:
        try:
            return self._cache_file(
                source_family=source_family,
                source_path=source_path,
                target_path=target_path,
            )
        except TypeError as exc:
            if "source_family" not in str(exc):
                raise
            return self._cache_file(
                source_path=source_path,
                target_path=target_path,
            )

    def _family_root(self, source_family: str) -> Path:
        normalized_family = self._normalize_source_family(source_family)
        if (normalized_family in INSPECTION_REPORT_TEMPLATES or normalized_family in ENERGY_REPORT_LABELS) and self.shared_root is not None:
            return self.shared_root / FAMILY_LABELS[normalized_family]
        if normalized_family == FAMILY_HANDOVER_LOG and self._handover_cache_root is not None:
            return self._handover_cache_root
        if normalized_family == FAMILY_HANDOVER_CAPACITY_REPORT and self._handover_capacity_cache_root is not None:
            return self._handover_capacity_cache_root
        if normalized_family == FAMILY_MONTHLY_REPORT and self._monthly_cache_root is not None:
            return self._monthly_cache_root
        if normalized_family == FAMILY_TOP5_MONTHLY_REPORT and self._top5_monthly_cache_root is not None:
            return self._top5_monthly_cache_root
        if normalized_family == FAMILY_ALARM_EVENT and self._alarm_cache_root is not None:
            return self._alarm_cache_root
        if normalized_family == FAMILY_BRANCH_POWER and self._branch_power_cache_root is not None:
            return self._branch_power_cache_root
        if normalized_family == FAMILY_BRANCH_CURRENT and self._branch_current_cache_root is not None:
            return self._branch_current_cache_root
        if normalized_family == FAMILY_BRANCH_SWITCH and self._branch_switch_cache_root is not None:
            return self._branch_switch_cache_root
        if (
            normalized_family == FAMILY_BUILDING_FULL_CABINET_POWER
            and self._building_full_cabinet_power_cache_root is not None
        ):
            return self._building_full_cabinet_power_cache_root
        if (
            normalized_family == FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY
            and self._air_conditioner_temperature_humidity_cache_root is not None
        ):
            return self._air_conditioner_temperature_humidity_cache_root
        if normalized_family == FAMILY_CHILLER_MODE_SWITCH and self._chiller_mode_switch_cache_root is not None:
            return self._chiller_mode_switch_cache_root
        raise RuntimeError("共享缓存根目录未配置")

    def _month_segment(self, value: str) -> str:
        digits = "".join(ch for ch in str(value or "").strip() if ch.isdigit())
        if len(digits) >= 6:
            return digits[:6]
        now = datetime.now()
        return now.strftime("%Y%m")

    def _bucket_path_segment(self, bucket_key: str, *, bucket_kind: str = "latest") -> str:
        text = str(bucket_key or "").strip()
        if bucket_kind == "manual":
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H%M%S", "%Y%m%d%H%M%S"):
                try:
                    parsed = datetime.strptime(text, fmt)
                    return parsed.strftime("%Y%m%d--%H%M%S--manual")
                except ValueError:
                    continue
        bucket_dt = _parse_hour_bucket(text)
        if bucket_dt is not None:
            return bucket_dt.strftime("%Y%m%d--%H")
        digits = "".join(ch for ch in text if ch.isdigit())
        if bucket_kind == "manual" and len(digits) >= 14:
            try:
                parsed = datetime.strptime(digits[:14], "%Y%m%d%H%M%S")
                return parsed.strftime("%Y%m%d--%H%M%S--manual")
            except ValueError:
                pass
        if bucket_kind == "latest" and len(digits) >= 10:
            return f"{digits[:8]}--{digits[8:10]}"
        safe = "".join(ch for ch in text if ch.isalnum() or ch in {"-", "_"})
        if safe:
            return safe
        return "manual" if bucket_kind == "manual" else "current"

    def _file_suffix(self, source_path: Path) -> str:
        suffix = str(source_path.suffix or "").strip()
        return suffix if suffix else ".xlsx"

    def _get_monthly_download_module(self):
        with self._monthly_download_module_lock:
            if self._monthly_download_module is None:
                self._monthly_download_module = load_download_module()
            return self._monthly_download_module

    @staticmethod
    def _normalize_single_fill_result(result: Any) -> Dict[str, Any] | None:
        if isinstance(result, dict):
            return result
        if isinstance(result, list):
            for item in result:
                if isinstance(item, dict):
                    return item
        return None

    def _failed_marker_relative_path(
        self,
        *,
        source_family: str,
        bucket_kind: str,
        bucket_key: str,
        building: str,
    ) -> str:
        family_segment = self._family_dir_name(source_family) or "unknown"
        bucket_kind_segment = "".join(ch for ch in str(bucket_kind or "").strip().lower() if ch.isalnum() or ch in {"_", "-"}) or "bucket"
        bucket_key_segment = "".join(ch for ch in str(bucket_key or "").strip() if ch.isalnum() or ch in {"_", "-"}) or "current"
        building_segment = "".join(ch for ch in str(building or "").strip() if ch.isalnum() or ch in {"_", "-"}) or "building"
        return f"source_cache/_failed/{family_segment}/{bucket_kind_segment}/{bucket_key_segment}/{building_segment}.failed"

    def _latest_folder_name(self, bucket_key: str) -> str:
        digits = "".join(ch for ch in str(bucket_key or "").strip() if ch.isdigit())
        if len(digits) >= 10:
            return f"{digits[:8]}--{digits[8:10]}"
        return datetime.now().strftime("%Y%m%d--%H")

    def _handover_shift_text(self, duty_shift: str) -> str:
        shift = str(duty_shift or "").strip().lower()
        if shift == "day":
            return "白班"
        if shift == "night":
            return "夜班"
        return "交接班"

    def _source_target_path(
        self,
        *,
        source_family: str,
        building: str,
        bucket_kind: str,
        bucket_key: str,
        duty_date: str,
        duty_shift: str,
        source_path: Path,
    ) -> Path:
        info = build_source_artifact_path(
            source_family=self._normalize_source_family(source_family),
            building=building,
            suffix=self._file_suffix(source_path),
            bucket_kind=bucket_kind,
            bucket_key=bucket_key,
            duty_date=duty_date,
            duty_shift=duty_shift,
        )
        base_root = self.shared_root
        if base_root is None:
            base_root = self._family_root(source_family).parent
        return base_root / info.relative_path

    def current_alarm_bucket(self, when: datetime | None = None) -> str:
        return daily_scheduled_bucket_for_time(when)

    def _auto_alarm_bucket(self, when: datetime | None = None) -> str:
        return self.current_alarm_bucket(when)

    def _alarm_temp_root(self, *, bucket_key: str, building: str, bucket_kind: str = "latest") -> Path:
        if self._tmp_root is None:
            raise RuntimeError("共享缓存临时目录未配置")
        normalized_kind = str(bucket_kind or "").strip().lower() or "latest"
        bucket_segment = self._bucket_path_segment(bucket_key, bucket_kind=normalized_kind)
        return self._tmp_root / "alarm_event_latest" / bucket_segment / building

    def _alarm_handover_window_temp_root(self, *, duty_date: str, duty_shift: str, building: str) -> Path:
        if self._tmp_root is None:
            raise RuntimeError("共享缓存临时目录未配置")
        date_segment = "".join(ch for ch in str(duty_date or "").strip() if ch.isdigit())[:8] or datetime.now().strftime("%Y%m%d")
        shift_segment = "".join(ch for ch in str(duty_shift or "").strip().lower() if ch.isalnum()) or "shift"
        building_segment = "".join(ch for ch in str(building or "").strip() if ch.isalnum() or ch in {"_", "-"}) or "building"
        return self._tmp_root / "alarm_event_handover_window" / f"{date_segment}_{shift_segment}" / building_segment

    def _chiller_mode_switch_temp_root(self, *, bucket_key: str, building: str) -> Path:
        if self._tmp_root is None:
            raise RuntimeError("共享缓存临时目录未配置")
        bucket_segment = re.sub(r"[^\d]+", "", str(bucket_key or "").strip())[:12] or datetime.now().strftime("%Y%m%d%H%M")
        return self._tmp_root / "chiller_mode_switch_latest" / bucket_segment / building

    def _is_alarm_scheduled_bucket_key(self, bucket_key: str) -> bool:
        bucket_dt = _parse_hour_bucket(bucket_key)
        return bool(bucket_dt)

    def _alarm_manual_bucket(self, when: datetime | None = None) -> str:
        return self.current_alarm_bucket(when)

    def _ensure_internal_source_writer(self, action: str) -> None:
        if self.role_mode != "internal":
            raise RuntimeError(f"{action}仅允许内网端执行，外网端只读取已登记索引")

    def _handover_excel_window(self, bucket_kind, bucket_key, duty_date, duty_shift):
        if bucket_kind == "latest":
            start = datetime.strptime(bucket_key, "%Y-%m-%d %H")
            return start, start + timedelta(hours=1)
        day = datetime.strptime(duty_date, "%Y-%m-%d").date()
        day_start, night_start = self._handover_shift_boundaries()
        if duty_shift == "day":
            return datetime.combine(day, day_start), datetime.combine(day, night_start)
        if duty_shift == "night":
            return datetime.combine(day, night_start), datetime.combine(day + timedelta(days=1), day_start)
        raise ValueError("手工交接班源文件缺少可验证的班次")

    def validate_handover_recovered_window(self, doc, bucket_kind, bucket_key, duty_date, duty_shift):
        start, end = self._handover_excel_window(bucket_kind, bucket_key, duty_date, duty_shift)
        samples = handover_sample_times(doc["sheets"][0]["rows"][1])
        if not start <= samples[-1] < end or samples[0] < start - timedelta(minutes=30):
            raise ValueError(f"表内采样时间不属于目标时间桶：{doc['query_end']}，目标={bucket_key}/{duty_shift}")

    def recover_handover_excel(self, *, source_family, building, bucket_kind, bucket_key, duty_date="", duty_shift=""):
        if source_family not in HANDOVER_FAMILIES or building not in _DEFAULT_BUILDINGS or self.shared_root is None:
            return None
        if bucket_kind == "latest":
            ctx = self._infer_handover_duty_context_from_bucket_key(bucket_key)
            duty_date, duty_shift = ctx["duty_date"], ctx["duty_shift"]
        if not duty_date or duty_shift not in {"day", "night"}:
            return None
        start, end = self._handover_excel_window(bucket_kind, bucket_key, duty_date, duty_shift)
        contexts = [(bucket_kind, bucket_key, duty_shift)]
        if bucket_kind == "date":
            hour = min(end - timedelta(seconds=1), _now_dt()).replace(minute=0, second=0, microsecond=0)
            while hour >= start.replace(minute=0, second=0, microsecond=0):
                contexts.append(("latest", hour.strftime("%Y-%m-%d %H"), duty_shift))
                hour -= timedelta(hours=1)
        elif bucket_kind == "latest":
            contexts.append(("date", duty_date, duty_shift))
        contexts.append(("date", duty_date, ""))
        for kind, key, path_shift in contexts:
            path = self._source_target_path(source_family=source_family, building=building, bucket_kind=kind,
                                            bucket_key=key, duty_date=duty_date, duty_shift=path_shift,
                                            source_path=Path("manual.xlsx"))
            if not path.is_file():
                candidates = list(path.parent.glob("数据查询实时报表*.xlsx"))
                if len(candidates) != 1:
                    continue
                path = candidates[0]
            if not path.resolve().is_relative_to(self.shared_root.resolve()):
                continue
            try:
                return self._store_entry(source_family=source_family, building=building, bucket_kind=bucket_kind,
                                         bucket_key=bucket_key, duty_date=duty_date, duty_shift=duty_shift,
                                         source_path=path, status="ready", metadata={"recovered_from_existing_file": True})
            except Exception as exc:
                self._emit(f"[交接班源文件] 跳过不可用的手工 Excel：{path.name}，原因={exc}")
        return None

    def _store_entry(self, *, source_family: str, building: str, bucket_kind: str, bucket_key: str, duty_date: str, duty_shift: str, source_path: Path, status: str, metadata: Dict[str, Any] | None = None) -> Dict[str, Any]:
        if self.store is None:
            raise RuntimeError("共享缓存存储未初始化")
        normalized_family = self._normalize_source_family(source_family)
        if normalized_family in HANDOVER_FAMILIES and source_path.suffix.lower() == ".xlsx":
            with TemporaryDirectory(prefix="handover_excel_") as tmp:
                # Validate and publish the same snapshot even if a user replaces the file.
                snapshot = Path(tmp) / "source.xlsx"
                before = source_path.stat()
                shutil.copyfile(source_path, snapshot)
                after = source_path.stat()
                if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
                    raise ValueError("Excel 正在写入，暂不登记")
                doc = handover_excel_payload(snapshot, family=normalized_family, building=building, business_date=duty_date)
                self.validate_handover_recovered_window(doc, bucket_kind, bucket_key, duty_date, duty_shift)
                json_path = Path(tmp) / "source.json"
                json_path.write_text(json.dumps(doc, ensure_ascii=False, allow_nan=False), encoding="utf-8")
                validate_report_source_json(json_path, expected_family=normalized_family, expected_building=building)
                raw_target = self._source_target_path(source_family=normalized_family, building=building,
                    bucket_kind=bucket_kind, bucket_key=bucket_key, duty_date=duty_date, duty_shift=duty_shift, source_path=snapshot)
                if source_path.resolve() != raw_target.resolve():
                    atomic_copy_file(snapshot, raw_target, allow_overwrite_fallback=False)
                return self._store_entry(source_family=normalized_family, building=building, bucket_kind=bucket_kind,
                    bucket_key=bucket_key, duty_date=duty_date, duty_shift=duty_shift, source_path=json_path,
                    status=status, metadata={**(metadata or {}), "source_format": "xlsx"})
        if normalized_family in REPORT_JSON_FAMILIES and source_path.suffix.lower() == ".json":
            daily_families = {
                FAMILY_MONTHLY_REPORT, FAMILY_BRANCH_POWER, FAMILY_BRANCH_CURRENT,
                FAMILY_BRANCH_SWITCH, FAMILY_BUILDING_FULL_CABINET_POWER,
                FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY,
            }
            doc = load_report_source_json(
                source_path, expected_family=normalized_family, expected_building=building,
                expected_business_date=str(duty_date or "").strip() if normalized_family in daily_families else "",
            )
            if normalized_family in HANDOVER_FAMILIES and (metadata or {}).get("recovered_from_existing_file"):
                self.validate_handover_recovered_window(doc, bucket_kind, bucket_key, duty_date, duty_shift)
            del doc
        target_path = self._source_target_path(
            source_family=normalized_family,
            building=building,
            bucket_kind=bucket_kind,
            bucket_key=bucket_key,
            duty_date=duty_date,
            duty_shift=duty_shift,
            source_path=source_path,
        )
        entry_metadata = dict(metadata or {})
        entry_metadata.setdefault("naming_version", 2)
        entry_metadata.setdefault("canonical", True)
        entry_metadata.setdefault("alias_only", False)
        target_relative_path = (
            target_path.relative_to(self.shared_root).as_posix()
            if self.shared_root is not None
            else target_path.name
        )
        entry_metadata.setdefault("canonical_relative_path", target_relative_path)
        self._log_source_cache_event(
            f"开始刷新共享文件: family={normalized_family}, building={building}, "
            f"bucket={bucket_kind}/{bucket_key}, target={target_relative_path}"
        )
        refreshing_metadata = dict(entry_metadata)
        refreshing_metadata["refreshing_at"] = _now_text()
        self.store.upsert_source_cache_entry(
            source_family=normalized_family,
            building=building,
            bucket_kind=bucket_kind,
            bucket_key=bucket_key,
            duty_date=duty_date,
            duty_shift=duty_shift,
            downloaded_at=_now_text(),
            relative_path=target_relative_path,
            status="refreshing",
            file_hash="",
            size_bytes=0,
            metadata=refreshing_metadata,
        )
        self._log_source_cache_event(
            f"条目已进入 refreshing: family={normalized_family}, building={building}, "
            f"bucket={bucket_kind}/{bucket_key}, target={target_relative_path}"
        )
        cached = self._cache_file_compat(
            source_family=normalized_family,
            source_path=source_path,
            target_path=target_path,
        )
        downloaded_at = _now_text()
        self.store.upsert_source_cache_entry(
            source_family=normalized_family,
            building=building,
            bucket_kind=bucket_kind,
            bucket_key=bucket_key,
            duty_date=duty_date,
            duty_shift=duty_shift,
            downloaded_at=downloaded_at,
            relative_path=str(cached["relative_path"]),
            status=status,
            file_hash=str(cached["file_hash"]),
            size_bytes=int(cached["size_bytes"]),
            metadata=entry_metadata,
        )
        if normalized_family == FAMILY_ALARM_EVENT:
            try:
                if source_path.exists() and source_path.resolve() != target_path.resolve():
                    source_path.unlink(missing_ok=True)
            except Exception:  # noqa: BLE001
                pass
        self._mark_external_full_snapshot_dirty()
        self._log_source_cache_event(
            f"条目已切回 {str(status or '').strip().lower() or 'ready'}: "
            f"family={normalized_family}, building={building}, bucket={bucket_kind}/{bucket_key}, "
            f"target={target_relative_path}"
        )
        if bucket_kind in {"latest", "daily"}:
            with self._lock:
                self._ensure_light_family_cache_unlocked(
                    source_family=normalized_family,
                    bucket_key=bucket_key,
                    buildings=[building],
                )
                self._set_light_building_status_unlocked(
                    source_family=normalized_family,
                    building=building,
                    bucket_key=bucket_key,
                    payload={
                        "status": str(status or "").strip().lower() or "ready",
                        "ready": str(status or "").strip().lower() == "ready",
                        "downloaded_at": downloaded_at,
                        "last_error": "",
                        "relative_path": str(cached["relative_path"]),
                        "resolved_file_path": str(target_path) if str(status or "").strip().lower() == "ready" else "",
                        "started_at": "",
                        "blocked": False,
                        "blocked_reason": "",
                        "next_probe_at": "",
                    },
                )
        return {
            "building": building,
            "bucket_kind": bucket_kind,
            "bucket_key": bucket_key,
            "duty_date": duty_date,
            "duty_shift": duty_shift,
            "source_family": normalized_family,
            "relative_path": str(cached["relative_path"]),
            "file_path": str(target_path),
            "downloaded_at": downloaded_at,
            "file_hash": str(cached["file_hash"]),
            "size_bytes": int(cached["size_bytes"]),
            "metadata": entry_metadata,
        }

    def _store_existing_canonical_entry_if_ready(
        self,
        *,
        source_family: str,
        building: str,
        bucket_kind: str,
        bucket_key: str,
        duty_date: str,
        duty_shift: str = "",
        suffix: str = ".xlsx",
        metadata: Dict[str, Any] | None = None,
        emit_log: Callable[[str], None] | None = None,
    ) -> Dict[str, Any] | None:
        if self.store is None:
            raise RuntimeError("共享缓存存储未初始化")
        normalized_family = self._normalize_source_family(source_family)
        normalized_suffix = str(suffix or ".xlsx").strip()
        if normalized_family in REPORT_JSON_FAMILIES and normalized_suffix.lower() == ".xlsx":
            normalized_suffix = ".json"
        if not normalized_suffix.startswith("."):
            normalized_suffix = "." + normalized_suffix
        target_path = self._source_target_path(
            source_family=normalized_family,
            building=building,
            bucket_kind=bucket_kind,
            bucket_key=bucket_key,
            duty_date=duty_date,
            duty_shift=duty_shift,
            source_path=Path(f"existing{normalized_suffix}"),
        )
        try:
            if not target_path.is_file():
                return None
            self._validate_cached_source_file(source_family=normalized_family, path=target_path)
            size_bytes = int(target_path.stat().st_size)
            file_hash = self._hash_file(target_path)
        except Exception as exc:  # noqa: BLE001
            if emit_log:
                emit_log(
                    f"[{FAMILY_LABELS.get(normalized_family, normalized_family)}整日源文件补采] "
                    f"已存在文件校验失败，将重新下载 building={building}, bucket={bucket_key}, "
                    f"file={target_path}, error={exc}"
                )
            return None

        downloaded_at = _now_text()
        entry_metadata = dict(metadata or {})
        entry_metadata.setdefault("naming_version", 2)
        entry_metadata.setdefault("canonical", True)
        entry_metadata.setdefault("alias_only", False)
        try:
            relative_path = target_path.relative_to(self.shared_root).as_posix() if self.shared_root else target_path.name
        except Exception:  # noqa: BLE001
            relative_path = str(target_path)
        entry_metadata.setdefault("canonical_relative_path", relative_path)
        entry_metadata.setdefault("reused_existing_file", True)
        entry_metadata.setdefault("reused_existing_at", downloaded_at)
        self.store.upsert_source_cache_entry(
            source_family=normalized_family,
            building=building,
            bucket_kind=bucket_kind,
            bucket_key=bucket_key,
            duty_date=duty_date,
            duty_shift=duty_shift,
            downloaded_at=downloaded_at,
            relative_path=relative_path,
            status="ready",
            file_hash=file_hash,
            size_bytes=size_bytes,
            metadata=entry_metadata,
        )
        self._mark_external_full_snapshot_dirty()
        if bucket_kind in {"latest", "daily"}:
            with self._lock:
                self._ensure_light_family_cache_unlocked(
                    source_family=normalized_family,
                    bucket_key=bucket_key,
                    buildings=[building],
                )
                self._set_light_building_status_unlocked(
                    source_family=normalized_family,
                    building=building,
                    bucket_key=bucket_key,
                    payload={
                        "status": "ready",
                        "ready": True,
                        "downloaded_at": downloaded_at,
                        "last_error": "",
                        "relative_path": relative_path,
                        "resolved_file_path": str(target_path),
                        "started_at": "",
                        "blocked": False,
                        "blocked_reason": "",
                        "next_probe_at": "",
                    },
                )
        if emit_log:
            emit_log(
                f"[{FAMILY_LABELS.get(normalized_family, normalized_family)}整日源文件补采] "
                f"已存在，跳过下载并补登记索引 building={building}, bucket={bucket_key}, file={relative_path}"
            )
        return {
            "building": building,
            "bucket_kind": bucket_kind,
            "bucket_key": bucket_key,
            "duty_date": duty_date,
            "duty_shift": duty_shift,
            "source_family": normalized_family,
            "relative_path": relative_path,
            "file_path": str(target_path),
            "downloaded_at": downloaded_at,
            "file_hash": file_hash,
            "size_bytes": size_bytes,
            "metadata": entry_metadata,
        }

    def store_existing_source_file(
        self,
        *,
        source_family: str,
        building: str,
        bucket_kind: str,
        bucket_key: str,
        duty_date: str = "",
        duty_shift: str = "",
        source_path: str | Path,
        metadata: Dict[str, Any] | None = None,
    ) -> Dict[str, Any]:
        self._ensure_internal_source_writer("共享源文件登记")
        path = Path(str(source_path or "").strip())
        if not path.exists() or not path.is_file():
            raise FileNotFoundError(f"共享源文件登记失败，源文件不存在: {path}")
        return self._store_entry(
            source_family=source_family,
            building=str(building or "").strip(),
            bucket_kind=str(bucket_kind or "").strip().lower(),
            bucket_key=str(bucket_key or "").strip(),
            duty_date=str(duty_date or "").strip(),
            duty_shift=str(duty_shift or "").strip().lower(),
            source_path=path,
            status="ready",
            metadata=metadata,
        )

    def _store_alias_entry(
        self,
        *,
        source_family: str,
        building: str,
        bucket_kind: str,
        bucket_key: str,
        duty_date: str,
        duty_shift: str,
        origin_entry: Dict[str, Any],
        metadata: Dict[str, Any] | None = None,
    ) -> Dict[str, Any]:
        self._ensure_internal_source_writer("源文件索引别名登记")
        if self.store is None:
            raise RuntimeError("共享缓存存储未初始化")
        normalized_family = self._normalize_source_family(source_family)
        file_path = self._resolve_entry_file_path(origin_entry)
        if file_path is None:
            raise RuntimeError("源文件索引别名指向的 canonical 文件不可用")
        origin_metadata = origin_entry.get("metadata", {}) if isinstance(origin_entry.get("metadata", {}), dict) else {}
        canonical_relative_path = str(origin_metadata.get("canonical_relative_path", "") or "").replace("\\", "/").strip()
        if not canonical_relative_path:
            canonical_relative_path = str(origin_entry.get("relative_path", "") or "").replace("\\", "/").strip()
        if not canonical_relative_path:
            canonical_relative_path = file_path.relative_to(self.shared_root).as_posix() if self.shared_root is not None else str(file_path)
        alias_metadata = dict(origin_metadata)
        alias_metadata.update(metadata or {})
        alias_metadata["canonical"] = False
        alias_metadata["alias_only"] = True
        alias_metadata["origin_entry_id"] = str(origin_entry.get("entry_id", "") or "").strip()
        alias_metadata["canonical_relative_path"] = canonical_relative_path
        alias_metadata.setdefault("naming_version", 2)
        downloaded_at = str(origin_entry.get("downloaded_at", "") or "").strip() or _now_text()
        file_hash = str(origin_entry.get("file_hash", "") or "").strip()
        size_bytes = int(origin_entry.get("size_bytes", 0) or 0)
        if size_bytes <= 0:
            try:
                size_bytes = int(file_path.stat().st_size)
            except OSError:
                size_bytes = 0
        self.store.upsert_source_cache_entry(
            source_family=normalized_family,
            building=building,
            bucket_kind=bucket_kind,
            bucket_key=bucket_key,
            duty_date=duty_date,
            duty_shift=duty_shift,
            downloaded_at=downloaded_at,
            relative_path=canonical_relative_path,
            status="ready",
            file_hash=file_hash,
            size_bytes=size_bytes,
            metadata=alias_metadata,
        )
        self._mark_external_full_snapshot_dirty()
        alias_entry_id = "|".join(
            [
                normalized_family,
                str(bucket_kind or "").strip().lower(),
                str(bucket_key or "").strip(),
                str(duty_date or "").strip() or "-",
                str(duty_shift or "").strip().lower() or "-",
                str(building or "").strip(),
            ]
        )
        return {
            "entry_id": alias_entry_id,
            "source_family": normalized_family,
            "building": building,
            "bucket_kind": bucket_kind,
            "bucket_key": bucket_key,
            "duty_date": duty_date,
            "duty_shift": duty_shift,
            "downloaded_at": downloaded_at,
            "relative_path": canonical_relative_path,
            "status": "ready",
            "file_hash": file_hash,
            "size_bytes": size_bytes,
            "file_path": str(file_path),
            "source_file": str(file_path),
            "metadata": alias_metadata,
        }

    def _record_failed_entry(
        self,
        *,
        source_family: str,
        building: str,
        bucket_kind: str,
        bucket_key: str,
        error_text: str,
        duty_date: str = "",
        duty_shift: str = "",
        metadata: Dict[str, Any] | None = None,
    ) -> None:
        if self.store is None:
            return
        if self._normalize_source_family(source_family) in INSPECTION_REPORT_TEMPLATES:
            duty_date = bucket_key[:10]
        payload = dict(metadata or {})
        if error_text:
            payload["error"] = error_text
        marker_relative_path = self._failed_marker_relative_path(
            source_family=source_family,
            bucket_kind=bucket_kind,
            bucket_key=bucket_key,
            building=building,
        )
        self._write_failed_marker_file(
            relative_path=marker_relative_path,
            payload={
                "status": "failed",
                "source_family": self._normalize_source_family(source_family),
                "building": building,
                "bucket_kind": bucket_kind,
                "bucket_key": bucket_key,
                "duty_date": duty_date,
                "duty_shift": duty_shift,
                "created_at": _now_text(),
                "metadata": payload,
            },
        )
        self.store.upsert_source_cache_entry(
            source_family=self._normalize_source_family(source_family),
            building=building,
            bucket_kind=bucket_kind,
            bucket_key=bucket_key,
            duty_date=duty_date,
            duty_shift=duty_shift,
            downloaded_at=_now_text(),
            relative_path=marker_relative_path,
            status="failed",
            file_hash="",
            size_bytes=0,
            metadata=payload,
        )
        self._mark_external_full_snapshot_dirty()
        if bucket_kind == "latest":
            with self._lock:
                self._ensure_light_family_cache_unlocked(
                    source_family=source_family,
                    bucket_key=bucket_key,
                    buildings=[building],
                )
                self._set_light_building_status_unlocked(
                    source_family=source_family,
                    building=building,
                    bucket_key=bucket_key,
                    payload={
                        "status": "failed",
                        "ready": False,
                        "downloaded_at": _now_text(),
                        "last_error": str(payload.get("error", "") or "").strip(),
                        "relative_path": marker_relative_path,
                        "resolved_file_path": "",
                        "started_at": "",
                        "blocked": False,
                        "blocked_reason": "",
                        "next_probe_at": "",
                    },
                )

    def _write_failed_marker_file(self, *, relative_path: str, payload: Dict[str, Any]) -> None:
        marker_path = self._resolve_relative_path_under_shared_root(relative_path)
        if marker_path is None:
            return
        try:
            marker_path.parent.mkdir(parents=True, exist_ok=True)
            atomic_write_text(
                marker_path,
                json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True),
                encoding="utf-8",
            )
        except Exception as exc:  # noqa: BLE001
            self._log_source_cache_event(
                f"失败标记文件写入失败: relative_path={relative_path}, error={exc}"
            )

    def _get_ready_entry(self, *, source_family: str, building: str, bucket_kind: str, bucket_key: str = "", duty_date: str = "", duty_shift: str = "") -> Dict[str, Any] | None:
        if self.store is None:
            return None
        for family_name in self._source_family_candidates(source_family):
            rows = self.store.list_source_cache_entries(
                source_family=family_name,
                building=building,
                bucket_kind=bucket_kind,
                bucket_key=bucket_key,
                duty_date=duty_date,
                duty_shift=duty_shift,
                status="ready",
                limit=1,
            )
            if rows:
                return rows[0]
        return None

    def _resolve_relative_path_under_shared_root(self, relative_path: str) -> Path | None:
        if self.shared_root is None:
            return None
        relative_text = str(relative_path or "").strip()
        if not relative_text:
            return None
        relative_candidate = Path(relative_text)
        if relative_candidate.is_absolute():
            return None
        root = self.shared_root.resolve(strict=False)
        candidate = (root / relative_candidate).resolve(strict=False)
        try:
            candidate.relative_to(root)
        except ValueError:
            return None
        return candidate

    def _resolve_entry_file_path(self, entry: Dict[str, Any] | None, *, allow_previous_inspection_rules: bool = False) -> Path | None:
        if not isinstance(entry, dict):
            return None
        metadata = entry.get("metadata", {}) if isinstance(entry.get("metadata", {}), dict) else {}
        relative_path = str(entry.get("relative_path", "") or "").strip()
        if bool(metadata.get("alias_only", False)):
            canonical_relative_path = str(metadata.get("canonical_relative_path", "") or "").strip()
            if canonical_relative_path:
                relative_path = canonical_relative_path
        file_path = self._resolve_relative_path_under_shared_root(relative_path)
        if file_path is None:
            return None
        normalized_family = self._normalize_source_family(entry.get("source_family", ""))
        if normalized_family in REPORT_JSON_FAMILIES and file_path.suffix.lower() != ".json":
            return None
        if normalized_family in INSPECTION_REPORT_TEMPLATES:
            if file_path.suffix.lower() != ".json" or (
                not allow_previous_inspection_rules and not self._inspection_selection_matches(entry, metadata)
            ):
                return None
        if not _is_accessible_cached_file(file_path):
            status_text = str(entry.get("status", "") or "").strip().lower()
            if self.role_mode == "internal" and status_text == "ready":
                self._repair_entry_to_failed(
                    entry,
                    error_text="共享文件缺失或不可访问",
                    log_reason="ready 条目已修复为 failed",
                )
            return None
        if self.role_mode == "internal" and normalized_family == FAMILY_HANDOVER_LOG:
            try:
                self._validate_handover_source_file(file_path)
            except Exception as exc:  # noqa: BLE001
                status_text = str(entry.get("status", "") or "").strip().lower()
                if status_text == "ready":
                    self._repair_entry_to_failed(
                        entry,
                        error_text=f"交接班共享源文件为空或无有效数据: {exc}",
                        log_reason="ready 交接班条目已修复为 failed",
                    )
                return None
        return file_path

    def _get_latest_ready_entry_any_bucket(self, *, source_family: str, building: str) -> Dict[str, Any] | None:
        if self.store is None:
            return None
        candidates: List[Dict[str, Any]] = []
        for family_name in self._source_family_candidates(source_family):
            rows = self.store.list_source_cache_entries(
                source_family=family_name,
                building=building,
                bucket_kind="latest",
                status="ready",
                limit=200,
            )
            candidates.extend(row for row in rows if isinstance(row, dict))
        for entry in candidates:
            if self._resolve_entry_file_path(entry) is not None:
                return entry
        return None

    def _get_latest_ready_handover_entry_for_date_shift(
        self,
        *,
        building: str,
        duty_date: str,
        duty_shift: str,
    ) -> Dict[str, Any] | None:
        if self.store is None:
            return None

        def _sorted_by_hour(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
            return sorted(
                rows,
                key=lambda row: (
                    _parse_hour_bucket(str(row.get("bucket_key", "") or "").strip()) or datetime.min,
                    str(row.get("downloaded_at", "") or "").strip(),
                    str(row.get("updated_at", "") or "").strip(),
                ),
                reverse=True,
            )

        latest_candidates: List[Dict[str, Any]] = []
        for family_name in self._source_family_candidates(FAMILY_HANDOVER_LOG):
            rows = self.store.list_source_cache_entries(
                source_family=family_name,
                building=building,
                bucket_kind="latest",
                duty_date=duty_date,
                status="ready",
                limit=50,
            )
            latest_candidates.extend(row for row in rows if isinstance(row, dict))
        for entry in _sorted_by_hour(latest_candidates):
            file_path = self._resolve_entry_file_path(entry)
            if file_path is None:
                continue
            effective_context = self._resolve_handover_entry_duty_context(entry)
            if (
                effective_context["duty_date"] == duty_date
                and effective_context["duty_shift"] == duty_shift
            ):
                normalized_entry = dict(entry)
                normalized_entry["duty_date"] = effective_context["duty_date"]
                normalized_entry["duty_shift"] = effective_context["duty_shift"]
                normalized_entry["file_path"] = str(file_path)
                return normalized_entry

        latest_candidates = []
        for family_name in self._source_family_candidates(FAMILY_HANDOVER_LOG):
            rows = self.store.list_source_cache_entries(
                source_family=family_name,
                building=building,
                bucket_kind="latest",
                status="ready",
                limit=100,
            )
            latest_candidates.extend(row for row in rows if isinstance(row, dict))
        for entry in _sorted_by_hour(latest_candidates):
            file_path = self._resolve_entry_file_path(entry)
            if file_path is None:
                continue
            effective_context = self._resolve_handover_entry_duty_context(entry)
            if (
                effective_context["duty_date"] == duty_date
                and effective_context["duty_shift"] == duty_shift
            ):
                normalized_entry = dict(entry)
                normalized_entry["duty_date"] = effective_context["duty_date"]
                normalized_entry["duty_shift"] = effective_context["duty_shift"]
                normalized_entry["file_path"] = str(file_path)
                return normalized_entry

        date_candidates: List[Dict[str, Any]] = []
        for family_name in self._source_family_candidates(FAMILY_HANDOVER_LOG):
            rows = self.store.list_source_cache_entries(
                source_family=family_name,
                building=building,
                duty_date=duty_date,
                duty_shift=duty_shift,
                status="ready",
                limit=20,
            )
            date_candidates.extend(row for row in rows if isinstance(row, dict))
        for entry in date_candidates:
            file_path = self._resolve_entry_file_path(entry)
            if file_path is None:
                continue
            effective_context = self._resolve_handover_entry_duty_context(entry)
            if (
                effective_context["duty_date"] == duty_date
                and effective_context["duty_shift"] == duty_shift
            ):
                normalized_entry = dict(entry)
                normalized_entry["duty_date"] = effective_context["duty_date"]
                normalized_entry["duty_shift"] = effective_context["duty_shift"]
                normalized_entry["file_path"] = str(file_path)
                return normalized_entry
        return None

    def _get_latest_ready_entry_for_date_shift(
        self,
        *,
        source_family: str,
        building: str,
        duty_date: str,
        duty_shift: str,
    ) -> Dict[str, Any] | None:
        normalized_family = self._normalize_source_family(source_family)
        if normalized_family == FAMILY_HANDOVER_LOG:
            return self._get_latest_ready_handover_entry_for_date_shift(
                building=building,
                duty_date=duty_date,
                duty_shift=duty_shift,
            )
        if self.store is None:
            return None

        def _sorted_by_hour(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
            return sorted(
                rows,
                key=lambda row: (
                    _parse_hour_bucket(str(row.get("bucket_key", "") or "").strip()) or datetime.min,
                    str(row.get("downloaded_at", "") or "").strip(),
                    str(row.get("updated_at", "") or "").strip(),
                ),
                reverse=True,
            )

        latest_candidates: List[Dict[str, Any]] = []
        for family_name in self._source_family_candidates(normalized_family):
            rows = self.store.list_source_cache_entries(
                source_family=family_name,
                building=building,
                bucket_kind="latest",
                duty_date=duty_date,
                status="ready",
                limit=50,
            )
            latest_candidates.extend(row for row in rows if isinstance(row, dict))
        for entry in _sorted_by_hour(latest_candidates):
            file_path = self._resolve_entry_file_path(entry)
            if file_path is None:
                continue
            if (
                _normalize_nullable_text(entry.get("duty_date")) == duty_date
                and _normalize_nullable_text(entry.get("duty_shift")).lower() == duty_shift
            ):
                normalized_entry = dict(entry)
                normalized_entry["file_path"] = str(file_path)
                return normalized_entry

        date_candidates: List[Dict[str, Any]] = []
        for family_name in self._source_family_candidates(normalized_family):
            rows = self.store.list_source_cache_entries(
                source_family=family_name,
                building=building,
                duty_date=duty_date,
                duty_shift=duty_shift,
                status="ready",
                limit=20,
            )
            date_candidates.extend(row for row in rows if isinstance(row, dict))
        for entry in date_candidates:
            file_path = self._resolve_entry_file_path(entry)
            if file_path is None:
                continue
            if (
                _normalize_nullable_text(entry.get("duty_date")) == duty_date
                and _normalize_nullable_text(entry.get("duty_shift")).lower() == duty_shift
            ):
                normalized_entry = dict(entry)
                normalized_entry["file_path"] = str(file_path)
                return normalized_entry
        return None

    def _get_cached_ready_handover_entry_for_date(
        self,
        *,
        building: str,
        duty_date: str,
    ) -> Dict[str, Any] | None:
        if self.store is None:
            return None

        def _normalize_candidate(entry: Dict[str, Any]) -> Dict[str, Any] | None:
            file_path = self._resolve_entry_file_path(entry)
            if file_path is None:
                return None
            effective_context = self._resolve_handover_entry_duty_context(entry)
            if effective_context["duty_date"] != duty_date:
                return None
            normalized_entry = dict(entry)
            normalized_entry["file_path"] = str(file_path)
            normalized_entry["duty_date"] = effective_context["duty_date"]
            normalized_entry["duty_shift"] = effective_context["duty_shift"]
            return normalized_entry

        def _sorted_by_hour(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
            return sorted(
                rows,
                key=lambda row: (
                    _parse_hour_bucket(str(row.get("bucket_key", "") or "").strip()) or datetime.min,
                    str(row.get("downloaded_at", "") or "").strip(),
                    str(row.get("updated_at", "") or "").strip(),
                ),
                reverse=True,
            )

        latest_candidates: List[Dict[str, Any]] = []
        for family_name in self._source_family_candidates(FAMILY_HANDOVER_LOG):
            rows = self.store.list_source_cache_entries(
                source_family=family_name,
                building=building,
                bucket_kind="latest",
                duty_date=duty_date,
                status="ready",
                limit=50,
            )
            latest_candidates.extend(row for row in rows if isinstance(row, dict))
        for entry in _sorted_by_hour(latest_candidates):
            normalized = _normalize_candidate(entry)
            if normalized is not None:
                return normalized

        latest_candidates = []
        for family_name in self._source_family_candidates(FAMILY_HANDOVER_LOG):
            rows = self.store.list_source_cache_entries(
                source_family=family_name,
                building=building,
                bucket_kind="latest",
                status="ready",
                limit=100,
            )
            latest_candidates.extend(row for row in rows if isinstance(row, dict))
        for entry in _sorted_by_hour(latest_candidates):
            normalized = _normalize_candidate(entry)
            if normalized is not None:
                return normalized

        alias_candidates: List[Dict[str, Any]] = []
        for family_name in self._source_family_candidates(FAMILY_HANDOVER_LOG):
            rows = self.store.list_source_cache_entries(
                source_family=family_name,
                building=building,
                bucket_kind="date",
                bucket_key=duty_date,
                duty_date=duty_date,
                duty_shift="all",
                status="ready",
                limit=10,
            )
            alias_candidates.extend(row for row in rows if isinstance(row, dict))
        for entry in alias_candidates:
            normalized = _normalize_candidate(entry)
            if normalized is not None:
                return normalized

        date_candidates: List[Dict[str, Any]] = []
        for family_name in self._source_family_candidates(FAMILY_HANDOVER_LOG):
            rows = self.store.list_source_cache_entries(
                source_family=family_name,
                building=building,
                duty_date=duty_date,
                status="ready",
                limit=50,
            )
            date_candidates.extend(
                row
                for row in rows
                if isinstance(row, dict)
                and str(row.get("bucket_kind", "") or "").strip().lower() != "latest"
            )
        for entry in date_candidates:
            normalized = _normalize_candidate(entry)
            if normalized is not None:
                return normalized
        return None

    def _get_latest_ready_handover_entry_for_date(
        self,
        *,
        building: str,
        duty_date: str,
        emit_log: Callable[[str], None] | None = None,
    ) -> Dict[str, Any] | None:
        cached_entry = self._get_cached_ready_handover_entry_for_date(
            building=building,
            duty_date=duty_date,
        )
        if isinstance(cached_entry, dict):
            normalized_entry = dict(cached_entry)
            metadata = normalized_entry.get("metadata", {}) if isinstance(normalized_entry.get("metadata", {}), dict) else {}
            resolution_source = str(metadata.get("resolution_source", "") or "").strip()
            if not resolution_source:
                if bool(metadata.get("alias_only", False)):
                    resolution_source = "cache_alias"
                elif str(normalized_entry.get("bucket_kind", "") or "").strip().lower() == "latest":
                    resolution_source = "cache_latest"
                else:
                    resolution_source = "cache_date"
            normalized_entry["resolution_source"] = resolution_source
            normalized_entry["scanned_candidates"] = []
            normalized_entry["redownload_attempted"] = False
            return normalized_entry
        if callable(emit_log):
            emit_log(
                f"[12项历史共享文件补采] 未找到内网端已登记的交接班源文件索引: "
                f"duty_date={duty_date}, building={building}"
            )
        return None

    def _handover_shift_boundaries(self) -> tuple[dt_time, dt_time]:
        try:
            cfg = load_handover_config(self.runtime_config)
        except Exception:  # noqa: BLE001
            cfg = {}
        download_cfg = cfg.get("download", {}) if isinstance(cfg.get("download", {}), dict) else {}
        shift_windows = download_cfg.get("shift_windows", {}) if isinstance(download_cfg.get("shift_windows", {}), dict) else {}
        day_cfg = shift_windows.get("day", {}) if isinstance(shift_windows.get("day", {}), dict) else {}
        night_cfg = shift_windows.get("night", {}) if isinstance(shift_windows.get("night", {}), dict) else {}

        def _parse_hms(raw: Any, default_text: str) -> dt_time:
            text = str(raw or default_text).strip() or default_text
            try:
                parsed = datetime.strptime(text, "%H:%M:%S")
            except ValueError:
                parsed = datetime.strptime(default_text, "%H:%M:%S")
            return parsed.time()

        day_start = _parse_hms(day_cfg.get("start"), "08:00:00")
        night_start = _parse_hms(night_cfg.get("start"), "17:00:00")
        return day_start, night_start

    def _infer_handover_duty_context_from_bucket_key(self, bucket_key: str) -> Dict[str, str]:
        bucket_dt = _parse_hour_bucket(bucket_key)
        if bucket_dt is None:
            return {"duty_date": "", "duty_shift": ""}
        day_start, night_start = self._handover_shift_boundaries()
        bucket_time = bucket_dt.time()
        if day_start <= bucket_time < night_start:
            return {
                "duty_date": bucket_dt.strftime("%Y-%m-%d"),
                "duty_shift": "day",
            }
        if bucket_time >= night_start:
            duty_day = bucket_dt
        else:
            duty_day = bucket_dt - timedelta(days=1)
        return {
            "duty_date": duty_day.strftime("%Y-%m-%d"),
            "duty_shift": "night",
        }

    def _resolve_handover_entry_duty_context(self, entry: Dict[str, Any]) -> Dict[str, str]:
        duty_date = _normalize_nullable_text(entry.get("duty_date"))
        duty_shift = _normalize_nullable_text(entry.get("duty_shift")).lower()
        if duty_date and duty_shift in {"day", "night"}:
            return {"duty_date": duty_date, "duty_shift": duty_shift}
        inferred = self._infer_handover_duty_context_from_bucket_key(str(entry.get("bucket_key", "") or "").strip())
        if duty_date and not inferred.get("duty_date"):
            inferred["duty_date"] = duty_date
        if duty_date and duty_shift == "all":
            inferred["duty_date"] = duty_date
            if not inferred.get("duty_shift"):
                inferred["duty_shift"] = "all"
        return inferred

    def get_latest_ready_selection(
        self,
        *,
        source_family: str,
        buildings: List[str] | None = None,
        max_version_gap: int = 3,
        max_selection_age_hours: float = 3.0,
    ) -> Dict[str, Any]:
        self._repair_stale_refreshing_entries()
        requested = [
            str(item or "").strip()
            for item in (buildings or self.get_enabled_buildings())
            if str(item or "").strip()
        ]
        target_buildings = list(dict.fromkeys(requested))
        building_candidates: Dict[str, Dict[str, Any]] = {}
        latest_bucket_dt: datetime | None = None
        latest_bucket_key = ""

        for building in target_buildings:
            entry = self._get_latest_ready_entry_any_bucket(
                source_family=source_family,
                building=building,
            )
            if not entry:
                continue
            file_path = self._resolve_entry_file_path(entry)
            bucket_key = str(entry.get("bucket_key", "") or "").strip()
            bucket_dt = _parse_hour_bucket(bucket_key)
            if file_path is None or bucket_dt is None:
                continue
            candidate = {
                **entry,
                "file_path": str(file_path),
                "bucket_key": bucket_key,
                "_bucket_dt": bucket_dt,
            }
            building_candidates[building] = candidate
            if latest_bucket_dt is None or bucket_dt > latest_bucket_dt:
                latest_bucket_dt = bucket_dt
                latest_bucket_key = bucket_key

        selected_entries: List[Dict[str, Any]] = []
        fallback_buildings: List[str] = []
        missing_buildings: List[str] = []
        stale_buildings: List[str] = []
        blocked_buildings: List[Dict[str, Any]] = []
        building_rows: List[Dict[str, Any]] = []
        best_bucket_age_hours: float | None = None
        is_best_bucket_too_old = False

        if latest_bucket_dt is not None:
            age_hours = max(0.0, (_now_dt() - latest_bucket_dt).total_seconds() / 3600.0)
            best_bucket_age_hours = round(age_hours, 3)
            is_best_bucket_too_old = age_hours > float(max_selection_age_hours)

        for building in target_buildings:
            candidate = building_candidates.get(building)
            if candidate is None or latest_bucket_dt is None:
                pause_info = (
                    self.download_browser_pool.get_building_pause_info(building)
                    if self._uses_browser_pool(source_family)
                    and self.download_browser_pool is not None and hasattr(self.download_browser_pool, "get_building_pause_info")
                    else {}
                )
                blocked_reason = (
                    str(pause_info.get("suspend_reason", "") or pause_info.get("pending_issue_summary", "") or "").strip()
                    if bool(pause_info.get("suspended", False))
                    else ""
                )
                missing_buildings.append(building)
                if blocked_reason:
                    blocked_buildings.append(
                        {
                            "building": building,
                            "reason": blocked_reason,
                            "failure_kind": str(pause_info.get("failure_kind", "") or "").strip(),
                            "next_probe_at": str(pause_info.get("next_probe_at", "") or "").strip(),
                        }
                    )
                building_rows.append(
                    {
                        "building": building,
                        "bucket_key": latest_bucket_key,
                        "status": "waiting",
                        "using_fallback": False,
                        "version_gap": None,
                        "downloaded_at": "",
                        "last_error": blocked_reason,
                        "relative_path": "",
                        "resolved_file_path": "",
                        "blocked": bool(blocked_reason),
                        "blocked_reason": blocked_reason,
                        "next_probe_at": str(pause_info.get("next_probe_at", "") or "").strip(),
                    }
                )
                continue
            version_gap = max(
                0,
                int((latest_bucket_dt - candidate["_bucket_dt"]).total_seconds() // 3600),
            )
            using_fallback = version_gap > 0
            row = {
                "building": building,
                "bucket_key": str(candidate.get("bucket_key", "") or "").strip(),
                "status": "ready",
                "using_fallback": using_fallback,
                "version_gap": version_gap,
                "downloaded_at": str(candidate.get("downloaded_at", "") or "").strip(),
                "last_error": "",
                "relative_path": str(candidate.get("relative_path", "") or "").strip(),
                "resolved_file_path": str(candidate.get("file_path", "") or "").strip(),
                "blocked": False,
                "blocked_reason": "",
                "next_probe_at": "",
            }
            if version_gap > max_version_gap:
                row["status"] = "stale"
                stale_buildings.append(building)
            else:
                if using_fallback:
                    fallback_buildings.append(building)
                selected_entries.append(
                    {
                        key: value
                        for key, value in candidate.items()
                        if key != "_bucket_dt"
                    }
                )
            building_rows.append(row)

        return {
            "best_bucket_key": latest_bucket_key,
            "best_bucket_age_hours": best_bucket_age_hours,
            "is_best_bucket_too_old": is_best_bucket_too_old,
            "selected_entries": selected_entries,
            "fallback_buildings": fallback_buildings,
            "missing_buildings": missing_buildings,
            "stale_buildings": stale_buildings,
            "blocked_buildings": blocked_buildings,
            "buildings": building_rows,
            "can_proceed": bool(target_buildings)
            and not missing_buildings
            and not stale_buildings
            and not is_best_bucket_too_old
            and len(selected_entries) == len(target_buildings),
        }

    @classmethod
    def _should_retry_failed_latest_entry(cls, entry: Dict[str, Any] | None) -> bool:
        if not isinstance(entry, dict):
            return False
        metadata = entry.get("metadata", {}) if isinstance(entry.get("metadata", {}), dict) else {}
        error_text = str(metadata.get("error", "") or "").strip()
        if not error_text:
            return False
        if any(
            marker in error_text
            for marker in (
                "共享缓存根目录未配置",
                "共享缓存临时目录未配置",
                "共享缓存存储未初始化",
            )
        ):
            return True
        failed_at = _parse_datetime_text(entry.get("downloaded_at", ""))
        if failed_at is None:
            return True
        return (datetime.now() - failed_at).total_seconds() >= cls.FAILED_ENTRY_RETRY_COOLDOWN_SEC

    def get_latest_ready_entries(self, *, source_family: str, buildings: List[str] | None = None, bucket_key: str | None = None) -> List[Dict[str, Any]]:
        if self.store is None:
            return []
        self._repair_stale_refreshing_entries()
        requested = [str(item or "").strip() for item in (buildings or self.get_enabled_buildings()) if str(item or "").strip()]
        target_bucket = str(bucket_key or "").strip()
        output: List[Dict[str, Any]] = []
        for building in requested:
            if target_bucket:
                target_kind_candidates = ["latest"]
                if (
                    self._normalize_source_family(source_family)
                    in {
                        FAMILY_BRANCH_POWER,
                        FAMILY_BRANCH_CURRENT,
                        FAMILY_BRANCH_SWITCH,
                        FAMILY_BUILDING_FULL_CABINET_POWER,
                        FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY,
                    }
                    and _parse_hour_bucket(target_bucket) is None
                ):
                    target_kind_candidates = ["daily", "latest"]
                entry = None
                for bucket_kind in target_kind_candidates:
                    entry = self._get_ready_entry(
                        source_family=source_family,
                        building=building,
                        bucket_kind=bucket_kind,
                        bucket_key=target_bucket,
                    )
                    if entry:
                        break
            else:
                entry = self._get_latest_ready_entry_any_bucket(source_family=source_family, building=building)
            if not entry:
                continue
            file_path = self._resolve_entry_file_path(entry)
            if file_path is None:
                continue
            output.append({**entry, "file_path": str(file_path)})
        return output

    def get_handover_by_date_entries(self, *, duty_date: str, duty_shift: str, buildings: List[str] | None = None) -> List[Dict[str, Any]]:
        if self.store is None:
            return []
        self._repair_stale_refreshing_entries()
        requested = [str(item or "").strip() for item in (buildings or self.get_enabled_buildings()) if str(item or "").strip()]
        output: List[Dict[str, Any]] = []
        for building in requested:
            entry = self._get_latest_ready_handover_entry_for_date_shift(
                building=building,
                duty_date=duty_date,
                duty_shift=duty_shift,
            )
            if not entry:
                continue
            file_path = self._resolve_entry_file_path(entry)
            if file_path is None:
                continue
            output.append({**entry, "file_path": str(file_path)})
        return output

    def get_handover_capacity_by_date_entries(self, *, duty_date: str, duty_shift: str, buildings: List[str] | None = None) -> List[Dict[str, Any]]:
        if self.store is None:
            return []
        self._repair_stale_refreshing_entries()
        requested = [str(item or "").strip() for item in (buildings or self.get_enabled_buildings()) if str(item or "").strip()]
        output: List[Dict[str, Any]] = []
        for building in requested:
            entry = self._get_latest_ready_entry_for_date_shift(
                source_family=FAMILY_HANDOVER_CAPACITY_REPORT,
                building=building,
                duty_date=duty_date,
                duty_shift=duty_shift,
            )
            if not entry:
                continue
            file_path = self._resolve_entry_file_path(entry)
            if file_path is None:
                continue
            output.append({**entry, "file_path": str(file_path)})
        return output

    def get_day_metric_by_date_entries(self, *, selected_dates: List[str], buildings: List[str]) -> List[Dict[str, Any]]:
        if self.store is None:
            return []
        self._repair_stale_refreshing_entries()
        output: List[Dict[str, Any]] = []
        for duty_date in [str(item or "").strip() for item in (selected_dates or []) if str(item or "").strip()]:
            for building in [str(item or "").strip() for item in (buildings or []) if str(item or "").strip()]:
                entry = self._get_cached_ready_handover_entry_for_date(
                    building=building,
                    duty_date=duty_date,
                )
                if not isinstance(entry, dict):
                    continue
                file_path = str(entry.get("file_path", "") or "").strip()
                if not file_path:
                    resolved = self._resolve_entry_file_path(entry)
                    if resolved is None:
                        continue
                    file_path = str(resolved)
                metadata = dict(entry.get("metadata", {}) if isinstance(entry.get("metadata", {}), dict) else {})
                metadata.setdefault(
                    "resolution_source",
                    "cache_latest"
                    if str(entry.get("bucket_kind", "") or "").strip().lower() == "latest"
                    else "cache_date",
                )
                metadata.setdefault("selected_source_file", file_path)
                output.append({**entry, "file_path": str(file_path)})
                output[-1]["source_file"] = str(file_path)
                output[-1]["metadata"] = metadata
        return output

    def repair_day_metric_ready_entries(
        self,
        *,
        selected_dates: List[str],
        buildings: List[str],
        emit_log: Callable[[str], None],
    ) -> Dict[str, int]:
        if self.store is None:
            return {"scanned": 0, "downgraded": 0, "kept": 0}
        self._repair_stale_refreshing_entries()
        dates = [str(item or "").strip() for item in (selected_dates or []) if str(item or "").strip()]
        target_buildings = [str(item or "").strip() for item in (buildings or []) if str(item or "").strip()]
        seen_entry_ids: set[str] = set()
        scanned = 0
        downgraded = 0
        kept = 0

        for duty_date in dates:
            for building in target_buildings:
                for family_name in self._source_family_candidates(FAMILY_HANDOVER_LOG):
                    rows = self.store.list_source_cache_entries(
                        source_family=family_name,
                        building=building,
                        duty_date=duty_date,
                        status="ready",
                        limit=200,
                    )
                    for entry in rows:
                        if not isinstance(entry, dict):
                            continue
                        entry_id = str(entry.get("entry_id", "") or "").strip()
                        if entry_id and entry_id in seen_entry_ids:
                            continue
                        if entry_id:
                            seen_entry_ids.add(entry_id)
                        scanned += 1
                        file_path = self._resolve_entry_file_path(entry)
                        if file_path is None:
                            downgraded += 1
                            continue
                        kept += 1

        emit_log(
            f"[12项历史共享文件补采] 运行前扫描完成: dates={','.join(dates) or '-'}, "
            f"buildings={','.join(target_buildings) or '-'}, scanned={scanned}, "
            f"downgraded={downgraded}, kept={kept}"
        )
        return {
            "scanned": scanned,
            "downgraded": downgraded,
            "kept": kept,
        }

    @staticmethod
    def _parse_date_text(value: Any) -> datetime | None:
        text = str(value or "").strip()
        if not text:
            return None
        normalized = text.replace("/", "-")
        for fmt in (
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%d %H:%M",
            "%Y-%m-%d %H",
            "%Y-%m-%d",
            "%Y%m%d--%H",
            "%Y%m%d-%H",
            "%Y%m%d%H%M%S",
            "%Y%m%d%H",
            "%Y%m%d",
        ):
            try:
                return datetime.strptime(normalized, fmt)
            except ValueError:
                continue
        return None

    def _should_background_sweep_entry(
        self,
        entry: Dict[str, Any] | None,
        *,
        lookback_days: int = 7,
        recent_hours: int | None = None,
    ) -> bool:
        if not isinstance(entry, dict):
            return False
        bucket_kind = str(entry.get("bucket_kind", "") or "").strip().lower()
        if recent_hours is None and bucket_kind == "latest":
            return True
        if recent_hours is not None:
            cutoff = datetime.now() - timedelta(hours=max(1, int(recent_hours or 1)))
        else:
            cutoff = datetime.now() - timedelta(days=max(1, int(lookback_days or 1)))
        candidates = (
            (
                entry.get("bucket_key"),
                entry.get("downloaded_at"),
                entry.get("updated_at"),
                entry.get("created_at"),
            )
            if recent_hours is not None
            else (
                entry.get("bucket_key"),
                entry.get("duty_date"),
                entry.get("downloaded_at"),
            )
        )
        for candidate in candidates:
            parsed = self._parse_date_text(candidate)
            if parsed is not None and parsed >= cutoff:
                return True
        return False

    def list_background_sweep_candidates(self, *, recent_hours: int = 3, limit: int = 5000) -> List[Dict[str, Any]]:
        if self.store is None:
            return []
        cutoff = datetime.now() - timedelta(hours=max(1, int(recent_hours or 1)))
        since_text = cutoff.strftime("%Y-%m-%d %H:%M:%S")
        since_bucket_key = cutoff.strftime("%Y-%m-%d %H")
        if hasattr(self.store, "list_recent_source_cache_entries"):
            rows = self.store.list_recent_source_cache_entries(
                status="ready",
                since_text=since_text,
                since_bucket_key=since_bucket_key,
                limit=max(1, int(limit or 5000)),
            )
        else:
            rows = self.store.list_source_cache_entries(status="ready", limit=max(1, int(limit or 5000)))
        return [
            entry
            for entry in rows
            if self._should_background_sweep_entry(entry, recent_hours=max(1, int(recent_hours or 1)))
        ]

    def sweep_invalid_ready_entries(
        self,
        *,
        lookback_days: int = 7,
        recent_hours: int | None = None,
        limit: int = 5000,
        emit_log: Callable[[str], None],
        candidates: List[Dict[str, Any]] | None = None,
        start_index: int = 0,
        initial_counts: Dict[str, int] | None = None,
        should_pause: Callable[[], bool] | None = None,
    ) -> Dict[str, Any]:
        if self.store is None:
            return {
                "status": "success",
                "scanned": 0,
                "downgraded": 0,
                "kept": 0,
                "skipped": 0,
                "next_index": 0,
                "total_candidates": 0,
                "paused": False,
            }
        self._repair_stale_refreshing_entries()
        rows = list(candidates) if isinstance(candidates, list) else self.store.list_source_cache_entries(status="ready", limit=max(1, int(limit or 5000)))
        counts = initial_counts if isinstance(initial_counts, dict) else {}
        scanned = int(counts.get("scanned", 0) or 0)
        downgraded = int(counts.get("downgraded", 0) or 0)
        kept = int(counts.get("kept", 0) or 0)
        skipped = int(counts.get("skipped", 0) or 0)
        paused = False
        normalized_start_index = max(0, min(int(start_index or 0), len(rows)))
        next_index = normalized_start_index
        for index, entry in enumerate(rows[normalized_start_index:], start=normalized_start_index):
            if callable(should_pause) and should_pause():
                paused = True
                next_index = index
                break
            if not isinstance(entry, dict):
                next_index = index + 1
                continue
            if not self._should_background_sweep_entry(
                entry,
                lookback_days=lookback_days,
                recent_hours=recent_hours,
            ):
                skipped += 1
                next_index = index + 1
                continue
            scanned += 1
            file_path = self._resolve_relative_path_under_shared_root(str(entry.get("relative_path", "") or "").strip())
            if file_path is None or not _is_accessible_cached_file(file_path):
                entry_id = str(entry.get("entry_id", "") or "").strip()
                if entry_id and self._repair_entry_to_failed(
                    entry,
                    error_text="共享文件缺失或不可访问",
                    log_reason="后台扫描已修复缺失共享文件为 failed",
                ):
                    downgraded += 1
                else:
                    downgraded += 1
                next_index = index + 1
                continue
            try:
                self._validate_cached_source_file(
                    source_family=str(entry.get("source_family", "")).strip(),
                    path=file_path,
                )
            except Exception as exc:  # noqa: BLE001
                entry_id = str(entry.get("entry_id", "") or "").strip()
                if entry_id:
                    self.store.update_source_cache_entry_status(
                        entry_id,
                        status="failed",
                        metadata_update={
                            "error": str(exc).strip() or "共享文件校验失败",
                            "failed_at": _now_text(),
                            "validated_by": "background_sweep",
                        },
                    )
                    self._mark_external_full_snapshot_dirty()
                downgraded += 1
                self._log_source_cache_event(
                    "后台扫描已修复 ready 条目为 failed: "
                    f"family={entry.get('source_family', '')}, building={entry.get('building', '')}, "
                    f"bucket={entry.get('bucket_kind', '')}/{entry.get('bucket_key', '')}, "
                    f"relative_path={entry.get('relative_path', '')}, error={exc}"
                )
                next_index = index + 1
                continue
            kept += 1
            next_index = index + 1

        window_text = (
            f"最近{max(1, int(recent_hours or 1))}小时"
            if recent_hours is not None
            else f"{max(1, int(lookback_days or 1))}天"
        )
        if paused:
            emit_log(
                "[共享缓存] 后台扫描已暂停: "
                f"观察窗口={window_text}, 进度={next_index}/{len(rows)}, 已扫描={scanned}, "
                f"已降级={downgraded}, 保持有效={kept}, 已跳过={skipped}"
            )
        else:
            emit_log(
                "[共享缓存] 后台扫描完成: "
                f"观察窗口={window_text}, 已扫描={scanned}, "
                f"已降级={downgraded}, 保持有效={kept}, 已跳过={skipped}"
            )
        return {
            "status": "deferred" if paused else "success",
            "scanned": scanned,
            "downgraded": downgraded,
            "kept": kept,
            "skipped": skipped,
            "next_index": next_index,
            "total_candidates": len(rows),
            "paused": paused,
        }

    def _get_date_semantic_entries(self, *, source_family: str, selected_dates: List[str], buildings: List[str] | None = None) -> List[Dict[str, Any]]:
        if self.store is None:
            return []
        self._repair_stale_refreshing_entries()
        requested = [str(item or "").strip() for item in (buildings or self.get_enabled_buildings()) if str(item or "").strip()]
        output: List[Dict[str, Any]] = []
        normalized_family = self._normalize_source_family(source_family)
        for duty_date in [str(item or "").strip() for item in (selected_dates or []) if str(item or "").strip()]:
            for building in requested:
                entry = self._get_ready_entry(
                    source_family=normalized_family,
                    building=building,
                    bucket_kind="latest",
                    duty_date=duty_date,
                )
                if not entry:
                    entry = self._get_ready_entry(
                        source_family=normalized_family,
                        building=building,
                        bucket_kind="date",
                        bucket_key=duty_date,
                        duty_date=duty_date,
                    )
                if not entry:
                    continue
                file_path = self._resolve_entry_file_path(entry)
                if file_path is None:
                    continue
                output.append({**entry, "file_path": str(file_path)})
        return output

    def get_monthly_by_date_entries(self, *, selected_dates: List[str], buildings: List[str] | None = None) -> List[Dict[str, Any]]:
        return self._get_date_semantic_entries(
            source_family=FAMILY_MONTHLY_REPORT,
            selected_dates=selected_dates,
            buildings=buildings,
        )

    def get_top5_monthly_by_date_entries(self, *, selected_dates: List[str], buildings: List[str] | None = None) -> List[Dict[str, Any]]:
        return self._get_date_semantic_entries(
            source_family=FAMILY_TOP5_MONTHLY_REPORT,
            selected_dates=selected_dates,
            buildings=buildings,
        )

    def _prepare_monthly_runtime_config(self, *, buildings: List[str], save_dir: Path) -> Dict[str, Any]:
        cfg = copy.deepcopy(self.runtime_config if isinstance(self.runtime_config, dict) else {})
        download_cfg = cfg.setdefault("download", {})
        if not isinstance(download_cfg, dict):
            download_cfg = {}
            cfg["download"] = download_cfg
        feishu_cfg = cfg.setdefault("feishu", {})
        if not isinstance(feishu_cfg, dict):
            feishu_cfg = {}
            cfg["feishu"] = feishu_cfg
        feishu_cfg["enable_upload"] = False
        download_cfg["save_dir"] = str(save_dir)
        download_cfg["run_subdir_mode"] = "none"
        site_rows = [site for site in download_cfg.get("sites", []) if isinstance(site, dict)] if isinstance(download_cfg.get("sites", []), list) else []
        if site_rows:
            filtered = [site for site in site_rows if str(site.get("building", "") or "").strip() in buildings]
            if filtered:
                download_cfg["sites"] = filtered
        input_cfg = cfg.get("input", {}) if isinstance(cfg.get("input", {}), dict) else {}
        input_cfg["buildings"] = list(buildings)
        cfg["input"] = input_cfg
        return cfg

    def _handover_temp_root(
        self,
        *,
        bucket_kind: str,
        bucket_key: str,
        duty_date: str = "",
        duty_shift: str = "",
        building: str = "",
    ) -> Path:
        if self._tmp_root is None:
            raise RuntimeError("共享缓存临时目录未配置")
        if bucket_kind == "latest":
            return self._tmp_root / "handover_latest" / bucket_key / building
        shift_segment = str(duty_shift or "all").strip().lower() or "all"
        return self._tmp_root / "handover_by_date" / str(duty_date or "manual").strip() / shift_segment

    def _handover_capacity_temp_root(
        self,
        *,
        bucket_kind: str,
        bucket_key: str,
        duty_date: str = "",
        duty_shift: str = "",
        building: str = "",
    ) -> Path:
        if self._tmp_root is None:
            raise RuntimeError("共享缓存临时目录未配置")
        if bucket_kind == "latest":
            return self._tmp_root / "handover_capacity_latest" / bucket_key / building
        shift_segment = str(duty_shift or "all").strip().lower() or "all"
        return self._tmp_root / "handover_capacity_by_date" / str(duty_date or "manual").strip() / shift_segment

    @staticmethod
    def _parse_branch_business_date(value: str, *, fallback: datetime | None = None) -> datetime:
        raw = str(value or "").strip().replace("/", "-")
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d %H", "%Y-%m-%d", "%Y%m%d%H", "%Y%m%d"):
            try:
                return datetime.strptime(raw, fmt).replace(hour=0, minute=0, second=0, microsecond=0)
            except ValueError:
                continue
        digits = "".join(ch for ch in raw if ch.isdigit())
        if len(digits) >= 8:
            try:
                return datetime.strptime(digits[:8], "%Y%m%d").replace(hour=0, minute=0, second=0, microsecond=0)
            except ValueError:
                pass
        return ((fallback or datetime.now()) - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)

    def branch_power_business_date(self, when: datetime | None = None) -> str:
        return ((when or datetime.now()) - timedelta(days=1)).strftime("%Y-%m-%d")

    def branch_power_day_bucket(self, when: datetime | None = None) -> str:
        return self.branch_power_business_date(when)

    def branch_power_day_bucket_keys(self, business_date: str) -> List[str]:
        day_dt = self._parse_branch_business_date(business_date)
        return [day_dt.replace(hour=hour).strftime("%Y-%m-%d %H") for hour in range(24)]

    def building_full_cabinet_power_day_bucket(self, when: datetime | None = None) -> str:
        return self.branch_power_business_date(when)

    def _building_full_cabinet_power_day_query_window(self, business_date: str) -> tuple[str, str, List[str]]:
        day_dt = self._parse_branch_business_date(business_date)
        start_dt = day_dt - timedelta(minutes=10)
        end_dt = day_dt + timedelta(days=1, hours=2, minutes=20)
        bucket_keys = [day_dt.replace(hour=hour).strftime("%Y-%m-%d %H") for hour in range(24)]
        return start_dt.strftime("%Y-%m-%d %H:%M:%S"), end_dt.strftime("%Y-%m-%d %H:%M:%S"), bucket_keys

    def air_conditioner_temperature_humidity_day_bucket(self, when: datetime | None = None) -> str:
        return (when or datetime.now()).strftime("%Y-%m-%d")

    def _air_conditioner_temperature_humidity_day_query_window(
        self,
        when: datetime | None = None,
    ) -> tuple[str, str, List[str]]:
        end_dt = (when or datetime.now()).replace(microsecond=0)
        start_dt = end_dt - timedelta(minutes=20)
        bucket_cursor = start_dt.replace(minute=0, second=0, microsecond=0)
        bucket_end = end_dt.replace(minute=0, second=0, microsecond=0)
        bucket_keys: List[str] = []
        while bucket_cursor <= bucket_end:
            bucket_keys.append(bucket_cursor.strftime("%Y-%m-%d %H"))
            bucket_cursor += timedelta(hours=1)
        return (
            start_dt.strftime("%Y-%m-%d %H:%M:%S"),
            end_dt.strftime("%Y-%m-%d %H:%M:%S"),
            bucket_keys,
        )

    def _chiller_mode_switch_query_window(self, bucket_key: str) -> tuple[str, str]:
        end_dt = self._parse_chiller_mode_switch_bucket(bucket_key)
        start_dt = end_dt - timedelta(minutes=11)
        return start_dt.strftime("%Y-%m-%d %H:%M:%S"), end_dt.strftime("%Y-%m-%d %H:%M:%S")

    def fill_chiller_mode_switch_latest(
        self,
        *,
        building: str,
        bucket_key: str,
        emit_log: Callable[[str], None],
    ) -> Dict[str, Any]:
        self._ensure_internal_source_writer("制冷单元模式切换参数源文件补采")
        resolved_bucket = str(bucket_key or "").strip() or self.current_chiller_mode_switch_bucket()
        start_time, end_time = self._chiller_mode_switch_query_window(resolved_bucket)
        temp_root = self._chiller_mode_switch_temp_root(bucket_key=resolved_bucket, building=building)
        cfg = load_handover_config(self.runtime_config)
        service = HandoverDownloadService(
            cfg,
            download_browser_pool=self.download_browser_pool,
            business_root_override=temp_root,
        )
        emit_log(
            "[制冷单元模式切换参数源文件] 开始 "
            f"building={building}, bucket={resolved_bucket}, query={start_time}~{end_time}, scale=5分钟"
        )
        result = service.run_chiller_mode_switch_only(
            buildings=[building],
            start_time=start_time,
            end_time=end_time,
            switch_network=False,
            reuse_cached=False,
            emit_log=emit_log,
        )
        success_files = result.get("success_files", []) if isinstance(result.get("success_files", []), list) else []
        if not success_files:
            raise RuntimeError(f"制冷单元模式切换参数源文件下载失败: {building}")
        item = success_files[0]
        source_path = Path(str(item.get("file_path", "") or "").strip())
        if not source_path.exists():
            raise FileNotFoundError(f"下载完成后的制冷单元模式切换参数源文件不存在: {source_path}")
        return self._store_entry(
            source_family=FAMILY_CHILLER_MODE_SWITCH,
            building=building,
            bucket_kind="latest",
            bucket_key=resolved_bucket,
            duty_date="",
            duty_shift="",
            source_path=source_path,
            status="ready",
            metadata={
                "family": FAMILY_CHILLER_MODE_SWITCH,
                "building": building,
                "granularity": "10min",
                "query_start": start_time,
                "query_end": end_time,
                "scale_label": "5分钟",
                "template_name": "制冷单元模式切换参数",
            },
        )

    def _branch_day_query_window(self, business_date: str) -> tuple[str, str, List[str]]:
        day_dt = self._parse_branch_business_date(business_date)
        start_dt = day_dt - timedelta(minutes=10)
        end_dt = day_dt + timedelta(days=1, hours=2, minutes=20)
        bucket_keys = [day_dt.replace(hour=hour).strftime("%Y-%m-%d %H") for hour in range(24)]
        return start_dt.strftime("%Y-%m-%d %H:%M:%S"), end_dt.strftime("%Y-%m-%d %H:%M:%S"), bucket_keys

    def _fill_branch_daily_latest(
        self,
        *,
        source_family: str,
        building: str,
        business_date: str,
        emit_log: Callable[[str], None],
    ) -> Dict[str, Any]:
        normalized_family = self._normalize_source_family(source_family)
        if normalized_family not in {
            FAMILY_BRANCH_POWER,
            FAMILY_BRANCH_CURRENT,
            FAMILY_BRANCH_SWITCH,
            FAMILY_BUILDING_FULL_CABINET_POWER,
        }:
            raise RuntimeError(f"不支持的支路整日源文件类型: {source_family}")
        self._ensure_internal_source_writer(f"{FAMILY_LABELS.get(normalized_family, normalized_family)}整日源文件补采")
        day_dt = self._parse_branch_business_date(business_date)
        resolved_business_date = day_dt.strftime("%Y-%m-%d")
        start_time, end_time, covered_buckets = self._branch_day_query_window(resolved_business_date)
        if self._tmp_root is None:
            raise RuntimeError("共享缓存临时目录未配置")
        family_temp_names = {
            FAMILY_BRANCH_POWER: "branch_power_daily",
            FAMILY_BRANCH_CURRENT: "branch_current_daily",
            FAMILY_BRANCH_SWITCH: "branch_switch_daily",
            FAMILY_BUILDING_FULL_CABINET_POWER: "building_full_cabinet_power_daily",
        }
        runner_names = {
            FAMILY_BRANCH_POWER: "run_branch_power_only",
            FAMILY_BRANCH_CURRENT: "run_branch_current_only",
            FAMILY_BRANCH_SWITCH: "run_branch_switch_only",
            FAMILY_BUILDING_FULL_CABINET_POWER: "run_building_full_cabinet_power_only",
        }
        family_label = FAMILY_LABELS.get(normalized_family, normalized_family)
        entry_metadata = {
            "family": normalized_family,
            "building": building,
            "granularity": "day",
            "business_date": resolved_business_date,
            "data_day": resolved_business_date,
            "covered_data_hour_buckets": covered_buckets,
            "query_start": start_time,
            "query_end": end_time,
            "range_query": True,
            "day_query": True,
        }
        existing_entry = self._store_existing_canonical_entry_if_ready(
            source_family=normalized_family,
            building=building,
            bucket_kind="daily",
            bucket_key=resolved_business_date,
            duty_date=resolved_business_date,
            metadata=entry_metadata,
            emit_log=emit_log,
        )
        if existing_entry:
            return existing_entry
        temp_root = self._tmp_root / family_temp_names[normalized_family] / resolved_business_date / building
        cfg = load_handover_config(self.runtime_config)
        service = HandoverDownloadService(
            cfg,
            download_browser_pool=self.download_browser_pool,
            business_root_override=temp_root,
        )
        emit_log(
            f"[{family_label}整日源文件补采] 开始 building={building}, business_date={resolved_business_date}, "
            f"query={start_time}~{end_time}"
        )
        runner = getattr(service, runner_names[normalized_family])
        result = runner(
            buildings=[building],
            start_time=start_time,
            end_time=end_time,
            business_date=resolved_business_date,
            switch_network=False,
            reuse_cached=False,
            emit_log=emit_log,
        )
        success_files = result.get("success_files", []) if isinstance(result.get("success_files", []), list) else []
        if not success_files:
            raise RuntimeError(f"{family_label}整日源文件下载失败: {building}，{self._handover_download_error(result)}")
        item = success_files[0]
        source_path = Path(str(item.get("file_path", "") or "").strip())
        if not source_path.exists():
            raise FileNotFoundError(f"下载完成后的{family_label}整日源文件不存在: {source_path}")
        return self._store_entry(
            source_family=normalized_family,
            building=building,
            bucket_kind="daily",
            bucket_key=resolved_business_date,
            duty_date=resolved_business_date,
            duty_shift="",
            source_path=source_path,
            status="ready",
            metadata=entry_metadata,
        )

    def fill_branch_power_day_latest(
        self,
        *,
        building: str,
        business_date: str = "",
        bucket_key: str = "",
        emit_log: Callable[[str], None],
    ) -> Dict[str, Any]:
        return self._fill_branch_daily_latest(
            source_family=FAMILY_BRANCH_POWER,
            building=building,
            business_date=business_date or bucket_key,
            emit_log=emit_log,
        )

    def fill_branch_current_day_latest(
        self,
        *,
        building: str,
        business_date: str = "",
        bucket_key: str = "",
        emit_log: Callable[[str], None],
    ) -> Dict[str, Any]:
        return self._fill_branch_daily_latest(
            source_family=FAMILY_BRANCH_CURRENT,
            building=building,
            business_date=business_date or bucket_key,
            emit_log=emit_log,
        )

    def fill_branch_switch_day_latest(
        self,
        *,
        building: str,
        business_date: str = "",
        bucket_key: str = "",
        emit_log: Callable[[str], None],
    ) -> Dict[str, Any]:
        return self._fill_branch_daily_latest(
            source_family=FAMILY_BRANCH_SWITCH,
            building=building,
            business_date=business_date or bucket_key,
            emit_log=emit_log,
        )

    def fill_building_full_cabinet_power_day_latest(
        self,
        *,
        building: str,
        business_date: str = "",
        bucket_key: str = "",
        emit_log: Callable[[str], None],
    ) -> Dict[str, Any]:
        source_family = FAMILY_BUILDING_FULL_CABINET_POWER
        family_label = FAMILY_LABELS.get(source_family, source_family)
        self._ensure_internal_source_writer(f"{family_label}整日源文件补采")
        resolved_business_date = self._parse_branch_business_date(business_date or bucket_key).strftime("%Y-%m-%d")
        start_time, end_time, covered_buckets = self._building_full_cabinet_power_day_query_window(resolved_business_date)
        if self._tmp_root is None:
            raise RuntimeError("共享缓存临时目录未配置")
        entry_metadata = {
            "family": source_family,
            "building": building,
            "granularity": "day",
            "business_date": resolved_business_date,
            "data_day": resolved_business_date,
            "covered_data_hour_buckets": covered_buckets,
            "query_start": start_time,
            "query_end": end_time,
            "range_query": True,
            "day_query": True,
            "report_name": "楼栋全机柜功率",
        }
        existing_entry = self._store_existing_canonical_entry_if_ready(
            source_family=source_family,
            building=building,
            bucket_kind="daily",
            bucket_key=resolved_business_date,
            duty_date=resolved_business_date,
            metadata=entry_metadata,
            emit_log=emit_log,
        )
        if existing_entry:
            return existing_entry
        temp_root = self._tmp_root / "building_full_cabinet_power_daily" / resolved_business_date / building
        cfg = load_handover_config(self.runtime_config)
        service = HandoverDownloadService(
            cfg,
            download_browser_pool=self.download_browser_pool,
            business_root_override=temp_root,
        )
        emit_log(
            f"[{family_label}整日源文件补采] 开始 building={building}, business_date={resolved_business_date}, "
            f"query={start_time}~{end_time}"
        )
        result = service.run_building_full_cabinet_power_only(
            buildings=[building],
            start_time=start_time,
            end_time=end_time,
            business_date=resolved_business_date,
            switch_network=False,
            reuse_cached=False,
            emit_log=emit_log,
        )
        success_files = result.get("success_files", []) if isinstance(result.get("success_files", []), list) else []
        if not success_files:
            raise RuntimeError(f"{family_label}整日源文件下载失败: {building}")
        item = success_files[0]
        source_path = Path(str(item.get("file_path", "") or "").strip())
        if not source_path.exists():
            raise FileNotFoundError(f"下载完成后的{family_label}整日源文件不存在: {source_path}")
        return self._store_entry(
            source_family=source_family,
            building=building,
            bucket_kind="daily",
            bucket_key=resolved_business_date,
            duty_date=resolved_business_date,
            duty_shift="",
            source_path=source_path,
            status="ready",
            metadata=entry_metadata,
        )

    def fill_air_conditioner_temperature_humidity_day_latest(
        self,
        *,
        building: str,
        business_date: str = "",
        bucket_key: str = "",
        emit_log: Callable[[str], None],
    ) -> Dict[str, Any]:
        source_family = FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY
        family_label = FAMILY_LABELS.get(source_family, source_family)
        self._ensure_internal_source_writer(f"{family_label}整日源文件补采")
        query_end_at = datetime.now().replace(microsecond=0)
        requested_bucket = str(business_date or bucket_key or "").strip()
        resolved_business_date = (
            self._date_text_from_bucket_key(requested_bucket)
            or query_end_at.strftime("%Y-%m-%d")
        )
        start_time, end_time, covered_buckets = (
            self._air_conditioner_temperature_humidity_day_query_window(
                query_end_at
            )
        )
        if self._tmp_root is None:
            raise RuntimeError("共享缓存临时目录未配置")
        entry_metadata = {
            "family": source_family,
            "building": building,
            "granularity": "day",
            "business_date": resolved_business_date,
            "data_day": resolved_business_date,
            "covered_data_hour_buckets": covered_buckets,
            "query_start": start_time,
            "query_end": end_time,
            "scale_label": "5分钟",
            "range_query": True,
            "day_query": True,
            "report_name": "空调温湿度报表",
        }
        existing_entry = self._store_existing_canonical_entry_if_ready(
            source_family=source_family,
            building=building,
            bucket_kind="daily",
            bucket_key=resolved_business_date,
            duty_date=resolved_business_date,
            metadata=entry_metadata,
            emit_log=emit_log,
        )
        if existing_entry:
            return existing_entry
        if resolved_business_date != query_end_at.strftime("%Y-%m-%d"):
            raise ValueError(f"空调温湿度仅支持采集当前快照，不能使用当前数据补采历史日期: {resolved_business_date}")
        temp_root = (
            self._tmp_root
            / "air_conditioner_temperature_humidity_daily"
            / resolved_business_date
            / building
        )
        cfg = load_handover_config(self.runtime_config)
        service = HandoverDownloadService(
            cfg,
            download_browser_pool=self.download_browser_pool,
            business_root_override=temp_root,
        )
        emit_log(
            f"[{family_label}整日源文件补采] 开始 building={building}, "
            f"business_date={resolved_business_date}, query={start_time}~{end_time}, scale=5分钟"
        )
        result = service.run_air_conditioner_temperature_humidity_only(
            buildings=[building],
            start_time=start_time,
            end_time=end_time,
            business_date=resolved_business_date,
            switch_network=False,
            reuse_cached=False,
            emit_log=emit_log,
        )
        success_files = (
            result.get("success_files", [])
            if isinstance(result.get("success_files", []), list)
            else []
        )
        if not success_files:
            raise RuntimeError(f"{family_label}整日源文件下载失败: {building}")
        item = success_files[0]
        source_path = Path(str(item.get("file_path", "") or "").strip())
        if not source_path.exists():
            raise FileNotFoundError(f"下载完成后的{family_label}整日源文件不存在: {source_path}")
        return self._store_entry(
            source_family=source_family,
            building=building,
            bucket_kind="daily",
            bucket_key=resolved_business_date,
            duty_date=resolved_business_date,
            duty_shift="",
            source_path=source_path,
            status="ready",
            metadata=entry_metadata,
        )

    def fill_electrical_inspection_latest(
        self, *, building: str, bucket_key: str, emit_log: Callable[[str], None], force_refresh: bool = False,
    ) -> Dict[str, Any]:
        return self._fill_inspection_latest(
            source_family=FAMILY_ELECTRICAL_INSPECTION, building=building, bucket_key=bucket_key, emit_log=emit_log,
            **(INSPECTION_FORCE_FILL_KWARGS if force_refresh else {}),
        )

    def fill_hvac_inspection_latest(
        self, *, building: str, bucket_key: str, emit_log: Callable[[str], None], force_refresh: bool = False,
    ) -> Dict[str, Any]:
        return self._fill_inspection_latest(
            source_family=FAMILY_HVAC_INSPECTION, building=building, bucket_key=bucket_key, emit_log=emit_log,
            **(INSPECTION_FORCE_FILL_KWARGS if force_refresh else {}),
        )

    def _inspection_point_rule_snapshot(self) -> tuple[dict, int]:
        root = Path(self.runtime_config.get("paths", {}).get("runtime_state_root") or ".runtime")
        path = root / "inspection_remote_point_rules.json"
        try:
            saved = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return self.runtime_config.get("inspection_data", {}).get("point_overrides", {}), 0
        if "revision" in saved and "point_overrides" in saved:
            return normalize_inspection_point_overrides(saved["point_overrides"]), saved["revision"]
        return normalize_inspection_point_overrides(saved), 0

    def _inspection_point_rules(self) -> dict:
        return self._inspection_point_rule_snapshot()[0]

    def set_inspection_point_rules(self, rules: dict, *, revision: int | None = None) -> dict:
        from app.config.inspection_data_config import InspectionPointRevisionConflict

        self._ensure_internal_source_writer("巡检测点配置同步")
        rules = normalize_inspection_point_overrides(rules)
        if revision is not None and (type(revision) is not int or revision <= 0):
            raise ValueError("巡检测点配置版本必须为正整数")
        root = Path(self.runtime_config.get("paths", {}).get("runtime_state_root") or ".runtime")
        path = root / "inspection_remote_point_rules.json"
        with self._lock:
            previous_rules, previous_revision = self._inspection_point_rule_snapshot()
            if previous_rules == rules:
                # 规则完全一致：直接确认成功，并保留内网最高版本（绝不回退）。
                # 仅当传入版本严格更高时才上调收敛；同规则的低版本漂移（时钟回拨/配置还原/重新部署）
                # 不得降低内网版本，否则会让随后到达的“异规则但版本介于两者之间”的过期推送被误判为更新而覆盖配置。
                effective_revision = max(previous_revision, revision or 0)
                if effective_revision != previous_revision or not path.exists():
                    saved = rules if not effective_revision else {"revision": effective_revision, "point_overrides": rules}
                    atomic_write_text(path, json.dumps(saved, ensure_ascii=False), encoding="utf-8")
                return rules
            # 规则确实不同：必须携带严格更新的版本，否则判为过期/冲突，保留内网现有配置。
            if previous_revision and (revision is None or revision <= previous_revision):
                raise InspectionPointRevisionConflict("巡检测点配置版本过期或冲突，保留内网现有配置")
            saved = rules if revision is None else {"revision": revision, "point_overrides": rules}
            atomic_write_text(path, json.dumps(saved, ensure_ascii=False), encoding="utf-8")
        return rules

    def _inspection_selection_matches(self, entry: dict, metadata: dict) -> bool:
        bucket_key = entry.get("bucket_key")
        if bucket_key != inspection_hour_bucket():
            return True
        # Older cache rows lack the real sample timestamp; replay only if the whole query was in this slot.
        stamp = str(metadata.get("value_time") or metadata.get("query_start") or "")
        if stamp:
            try:
                if inspection_hour_bucket(datetime.strptime(stamp, "%Y-%m-%d %H:%M:%S")) != bucket_key:
                    return False
            except ValueError:
                return False
        rules = self._inspection_point_rules()
        return metadata.get("point_overrides", {}) == rules.get(entry.get("building"), {}).get(entry.get("source_family"), {})

    def _fill_inspection_latest(
        self, *, source_family: str, building: str, bucket_key: str, emit_log: Callable[[str], None],
        force_refresh_existing: bool = False,
    ) -> Dict[str, Any]:
        self._ensure_internal_source_writer("巡检最新源文件补采")
        if source_family not in INSPECTION_REPORT_TEMPLATES:
            raise ValueError("不支持的巡检源文件类型")
        parsed_bucket = _parse_hour_bucket(bucket_key)
        if parsed_bucket is None or parsed_bucket.strftime("%Y-%m-%d %H") != bucket_key:
            raise ValueError("巡检数据源文件时间桶必须为 YYYY-MM-DD HH")
        if building not in self._family_buildings(source_family):
            raise ValueError("巡检数据源文件未启用或楼栋不支持")
        if self._stop_event.is_set():
            raise RuntimeError("巡检数据源文件下载已取消")
        # 强制补采（巡检实时采集）必须真正回源：跳过对象级已有缓存短路。
        existing = None if force_refresh_existing else self._existing_latest_refresh_result(
            source_family=source_family, building=building, bucket_key=bucket_key,
        )
        if existing is not None:
            return existing
        cfg = load_handover_config(self.runtime_config)
        cfg["inspection_data"] = copy.deepcopy(self.runtime_config.get("inspection_data", {}))
        cfg["inspection_data"]["point_overrides"] = self._inspection_point_rules()
        if force_refresh_existing:
            cfg["inspection_data"]["live_latest_sample"] = True
        if self._tmp_root is None:
            raise RuntimeError("共享缓存根目录未配置")
        service = HandoverDownloadService(
            cfg,
            download_browser_pool=self.download_browser_pool,
            business_root_override=self._tmp_root / self._family_dir_name(source_family) / self._bucket_path_segment(bucket_key) / building,
        )
        collection_started_at = int(time.time() * 1000)
        try:
            result = service.run_inspection_data_only(building=building, source_family=source_family, emit_log=emit_log)
        except ReportNoSamples:
            if not self._stop_event.is_set() and inspection_hour_bucket() == bucket_key:
                enqueue_empty_report_notice(self.runtime_config, family=source_family, building=building,
                                            report_label=INSPECTION_REPORT_TEMPLATES[source_family], window=bucket_key)
            raise
        if force_refresh_existing:
            result = {**result, "collection_started_at": collection_started_at}
        if inspection_hour_bucket(datetime.strptime(result["query_end"], "%Y-%m-%d %H:%M:%S")) != bucket_key:
            raise RuntimeError("巡检接口查询时间已跨时段，不登记到旧时段")
        if inspection_hour_bucket(datetime.strptime(result["value_time"], "%Y-%m-%d %H:%M:%S")) != bucket_key:
            raise RuntimeError("巡检接口实测时间不属于本时段，不登记旧采样")
        if self._stop_event.is_set():
            raise RuntimeError("巡检接口采集已取消")
        self._tmp_root.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=self._tmp_root) as tmp:
            path = Path(tmp) / "inspection.json"
            atomic_write_text(path, json.dumps({**result, "bucket_key": bucket_key}, ensure_ascii=False, allow_nan=False), encoding="utf-8")
            return self._store_entry(
                source_family=source_family, building=building,
                bucket_kind="latest", bucket_key=bucket_key, duty_date=bucket_key[:10], duty_shift="",
                source_path=path, status="ready",
                metadata={
                    "family": source_family, "building": building, "template_name": INSPECTION_REPORT_TEMPLATES[source_family],
                    "query_start": result["query_start"], "query_end": result["query_end"], "scale_label": "5分钟",
                    "value_time": result["value_time"],
                    "point_overrides": result.get("point_overrides", {}),
                },
            )

    @staticmethod
    def _read_inspection_document(path: Path, *, building: str, family: str, bucket: str) -> Dict[str, Any]:
        with path.open("rb") as handle:
            content = handle.read(4 * 1024 * 1024 + 1)
        if len(content) > 4 * 1024 * 1024:
            raise ValueError("巡检快照超出大小限制")
        doc = json.loads(content)
        if (not isinstance(doc, dict) or doc.get("schema_version") != 1
                or (doc.get("building"), doc.get("source_family"), doc.get("bucket_key")) != (building, family, bucket)
                or doc.get("report_name") != INSPECTION_REPORT_TEMPLATES[family]
                or not isinstance(doc.get("rows"), list) or not doc["rows"]):
            raise ValueError("巡检快照标识或测点数据无效")
        return doc

    def read_inspection_snapshot(self, *, source_date: str, bucket_key: str = "", building: str = "") -> Dict[str, Any]:
        if self.store is None or self.role_mode != "internal":
            raise RuntimeError("巡检接口缓存未初始化")
        if datetime.strptime(source_date, "%Y-%m-%d").date().isoformat() != source_date:
            raise ValueError("巡检日期必须为 YYYY-MM-DD")
        buckets = [f"{source_date} {hour:02d}" for hour in range(22, -1, -2)]
        if bucket_key:
            if bucket_key not in buckets:
                raise ValueError("巡检时段必须是所选日期的偶数整点")
            buckets = [bucket_key]
        if building and building not in {"D楼", "E楼"}:
            raise ValueError("巡检测点只支持 D楼、E楼")
        required = [(b, family) for b in ((building,) if building else ("D楼", "E楼"))
                    for family in INSPECTION_REPORT_TEMPLATES]
        by_bucket = {bucket: {} for bucket in buckets}
        for building, family in required:
            entries = self.store.list_source_cache_entries(
                source_family=family, building=building, bucket_kind="latest", bucket_key=bucket_key,
                duty_date=source_date, status="ready", limit=24,
            )
            for entry in entries:
                bucket = entry.get("bucket_key")
                if bucket not in by_bucket:
                    continue
                path = self._resolve_entry_file_path(entry)
                if path is None:
                    continue
                try:
                    doc = self._read_inspection_document(path, building=building, family=family, bucket=bucket)
                except (OSError, ValueError) as exc:
                    self._repair_entry_to_failed(entry, error_text=str(exc), log_reason="巡检接口缓存不可读")
                    continue
                by_bucket[bucket][building, family] = doc
        selected = next((bucket for bucket in buckets if len(by_bucket[bucket]) == len(required)), buckets[0])
        return {"ok": True, "bucket_key": selected, "datasets": list(by_bucket[selected].values())}

    def read_latest_inspection_points(self, *, building: str) -> Dict[str, Any]:
        if building not in {"D楼", "E楼"}:
            raise ValueError("巡检测点只支持 D楼、E楼")
        if self.store is None or self.role_mode != "internal":
            raise RuntimeError("巡检接口缓存未初始化")
        datasets = []
        for family in INSPECTION_REPORT_TEMPLATES:
            entries = self.store.list_source_cache_entries(source_family=family, building=building,
                                                           bucket_kind="latest", status="ready", limit=24)
            for entry in sorted(entries, key=lambda item: item.get("bucket_key", ""), reverse=True):
                path = self._resolve_entry_file_path(entry, allow_previous_inspection_rules=True)
                if path is None:
                    continue
                try:
                    doc = self._read_inspection_document(path, building=building, family=family, bucket=entry["bucket_key"])
                except (OSError, ValueError):
                    continue
                if doc.get("point_ids"):
                    datasets.append(doc)
                    break
        return {"ok": True, "datasets": datasets}

    def _fill_energy_report_latest(
        self, *, source_family: str, building: str, bucket_key: str, emit_log: Callable[[str], None],
    ) -> Dict[str, Any]:
        label = ENERGY_REPORT_LABELS[source_family]
        self._ensure_internal_source_writer(label)
        if self._stop_event.is_set():
            raise RuntimeError(f"{label}下载已取消")
        if self.download_browser_pool is None or self._tmp_root is None:
            raise RuntimeError(f"{label}等待内网浏览器池和共享缓存就绪")
        service = HandoverDownloadService(
            load_handover_config(self.runtime_config),
            download_browser_pool=self.download_browser_pool,
            business_root_override=self._tmp_root / source_family / bucket_key / building,
        )
        result = service.run_energy_report_only(
            source_family=source_family, building=building, period=bucket_key, emit_log=emit_log,
        )
        files = result.get("success_files", [])
        if not files:
            errors = "; ".join(str(item.get("error", "")) for item in result.get("failed", []))
            raise RuntimeError(f"{label}下载失败: {building}/{bucket_key}; {errors}")
        source = Path(files[0]["file_path"])
        try:
            validate_xlsx_archive(source)
        except Exception as exc:
            raise ValueError(f"{label} 文件损坏: {building}/{bucket_key}: {exc}") from exc
        if self._stop_event.is_set():
            raise RuntimeError(f"{label}下载已取消")
        return self._store_entry(
            source_family=source_family, building=building,
            bucket_kind="latest", bucket_key=bucket_key, duty_date="", duty_shift="",
            source_path=source, status="ready",
            metadata={
                "family": source_family,
                "building": building,
                "period": bucket_key,
                "query_start": result.get("start_time", ""),
                "query_end": result.get("end_time", "") if source_family != FAMILY_PUE_CONFIRMATION else "",
                "scale_label": "小时" if source_family == FAMILY_UTILITY_FEEDER_DEVIATION else "",
            },
        )

    def fill_handover_latest(self, *, building: str, bucket_key: str, emit_log: Callable[[str], None], force_refresh: bool = False) -> Dict[str, Any]:
        self._ensure_internal_source_writer("交接班最新源文件补采")
        existing = None if force_refresh else self.recover_handover_excel(source_family=FAMILY_HANDOVER_LOG, building=building,
                                               bucket_kind="latest", bucket_key=bucket_key)
        if existing:
            return existing
        cfg = load_handover_config(self.runtime_config)
        temp_root = self._handover_temp_root(
            bucket_kind="latest",
            bucket_key=bucket_key,
            building=building,
        )
        service = HandoverDownloadService(
            cfg,
            download_browser_pool=self.download_browser_pool,
            business_root_override=temp_root,
        )
        result = service.run(buildings=[building], end_time=self._handover_latest_query_end(bucket_key),
                             switch_network=False, reuse_cached=False, emit_log=emit_log)
        success_files = result.get("success_files", []) if isinstance(result.get("success_files", []), list) else []
        if not success_files:
            raise RuntimeError(f"本小时缓存下载失败: {building}，{self._handover_download_error(result)}")
        item = success_files[0]
        source_path = Path(str(item.get("file_path", "") or "").strip())
        if not source_path.exists():
            raise FileNotFoundError(f"下载完成后的源文件不存在: {source_path}")
        normalized_result_context = self._resolve_handover_entry_duty_context(
            {
                "bucket_key": bucket_key,
                "duty_date": result.get("duty_date"),
                "duty_shift": result.get("duty_shift"),
            }
        )
        return self._store_entry(
            source_family=FAMILY_HANDOVER_LOG,
            building=building,
            bucket_kind="latest",
            bucket_key=bucket_key,
            duty_date=normalized_result_context["duty_date"],
            duty_shift=normalized_result_context["duty_shift"],
            source_path=source_path,
            status="ready",
            metadata={
                "family": FAMILY_HANDOVER_LOG,
                "building": building,
                "duty_date": normalized_result_context["duty_date"],
                "duty_shift": normalized_result_context["duty_shift"],
            },
        )

    def fill_handover_capacity_latest(self, *, building: str, bucket_key: str, emit_log: Callable[[str], None], force_refresh: bool = False) -> Dict[str, Any]:
        self._ensure_internal_source_writer("交接班容量最新源文件补采")
        existing = None if force_refresh else self.recover_handover_excel(source_family=FAMILY_HANDOVER_CAPACITY_REPORT, building=building,
                                               bucket_kind="latest", bucket_key=bucket_key)
        if existing:
            return existing
        cfg = load_handover_config(self.runtime_config)
        temp_root = self._handover_capacity_temp_root(
            bucket_kind="latest",
            bucket_key=bucket_key,
            building=building,
        )
        service = HandoverDownloadService(
            cfg,
            download_browser_pool=self.download_browser_pool,
            business_root_override=temp_root,
        )
        result = service.run_capacity_only(buildings=[building], end_time=self._handover_latest_query_end(bucket_key),
                                           switch_network=False, reuse_cached=False, emit_log=emit_log)
        success_files = result.get("success_files", []) if isinstance(result.get("success_files", []), list) else []
        if not success_files:
            raise RuntimeError(f"本小时容量缓存下载失败: {building}，{self._handover_download_error(result)}")
        item = success_files[0]
        source_path = Path(str(item.get("file_path", "") or "").strip())
        if not source_path.exists():
            raise FileNotFoundError(f"下载完成后的容量源文件不存在: {source_path}")
        normalized_result_context = self._resolve_handover_entry_duty_context(
            {
                "bucket_key": bucket_key,
                "duty_date": result.get("duty_date"),
                "duty_shift": result.get("duty_shift"),
            }
        )
        return self._store_entry(
            source_family=FAMILY_HANDOVER_CAPACITY_REPORT,
            building=building,
            bucket_kind="latest",
            bucket_key=bucket_key,
            duty_date=normalized_result_context["duty_date"],
            duty_shift=normalized_result_context["duty_shift"],
            source_path=source_path,
            status="ready",
            metadata={
                "family": FAMILY_HANDOVER_CAPACITY_REPORT,
                "building": building,
                "duty_date": normalized_result_context["duty_date"],
                "duty_shift": normalized_result_context["duty_shift"],
            },
        )

    @staticmethod
    def _handover_download_error(result):
        return "；".join(str(item.get("error")) for item in result.get("failed", []) if item.get("error")) or "未返回有效文件"

    @staticmethod
    def _handover_latest_query_end(bucket_key):
        start = datetime.strptime(bucket_key, "%Y-%m-%d %H")
        return min(_now_dt(), start + timedelta(hours=1, seconds=-1)).strftime("%Y-%m-%d %H:%M:%S")

    def _existing_handover_for_shift(self, family, buildings, duty_date, duty_shift):
        return [entry for building in buildings if (entry := self.recover_handover_excel(
            source_family=family, building=building, bucket_kind="date", bucket_key=duty_date,
            duty_date=duty_date, duty_shift=duty_shift))]

    def _handover_shift_query_end(self, duty_date, duty_shift):
        start, end = self._handover_excel_window("date", duty_date, duty_date, duty_shift)
        query_end = min(_now_dt(), end - timedelta(seconds=1))
        if query_end < start:
            raise ValueError("交接班目标班次尚未开始")
        return query_end.strftime("%Y-%m-%d %H:%M:%S")

    def fill_handover_history(self, *, buildings: List[str], duty_date: str, duty_shift: str, emit_log: Callable[[str], None],
                              download_errors: List[str] | None = None) -> List[Dict[str, Any]]:
        self._ensure_internal_source_writer("交接班历史源文件补采")
        normalized_shift = str(duty_shift or "").strip().lower()
        if normalized_shift not in {"day", "night"}:
            raise RuntimeError("交接班历史补采必须指定 day/night 班次，禁止生成通用交接班目录")
        cfg = load_handover_config(self.runtime_config)
        temp_root = self._handover_temp_root(
            bucket_kind="date",
            bucket_key=duty_date,
            duty_date=duty_date,
            duty_shift=normalized_shift,
        )
        service = HandoverDownloadService(
            cfg,
            download_browser_pool=self.download_browser_pool,
            business_root_override=temp_root,
        )
        output = self._existing_handover_for_shift(FAMILY_HANDOVER_LOG, buildings, duty_date, normalized_shift)
        buildings = [b for b in buildings if b not in {item["building"] for item in output}]
        if not buildings:
            return output
        result = service.run(buildings=buildings, duty_date=duty_date, duty_shift=normalized_shift,
                             end_time=self._handover_shift_query_end(duty_date, normalized_shift),
                             switch_network=False, reuse_cached=False, emit_log=emit_log)
        if download_errors is not None and result.get("failed"):
            download_errors.append(f"交接班日志: {self._handover_download_error(result)}")
        success_files = result.get("success_files", []) if isinstance(result.get("success_files", []), list) else []
        for item in success_files:
            building = str(item.get("building", "") or "").strip()
            source_path = Path(str(item.get("file_path", "") or "").strip())
            if not building or not source_path.exists():
                continue
            output.append(
                self._store_entry(
                    source_family=FAMILY_HANDOVER_LOG,
                    building=building,
                    bucket_kind="date",
                    bucket_key=duty_date,
                    duty_date=duty_date,
                    duty_shift=normalized_shift,
                    source_path=source_path,
                    status="ready",
                    metadata={"family": FAMILY_HANDOVER_LOG, "building": building, "duty_date": duty_date, "duty_shift": normalized_shift},
                )
            )
        return output

    def fill_handover_capacity_history(self, *, buildings: List[str], duty_date: str, duty_shift: str, emit_log: Callable[[str], None],
                                       download_errors: List[str] | None = None) -> List[Dict[str, Any]]:
        self._ensure_internal_source_writer("交接班容量历史源文件补采")
        normalized_shift = str(duty_shift or "").strip().lower()
        if normalized_shift not in {"day", "night"}:
            raise RuntimeError("交接班容量历史补采必须指定 day/night 班次，禁止生成通用交接班目录")
        cfg = load_handover_config(self.runtime_config)
        temp_root = self._handover_capacity_temp_root(
            bucket_kind="date",
            bucket_key=duty_date,
            duty_date=duty_date,
            duty_shift=normalized_shift,
        )
        service = HandoverDownloadService(
            cfg,
            download_browser_pool=self.download_browser_pool,
            business_root_override=temp_root,
        )
        output = self._existing_handover_for_shift(FAMILY_HANDOVER_CAPACITY_REPORT, buildings, duty_date, normalized_shift)
        buildings = [b for b in buildings if b not in {item["building"] for item in output}]
        if not buildings:
            return output
        result = service.run_capacity_only(
            buildings=buildings,
            duty_date=duty_date,
            duty_shift=normalized_shift,
            end_time=self._handover_shift_query_end(duty_date, normalized_shift),
            switch_network=False,
            reuse_cached=False,
            emit_log=emit_log,
        )
        if download_errors is not None and result.get("failed"):
            download_errors.append(f"容量报表: {self._handover_download_error(result)}")
        success_files = result.get("success_files", []) if isinstance(result.get("success_files", []), list) else []
        for item in success_files:
            building = str(item.get("building", "") or "").strip()
            source_path = Path(str(item.get("file_path", "") or "").strip())
            if not building or not source_path.exists():
                continue
            output.append(
                self._store_entry(
                    source_family=FAMILY_HANDOVER_CAPACITY_REPORT,
                    building=building,
                    bucket_kind="date",
                    bucket_key=duty_date,
                    duty_date=duty_date,
                    duty_shift=normalized_shift,
                    source_path=source_path,
                    status="ready",
                    metadata={
                        "family": FAMILY_HANDOVER_CAPACITY_REPORT,
                        "building": building,
                        "duty_date": duty_date,
                        "duty_shift": normalized_shift,
                    },
                )
            )
        return output

    def fill_day_metric_history(self, *, selected_dates: List[str], building_scope: str, building: str | None, emit_log: Callable[[str], None]) -> List[Dict[str, Any]]:
        self._ensure_internal_source_writer("12项源文件索引别名登记")
        target_buildings = (
            [str(building or "").strip()]
            if str(building_scope or "").strip() == "single"
            else [str(item or "").strip() for item in self.get_enabled_buildings() if str(item or "").strip()]
        )
        target_buildings = [item for item in target_buildings if item]
        output: List[Dict[str, Any]] = []
        missing_units: List[str] = []
        for duty_date in [str(item or "").strip() for item in (selected_dates or []) if str(item or "").strip()]:
            for building_name in target_buildings:
                entry = self._get_latest_ready_handover_entry_for_date(
                    building=building_name,
                    duty_date=duty_date,
                    emit_log=emit_log,
                )
                source_file = str(entry.get("file_path", "") or "").strip() if isinstance(entry, dict) else ""
                if not source_file:
                    missing_units.append(f"{building_name}({duty_date})")
                    continue
                cache_bucket_kind = str(entry.get("bucket_kind", "") or "").strip()
                cache_bucket_key = str(entry.get("bucket_key", "") or "").strip()
                cache_entry_id = str(entry.get("entry_id", "") or "").strip()
                resolution_source = str(entry.get("resolution_source", "") or "").strip()
                alias_entry = self._store_alias_entry(
                    source_family=FAMILY_HANDOVER_LOG,
                    building=building_name,
                    bucket_kind="date",
                    bucket_key=duty_date,
                    duty_date=duty_date,
                    duty_shift="all",
                    origin_entry=entry,
                    metadata={
                        "family": FAMILY_HANDOVER_LOG,
                        "building": building_name,
                        "duty_date": duty_date,
                        "duty_shift": "all",
                        "resolution_source": resolution_source or "cache_alias",
                        "source_bucket_kind": cache_bucket_kind,
                        "source_bucket_key": cache_bucket_key,
                        "source_entry_id": cache_entry_id,
                        "selected_source_file": source_file,
                    },
                )
                emit_log(
                    f"[12项历史共享文件补采] 已登记交接班源文件索引别名: duty_date={duty_date}, "
                    f"building={building_name}, source={source_file}, "
                    f"resolution={resolution_source or '-'}, cache={cache_bucket_kind}/{cache_bucket_key}, "
                    f"origin_entry_id={cache_entry_id or '-'}, alias_entry_id={alias_entry.get('entry_id', '') or '-'}"
                )
                output.append(alias_entry)
        if missing_units:
            raise RuntimeError(f"缺少可复用的交接班源文件: {', '.join(missing_units)}")
        return output

    def fill_monthly_latest(self, *, building: str, bucket_key: str, emit_log: Callable[[str], None]) -> List[Dict[str, Any]]:
        self._ensure_internal_source_writer("月报最新源文件补采")
        if self._tmp_root is None:
            raise RuntimeError("共享缓存临时目录未配置")
        save_dir = self._tmp_root / "monthly_latest" / bucket_key / building
        save_dir.mkdir(parents=True, exist_ok=True)
        cfg = self._prepare_monthly_runtime_config(buildings=[building], save_dir=save_dir)
        module = self._get_monthly_download_module()
        result = module.run_download_only_auto_once(cfg, source_name=f"共享缓存-月报-{building}")
        file_items = result.get("file_items", []) if isinstance(result.get("file_items", []), list) else []
        output: List[Dict[str, Any]] = []
        for item in file_items:
            building_name = str(item.get("building", "") or "").strip()
            source_path = Path(str(item.get("file_path", "") or "").strip())
            if building_name != building or not source_path.exists():
                continue
            output.append(
                self._store_entry(
                    source_family=FAMILY_MONTHLY_REPORT,
                    building=building_name,
                    bucket_kind="latest",
                    bucket_key=bucket_key,
                    duty_date=str(item.get("upload_date", "") or "").strip(),
                    duty_shift="",
                    source_path=source_path,
                    status="ready",
                    metadata={"family": FAMILY_MONTHLY_REPORT, "building": building_name, "upload_date": str(item.get("upload_date", "") or "").strip()},
                )
            )
        return output

    def fill_top5_monthly_report_latest(self, *, building: str, bucket_key: str, emit_log: Callable[[str], None]) -> List[Dict[str, Any]]:
        source_family = FAMILY_TOP5_MONTHLY_REPORT
        family_label = FAMILY_LABELS.get(source_family, source_family)
        self._ensure_internal_source_writer(f"{family_label}最新源文件补采")
        if self._tmp_root is None:
            raise RuntimeError("共享缓存临时目录未配置")
        save_dir = self._tmp_root / "top5_monthly_latest" / bucket_key / building
        save_dir.mkdir(parents=True, exist_ok=True)
        cfg = load_handover_config(self.runtime_config)
        service = HandoverDownloadService(
            cfg,
            download_browser_pool=self.download_browser_pool,
            business_root_override=save_dir,
        )
        result = service.run_top5_monthly_report_only(
            buildings=[building],
            switch_network=False,
            reuse_cached=False,
            emit_log=emit_log,
        )
        success_files = result.get("success_files", []) if isinstance(result.get("success_files", []), list) else []
        output: List[Dict[str, Any]] = []
        bucket_date = self._date_text_from_bucket_key(bucket_key)
        duty_date = bucket_date or datetime.now().strftime("%Y-%m-%d")
        for item in success_files:
            building_name = str(item.get("building", "") or "").strip()
            source_path = Path(str(item.get("file_path", "") or "").strip())
            if building_name != building or not source_path.exists():
                continue
            output.append(
                self._store_entry(
                    source_family=source_family,
                    building=building_name,
                    bucket_kind="latest",
                    bucket_key=bucket_key,
                    duty_date=duty_date,
                    duty_shift="",
                    source_path=source_path,
                    status="ready",
                    metadata={
                        "family": source_family,
                        "building": building_name,
                        "upload_date": duty_date,
                        "report_month": duty_date[:7],
                        "report_name": HandoverDownloadService._top5_monthly_report_template_name(building_name),
                    },
                )
            )
        return output

    def fill_monthly_history(self, *, selected_dates: List[str], buildings: List[str] | None = None, emit_log: Callable[[str], None]) -> List[Dict[str, Any]]:
        self._ensure_internal_source_writer("月报历史源文件补采")
        if self._tmp_root is None:
            raise RuntimeError("共享缓存临时目录未配置")
        target_buildings = [str(item or "").strip() for item in (buildings or self.get_enabled_buildings()) if str(item or "").strip()]
        normalized_dates = [str(item or "").strip() for item in (selected_dates or []) if str(item or "").strip()]
        date_key = "_".join(normalized_dates)
        if not date_key:
            run_key = "manual"
        elif len(date_key) <= 80:
            run_key = date_key
        else:
            digest = hashlib.sha1(date_key.encode("utf-8")).hexdigest()[:12]
            run_key = f"{normalized_dates[0]}_{normalized_dates[-1]}_{len(normalized_dates)}d_{digest}"
        save_dir = self._tmp_root / "monthly_by_date" / run_key
        save_dir.mkdir(parents=True, exist_ok=True)
        cfg = self._prepare_monthly_runtime_config(buildings=target_buildings, save_dir=save_dir)
        module = self._get_monthly_download_module()
        result = module.run_download_only_with_selected_dates(cfg, selected_dates=normalized_dates, source_name="共享缓存-月报历史日期")
        file_items = result.get("file_items", []) if isinstance(result.get("file_items", []), list) else []
        output: List[Dict[str, Any]] = []
        for item in file_items:
            building = str(item.get("building", "") or "").strip()
            duty_date = str(item.get("upload_date", "") or "").strip()
            source_path = Path(str(item.get("file_path", "") or "").strip())
            if not building or not duty_date or not source_path.exists():
                continue
            output.append(
                self._store_entry(
                    source_family=FAMILY_MONTHLY_REPORT,
                    building=building,
                    bucket_kind="date",
                    bucket_key=duty_date,
                    duty_date=duty_date,
                    duty_shift="",
                    source_path=source_path,
                    status="ready",
                    metadata={"family": FAMILY_MONTHLY_REPORT, "building": building, "upload_date": duty_date},
                )
            )
        return output

    def _alarm_event_api_site(self, building: str) -> Dict[str, Any]:
        candidates = self.runtime_config.get("internal_source_sites", [])
        download = self.runtime_config.get("download", {})
        handover = self.runtime_config.get("handover_log", {})
        handover_download = handover.get("download", {}) if isinstance(handover, dict) else {}
        sources = [
            candidates,
            download.get("sites", []) if isinstance(download, dict) else [],
            handover.get("sites", []) if isinstance(handover, dict) else [],
            handover_download.get("sites", []) if isinstance(handover_download, dict) else [],
        ]
        for raw_sites in sources:
            sites = [item for item in raw_sites if isinstance(item, dict)] if isinstance(raw_sites, list) else []
            if not sites:
                continue
            for site in sites:
                if (
                    str(site.get("building", "") or "").strip() == str(building or "").strip()
                    and bool(site.get("enabled", False))
                    and str(site.get("host") or site.get("url") or "").strip()
                    and str(site.get("username") or "").strip()
                    and str(site.get("password") or "")
                ):
                    return site
            break
        raise RuntimeError(f"未找到已启用且配置完整的告警站点: {building}")

    def _fill_alarm_event_api(
        self, *, building: str, bucket_kind: str, bucket_key: str,
        emit_log: Callable[[str], None], duty_date: str = "", duty_shift: str = "",
        query_start: str = "", query_end: str = "", manual: bool = False,
    ) -> Dict[str, Any]:
        import asyncio
        import time

        from app.modules.shared_bridge.service.alarm_api_session_adapter import export_alarm_event_json
        from app.modules.shared_bridge.service.alarm_event_page_export_service import _parse_query_datetime
        from app.modules.shared_bridge.service.api_request_capacity import api_request_slot

        if self._stop_event.is_set():
            raise RuntimeError("告警源文件采集已取消")
        site = self._alarm_event_api_site(building)
        if bucket_kind == "handover_window":
            temp_root = self._alarm_handover_window_temp_root(
                duty_date=duty_date, duty_shift=duty_shift, building=building,
            )
            log_prefix = f"[共享缓存][交接班告警API][{building}] "
        else:
            temp_root = self._alarm_temp_root(bucket_key=bucket_key, building=building, bucket_kind="latest")
            log_prefix = f"[共享缓存][告警API][{building}] "
        temp_root.mkdir(parents=True, exist_ok=True)
        deadline = time.monotonic() + self.history_fill_timeout_sec

        async def _export(json_path: Path) -> Dict[str, Any]:
            task = asyncio.create_task(export_alarm_event_json(
                site, output_path=json_path, source_family=FAMILY_ALARM_EVENT,
                building=building, bucket_kind=bucket_kind, bucket_key=bucket_key,
                query_start=query_start or None, query_end=query_end or None,
                emit_log=emit_log, log_prefix=log_prefix,
            ))
            try:
                while True:
                    if self._stop_event.is_set() or time.monotonic() >= deadline:
                        task.cancel()
                        try:
                            await task
                        except asyncio.CancelledError:
                            pass
                        raise RuntimeError("告警源文件采集已取消" if self._stop_event.is_set() else "告警源文件采集超时")
                    done, _ = await asyncio.wait({task}, timeout=min(0.2, max(0, deadline - time.monotonic())))
                    if done:
                        return task.result()
            finally:
                if not task.done():
                    task.cancel()
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass

        with TemporaryDirectory(prefix="alarm-", dir=temp_root) as temp_dir:
            json_path = Path(temp_dir) / "alarm.json"
            while True:
                if self._stop_event.is_set():
                    raise RuntimeError("告警源文件采集已取消")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError("告警源文件采集超时")
                slot = api_request_slot(timeout_sec=min(0.2, remaining))
                try:
                    slot.__enter__()
                except RuntimeError:
                    continue
                break
            try:
                payload = asyncio.run(_export(json_path))
            finally:
                slot.__exit__(None, None, None)

            if self._stop_event.is_set():
                raise RuntimeError("告警源文件采集已取消")
            if time.monotonic() >= deadline:
                raise RuntimeError("告警源文件采集超时")
            if not isinstance(payload, dict):
                raise RuntimeError("告警 API 返回结果无效")
            document = load_alarm_event_json(json_path)
            if (
                document.get("building") != building
                or document.get("bucket_kind") != bucket_kind
                or document.get("bucket_key") != bucket_key
                or payload.get("row_count") != document.get("row_count")
                or payload.get("query_start") != document.get("query_start")
                or payload.get("query_end") != document.get("query_end")
                or payload.get("count_summary") != document.get("count_summary")
            ):
                raise RuntimeError("告警 JSON 与采集结果不一致")
            if bucket_kind == "handover_window" and (
                _parse_query_datetime(document["query_start"]) != _parse_query_datetime(query_start)
                or _parse_query_datetime(document["query_end"]) != _parse_query_datetime(query_end)
            ):
                raise RuntimeError("交接班告警 JSON 查询窗口与请求不一致")
            metadata = {
                "family": FAMILY_ALARM_EVENT,
                "building": building,
                "row_count": document["row_count"],
                "query_start": document["query_start"],
                "query_end": document["query_end"],
                "count_summary": document["count_summary"],
            }
            if manual:
                metadata["manual"] = True
            if bucket_kind == "handover_window":
                metadata.update({
                    "purpose": "handover_alarm_window",
                    "duty_date": duty_date,
                    "duty_shift": duty_shift,
                })
            if self._stop_event.is_set():
                raise RuntimeError("告警源文件采集已取消")
            if time.monotonic() >= deadline:
                raise RuntimeError("告警源文件采集超时")
            return self._store_entry(
                source_family=FAMILY_ALARM_EVENT, building=building,
                bucket_kind=bucket_kind, bucket_key=bucket_key,
                duty_date=duty_date, duty_shift=duty_shift,
                source_path=json_path, status="ready", metadata=metadata,
            )

    def fill_alarm_event_latest(self, *, building: str, bucket_key: str, emit_log: Callable[[str], None]) -> Dict[str, Any]:
        self._ensure_internal_source_writer("告警最新源文件补采")
        return self._fill_alarm_event_api(
            building=building, bucket_kind="latest", bucket_key=bucket_key, emit_log=emit_log,
        )

    def fill_alarm_event_manual(self, *, building: str, bucket_key: str, emit_log: Callable[[str], None]) -> Dict[str, Any]:
        self._ensure_internal_source_writer("告警手动源文件补采")
        return self._fill_alarm_event_api(
            building=building, bucket_kind="latest", bucket_key=bucket_key, emit_log=emit_log, manual=True,
        )

    def fill_alarm_event_handover_window(
        self,
        *,
        building: str,
        duty_date: str,
        duty_shift: str,
        query_start: str,
        query_end: str,
        emit_log: Callable[[str], None],
    ) -> Dict[str, Any]:
        self._ensure_internal_source_writer("交接班告警窗口源文件补采")
        duty_date_text = str(duty_date or "").strip()
        duty_shift_text = str(duty_shift or "").strip().lower()
        if not duty_date_text or not duty_shift_text:
            raise ValueError("交接班告警窗口补采缺少 duty_date/duty_shift")
        query_start_text = str(query_start or "").strip()
        query_end_text = str(query_end or "").strip()
        if not query_start_text or not query_end_text:
            raise ValueError("交接班告警窗口补采缺少 query_start/query_end")
        from app.modules.shared_bridge.service.alarm_event_page_export_service import _parse_query_datetime

        start_dt = _parse_query_datetime(query_start_text)
        end_dt = _parse_query_datetime(query_end_text)
        if start_dt is None or end_dt is None or end_dt <= start_dt or duty_shift_text not in {"day", "night"}:
            raise ValueError("交接班告警窗口无效")
        self._alarm_event_api_site(building)
        with self._lock:
            lock = self._alarm_window_locks.setdefault(building, threading.Lock())
        deadline = time.monotonic() + self.history_fill_timeout_sec
        while not lock.acquire(timeout=0.2):
            if self._stop_event.is_set() or time.monotonic() >= deadline:
                raise RuntimeError("等待同楼交接班告警采集超时或已取消")
        try:
            if self._stop_event.is_set():
                raise RuntimeError("交接班告警窗口采集已取消")
            target = self._source_target_path(
                source_family=FAMILY_ALARM_EVENT, building=building, bucket_kind="handover_window",
                bucket_key=duty_date_text, duty_date=duty_date_text, duty_shift=duty_shift_text,
                source_path=Path("alarm.json"),
            )
            try:
                existing = load_alarm_event_json(target)
                existing_start = _parse_query_datetime(existing.get("query_start"))
                existing_end = _parse_query_datetime(existing.get("query_end"))
            except (OSError, ValueError, RuntimeError):
                existing = {}
                existing_start = existing_end = None
            if (existing.get("building") == building and existing.get("bucket_kind") == "handover_window"
                    and existing.get("bucket_key") == duty_date_text and existing_start is not None and existing_end is not None
                    and existing_start <= start_dt and existing_end >= end_dt
                    and all(isinstance(row, dict) and _parse_query_datetime(row.get("event_time")) is not None
                            for row in existing.get("rows", []))):
                emit_log(f"[共享缓存][交接班告警API][{building}] 复用已覆盖请求窗口的源文件")
                return self._store_entry(
                    source_family=FAMILY_ALARM_EVENT, building=building, bucket_kind="handover_window",
                    bucket_key=duty_date_text, duty_date=duty_date_text, duty_shift=duty_shift_text,
                    source_path=target, status="ready", metadata={
                        "family": FAMILY_ALARM_EVENT, "building": building, "purpose": "handover_alarm_window",
                        "duty_date": duty_date_text, "duty_shift": duty_shift_text,
                        "row_count": existing["row_count"], "query_start": existing["query_start"],
                        "query_end": existing["query_end"], "count_summary": existing.get("count_summary", {}),
                    },
                )
            return self._fill_alarm_event_api(
                building=building, bucket_kind="handover_window", bucket_key=duty_date_text,
                duty_date=duty_date_text, duty_shift=duty_shift_text,
                query_start=query_start_text, query_end=query_end_text, emit_log=emit_log,
            )
        finally:
            lock.release()

    def _run_manual_alarm_refresh_impl(self) -> Dict[str, Any]:
        self._ensure_dirs()
        bucket_key = self._alarm_manual_bucket()
        completed_units: List[str] = []
        failed_units: List[str] = []
        blocked_units: List[str] = []
        running_units: List[str] = []
        manual_error_text = ""
        building_row_counts: Dict[str, int] = {}
        query_start = ""
        query_end = ""
        with self._lock:
            self._manual_alarm_refresh = {
                "running": True,
                "last_run_at": _now_text(),
                "last_success_at": str(self._manual_alarm_refresh.get("last_success_at", "") or "").strip(),
                "last_error": "",
                "bucket_key": bucket_key,
                "successful_buildings": [],
                "failed_buildings": [],
                "blocked_buildings": [],
                "total_row_count": 0,
                "building_row_counts": {},
                "query_start": "",
                "query_end": "",
            }
        self._emit(f"[共享缓存] 开始手动拉取告警信息文件 bucket={bucket_key}")
        pending_buildings: List[str] = []
        for building in self.get_enabled_buildings():
            pause_info = (
                self.download_browser_pool.get_building_pause_info(building)
                if self._uses_browser_pool(FAMILY_ALARM_EVENT)
                and self.download_browser_pool is not None and hasattr(self.download_browser_pool, "get_building_pause_info")
                else {}
            )
            if bool(pause_info.get("suspended", False)):
                blocked_units.append(building)
                continue
            pending_buildings.append(building)
        future_map: Dict[concurrent.futures.Future[Any], str] = {}
        if pending_buildings:
            with concurrent.futures.ThreadPoolExecutor(max_workers=min(len(pending_buildings), len(_DEFAULT_BUILDINGS))) as executor:
                for building in pending_buildings:
                    active_key = (FAMILY_ALARM_EVENT, building, "latest", bucket_key)
                    with self._lock:
                        if active_key in self._active_latest_downloads:
                            running_units.append(building)
                            continue
                        self._active_latest_downloads[active_key] = _now_text()
                    try:
                        future = executor.submit(
                            self.fill_alarm_event_manual,
                            building=building,
                            bucket_key=bucket_key,
                            emit_log=self._emit,
                        )
                    except Exception:
                        with self._lock:
                            self._active_latest_downloads.pop(active_key, None)
                        raise
                    future_map[future] = building
                for future in concurrent.futures.as_completed(future_map):
                    building = future_map[future]
                    try:
                        result = future.result()
                        completed_units.append(building)
                        if isinstance(result, dict):
                            metadata = result.get("metadata", {}) if isinstance(result.get("metadata", {}), dict) else {}
                            row_count = int(metadata.get("row_count", 0) or 0)
                            building_row_counts[building] = row_count
                            if not query_start:
                                query_start = str(metadata.get("query_start", "") or "").strip()
                            if not query_end:
                                query_end = str(metadata.get("query_end", "") or "").strip()
                        with self._lock:
                            self._last_success_at = _now_text()
                    except Exception as exc:  # noqa: BLE001
                        error_text = str(exc)
                        if not manual_error_text:
                            manual_error_text = error_text
                        failed_units.append(building)
                        with self._lock:
                            self._last_error = error_text
                        try:
                            self._record_failed_entry(
                                source_family=FAMILY_ALARM_EVENT,
                                building=building,
                                bucket_kind="latest",
                                bucket_key=bucket_key,
                                error_text=error_text,
                                metadata={"family": FAMILY_ALARM_EVENT, "building": building, "manual": True},
                            )
                        except Exception as record_exc:  # noqa: BLE001
                            self._emit(f"[共享缓存] 记录告警失败状态异常: {record_exc}")
                        self._emit(f"[共享缓存] 手动拉取告警信息失败 building={building}: {exc}")
                    finally:
                        with self._lock:
                            self._active_latest_downloads.pop((FAMILY_ALARM_EVENT, building, "latest", bucket_key), None)
        total_row_count = sum(building_row_counts.values())
        with self._lock:
            self._manual_alarm_refresh = {
                "running": False,
                "last_run_at": str(self._manual_alarm_refresh.get("last_run_at", "") or "").strip() or _now_text(),
                "last_success_at": _now_text() if completed_units else str(self._manual_alarm_refresh.get("last_success_at", "") or "").strip(),
                "last_error": str(manual_error_text or "").strip(),
                "bucket_key": bucket_key,
                "successful_buildings": list(completed_units),
                "failed_buildings": list(failed_units),
                "blocked_buildings": list(blocked_units),
                "running_buildings": list(running_units),
                "total_row_count": total_row_count,
                "building_row_counts": dict(building_row_counts),
                "query_start": query_start,
                "query_end": query_end,
            }
        if failed_units:
            self._emit(
                f"[共享缓存] 手动拉取告警信息结束：成功楼栋 {', '.join(completed_units) or '-'}；"
                f"失败楼栋 {', '.join(failed_units)}；等待恢复楼栋 {', '.join(blocked_units) or '-'}"
            )
        elif blocked_units:
            self._emit(
                f"[共享缓存] 手动拉取告警信息结束：成功楼栋 {', '.join(completed_units) or '-'}；"
                f"等待恢复楼栋 {', '.join(blocked_units)}"
            )
        elif running_units:
            self._emit(f"[共享缓存] 手动拉取告警信息跳过正在采集的楼栋: {', '.join(running_units)}")
        else:
            self._emit(f"[共享缓存] 手动拉取告警信息完成：成功楼栋 {', '.join(completed_units) or '-'}")
        return {
            "accepted": True,
            "running": False,
            "reason": "completed",
            "scope": "alarm_manual",
            "bucket_key": bucket_key,
            "running_buildings": running_units,
            "completed_buildings": completed_units,
            "failed_buildings": failed_units,
            "blocked_buildings": blocked_units,
            "total_row_count": total_row_count,
            "building_row_counts": building_row_counts,
            "query_start": query_start,
            "query_end": query_end,
        }

    def _run_manual_alarm_refresh_background(self) -> None:
        try:
            self._run_manual_alarm_refresh_impl()
        finally:
            with self._lock:
                self._manual_alarm_refresh_thread = None

    def start_manual_alarm_refresh(self) -> Dict[str, Any]:
        if not self.enabled or self.role_mode != "internal" or self.store is None:
            return {"accepted": False, "running": False, "reason": "disabled"}
        with self._lock:
            thread = self._manual_alarm_refresh_thread
            if thread and thread.is_alive():
                return {"accepted": False, "running": True, "reason": "already_running"}
            self._manual_alarm_refresh_thread = threading.Thread(
                target=self._run_manual_alarm_refresh_background,
                name="shared-source-cache-alarm-manual",
                daemon=True,
            )
            self._manual_alarm_refresh_thread.start()
        return {
            "accepted": True,
            "running": True,
            "reason": "started",
            "scope": "alarm_manual",
            "bucket_key": self._alarm_manual_bucket(),
        }

    @staticmethod
    def _cleanup_retention_days_for_entry(entry: Dict[str, Any]) -> int:
        bucket_kind = str(entry.get("bucket_kind", "") or "").strip().lower()
        status = str(entry.get("status", "") or "").strip().lower()
        if status == "failed":
            return 7
        if entry.get("source_family") in ENERGY_REPORT_LABELS:
            return 62
        if bucket_kind == "manual":
            return 3
        if status == "consumed":
            return 7
        if bucket_kind == "date":
            return 60
        return 7

    @staticmethod
    def _entry_cleanup_reference_time(entry: Dict[str, Any]) -> datetime | None:
        metadata = entry.get("metadata", {}) if isinstance(entry.get("metadata", {}), dict) else {}
        candidates = [
            metadata.get("consumed_at"),
            metadata.get("failed_at"),
            metadata.get("refreshing_at"),
            entry.get("downloaded_at"),
            entry.get("updated_at"),
            entry.get("created_at"),
        ]
        for candidate in candidates:
            text = str(candidate or "").strip()
            if not text:
                continue
            try:
                return datetime.strptime(text, "%Y-%m-%d %H:%M:%S")
            except ValueError:
                continue
        return None

    def _managed_family_roots(self) -> List[Path]:
        roots: List[Path] = []
        for root in (
            self._handover_cache_root,
            self._handover_capacity_cache_root,
            self._monthly_cache_root,
            self._alarm_cache_root,
            self._branch_power_cache_root,
        ):
            if root is not None:
                roots.append(root)
        return roots

    def _safe_delete_cached_file(self, *, file_path: Path | None, log_prefix: str) -> bool:
        if file_path is None or not file_path.exists():
            return False
        try:
            file_path.unlink(missing_ok=True)
            return True
        except Exception as exc:  # noqa: BLE001
            self._log_source_cache_event(f"{log_prefix}: path={file_path}, error={exc}")
            return False

    def _collect_referenced_relative_paths(self, *, limit: int = 50000) -> set[str]:
        if self.store is None:
            return set()
        rows = self.store.list_cleanup_candidate_source_cache_entries(limit=max(1, int(limit or 1)))
        return {
            str(row.get("relative_path", "") or "").replace("\\", "/").strip()
            for row in rows
            if isinstance(row, dict) and str(row.get("relative_path", "") or "").strip()
        }

    def _cleanup_orphan_cached_files(self, *, limit: int = 1000) -> Dict[str, int]:
        if self.shared_root is None:
            return {"deleted_files": 0, "scanned_files": 0}
        referenced_paths = self._collect_referenced_relative_paths(limit=max(50000, int(limit or 1) * 10))
        cutoff_dt = _now_dt() - timedelta(days=self.ORPHAN_FILE_RETENTION_DAYS)
        deleted_files = 0
        scanned_files = 0
        for family_root in self._managed_family_roots():
            if not family_root.exists():
                continue
            for file_path in family_root.rglob("*"):
                if scanned_files >= max(1, int(limit or 1)):
                    return {"deleted_files": deleted_files, "scanned_files": scanned_files}
                if not file_path.is_file() or file_path.name.startswith("."):
                    continue
                scanned_files += 1
                try:
                    relative_path = file_path.relative_to(self.shared_root).as_posix()
                    stat = file_path.stat()
                except Exception:  # noqa: BLE001
                    continue
                if relative_path in referenced_paths:
                    continue
                modified_dt = datetime.fromtimestamp(stat.st_mtime)
                if modified_dt > cutoff_dt:
                    continue
                if self._safe_delete_cached_file(
                    file_path=file_path,
                    log_prefix="孤儿共享文件删除失败",
                ):
                    deleted_files += 1
                    self._log_source_cache_event(f"已清理孤儿共享文件: path={file_path}")
        return {"deleted_files": deleted_files, "scanned_files": scanned_files}

    def cleanup_expired_entries(self, *, limit: int = 20000) -> Dict[str, Any]:
        if self.store is None or self.shared_root is None or not hasattr(self.store, "list_cleanup_candidate_source_cache_entries"):
            return {"deleted_entries": 0, "deleted_files": 0}
        now_dt = datetime.now()
        deleted_entries = 0
        deleted_files = 0
        rows = self.store.list_cleanup_candidate_source_cache_entries(limit=limit)
        for row in rows:
            if not isinstance(row, dict):
                continue
            reference_dt = self._entry_cleanup_reference_time(row)
            if reference_dt is None:
                continue
            retention_days = self._cleanup_retention_days_for_entry(row)
            if reference_dt > now_dt - timedelta(days=retention_days):
                continue
            file_path = self._resolve_relative_path_under_shared_root(str(row.get("relative_path", "") or "").strip())
            if self.store.delete_source_cache_entry(str(row.get("entry_id", "") or "").strip()):
                deleted_entries += 1
                self._log_source_cache_event(
                    f"清理索引成功: entry_id={row.get('entry_id', '')}, relative_path={row.get('relative_path', '')}"
                )
                if self._safe_delete_cached_file(
                    file_path=file_path,
                    log_prefix="清理共享文件删除失败",
                ):
                    deleted_files += 1
        if deleted_entries > 0:
            self._mark_external_full_snapshot_dirty()
        orphan_cleanup = self._cleanup_orphan_cached_files(limit=min(max(limit, 1), 2000))
        deleted_files += int(orphan_cleanup.get("deleted_files", 0) or 0)
        return {
            "deleted_entries": deleted_entries,
            "deleted_files": deleted_files,
            "deleted_orphan_files": int(orphan_cleanup.get("deleted_files", 0) or 0),
        }

    def delete_manual_alarm_files(self) -> Dict[str, Any]:
        if not self.enabled or self.role_mode != "internal" or self.store is None:
            return {"accepted": False, "reason": "disabled", "deleted_count": 0}
        deleted_count = 0
        deleted_buildings: List[str] = []
        rows = self.store.list_source_cache_entries(
            source_family=FAMILY_ALARM_EVENT,
            bucket_kind="manual",
            limit=1000,
        )
        for row in rows:
            if not isinstance(row, dict):
                continue
            relative_path = str(row.get("relative_path", "") or "").strip()
            file_path = self._resolve_relative_path_under_shared_root(relative_path)
            if self.store.delete_source_cache_entry(str(row.get("entry_id", "") or "").strip()):
                deleted_count += 1
                self._log_source_cache_event(
                    f"清理索引成功: entry_id={row.get('entry_id', '')}, relative_path={relative_path}"
                )
                self._safe_delete_cached_file(
                    file_path=file_path,
                    log_prefix="手动删除共享文件失败",
                )
                building = str(row.get("building", "") or "").strip()
                if building:
                    deleted_buildings.append(building)
        if deleted_count > 0:
            self._mark_external_full_snapshot_dirty()
        with self._lock:
            self._manual_alarm_refresh = {
                "running": False,
                "last_run_at": "",
                "last_success_at": "",
                "last_error": "",
                "bucket_key": "",
                "successful_buildings": [],
                "failed_buildings": [],
                "blocked_buildings": [],
                "total_row_count": 0,
                "building_row_counts": {},
                "query_start": "",
                "query_end": "",
            }
        return {
            "accepted": True,
            "reason": "deleted",
            "deleted_count": deleted_count,
            "deleted_buildings": deleted_buildings,
        }

    def debug_alarm_page_actions(self, *, building: str) -> Dict[str, Any]:
        raise RuntimeError("告警页面调试入口已退役，当前版本仅支持 API 拉取")

    @staticmethod
    def _normalize_alarm_header_text(value: Any) -> str:
        text = str(value or "").strip().replace("（", "(").replace("）", ")")
        return "".join(ch for ch in text.lower() if not ch.isspace())

    @staticmethod
    def _normalize_alarm_cell_text(value: Any) -> str:
        if value is None:
            return ""
        if isinstance(value, datetime):
            return value.strftime("%Y-%m-%d %H:%M:%S")
        if isinstance(value, dt_time):
            return value.strftime("%H:%M:%S")
        text = str(value).strip()
        if text in {"--", "-"}:
            return ""
        return text

    @staticmethod
    def _parse_alarm_datetime_text(text: Any) -> datetime | None:
        raw = str(text or "").strip()
        if not raw:
            return None
        normalized = raw.replace("/", "-")
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
            try:
                return datetime.strptime(normalized, fmt)
            except ValueError:
                continue
        return None

    def _resolve_alarm_event_upload_target_fields(self) -> Dict[str, str]:
        defaults = {key: str(value or "").strip() for key, value in ALARM_EVENT_BITABLE_TARGET_FIELDS.items()}
        alarm_export_cfg = self.runtime_config.get("alarm_export", {})
        if not isinstance(alarm_export_cfg, dict):
            return defaults
        shared_upload_cfg = alarm_export_cfg.get("shared_source_upload", {})
        if not isinstance(shared_upload_cfg, dict):
            return defaults
        custom_fields = shared_upload_cfg.get("target_fields", {})
        if not isinstance(custom_fields, dict):
            return defaults
        for key, value in custom_fields.items():
            key_text = str(key or "").strip()
            value_text = str(value or "").strip()
            if key_text in defaults and value_text:
                defaults[key_text] = value_text
        return {
            key: value
            for key, value in defaults.items()
            if key in ALARM_EVENT_ALLOWED_UPLOAD_KEYS and str(value or "").strip()
        }

    @staticmethod
    def _read_positive_int(value: Any, default: int, minimum: int = 1) -> int:
        try:
            parsed = int(value or 0)
        except Exception:  # noqa: BLE001
            parsed = default
        return max(minimum, parsed or default)

    def _resolve_alarm_event_upload_target(self) -> Dict[str, Any]:
        auth_cfg = self.runtime_config.get("feishu", {})
        if not isinstance(auth_cfg, dict):
            auth_cfg = {}
        app_id = str(auth_cfg.get("app_id", "") or "").strip()
        app_secret = str(auth_cfg.get("app_secret", "") or "").strip()
        if not app_id or not app_secret:
            raise RuntimeError("飞书鉴权配置缺失：feishu.app_id/app_secret 不能为空")

        alarm_export_cfg = self.runtime_config.get("alarm_export", {})
        if not isinstance(alarm_export_cfg, dict):
            alarm_export_cfg = {}
        legacy_target = alarm_export_cfg.get("feishu", {})
        if not isinstance(legacy_target, dict):
            legacy_target = {}
        shared_upload_cfg = alarm_export_cfg.get("shared_source_upload", {})
        if not isinstance(shared_upload_cfg, dict):
            shared_upload_cfg = {}
        target_cfg = shared_upload_cfg.get("target", {})
        if not isinstance(target_cfg, dict):
            target_cfg = {}

        merged_target = {**legacy_target, **target_cfg}
        configured_app_token = str(merged_target.get("app_token", "") or "").strip()
        table_id = str(merged_target.get("table_id", "") or "").strip()
        if not configured_app_token or not table_id:
            raise RuntimeError("告警多维目标未配置：alarm_export.feishu.app_token/table_id 不能为空")

        target_preview = self.get_alarm_event_upload_target_preview(force_refresh=False)
        operation_app_token = str(target_preview.get("operation_app_token", "") or "").strip() or configured_app_token
        display_url = str(target_preview.get("display_url", "") or target_preview.get("bitable_url", "") or "").strip()
        if not display_url:
            display_url = build_bitable_url(configured_app_token, table_id)

        replace_existing_on_full = shared_upload_cfg.get("replace_existing_on_full")
        if not isinstance(replace_existing_on_full, bool):
            replace_existing_on_full = True
        return {
            "app_id": app_id,
            "app_secret": app_secret,
            "configured_app_token": configured_app_token,
            "operation_app_token": operation_app_token,
            "app_token": operation_app_token,
            "table_id": table_id,
            "target_kind": str(target_preview.get("target_kind", "") or "").strip(),
            "resolved_from": str(target_preview.get("resolved_from", "") or "").strip(),
            "wiki_node_token": str(target_preview.get("wiki_node_token", "") or "").strip(),
            "display_url": display_url,
            "bitable_url": display_url,
            "timeout": self._read_positive_int(auth_cfg.get("timeout"), 30),
            "request_retry_count": max(0, int(auth_cfg.get("request_retry_count", 3) or 3)),
            "request_retry_interval_sec": max(0.0, float(auth_cfg.get("request_retry_interval_sec", 2) or 2)),
            "list_page_size": self._read_positive_int(merged_target.get("page_size"), 500),
            "delete_batch_size": self._read_positive_int(merged_target.get("delete_batch_size"), 500),
            "create_batch_size": self._read_positive_int(merged_target.get("create_batch_size"), 200),
            "replace_existing_on_full": bool(replace_existing_on_full),
        }

    def _new_alarm_event_target_resolver(self) -> BitableTargetResolver:
        global_feishu = self.runtime_config.get("feishu", {}) if isinstance(self.runtime_config.get("feishu", {}), dict) else {}
        return BitableTargetResolver(
            app_id=str(global_feishu.get("app_id", "")).strip(),
            app_secret=str(global_feishu.get("app_secret", "")).strip(),
            timeout=int(global_feishu.get("timeout", 30) or 30),
            request_retry_count=int(global_feishu.get("request_retry_count", 3) or 3),
            request_retry_interval_sec=float(global_feishu.get("request_retry_interval_sec", 2) or 2),
        )

    def get_alarm_event_upload_target_preview(self, *, force_refresh: bool = False) -> Dict[str, Any]:
        alarm_export_cfg = self.runtime_config.get("alarm_export", {})
        if not isinstance(alarm_export_cfg, dict):
            alarm_export_cfg = {}
        legacy_target = alarm_export_cfg.get("feishu", {})
        if not isinstance(legacy_target, dict):
            legacy_target = {}
        shared_upload_cfg = alarm_export_cfg.get("shared_source_upload", {})
        if not isinstance(shared_upload_cfg, dict):
            shared_upload_cfg = {}
        target_cfg = shared_upload_cfg.get("target", {})
        if not isinstance(target_cfg, dict):
            target_cfg = {}
        merged_target = {**legacy_target, **target_cfg}
        configured_app_token = str(merged_target.get("app_token", "") or "").strip()
        table_id = str(merged_target.get("table_id", "") or "").strip()
        if not configured_app_token or not table_id:
            return {
                "configured_app_token": configured_app_token,
                "operation_app_token": "",
                "app_token": "",
                "table_id": table_id,
                "target_kind": "invalid",
                "display_url": "",
                "bitable_url": "",
                "wiki_node_token": "",
                "message": "请先在配置中心补齐告警多维 App Token 和 Table ID",
                "resolved_at": "",
            }
        try:
            preview = self._new_alarm_event_target_resolver().resolve_token_pair_preview(
                configured_app_token=configured_app_token,
                table_id=table_id,
                force_refresh=force_refresh,
            )
        except Exception as exc:  # noqa: BLE001
            return {
                "configured_app_token": configured_app_token,
                "operation_app_token": configured_app_token,
                "app_token": configured_app_token,
                "table_id": table_id,
                "target_kind": "probe_error",
                "display_url": build_bitable_url(configured_app_token, table_id),
                "bitable_url": build_bitable_url(configured_app_token, table_id),
                "wiki_node_token": "",
                "message": str(exc),
                "resolved_at": _now_text(),
            }
        preview_payload = dict(preview if isinstance(preview, dict) else {})
        preview_payload["configured_app_token"] = str(preview_payload.get("configured_app_token", "") or configured_app_token).strip()
        preview_payload["operation_app_token"] = str(preview_payload.get("operation_app_token", "") or preview_payload.get("app_token", "") or configured_app_token).strip()
        preview_payload["app_token"] = preview_payload["operation_app_token"]
        preview_payload["table_id"] = str(preview_payload.get("table_id", "") or table_id).strip()
        display_url = str(preview_payload.get("display_url", "") or preview_payload.get("bitable_url", "") or "").strip()
        if not display_url:
            display_url = build_bitable_url(configured_app_token, table_id)
        preview_payload["display_url"] = display_url
        preview_payload["bitable_url"] = display_url
        return preview_payload

    def _build_alarm_event_bitable_client(self, target: Dict[str, Any]) -> FeishuBitableClient:
        return FeishuBitableClient(
            app_id=str(target.get("app_id", "") or "").strip(),
            app_secret=str(target.get("app_secret", "") or "").strip(),
            app_token=str(target.get("app_token", "") or "").strip(),
            calc_table_id=str(target.get("table_id", "") or "").strip(),
            attachment_table_id=str(target.get("table_id", "") or "").strip(),
            timeout=self._read_positive_int(target.get("timeout"), 30),
            request_retry_count=max(0, int(target.get("request_retry_count", 3) or 3)),
            request_retry_interval_sec=max(0.0, float(target.get("request_retry_interval_sec", 2) or 2)),
            date_text_to_timestamp_ms_fn=date_text_to_timestamp_ms,
            canonical_metric_name_fn=lambda value: str(value or "").strip(),
            dimension_mapping={},
        )

    def _select_alarm_ready_entries_for_external_upload(self, *, building: str = "") -> List[Dict[str, Any]]:
        selection = self._build_alarm_external_selection(building=building)
        return [
            item
            for item in selection.get("selected_entries", []) or []
            if isinstance(item, dict)
        ]

    def _extract_alarm_entry_records_from_json_for_upload(
        self,
        *,
        file_path: Path,
        building: str,
        target_fields: Dict[str, str],
        max_age_days: int,
    ) -> Dict[str, Any]:
        payload = load_alarm_event_json(file_path)
        bucket_kind = str(payload.get("bucket_kind", "") or "").strip().lower()
        payload_building = str(payload.get("building", "") or "").strip()
        if bucket_kind not in {"latest", "manual"}:
            raise RuntimeError(f"告警 JSON bucket_kind 不可外网消费: {bucket_kind or '<empty>'}")
        if payload_building and str(building or "").strip() and payload_building != str(building or "").strip():
            raise RuntimeError(f"告警 JSON building 与索引楼栋不一致: payload={payload_building}, entry={building}")
        rows = payload.get("rows", []) if isinstance(payload.get("rows", []), list) else []
        cutoff_at = datetime.now() - timedelta(days=max(1, int(max_age_days or 60)))
        records: List[Dict[str, Any]] = []
        total_rows = 0
        kept_rows = 0
        for item in rows:
            if not isinstance(item, dict):
                continue
            total_rows += 1
            event_time_text = self._normalize_alarm_cell_text(item.get("event_time"))
            event_time = self._parse_alarm_datetime_text(event_time_text)
            if event_time is None or event_time < cutoff_at:
                continue
            kept_rows += 1
            source_payload = {
                "level": self._normalize_alarm_cell_text(item.get("level")),
                "building": str(item.get("building", "") or "").strip() or str(building or "").strip(),
                "content": self._normalize_alarm_cell_text(item.get("content")),
                "position": self._normalize_alarm_cell_text(item.get("position")),
                "object": self._normalize_alarm_cell_text(item.get("object")),
                "event_time": event_time_text,
                "accept_time": self._normalize_alarm_cell_text(item.get("accept_time")),
                "is_accept": self._normalize_alarm_cell_text(item.get("is_accept")),
                "accept_by": self._normalize_alarm_cell_text(item.get("accept_by")),
                "accept_content": self._normalize_alarm_cell_text(item.get("accept_content")),
                "recover_time": self._normalize_alarm_cell_text(item.get("recover_time")),
                "is_recover": self._normalize_alarm_cell_text(item.get("is_recover")),
                "event_suggest": self._normalize_alarm_cell_text(item.get("event_suggest")),
                "event_type": self._normalize_alarm_cell_text(item.get("event_type")),
                "trigger_value": self._normalize_alarm_cell_text(item.get("event_snapshot")),
                "confirm_type": self._normalize_alarm_cell_text(item.get("confirm_type")),
                "confirm_time": self._normalize_alarm_cell_text(item.get("confirm_time")),
                "confirm_by": self._normalize_alarm_cell_text(item.get("confirm_by")),
                "confirm_description": self._normalize_alarm_cell_text(item.get("confirm_description")),
            }
            fields: Dict[str, Any] = {}
            for source_key, field_name in target_fields.items():
                text = str(field_name or "").strip()
                if not text:
                    continue
                mapped_value = self._map_alarm_upload_field_value(source_key, source_payload.get(source_key, ""))
                if source_key in (ALARM_EVENT_BITABLE_DATETIME_FIELDS | ALARM_EVENT_BITABLE_NUMBER_FIELDS) and mapped_value in {"", None}:
                    continue
                fields[text] = mapped_value
            if fields:
                records.append(fields)
        return {"records": records, "total_rows": total_rows, "kept_rows": kept_rows}

    @staticmethod
    def _bitable_field_text(value: Any) -> str:
        if isinstance(value, list):
            return " ".join(str(item or "").strip() for item in value if str(item or "").strip()).strip()
        if isinstance(value, dict):
            return str(value.get("text") or value.get("name") or value.get("value") or "").strip()
        return str(value or "").strip()

    def _emit_alarm_upload_log(self, text: str, emit_log: Callable[[str], None] | None = None) -> None:
        line = str(text or "").strip()
        if not line:
            return
        if callable(emit_log):
            emit_log(line)
            return
        self._emit(line)

    @staticmethod
    def _summarize_alarm_upload_error(error: Any) -> str:
        text = str(error or "").strip()
        if not text:
            return "告警信息文件上传失败"
        detail = ""
        candidate = text
        if "{" in candidate and "}" in candidate:
            brace_start = candidate.find("{")
            brace_end = candidate.rfind("}")
            if brace_start >= 0 and brace_end > brace_start:
                candidate = candidate[brace_start : brace_end + 1]
        try:
            payload = ast.literal_eval(candidate)
        except Exception:  # noqa: BLE001
            payload = None
        if isinstance(payload, dict):
            detail = str(payload.get("msg", "") or "").strip()
            inner = payload.get("error", {}) if isinstance(payload.get("error", {}), dict) else {}
            message = str(inner.get("message", "") or "").strip()
            lowered = f"{detail} {message}".lower()
            if "datetimefieldconvfail" in lowered or "unix timestamp" in lowered:
                summary = "飞书日期字段格式错误，请查看运行日志"
            elif "numberfieldconvfail" in lowered or "must be a number" in lowered:
                summary = "飞书数值字段格式错误，请查看运行日志"
            else:
                summary = detail or message or text
        else:
            summary = text
        return summary

    @staticmethod
    def _coerce_alarm_number_field(value: Any) -> Any:
        text = str(value or "").strip()
        if not text:
            return ""
        normalized = text.replace(",", "")
        try:
            number = Decimal(normalized)
        except (InvalidOperation, ValueError):
            return ""
        if number == number.to_integral():
            return int(number)
        return float(number)

    @staticmethod
    def _map_alarm_upload_field_value(source_key: str, value: Any) -> Any:
        if source_key in ALARM_EVENT_BITABLE_DATETIME_FIELDS:
            timestamp_ms = parse_timestamp_ms(value)
            return int(timestamp_ms) if timestamp_ms is not None else ""
        if source_key in ALARM_EVENT_BITABLE_NUMBER_FIELDS:
            return SharedSourceCacheService._coerce_alarm_number_field(value)
        return value

    def _extract_alarm_entry_records_from_workbook_for_upload(
        self,
        *,
        file_path: Path,
        building: str,
        target_fields: Dict[str, str],
        max_age_days: int,
    ) -> Dict[str, Any]:
        validate_excel_workbook_file(file_path)
        workbook = openpyxl.load_workbook(file_path, read_only=True, data_only=True)
        try:
            sheet = workbook.active
            rows_iter = sheet.iter_rows(values_only=True)
            header_row = next(rows_iter, None)
            if header_row is None:
                return {"records": [], "total_rows": 0, "kept_rows": 0}
            header_map: Dict[str, int] = {}
            for index, cell_value in enumerate(header_row):
                normalized_header = self._normalize_alarm_header_text(cell_value)
                if not normalized_header:
                    continue
                for canonical_key, aliases in ALARM_EVENT_HEADER_ALIASES.items():
                    if canonical_key in header_map:
                        continue
                    normalized_aliases = {
                        "".join(ch for ch in str(alias or "").strip().lower() if not ch.isspace())
                        for alias in aliases
                    }
                    if normalized_header in normalized_aliases:
                        header_map[canonical_key] = index
            if "event_time" not in header_map:
                raise RuntimeError("告警文件缺少“告警时间/产生时间”列")

            cutoff_at = datetime.now() - timedelta(days=max(1, int(max_age_days or 60)))
            records: List[Dict[str, Any]] = []
            total_rows = 0
            kept_rows = 0

            def _pick(row_values: tuple[Any, ...], key: str) -> str:
                idx = header_map.get(key)
                if idx is None or idx >= len(row_values):
                    return ""
                return self._normalize_alarm_cell_text(row_values[idx])

            for row_values in rows_iter:
                if row_values is None:
                    continue
                values = tuple(row_values)
                if not any(str(value or "").strip() for value in values):
                    continue
                total_rows += 1
                event_time_text = _pick(values, "event_time")
                event_time = self._parse_alarm_datetime_text(event_time_text)
                if event_time is None or event_time < cutoff_at:
                    continue
                kept_rows += 1
                source_payload = {
                    "level": _pick(values, "level"),
                    "building": str(building or "").strip(),
                    "content": _pick(values, "content"),
                    "position": _pick(values, "position"),
                    "object": _pick(values, "object"),
                    "event_time": event_time_text,
                    "accept_time": _pick(values, "accept_time"),
                    "is_accept": _pick(values, "is_accept"),
                    "accept_by": _pick(values, "accept_by"),
                    "accept_content": _pick(values, "accept_content"),
                    "recover_time": _pick(values, "recover_time"),
                    "is_recover": _pick(values, "is_recover"),
                    "event_suggest": _pick(values, "event_suggest"),
                    "event_type": _pick(values, "event_type"),
                    "trigger_value": _pick(values, "trigger_value"),
                    "confirm_type": _pick(values, "confirm_type"),
                    "confirm_time": _pick(values, "confirm_time"),
                    "confirm_by": _pick(values, "confirm_by"),
                    "confirm_description": _pick(values, "confirm_description"),
                }
                fields: Dict[str, Any] = {}
                for source_key, field_name in target_fields.items():
                    text = str(field_name or "").strip()
                    if not text:
                        continue
                    mapped_value = self._map_alarm_upload_field_value(source_key, source_payload.get(source_key, ""))
                    if source_key in (ALARM_EVENT_BITABLE_DATETIME_FIELDS | ALARM_EVENT_BITABLE_NUMBER_FIELDS) and mapped_value in {"", None}:
                        continue
                    fields[text] = mapped_value
                if fields:
                    records.append(fields)
            return {"records": records, "total_rows": total_rows, "kept_rows": kept_rows}
        finally:
            workbook.close()

    def _extract_alarm_entry_records_for_upload(
        self,
        *,
        entry: Dict[str, Any],
        building: str,
        target_fields: Dict[str, str],
        max_age_days: int,
    ) -> Dict[str, Any]:
        file_path = self._resolve_entry_file_path(entry)
        if file_path is None:
            raise RuntimeError("共享文件不存在或不可访问")
        if str(file_path.suffix or "").strip().lower() == ".json":
            return self._extract_alarm_entry_records_from_json_for_upload(
                file_path=file_path,
                building=building,
                target_fields=target_fields,
                max_age_days=max_age_days,
            )
        return self._extract_alarm_entry_records_from_workbook_for_upload(
            file_path=file_path,
            building=building,
            target_fields=target_fields,
            max_age_days=max_age_days,
        )

    def _delete_alarm_records_for_building_from_bitable(
        self,
        *,
        client: FeishuBitableClient,
        table_id: str,
        building: str,
        target_fields: Dict[str, str],
        list_page_size: int,
        delete_batch_size: int,
        progress_callback: Callable[[int, int], None] | None = None,
    ) -> int:
        building_field_name = str(target_fields.get("building", "") or "").strip()
        building_text = str(building or "").strip()
        if not table_id or not building_field_name or not building_text:
            return 0
        rows = client.list_records(table_id=table_id, page_size=list_page_size)
        record_ids: List[str] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            fields = row.get("fields", {}) if isinstance(row.get("fields", {}), dict) else {}
            if self._bitable_field_text(fields.get(building_field_name)) != building_text:
                continue
            record_id = str(row.get("record_id", "") or "").strip()
            if record_id:
                record_ids.append(record_id)
        if not record_ids:
            return 0
        try:
            return client.batch_delete_records(
                table_id=table_id,
                record_ids=record_ids,
                batch_size=delete_batch_size,
                progress_callback=progress_callback,
            )
        except TypeError:
            return client.batch_delete_records(table_id=table_id, record_ids=record_ids, batch_size=delete_batch_size)

    def _mark_alarm_entry_uploaded(
        self,
        *,
        entry: Dict[str, Any],
        uploaded_by_mode: str,
        uploaded_scope: str,
    ) -> bool:
        if self.store is None:
            return False
        entry_id = str(entry.get("entry_id", "") or "").strip()
        if not entry_id:
            return False
        uploaded_at = _now_text()
        current_status = str(entry.get("status", "") or "").strip().lower() or "ready"
        self.store.update_source_cache_entry_status(
            entry_id,
            status=current_status,
            metadata_update={
                "last_uploaded_at": uploaded_at,
                "last_uploaded_by_role": self.role_mode,
                "last_uploaded_by_family": FAMILY_ALARM_EVENT,
                "last_uploaded_mode": str(uploaded_by_mode or "").strip(),
                "last_uploaded_scope": str(uploaded_scope or "").strip(),
            },
        )
        self._mark_external_full_snapshot_dirty()
        return True

    def _set_alarm_external_upload_state(
        self,
        *,
        running: bool,
        started_at: str,
        current_mode: str,
        current_scope: str,
        mode: str,
        scope: str,
        uploaded_record_count: int,
        uploaded_file_count: int,
        consumed_count: int,
        failed_entries: List[str],
        deleted_before_upload_count: int,
        last_error: str,
        success: bool,
    ) -> None:
        now_text = _now_text()
        with self._lock:
            self._alarm_external_upload_state = {
                "running": bool(running),
                "started_at": str(started_at or "").strip(),
                "current_mode": str(current_mode or "").strip(),
                "current_scope": str(current_scope or "").strip(),
                "last_run_at": now_text,
                "last_success_at": now_text if success else str(self._alarm_external_upload_state.get("last_success_at", "") or "").strip(),
                "last_error": str(last_error or "").strip(),
                "last_mode": str(mode or "").strip(),
                "last_scope": str(scope or "").strip(),
                "uploaded_record_count": max(0, int(uploaded_record_count or 0)),
                "uploaded_file_count": max(0, int(uploaded_file_count or 0)),
                "consumed_count": max(0, int(consumed_count or 0)),
                "failed_entries": [str(item or "").strip() for item in failed_entries if str(item or "").strip()],
                "deleted_before_upload_count": max(0, int(deleted_before_upload_count or 0)),
            }
            self._external_full_snapshot_dirty = True

    def _begin_alarm_external_upload(self, *, mode: str, scope: str) -> Dict[str, Any]:
        started_at = _now_text()
        normalized_mode = str(mode or "").strip()
        normalized_scope = str(scope or "").strip() or "all"
        with self._lock:
            if bool(self._alarm_external_upload_state.get("running")):
                return {
                    "accepted": False,
                    "running": True,
                    "reason": "already_running",
                    "mode": str(self._alarm_external_upload_state.get("current_mode", "") or "").strip()
                    or str(self._alarm_external_upload_state.get("last_mode", "") or "").strip(),
                    "scope": str(self._alarm_external_upload_state.get("current_scope", "") or "").strip()
                    or str(self._alarm_external_upload_state.get("last_scope", "") or "").strip()
                    or "all",
                    "started_at": str(self._alarm_external_upload_state.get("started_at", "") or "").strip(),
                }
            self._alarm_external_upload_state = {
                **self._alarm_external_upload_state,
                "running": True,
                "started_at": started_at,
                "current_mode": normalized_mode,
                "current_scope": normalized_scope,
                "last_error": "",
            }
        return {"accepted": True, "running": True, "started_at": started_at}

    def upload_alarm_event_entries_to_bitable(
        self,
        *,
        mode: str,
        building: str = "",
        replace_existing: bool | None,
        max_age_days: int = 60,
        emit_log: Callable[[str], None] | None = None,
    ) -> Dict[str, Any]:
        if not self.enabled or self.role_mode != "external" or self.store is None:
            return {"accepted": False, "reason": "disabled"}

        normalized_mode = str(mode or "").strip().lower() or "full"
        target_building = str(building or "").strip()
        scope_text = target_building or "all"
        begin_state = self._begin_alarm_external_upload(mode=normalized_mode, scope=target_building or "all")
        if not bool(begin_state.get("accepted")):
            return begin_state
        started_at = str(begin_state.get("started_at", "") or "").strip()
        self._emit_alarm_upload_log(
            f"[共享缓存] 外网告警文件上传开始: mode={normalized_mode}, scope={scope_text}, kept_days={max(1, int(max_age_days or 60))}",
            emit_log=emit_log,
        )
        resolved_target: Dict[str, Any] | None = None
        if replace_existing is None:
            try:
                resolved_target = self._resolve_alarm_event_upload_target()
                replace_existing = bool(resolved_target.get("replace_existing_on_full", True))
            except Exception as exc:  # noqa: BLE001
                raw_error_text = str(exc)
                error_text = self._summarize_alarm_upload_error(raw_error_text)
                self._set_alarm_external_upload_state(
                    running=False,
                    started_at="",
                    current_mode="",
                    current_scope="",
                    mode=normalized_mode,
                    scope=target_building or "all",
                    uploaded_record_count=0,
                    uploaded_file_count=0,
                    consumed_count=0,
                    failed_entries=[],
                    deleted_before_upload_count=0,
                    last_error=error_text,
                    success=False,
                )
                self._emit_alarm_upload_log(
                    f"[共享缓存] 外网告警文件上传失败: mode={normalized_mode}, scope={scope_text}, error={error_text}",
                    emit_log=emit_log,
                )
                return {
                    "accepted": False,
                    "reason": "misconfigured",
                    "mode": normalized_mode,
                    "scope": scope_text,
                    "running": False,
                    "error": error_text,
                }
        selection = self._build_alarm_external_selection(building=target_building)
        selected_entries = [
            item
            for item in selection.get("selected_entries", []) or []
            if isinstance(item, dict)
        ]
        used_previous_day_fallback = [
            str(item or "").strip()
            for item in selection.get("used_previous_day_fallback", []) or []
            if str(item or "").strip()
        ]
        missing_today_buildings = [
            str(item or "").strip()
            for item in selection.get("missing_today_buildings", []) or []
            if str(item or "").strip()
        ]
        missing_both_days_buildings = [
            str(item or "").strip()
            for item in selection.get("missing_both_days_buildings", []) or []
            if str(item or "").strip()
        ]
        selection_reference_date = str(selection.get("selection_reference_date", "") or "").strip()
        if not selected_entries:
            self._set_alarm_external_upload_state(
                running=False,
                started_at="",
                current_mode="",
                current_scope="",
                mode=normalized_mode,
                scope=target_building or "all",
                uploaded_record_count=0,
                uploaded_file_count=0,
                consumed_count=0,
                failed_entries=[],
                deleted_before_upload_count=0,
                last_error="",
                success=True,
            )
            self._emit_alarm_upload_log(
                f"[共享缓存] 外网告警文件上传完成: mode={normalized_mode}, scope={scope_text}, no_ready_entries=true",
                emit_log=emit_log,
            )
            return {
                "accepted": True,
                "reason": "no_ready_entries",
                "mode": normalized_mode,
                "scope": scope_text,
                "uploaded_record_count": 0,
                "uploaded_file_count": 0,
                "consumed_count": 0,
                "failed_entries": [],
                "used_previous_day_fallback": used_previous_day_fallback,
                "missing_today_buildings": missing_today_buildings,
                "missing_both_days_buildings": missing_both_days_buildings,
                "selection_reference_date": selection_reference_date,
            }

        target_fields = self._resolve_alarm_event_upload_target_fields()
        parse_failed_entries: List[str] = []
        parsed_entries: List[tuple[Dict[str, Any], Dict[str, Any]]] = []
        aggregated_records: List[Dict[str, Any]] = []
        for entry in selected_entries:
            row_building = str(entry.get("building", "") or "").strip()
            try:
                parsed = self._extract_alarm_entry_records_for_upload(
                    entry=entry,
                    building=row_building,
                    target_fields=target_fields,
                    max_age_days=max_age_days,
                )
                parsed_entries.append((entry, parsed))
                aggregated_records.extend(parsed.get("records", []) if isinstance(parsed.get("records", []), list) else [])
            except Exception as exc:  # noqa: BLE001
                parse_failed_entries.append(row_building or "未知楼栋")
                entry_id = str(entry.get("entry_id", "") or "").strip()
                if entry_id:
                    self.store.update_source_cache_entry_status(
                        entry_id,
                        status="failed",
                        metadata_update={
                            "error": f"外网告警上传前解析失败：{exc}",
                            "upload_failed_at": _now_text(),
                        },
                    )

        if normalized_mode == "full" and parse_failed_entries:
            error_text = "存在告警文件预检失败楼栋，未执行清表或上传"
            self._set_alarm_external_upload_state(
                running=False,
                started_at="",
                current_mode="",
                current_scope="",
                mode=normalized_mode,
                scope=target_building or "all",
                uploaded_record_count=0,
                uploaded_file_count=0,
                consumed_count=0,
                failed_entries=parse_failed_entries,
                deleted_before_upload_count=0,
                last_error=error_text,
                success=False,
            )
            self._emit_alarm_upload_log(
                f"[共享缓存] 外网告警文件预检失败: mode={normalized_mode}, scope={scope_text}, failed_entries={', '.join(parse_failed_entries)}",
                emit_log=emit_log,
            )
            return {
                "accepted": False,
                "reason": "precheck_failed",
                "mode": normalized_mode,
                "scope": scope_text,
                "uploaded_record_count": 0,
                "uploaded_file_count": 0,
                "consumed_count": 0,
                "failed_entries": parse_failed_entries,
                "error": error_text,
                "started_at": started_at,
                "running": False,
                "used_previous_day_fallback": used_previous_day_fallback,
                "missing_today_buildings": missing_today_buildings,
                "missing_both_days_buildings": missing_both_days_buildings,
                "selection_reference_date": selection_reference_date,
            }

        if not parsed_entries:
            error_text = "所有告警文件解析失败，未执行上传"
            self._set_alarm_external_upload_state(
                running=False,
                started_at="",
                current_mode="",
                current_scope="",
                mode=normalized_mode,
                scope=target_building or "all",
                uploaded_record_count=0,
                uploaded_file_count=0,
                consumed_count=0,
                failed_entries=parse_failed_entries,
                deleted_before_upload_count=0,
                last_error=error_text,
                success=False,
            )
            self._emit_alarm_upload_log(
                f"[共享缓存] 外网告警文件上传失败: mode={normalized_mode}, scope={scope_text}, error={error_text}",
                emit_log=emit_log,
            )
            return {
                "accepted": False,
                "reason": "all_entries_parse_failed",
                "mode": normalized_mode,
                "scope": scope_text,
                "uploaded_record_count": 0,
                "uploaded_file_count": 0,
                "consumed_count": 0,
                "failed_entries": parse_failed_entries,
                "error": error_text,
                "used_previous_day_fallback": used_previous_day_fallback,
                "missing_today_buildings": missing_today_buildings,
                "missing_both_days_buildings": missing_both_days_buildings,
                "selection_reference_date": selection_reference_date,
            }

        try:
            target = resolved_target or self._resolve_alarm_event_upload_target()
            client = self._build_alarm_event_bitable_client(target)
            table_id = str(target.get("table_id", "") or "").strip()
            last_progress_checkpoint = 0
            last_delete_logged = -1

            def _progress_callback(uploaded: int, total: int) -> None:
                nonlocal last_progress_checkpoint
                current_checkpoint = max(0, int(uploaded or 0)) // 100
                while current_checkpoint > last_progress_checkpoint:
                    last_progress_checkpoint += 1
                    checkpoint_value = last_progress_checkpoint * 100
                    self._emit_alarm_upload_log(
                        f"[共享缓存] 外网告警上传进度: mode={normalized_mode}, scope={scope_text}, uploaded={min(checkpoint_value, max(0, int(total or 0)))}/{max(0, int(total or 0))}",
                        emit_log=emit_log,
                    )

            def _delete_progress_callback(deleted: int, total: int) -> None:
                nonlocal last_delete_logged
                normalized_deleted = max(0, int(deleted or 0))
                normalized_total = max(0, int(total or 0))
                if normalized_total <= 0:
                    return
                if normalized_deleted == last_delete_logged:
                    return
                last_delete_logged = normalized_deleted
                self._emit_alarm_upload_log(
                    f"[共享缓存] 外网告警删除旧记录进度: mode={normalized_mode}, scope={scope_text}, deleted={normalized_deleted}/{normalized_total}",
                    emit_log=emit_log,
                )

            deleted_count = 0
            if normalized_mode == "single_building":
                self._emit_alarm_upload_log(
                    f"[共享缓存] 外网告警开始删除旧记录: mode={normalized_mode}, scope={scope_text}, strategy=single_building",
                    emit_log=emit_log,
                )
                deleted_count = self._delete_alarm_records_for_building_from_bitable(
                    client=client,
                    table_id=table_id,
                    building=target_building,
                    target_fields=target_fields,
                    list_page_size=self._read_positive_int(target.get("list_page_size"), 500),
                    delete_batch_size=self._read_positive_int(target.get("delete_batch_size"), 500),
                    progress_callback=_delete_progress_callback,
                )
            elif bool(replace_existing):
                self._emit_alarm_upload_log(
                    f"[共享缓存] 外网告警开始删除旧记录: mode={normalized_mode}, scope={scope_text}, strategy=clear_table",
                    emit_log=emit_log,
                )
                try:
                    deleted_count = client.clear_table(
                        table_id=table_id,
                        list_page_size=self._read_positive_int(target.get("list_page_size"), 500),
                        delete_batch_size=self._read_positive_int(target.get("delete_batch_size"), 500),
                        progress_callback=_delete_progress_callback,
                    )
                except TypeError:
                    deleted_count = client.clear_table(
                        table_id=table_id,
                        list_page_size=self._read_positive_int(target.get("list_page_size"), 500),
                        delete_batch_size=self._read_positive_int(target.get("delete_batch_size"), 500),
                    )
            if normalized_mode == "single_building" or bool(replace_existing):
                self._emit_alarm_upload_log(
                    f"[共享缓存] 外网告警删除旧记录完成: mode={normalized_mode}, scope={scope_text}, deleted={deleted_count}",
                    emit_log=emit_log,
                )
            if aggregated_records:
                client.batch_create_records(
                    table_id=table_id,
                    fields_list=aggregated_records,
                    batch_size=self._read_positive_int(target.get("create_batch_size"), 200),
                    progress_callback=_progress_callback,
                )
        except Exception as exc:  # noqa: BLE001
            raw_error_text = str(exc)
            error_text = self._summarize_alarm_upload_error(raw_error_text)
            self._set_alarm_external_upload_state(
                running=False,
                started_at="",
                current_mode="",
                current_scope="",
                mode=normalized_mode,
                scope=target_building or "all",
                uploaded_record_count=0,
                uploaded_file_count=0,
                consumed_count=0,
                failed_entries=parse_failed_entries,
                deleted_before_upload_count=0,
                last_error=error_text,
                success=False,
            )
            self._emit_alarm_upload_log(
                f"[共享缓存] 外网告警文件上传失败: mode={normalized_mode}, scope={scope_text}, error={error_text}",
                emit_log=emit_log,
            )
            if raw_error_text and raw_error_text != error_text:
                self._emit_alarm_upload_log(
                    f"[共享缓存] 外网告警文件上传错误详情: mode={normalized_mode}, scope={scope_text}, detail={raw_error_text}",
                    emit_log=emit_log,
                )
            return {
                "accepted": False,
                "reason": "upload_failed",
                "mode": normalized_mode,
                "scope": scope_text,
                "uploaded_record_count": 0,
                "uploaded_file_count": 0,
                "consumed_count": 0,
                "failed_entries": parse_failed_entries,
                "error": error_text,
                "used_previous_day_fallback": used_previous_day_fallback,
                "missing_today_buildings": missing_today_buildings,
                "missing_both_days_buildings": missing_both_days_buildings,
                "selection_reference_date": selection_reference_date,
            }

        consumed_count = 0
        consume_failed_entries: List[str] = []
        consumed_buildings: List[str] = []
        for entry, _parsed in parsed_entries:
            row_building = str(entry.get("building", "") or "").strip()
            if self._mark_alarm_entry_uploaded(
                entry=entry,
                uploaded_by_mode=normalized_mode,
                uploaded_scope=scope_text,
            ):
                continue
            elif row_building:
                consume_failed_entries.append(row_building)

        failed_entries = [*parse_failed_entries, *consume_failed_entries]
        success = len(failed_entries) == 0
        self._set_alarm_external_upload_state(
            running=False,
            started_at="",
            current_mode="",
            current_scope="",
            mode=normalized_mode,
            scope=target_building or "all",
            uploaded_record_count=len(aggregated_records),
            uploaded_file_count=len(parsed_entries),
            consumed_count=consumed_count,
            failed_entries=failed_entries,
            deleted_before_upload_count=deleted_count,
            last_error="" if success else "存在失败楼栋，请查看 failed_entries",
            success=success,
        )
        self._emit_alarm_upload_log(
            f"[共享缓存] 外网告警文件上传完成: mode={normalized_mode}, scope={scope_text}, records={len(aggregated_records)}, files={len(parsed_entries)}, retained_files={len(parsed_entries)}"
            + (f", failed_entries={', '.join(failed_entries)}" if failed_entries else ""),
            emit_log=emit_log,
        )
        return {
            "accepted": True,
            "reason": "completed" if success else "partial_completed",
            "mode": normalized_mode,
            "scope": scope_text,
            "uploaded_record_count": len(aggregated_records),
            "uploaded_file_count": len(parsed_entries),
            "consumed_count": consumed_count,
            "consumed_buildings": consumed_buildings,
            "failed_entries": failed_entries,
            "deleted_before_upload_count": deleted_count,
            "kept_days": max(1, int(max_age_days or 60)),
            "started_at": started_at,
            "running": False,
            "used_previous_day_fallback": used_previous_day_fallback,
            "missing_today_buildings": missing_today_buildings,
            "missing_both_days_buildings": missing_both_days_buildings,
            "selection_reference_date": selection_reference_date,
        }

    def upload_alarm_event_entries_full_to_bitable(
        self,
        *,
        emit_log: Callable[[str], None] | None = None,
    ) -> Dict[str, Any]:
        return self.upload_alarm_event_entries_to_bitable(
            mode="full",
            building="",
            replace_existing=None,
            max_age_days=60,
            emit_log=emit_log,
        )

    def upload_alarm_event_entries_single_building_to_bitable(
        self,
        *,
        building: str,
        emit_log: Callable[[str], None] | None = None,
    ) -> Dict[str, Any]:
        building_name = str(building or "").strip()
        if not building_name:
            return {"accepted": False, "reason": "invalid_building", "error": "缺少楼栋参数"}
        return self.upload_alarm_event_entries_to_bitable(
            mode="single_building",
            building=building_name,
            replace_existing=False,
            max_age_days=60,
            emit_log=emit_log,
        )

    def consume_ready_alarm_event_entries(self) -> Dict[str, Any]:
        return {
            "accepted": False,
            "reason": "retired",
            "consumed_count": 0,
            "failed_count": 0,
            "consumed_buildings": [],
        }

    def _entry_exists_for_bucket(self, *, source_family: str, building: str, bucket_kind: str, bucket_key: str) -> bool:
        if self.store is None:
            return False
        for family_name in self._source_family_candidates(source_family):
            rows = self.store.list_source_cache_entries(
                source_family=family_name,
                building=building,
                bucket_kind=bucket_kind,
                bucket_key=bucket_key,
                limit=1,
            )
            if rows:
                return True
        return False

    def _refresh_family_bucket(
        self,
        *,
        source_family: str,
        bucket_key: str,
        fill_func: Callable[..., Any],
        force_retry_failed: bool = False,
        buildings: List[str] | None = None,
        force_refresh_existing: bool = False,
    ) -> Dict[str, Any]:
        enabled_buildings = set(self._family_buildings(source_family))
        requested_buildings = buildings if isinstance(buildings, list) and buildings else self.get_enabled_buildings()
        buildings = []
        for item in requested_buildings:
            building_name = str(item or "").strip()
            if building_name and building_name in enabled_buildings and building_name not in buildings:
                buildings.append(building_name)
        normalized_family = self._normalize_source_family(source_family)
        ready_count = 0
        failed_buildings: List[str] = []
        blocked_buildings: List[str] = []
        running_buildings: List[str] = []
        completed_buildings: List[str] = []
        pending_buildings: List[str] = []
        bucket_kind_for_entry = "latest"
        if normalized_family in {
            FAMILY_BRANCH_POWER,
            FAMILY_BRANCH_CURRENT,
            FAMILY_BRANCH_SWITCH,
            FAMILY_BUILDING_FULL_CABINET_POWER,
            FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY,
        } and _parse_hour_bucket(bucket_key) is None:
            bucket_kind_for_entry = "daily"
        with self._lock:
            self._ensure_light_family_cache_unlocked(
                source_family=normalized_family,
                bucket_key=bucket_key,
                buildings=buildings,
            )
        for building in buildings:
            active_key = (normalized_family, building, "latest", bucket_key)
            with self._lock:
                if active_key in self._active_latest_downloads:
                    running_buildings.append(building)
                    continue
            entry_exists = self._entry_exists_for_bucket(
                source_family=normalized_family,
                building=building,
                bucket_kind=bucket_kind_for_entry,
                bucket_key=bucket_key,
            )
            if normalized_family in INSPECTION_REPORT_TEMPLATES and entry_exists:
                refreshing = self._get_source_cache_entry(
                    source_family=normalized_family, building=building,
                    bucket_kind=bucket_kind_for_entry, bucket_key=bucket_key, status="refreshing",
                )
                reference = self._entry_reference_datetime(refreshing)
                with self._lock:
                    active = (normalized_family, building, "latest", bucket_key) in self._active_latest_downloads
                if not active and reference and (_now_dt() - reference).total_seconds() >= self.REFRESHING_ENTRY_TIMEOUT_SEC:
                    self._repair_entry_to_failed(
                        refreshing, error_text="共享文件刷新超时", log_reason="巡检 refreshing 条目超时已转失败",
                    )
            ready_entry = self._get_ready_entry(
                source_family=normalized_family,
                building=building,
                bucket_kind=bucket_kind_for_entry,
                bucket_key=bucket_key,
            )
            ready_file_path = self._resolve_entry_file_path(ready_entry) if ready_entry else None
            if normalized_family in REPORT_JSON_FAMILIES and ready_entry and (
                not str(ready_entry.get("relative_path", "")).lower().endswith(".json")
            ):
                ready_entry = None
                ready_file_path = None
                entry_exists = False
            if (normalized_family in INSPECTION_REPORT_TEMPLATES and ready_entry
                    and (str(ready_entry.get("relative_path", "")).lower().endswith(".xlsx")
                         or not self._inspection_selection_matches(ready_entry, ready_entry.get("metadata") or {}))):
                entry_exists = False
            if ready_entry and ready_file_path is not None and not force_refresh_existing:
                with self._lock:
                    self._set_light_building_status_from_entry_unlocked(
                        source_family=normalized_family,
                        building=building,
                        bucket_key=bucket_key,
                        entry=ready_entry,
                        file_path=ready_file_path,
                    )
                ready_count += 1
                continue
            pause_info = (
                self.download_browser_pool.get_building_pause_info(building)
                if self._uses_browser_pool(normalized_family)
                and self.download_browser_pool is not None and hasattr(self.download_browser_pool, "get_building_pause_info")
                else {}
            )
            failed_entry = self._get_source_cache_entry(
                source_family=normalized_family,
                building=building,
                bucket_kind=bucket_kind_for_entry,
                bucket_key=bucket_key,
                status="failed",
            )
            if bool(pause_info.get("suspended", False)):
                blocked_buildings.append(building)
                blocked_reason = str(
                    pause_info.get("suspend_reason", "") or pause_info.get("pending_issue_summary", "") or ""
                ).strip()
                with self._lock:
                    self._set_light_building_status_unlocked(
                        source_family=normalized_family,
                        building=building,
                        bucket_key=bucket_key,
                        payload={
                            "status": "waiting",
                            "ready": False,
                            "downloaded_at": "",
                            "last_error": blocked_reason,
                            "relative_path": "",
                            "resolved_file_path": "",
                            "started_at": "",
                            "blocked": True,
                            "blocked_reason": blocked_reason,
                            "next_probe_at": str(pause_info.get("next_probe_at", "") or "").strip(),
                        },
                    )
                continue
            should_retry_failed_entry = self._should_retry_failed_latest_entry(failed_entry)
            if entry_exists and not force_retry_failed and not should_retry_failed_entry:
                failed_buildings.append(building)
                with self._lock:
                    if failed_entry:
                        self._set_light_building_status_from_entry_unlocked(
                            source_family=normalized_family,
                            building=building,
                            bucket_key=bucket_key,
                            entry=failed_entry,
                            file_path=None,
                        )
                    else:
                        self._set_light_building_status_unlocked(
                            source_family=normalized_family,
                            building=building,
                            bucket_key=bucket_key,
                            payload={
                                "status": "failed",
                                "ready": False,
                                "downloaded_at": "",
                                "last_error": "",
                                "relative_path": "",
                                "resolved_file_path": "",
                                "started_at": "",
                                "blocked": False,
                                "blocked_reason": "",
                                "next_probe_at": "",
                            },
                        )
                continue
            if failed_entry and (force_retry_failed or should_retry_failed_entry):
                self._emit(
                    "[共享缓存] 失败源文件进入自动重试: "
                    f"family={normalized_family}, building={building}, bucket={bucket_key}"
                )
            pending_buildings.append(building)
        future_map: Dict[concurrent.futures.Future[Any], tuple[str, tuple[str, str, str, str]]] = {}
        if pending_buildings:
            with concurrent.futures.ThreadPoolExecutor(max_workers=min(len(pending_buildings), len(_DEFAULT_BUILDINGS))) as executor:
                for building in pending_buildings:
                    active_key = (normalized_family, building, "latest", bucket_key)
                    started_at = _now_text()
                    with self._lock:
                        if active_key in self._active_latest_downloads:
                            running_buildings.append(building)
                            continue
                        self._active_latest_downloads[active_key] = started_at
                        self._set_light_building_status_unlocked(
                            source_family=normalized_family,
                            building=building,
                            bucket_key=bucket_key,
                            payload={
                                "status": "downloading",
                                "ready": False,
                                "downloaded_at": "",
                                "last_error": "",
                                "relative_path": "",
                                "resolved_file_path": "",
                                "started_at": started_at,
                                "blocked": False,
                                "blocked_reason": "",
                                "next_probe_at": "",
                            },
                        )
                    # 强制补采仅对巡检族透传：让采集函数跳过同桶 ready 的对象级缓存短路。
                    force_fill = force_refresh_existing and (
                        normalized_family in INSPECTION_REPORT_TEMPLATES or normalized_family in HANDOVER_FAMILIES)
                    force_kwargs = {"force_refresh": True} if force_fill else {}
                    future = executor.submit(
                        fill_func,
                        building=building,
                        bucket_key=bucket_key,
                        emit_log=self._emit,
                        **force_kwargs,
                    )
                    future_map[future] = (building, active_key)
                for future in concurrent.futures.as_completed(future_map):
                    building, active_key = future_map[future]
                    try:
                        result = self._normalize_single_fill_result(future.result())
                        if isinstance(result, dict):
                            with self._lock:
                                self._set_light_building_status_unlocked(
                                    source_family=normalized_family,
                                    building=building,
                                    bucket_key=bucket_key,
                                    payload={
                                        "status": "ready",
                                        "ready": True,
                                        "downloaded_at": str(result.get("downloaded_at", "") or "").strip(),
                                        "last_error": "",
                                        "relative_path": str(result.get("relative_path", "") or "").strip(),
                                        "resolved_file_path": str(result.get("file_path", "") or "").strip(),
                                        "started_at": "",
                                        "blocked": False,
                                        "blocked_reason": "",
                                        "next_probe_at": "",
                                    },
                                )
                        ready_count += 1
                        completed_buildings.append(building)
                        with self._lock:
                            self._last_success_at = _now_text()
                    except Exception as exc:  # noqa: BLE001
                        failed_buildings.append(building)
                        error_text = str(exc)
                        with self._lock:
                            self._last_error = error_text
                            self._set_light_building_status_unlocked(
                                source_family=normalized_family,
                                building=building,
                                bucket_key=bucket_key,
                                payload={
                                    "status": "failed",
                                    "ready": False,
                                    "downloaded_at": "",
                                    "last_error": error_text,
                                    "relative_path": self._failed_marker_relative_path(
                                        source_family=normalized_family,
                                        bucket_kind=bucket_kind_for_entry,
                                        bucket_key=bucket_key,
                                        building=building,
                                    ),
                                    "resolved_file_path": "",
                                    "started_at": "",
                                    "blocked": False,
                                    "blocked_reason": "",
                                    "next_probe_at": "",
                                },
                            )
                        try:
                            self._record_failed_entry(
                                source_family=normalized_family,
                                building=building,
                                bucket_kind=bucket_kind_for_entry,
                                bucket_key=bucket_key,
                                error_text=error_text,
                                metadata={"family": normalized_family, "building": building},
                            )
                        except Exception as record_exc:  # noqa: BLE001
                            self._emit(f"[共享缓存] 记录采集失败状态异常: {record_exc}")
                        self._emit(f"[共享缓存] 本小时预下载失败 family={normalized_family} building={building}: {exc}")
                    finally:
                        with self._lock:
                            self._active_latest_downloads.pop(active_key, None)
        with self._lock:
            family_status = self._recompute_family_status_from_light_unlocked(
                source_family=normalized_family,
                bucket_key=bucket_key,
            )
        return {
            "ready_count": int(family_status.get("ready_count", ready_count) or 0),
            "failed_buildings": failed_buildings,
            "blocked_buildings": blocked_buildings,
            "running_buildings": running_buildings,
            "completed_buildings": completed_buildings,
            "current_bucket": bucket_key,
        }

    def _current_hour_source_steps(
        self,
        *,
        bucket_key: str,
        branch_bucket_key: str,
        alarm_bucket_key: str = "",
    ) -> List[tuple[str, str, Callable[..., Any]]]:
        steps: List[tuple[str, str, Callable[..., Any]]] = [
            (FAMILY_HANDOVER_LOG, bucket_key, self.fill_handover_latest),
            (FAMILY_HANDOVER_CAPACITY_REPORT, bucket_key, self.fill_handover_capacity_latest),
        ]
        if alarm_bucket_key:
            steps.append((FAMILY_ALARM_EVENT, alarm_bucket_key, self.fill_alarm_event_latest))
        for family, fill in (
            (FAMILY_ELECTRICAL_INSPECTION, self.fill_electrical_inspection_latest),
            (FAMILY_HVAC_INSPECTION, self.fill_hvac_inspection_latest),
        ):
            if self._family_buildings(family):
                steps.append((family, inspection_hour_bucket(_parse_hour_bucket(bucket_key)), fill))
        return steps

    def _prepare_latest_source_steps_state(
        self,
        steps: List[tuple[str, str, Callable[..., Any]]],
        *,
        buildings: List[str],
    ) -> None:
        with self._lock:
            for source_family, bucket_key, _fill_func in steps:
                self._ensure_light_family_cache_unlocked(
                    source_family=source_family,
                    bucket_key=bucket_key,
                    buildings=buildings,
                )
                self._recompute_family_status_from_light_unlocked(
                    source_family=source_family,
                    bucket_key=bucket_key,
                )

    def _run_building_latest_source_steps(
        self,
        *,
        building: str,
        steps: List[tuple[str, str, Callable[..., Any]]],
        force_retry_failed: bool,
        force_refresh_existing: bool = False,
    ) -> Dict[str, Any]:
        failed_units: List[str] = []
        blocked_units: List[str] = []
        running_units: List[str] = []
        completed_units: List[str] = []
        results: Dict[str, Any] = {}
        step_names = " -> ".join(FAMILY_LABELS.get(source_family, source_family) for source_family, _bucket_key, _fill_func in steps)
        self._emit(f"[共享缓存] 楼栋流水线开始 building={building}, steps={step_names}")
        for source_family, bucket_key, fill_func in steps:
            if self._stop_event.is_set():
                break
            if building not in self._family_buildings(source_family):
                continue
            result = self._refresh_family_bucket(
                source_family=source_family,
                bucket_key=bucket_key,
                fill_func=fill_func,
                force_retry_failed=force_retry_failed,
                buildings=[building],
                force_refresh_existing=force_refresh_existing,
            ) or {}
            results[source_family] = result
            for item in result.get("running_buildings", []) or []:
                running_units.append(f"{item}/{source_family}")
            for item in result.get("completed_buildings", []) or []:
                completed_units.append(f"{item}/{source_family}")
            for item in result.get("failed_buildings", []) or []:
                failed_units.append(f"{item}/{source_family}")
            for item in result.get("blocked_buildings", []) or []:
                blocked_units.append(f"{item}/{source_family}")
        if failed_units:
            self._emit(f"[共享缓存] 楼栋流水线结束 building={building}: 失败 {', '.join(failed_units)}")
        elif blocked_units:
            self._emit(f"[共享缓存] 楼栋流水线结束 building={building}: 等待恢复 {', '.join(blocked_units)}")
        else:
            self._emit(f"[共享缓存] 楼栋流水线完成 building={building}")
        return {
            "building": building,
            "results": results,
            "failed_units": failed_units,
            "blocked_units": blocked_units,
            "running_units": running_units,
            "completed_units": completed_units,
        }

    def _run_latest_source_steps_by_building(
        self,
        *,
        steps: List[tuple[str, str, Callable[..., Any]]],
        force_retry_failed: bool,
        force_refresh_existing: bool = False,
    ) -> Dict[str, Any]:
        buildings = self.get_enabled_buildings()
        self._prepare_latest_source_steps_state(steps, buildings=buildings)
        aggregate: Dict[str, Any] = {
            "failed_units": [],
            "blocked_units": [],
            "running_units": [],
            "completed_units": [],
            "building_results": {},
        }
        if not buildings:
            return aggregate
        units = []
        for building in buildings:
            browser_steps = []
            for step in steps:
                if building not in self._family_buildings(step[0]):
                    continue
                if not self._uses_browser_pool(step[0]):
                    units.append((building, [step]))
                else:
                    browser_steps.append(step)
            if browser_steps:
                units.append((building, browser_steps))
        if not units:
            return aggregate
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(units)) as executor:
            future_map = {
                executor.submit(
                    self._run_building_latest_source_steps,
                    building=building,
                    steps=unit_steps,
                    force_retry_failed=force_retry_failed,
                    force_refresh_existing=force_refresh_existing,
                ): (building, unit_steps[0][0])
                for building, unit_steps in units
            }
            for future in concurrent.futures.as_completed(future_map):
                building, source_family = future_map[future]
                try:
                    result = future.result()
                except Exception as exc:  # noqa: BLE001
                    error_text = str(exc)
                    with self._lock:
                        self._last_error = error_text
                    aggregate["failed_units"].append(f"{building}/{source_family}")
                    self._emit(f"[共享缓存] 楼栋流水线异常 building={building} family={source_family}: {error_text}")
                    continue
                building_result = aggregate["building_results"].setdefault(building, {
                    "building": building, "results": {}, "failed_units": [],
                    "blocked_units": [], "running_units": [], "completed_units": [],
                })
                building_result["results"].update(result.get("results", {}))
                for key in ("failed_units", "blocked_units", "running_units", "completed_units"):
                    building_result[key].extend(result.get(key, []) or [])
                aggregate["failed_units"].extend(result.get("failed_units", []) or [])
                aggregate["blocked_units"].extend(result.get("blocked_units", []) or [])
                aggregate["running_units"].extend(result.get("running_units", []) or [])
                aggregate["completed_units"].extend(result.get("completed_units", []) or [])
        return aggregate

    def _run_current_bucket_once(self, bucket_key: str = "") -> None:
        self._ensure_dirs()
        current_bucket = bucket_key or self.current_hour_bucket()
        with self._lock:
            if not self._older_hourly_bucket(current_bucket, self._current_hour_bucket):
                self._current_hour_bucket = current_bucket
        steps = self._current_hour_source_steps(
            bucket_key=current_bucket,
            branch_bucket_key="",
        )
        skipped_auto_inspection = []
        if self._inspection_live_bridge_active():
            # 联机模式：自动小时轮次不再采集电气/暖通巡检，改由外网端携带令牌触发实时强制采集。
            skipped_auto_inspection = [family for family, _bucket, _fill in steps if family in INSPECTION_REPORT_TEMPLATES]
            steps = [step for step in steps if step[0] not in INSPECTION_REPORT_TEMPLATES]
        self._run_latest_source_steps_by_building(
            steps=steps,
            force_retry_failed=False,
            force_refresh_existing=False,
        )
        if skipped_auto_inspection:
            self._emit(
                "[共享缓存] 巡检联机采集模式：自动小时预下载跳过巡检 family="
                f"{','.join(skipped_auto_inspection)}，等待内网实时强制采集"
            )
        with self._lock:
            self._last_run_at = _now_text()
            handover_failed = list(self._family_status.get(FAMILY_HANDOVER_LOG, {}).get("failed_buildings", []) or [])
            handover_capacity_failed = list(
                self._family_status.get(FAMILY_HANDOVER_CAPACITY_REPORT, {}).get("failed_buildings", []) or []
            )
            if (
                current_bucket == self._current_hour_bucket
                and not handover_failed
                and not handover_capacity_failed
                and not any(self._family_status.get(family, {}).get("failed_buildings")
                            for family in INSPECTION_REPORT_TEMPLATES)
            ):
                self._last_error = ""

    def _retry_inspection_data_if_needed(self) -> None:
        if self._stop_event.is_set():
            return
        if self._inspection_live_bridge_active():
            # 联机模式：巡检失败/等待重试的自动补采交由外网端实时强制采集，避免与联机采集互相覆盖。
            return
        retries = []
        for family, fill in (
            (FAMILY_ELECTRICAL_INSPECTION, self.fill_electrical_inspection_latest),
            (FAMILY_HVAC_INSPECTION, self.fill_hvac_inspection_latest),
        ):
            if not self._family_buildings(family):
                continue
            with self._lock:
                state = self._family_status.get(family, {})
                buildings = list(dict.fromkeys([*state.get("failed_buildings", []), *state.get("blocked_buildings", [])]))
            if buildings:
                retries.append((family, fill, buildings))
        if retries:
            with concurrent.futures.ThreadPoolExecutor(max_workers=len(retries)) as executor:
                futures = [executor.submit(
                    self._refresh_family_bucket, source_family=family,
                    bucket_key=inspection_hour_bucket(_parse_hour_bucket(self._current_hour_bucket)),
                    fill_func=fill, buildings=buildings,
                ) for family, fill, buildings in retries]
                for future in concurrent.futures.as_completed(futures):
                    future.result()

    @staticmethod
    def _monthly_report_business_date(when: datetime | None = None) -> str:
        now_dt = when or datetime.now()
        return (now_dt.date() - timedelta(days=1)).strftime("%Y-%m-%d")

    def _run_energy_report_files_if_due(self, when: datetime | None = None) -> None:
        from app.shared.runtime.building_browser_locks import building_browser_lock_snapshot

        now = when or datetime.now()
        if now < now.replace(hour=8, minute=35, second=0, microsecond=0) or self._stop_event.is_set():
            return
        if building_browser_lock_snapshot()["locked_buildings"]:
            return
        period = energy_report_period(FAMILY_PUE_CONFIRMATION, now=now)
        buildings = self._family_buildings(FAMILY_PUE_CONFIRMATION)
        if not buildings:
            return
        previous_period, attempted_at = self._energy_report_attempt
        tick = time.monotonic()
        if previous_period == period and tick - attempted_at < 300:
            return
        self._energy_report_attempt = (period, tick)
        if period == self._energy_report_ready_period:
            complete = True
            for family in ENERGY_REPORT_LABELS:
                for building in buildings:
                    entry = self._latest_refresh_existing_entry(source_family=family, building=building, bucket_key=period)
                    path = self._resolve_entry_file_path(entry) if entry else None
                    if path is None:
                        complete = False
                        continue
                    try:
                        self._validate_cached_source_file(source_family=family, path=path)
                    except Exception as exc:  # noqa: BLE001
                        complete = False
                        self._repair_entry_to_failed(entry, error_text=f"月度报表文件校验失败: {exc}",
                                                     log_reason="月度报表文件已损坏，准备补采")
            if complete:
                return
            self._energy_report_ready_period = ""
        targets = [self._resolve_latest_refresh_target(source_family=family, target_bucket_key=period)
                   for family in ENERGY_REPORT_LABELS]
        self._emit(f"[共享缓存] 月度能耗报表自动下载开始 period={period}")
        self._run_latest_source_steps_by_building(
            steps=[(target["source_family"], period, target["fill_func"]) for target in targets],
            force_retry_failed=True,
        )
        if self._stop_event.is_set():
            return
        missing = [f"{building}/{family}" for family in ENERGY_REPORT_LABELS for building in buildings
                   if not self._latest_refresh_existing_entry(source_family=family, building=building, bucket_key=period)]
        if missing:
            self._emit(f"[共享缓存] 月度能耗报表等待重试 period={period}, missing={','.join(missing)}")
        else:
            self._energy_report_ready_period = period
            self._emit(f"[共享缓存] 月度能耗报表下载齐全 period={period}")

    @staticmethod
    def _top5_monthly_report_period_date(when: datetime | None = None) -> str:
        now_dt = when or datetime.now()
        return now_dt.strftime("%Y-%m-01")

    def _mark_monthly_source_refresh(self, **fields: Any) -> None:
        with self._lock:
            self._monthly_source_refresh.update(fields)
            self._external_full_snapshot_dirty = True

    def _mark_top5_monthly_source_refresh(self, **fields: Any) -> None:
        with self._lock:
            self._top5_monthly_source_refresh.update(fields)
            self._external_full_snapshot_dirty = True

    def _run_monthly_report_file_if_due(self, when: datetime | None = None, *, force: bool = False) -> None:
        if not self._monthly_source_download_enabled:
            return
        now_dt = when or datetime.now()
        if not force and now_dt.time() < self._monthly_source_download_time:
            return
        business_date = self._monthly_report_business_date(now_dt)
        now_mono = time.monotonic()
        with self._lock:
            if bool(self._monthly_source_refresh.get("running", False)):
                return
            if str(self._monthly_source_refresh.get("last_success_business_date", "") or "") == business_date:
                return
            if (
                not force
                and str(self._monthly_source_refresh.get("last_attempt_business_date", "") or "") == business_date
                and self._last_monthly_source_run_monotonic > 0
                and now_mono - self._last_monthly_source_run_monotonic < self._monthly_source_retry_interval_sec
            ):
                return
            self._last_monthly_source_run_monotonic = now_mono
        self._ensure_dirs()
        self._emit(
            "[共享缓存] 每日全景平台月报源文件自动下载开始 "
            f"business_date={business_date}, run_time={self._monthly_source_download_time.strftime('%H:%M:%S')}"
        )
        self._mark_monthly_source_refresh(
            running=True,
            last_attempt_business_date=business_date,
            last_run_at=_now_text(),
            last_success_at="",
            last_error="",
            failed_buildings=[],
            blocked_buildings=[],
            running_buildings=[],
            completed_buildings=[],
        )
        failed_units: List[str] = []
        blocked_units: List[str] = []
        running_units: List[str] = []
        completed_units: List[str] = []
        try:
            result = self._run_latest_source_steps_by_building(
                steps=[(FAMILY_MONTHLY_REPORT, business_date, self.fill_monthly_latest)],
                force_retry_failed=True,
                force_refresh_existing=False,
            )
            failed_units = list(result.get("failed_units", []) or [])
            blocked_units = list(result.get("blocked_units", []) or [])
            running_units = list(result.get("running_units", []) or [])
            completed_units = list(result.get("completed_units", []) or [])
            has_problem = bool(failed_units or blocked_units or running_units)
            success_at = _now_text() if not has_problem else ""
            self._mark_monthly_source_refresh(
                running=False,
                **({"last_success_business_date": business_date} if not has_problem else {}),
                last_success_at=success_at,
                last_error="; ".join(failed_units + blocked_units + running_units) if has_problem else "",
                failed_buildings=failed_units,
                blocked_buildings=blocked_units,
                running_buildings=running_units,
                completed_buildings=completed_units,
            )
            with self._lock:
                self._last_run_at = _now_text()
                if not has_problem:
                    self._last_success_at = success_at
                    self._last_error = ""
            if has_problem:
                parts: List[str] = []
                if failed_units:
                    parts.append("失败: " + ",".join(failed_units[:20]))
                if blocked_units:
                    parts.append("等待楼栋恢复: " + ",".join(blocked_units[:20]))
                if running_units:
                    parts.append("仍在运行: " + ",".join(running_units[:20]))
                self._emit(
                    "[共享缓存] 每日全景平台月报源文件自动下载未完成 "
                    f"business_date={business_date}, " + "；".join(parts)
                )
            else:
                self._emit(
                    "[共享缓存] 每日全景平台月报源文件自动下载完成 "
                    f"business_date={business_date}, completed={len(completed_units)}"
                )
        except Exception as exc:  # noqa: BLE001
            error_text = str(exc)
            self._mark_monthly_source_refresh(
                running=False,
                last_error=error_text,
                failed_buildings=failed_units or ["monthly_report_family"],
                blocked_buildings=blocked_units,
                running_buildings=running_units,
                completed_buildings=completed_units,
            )
            with self._lock:
                self._last_error = error_text
                self._last_run_at = _now_text()
            self._emit(f"[共享缓存] 每日全景平台月报源文件自动下载异常 business_date={business_date}, error={error_text}")

    def _run_top5_monthly_report_file_if_due(self, when: datetime | None = None, *, force: bool = False) -> None:
        from app.shared.runtime.building_browser_locks import building_browser_lock_snapshot

        if not self._top5_monthly_source_download_enabled:
            return
        now_dt = when or datetime.now()
        if not force:
            if now_dt.day < self._top5_monthly_source_download_day:
                return
            if now_dt.day == self._top5_monthly_source_download_day and now_dt.time() < self._top5_monthly_source_download_time:
                return
            if building_browser_lock_snapshot()["locked_buildings"]:
                return
        period_date = self._top5_monthly_report_period_date(now_dt)
        period = period_date[:7]
        now_mono = time.monotonic()
        with self._lock:
            if bool(self._top5_monthly_source_refresh.get("running", False)):
                return
            if str(self._top5_monthly_source_refresh.get("last_success_period", "") or "") == period:
                return
            if (
                not force
                and str(self._top5_monthly_source_refresh.get("last_attempt_period", "") or "") == period
                and self._last_top5_monthly_source_run_monotonic > 0
                and now_mono - self._last_top5_monthly_source_run_monotonic < self._top5_monthly_source_retry_interval_sec
            ):
                return
            self._last_top5_monthly_source_run_monotonic = now_mono
        self._ensure_dirs()
        self._emit(
            "[共享缓存] 每月TOP5月报源文件自动下载开始 "
            f"period={period}, day={self._top5_monthly_source_download_day}, "
            f"run_time={self._top5_monthly_source_download_time.strftime('%H:%M:%S')}"
        )
        self._mark_top5_monthly_source_refresh(
            running=True,
            last_attempt_period=period,
            last_run_at=_now_text(),
            last_success_at="",
            last_error="",
            failed_buildings=[],
            blocked_buildings=[],
            running_buildings=[],
            completed_buildings=[],
        )
        failed_units: List[str] = []
        blocked_units: List[str] = []
        running_units: List[str] = []
        completed_units: List[str] = []
        try:
            result = self._run_latest_source_steps_by_building(
                steps=[(FAMILY_TOP5_MONTHLY_REPORT, period_date, self.fill_top5_monthly_report_latest)],
                force_retry_failed=True,
                force_refresh_existing=False,
            )
            failed_units = list(result.get("failed_units", []) or [])
            blocked_units = list(result.get("blocked_units", []) or [])
            running_units = list(result.get("running_units", []) or [])
            completed_units = list(result.get("completed_units", []) or [])
            has_problem = bool(failed_units or blocked_units or running_units)
            success_at = _now_text() if not has_problem else ""
            self._mark_top5_monthly_source_refresh(
                running=False,
                **({"last_success_period": period} if not has_problem else {}),
                last_success_at=success_at,
                last_error="; ".join(failed_units + blocked_units + running_units) if has_problem else "",
                failed_buildings=failed_units,
                blocked_buildings=blocked_units,
                running_buildings=running_units,
                completed_buildings=completed_units,
            )
            with self._lock:
                self._last_run_at = _now_text()
                if not has_problem:
                    self._last_success_at = success_at
                    self._last_error = ""
            if has_problem:
                parts: List[str] = []
                if failed_units:
                    parts.append("失败: " + ",".join(failed_units[:20]))
                if blocked_units:
                    parts.append("等待楼栋恢复: " + ",".join(blocked_units[:20]))
                if running_units:
                    parts.append("仍在运行: " + ",".join(running_units[:20]))
                self._emit(
                    "[共享缓存] 每月TOP5月报源文件自动下载未完成 "
                    f"period={period}, " + "；".join(parts)
                )
            else:
                self._emit(
                    "[共享缓存] 每月TOP5月报源文件自动下载完成 "
                    f"period={period}, completed={len(completed_units)}"
                )
        except Exception as exc:  # noqa: BLE001
            error_text = str(exc)
            self._mark_top5_monthly_source_refresh(
                running=False,
                last_error=error_text,
                failed_buildings=failed_units or ["top5_monthly_report_family"],
                blocked_buildings=blocked_units,
                running_buildings=running_units,
                completed_buildings=completed_units,
            )
            with self._lock:
                self._last_error = error_text
                self._last_run_at = _now_text()
            self._emit(f"[共享缓存] 每月TOP5月报源文件自动下载异常 period={period}, error={error_text}")

    def _run_alarm_bucket_if_due(self, when: datetime | None = None) -> None:
        bucket_key = self._auto_alarm_bucket(when)
        if not bucket_key:
            return
        with self._lock:
            current_bucket = str(self._family_status.get(FAMILY_ALARM_EVENT, {}).get("current_bucket", "") or "").strip()
        if current_bucket == bucket_key:
            return
        self._ensure_dirs()
        self._refresh_family_bucket(
            source_family=FAMILY_ALARM_EVENT,
            bucket_key=bucket_key,
            fill_func=self.fill_alarm_event_latest,
        )
        with self._lock:
            self._last_run_at = _now_text()

    def _run_chiller_mode_switch_if_due(self, when: datetime | None = None, *, force: bool = False) -> None:
        now_dt = when or datetime.now()
        now_mono = time.monotonic()
        with self._lock:
            elapsed = now_mono - float(self._last_chiller_mode_switch_run_monotonic or 0.0)
            if not force and elapsed < float(self._chiller_mode_switch_interval_sec):
                return
            self._last_chiller_mode_switch_run_monotonic = now_mono
        bucket_key = self.current_chiller_mode_switch_bucket(now_dt)
        self._ensure_dirs()
        self._emit(
            "[共享缓存] 制冷单元模式切换参数定时拉取开始 "
            f"bucket={bucket_key}, interval_sec={self._chiller_mode_switch_interval_sec}"
        )
        try:
            self._refresh_family_bucket(
                source_family=FAMILY_CHILLER_MODE_SWITCH,
                bucket_key=bucket_key,
                fill_func=self.fill_chiller_mode_switch_latest,
                force_retry_failed=True,
                force_refresh_existing=True,
            )
        finally:
            with self._lock:
                self._last_run_at = _now_text()

    def _daily_source_steps(
        self,
        *,
        business_date: str,
    ) -> List[tuple[str, str, Callable[..., Any]]]:
        fill_funcs: Dict[str, Callable[..., Any]] = {
            FAMILY_BRANCH_POWER: self.fill_branch_power_day_latest,
            FAMILY_BRANCH_CURRENT: self.fill_branch_current_day_latest,
            FAMILY_BRANCH_SWITCH: self.fill_branch_switch_day_latest,
            FAMILY_BUILDING_FULL_CABINET_POWER: self.fill_building_full_cabinet_power_day_latest,
        }
        steps: List[tuple[str, str, Callable[..., Any]]] = []
        for source_family in self._daily_source_families:
            normalized_family = self._normalize_source_family(source_family)
            fill_func = fill_funcs.get(normalized_family)
            if fill_func is not None:
                steps.append((normalized_family, business_date, fill_func))
        return steps

    def _mark_daily_source_refresh(self, **fields: Any) -> None:
        with self._lock:
            self._daily_source_refresh.update(fields)
            self._external_full_snapshot_dirty = True

    def _run_temperature_humidity_file_if_due(self, when: datetime | None = None) -> None:
        if not self._temperature_humidity_download_enabled:
            return
        now_dt = when or datetime.now()
        if now_dt.time() < self._temperature_humidity_download_time:
            return
        bucket_key = self.air_conditioner_temperature_humidity_day_bucket(now_dt)
        now_mono = time.monotonic()
        with self._lock:
            if self._temperature_humidity_last_success_bucket == bucket_key:
                return
            if (
                self._temperature_humidity_last_attempt_bucket == bucket_key
                and self._last_temperature_humidity_run_monotonic > 0
                and now_mono - self._last_temperature_humidity_run_monotonic
                < self._temperature_humidity_retry_interval_sec
            ):
                return
            self._temperature_humidity_last_attempt_bucket = bucket_key
            self._last_temperature_humidity_run_monotonic = now_mono
        self._ensure_dirs()
        result = self._run_latest_source_steps_by_building(
            steps=[
                (
                    FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY,
                    bucket_key,
                    self.fill_air_conditioner_temperature_humidity_day_latest,
                )
            ],
            force_retry_failed=True,
            force_refresh_existing=False,
        )
        has_problem = any(result.get(key) for key in ("failed_units", "blocked_units", "running_units"))
        if not has_problem:
            with self._lock:
                self._temperature_humidity_last_success_bucket = bucket_key

    def _run_daily_source_files_if_due(self, when: datetime | None = None, *, force: bool = False) -> None:
        if not self._daily_source_download_enabled:
            return
        now_dt = when or datetime.now()
        if not force and now_dt.time() < self._daily_source_download_time:
            return
        business_date = self.branch_power_business_date(now_dt)
        now_mono = time.monotonic()
        with self._lock:
            if bool(self._daily_source_refresh.get("running", False)):
                return
            if str(self._daily_source_refresh.get("last_success_business_date", "") or "") == business_date:
                return
            if (
                not force
                and str(self._daily_source_refresh.get("last_attempt_business_date", "") or "") == business_date
                and self._last_daily_source_run_monotonic > 0
                and now_mono - self._last_daily_source_run_monotonic < self._daily_source_retry_interval_sec
            ):
                return
            self._last_daily_source_run_monotonic = now_mono
        steps = self._daily_source_steps(business_date=business_date)
        if not steps:
            return
        self._ensure_dirs()
        family_labels = ",".join(FAMILY_LABELS.get(source_family, source_family) for source_family, _bucket, _func in steps)
        self._emit(
            "[共享缓存] 每日整日源文件自动下载开始 "
            f"business_date={business_date}, run_time={self._daily_source_download_time.strftime('%H:%M:%S')}, "
            f"families={family_labels}"
        )
        self._mark_daily_source_refresh(
            running=True,
            last_attempt_business_date=business_date,
            last_run_at=_now_text(),
            last_success_at="",
            last_error="",
            failed_units=[],
            blocked_units=[],
            running_units=[],
            completed_units=[],
        )
        failed_units: List[str] = []
        blocked_units: List[str] = []
        running_units: List[str] = []
        completed_units: List[str] = []
        try:
            result = self._run_latest_source_steps_by_building(
                steps=steps,
                force_retry_failed=True,
                force_refresh_existing=False,
            )
            failed_units = list(result.get("failed_units", []) or [])
            blocked_units = list(result.get("blocked_units", []) or [])
            running_units = list(result.get("running_units", []) or [])
            completed_units = list(result.get("completed_units", []) or [])
            has_problem = bool(failed_units or blocked_units or running_units)
            last_error = ""
            if has_problem:
                parts: List[str] = []
                if failed_units:
                    parts.append("失败: " + ",".join(failed_units[:20]))
                if blocked_units:
                    parts.append("等待楼栋恢复: " + ",".join(blocked_units[:20]))
                if running_units:
                    parts.append("仍在运行: " + ",".join(running_units[:20]))
                last_error = "；".join(parts) or self._last_error
            success_at = _now_text() if not has_problem else ""
            self._mark_daily_source_refresh(
                running=False,
                **({"last_success_business_date": business_date} if not has_problem else {}),
                last_success_at=success_at,
                last_error=last_error,
                failed_units=failed_units,
                blocked_units=blocked_units,
                running_units=running_units,
                completed_units=completed_units,
            )
            with self._lock:
                self._last_run_at = _now_text()
                if not has_problem:
                    self._last_success_at = success_at
                    self._last_error = ""
            if has_problem:
                self._emit(
                    "[共享缓存] 每日整日源文件自动下载未完成 "
                    f"business_date={business_date}, failed={len(failed_units)}, "
                    f"blocked={len(blocked_units)}, running={len(running_units)}"
                )
            else:
                self._emit(
                    "[共享缓存] 每日整日源文件自动下载完成 "
                    f"business_date={business_date}, completed={len(completed_units)}"
                )
        except Exception as exc:  # noqa: BLE001
            error_text = str(exc)
            with self._lock:
                self._last_error = error_text
                self._last_run_at = _now_text()
            self._mark_daily_source_refresh(
                running=False,
                last_error=error_text,
                failed_units=failed_units or ["daily_source_download"],
                blocked_units=blocked_units,
                running_units=running_units,
                completed_units=completed_units,
            )
            self._emit(f"[共享缓存] 每日整日源文件自动下载异常 business_date={business_date}, error={error_text}")

    def _mark_current_hour_refresh(self, **fields: Any) -> None:
        with self._lock:
            self._current_hour_refresh.update(fields)

    def _run_current_hour_refresh_impl(self) -> None:
        self._ensure_dirs()
        bucket_key = self.current_hour_bucket()
        with self._lock:
            self._current_hour_bucket = bucket_key
        failed_units: List[str] = []
        blocked_units: List[str] = []
        running_units: List[str] = []
        completed_units: List[str] = []
        self._mark_current_hour_refresh(
            running=True,
            last_run_at=_now_text(),
            last_success_at="",
            last_error="",
            failed_buildings=[],
            blocked_buildings=[],
            running_buildings=[],
            completed_buildings=[],
        )
        alarm_bucket_key = self.current_alarm_bucket()
        self._emit(
            f"[共享缓存] 开始立即补下当前小时全部文件（按楼栋流水线） "
            f"bucket={bucket_key}, 告警bucket={alarm_bucket_key or '-'}"
        )
        pipeline_result = self._run_latest_source_steps_by_building(
            steps=self._current_hour_source_steps(
                bucket_key=bucket_key,
                branch_bucket_key="",
                alarm_bucket_key=alarm_bucket_key,
            ),
            force_retry_failed=True,
            force_refresh_existing=True,
        )
        failed_units.extend(pipeline_result.get("failed_units", []) or [])
        blocked_units.extend(pipeline_result.get("blocked_units", []) or [])
        running_units.extend(pipeline_result.get("running_units", []) or [])
        completed_units.extend(pipeline_result.get("completed_units", []) or [])
        success_at = _now_text() if not failed_units else ""
        last_error = self._last_error if (failed_units or blocked_units) else ""
        with self._lock:
            self._last_run_at = _now_text()
            if not failed_units and not blocked_units:
                self._last_error = ""
        self._mark_current_hour_refresh(
            running=False,
            last_success_at=success_at,
            last_error=last_error,
            failed_buildings=failed_units,
            blocked_buildings=blocked_units,
            running_buildings=running_units,
            completed_buildings=completed_units,
        )
        if failed_units:
            self._emit(f"[共享缓存] 当前小时立即补下结束：存在失败项 {', '.join(failed_units)}")
        elif blocked_units:
            self._emit(f"[共享缓存] 当前小时立即补下结束：存在等待恢复楼栋 {', '.join(blocked_units)}")
        else:
            self._emit("[共享缓存] 当前小时立即补下完成")

    def _run_current_hour_refresh_background(self) -> None:
        try:
            self._run_current_hour_refresh_impl()
        finally:
            with self._lock:
                self._current_hour_refresh_thread = None

    def start_current_hour_refresh(self) -> Dict[str, Any]:
        if not self.enabled or self.role_mode != "internal" or self.store is None:
            return {"accepted": False, "running": False, "reason": "disabled"}
        with self._lock:
            if bool(self._current_hour_refresh.get("running")):
                return {"accepted": False, "running": True, "reason": "already_running"}
            thread = self._current_hour_refresh_thread
            if thread and thread.is_alive():
                return {"accepted": False, "running": True, "reason": "already_running"}
            self._current_hour_refresh_thread = threading.Thread(
                target=self._run_current_hour_refresh_background,
                name="shared-source-cache-current-hour",
                daemon=True,
            )
            self._current_hour_refresh_thread.start()
        return {
            "accepted": True,
            "running": True,
            "reason": "started",
            "scope": "current_hour",
            "bucket_key": self.current_hour_bucket(),
        }

    def start_today_full_refresh(self) -> Dict[str, Any]:
        return self.start_current_hour_refresh()

    def _normalize_latest_target_bucket_key(self, *, source_family: str, bucket_key: str) -> str:
        normalized_family = self._normalize_source_family(source_family)
        text = str(bucket_key or "").strip()
        if not text:
            return ""
        if normalized_family in {FAMILY_MONTHLY_REPORT, FAMILY_TOP5_MONTHLY_REPORT}:
            date_text = self._date_text_from_bucket_key(text)
            return date_text or text
        return text

    def _resolve_latest_refresh_target(self, *, source_family: str, target_bucket_key: str = "") -> Dict[str, Any]:
        normalized_family = self._normalize_source_family(source_family)
        requested_bucket = self._normalize_latest_target_bucket_key(
            source_family=normalized_family,
            bucket_key=target_bucket_key,
        )
        if normalized_family in ENERGY_REPORT_LABELS:
            try:
                period = energy_report_period(normalized_family, requested_bucket)
            except ValueError:
                return {"source_family": normalized_family, "fill_func": None, "reason": "invalid_bucket"}
            return {
                "source_family": normalized_family,
                "bucket_key": period,
                "fill_func": lambda **kwargs: self._fill_energy_report_latest(source_family=normalized_family, **kwargs),
            }
        if normalized_family in INSPECTION_REPORT_TEMPLATES:
            requested_hour = _parse_hour_bucket(requested_bucket)
            if requested_bucket and (requested_hour is None or len(requested_bucket) != 13):
                return {"source_family": normalized_family, "fill_func": None, "reason": "invalid_bucket"}
            return {
                "source_family": normalized_family,
                "bucket_key": inspection_hour_bucket(requested_hour),
                "fill_func": (self.fill_electrical_inspection_latest if normalized_family == FAMILY_ELECTRICAL_INSPECTION
                              else self.fill_hvac_inspection_latest),
            }
        if normalized_family == FAMILY_HANDOVER_LOG:
            return {
                "source_family": normalized_family,
                "bucket_key": requested_bucket or self.current_hour_bucket(),
                "fill_func": self.fill_handover_latest,
            }
        if normalized_family == FAMILY_HANDOVER_CAPACITY_REPORT:
            return {
                "source_family": normalized_family,
                "bucket_key": requested_bucket or self.current_hour_bucket(),
                "fill_func": self.fill_handover_capacity_latest,
            }
        if normalized_family == FAMILY_MONTHLY_REPORT:
            return {
                "source_family": normalized_family,
                "bucket_key": requested_bucket or self.current_hour_bucket(),
                "fill_func": self.fill_monthly_latest,
            }
        if normalized_family == FAMILY_TOP5_MONTHLY_REPORT:
            return {
                "source_family": normalized_family,
                "bucket_key": requested_bucket or self.current_hour_bucket(),
                "fill_func": self.fill_top5_monthly_report_latest,
            }
        if normalized_family == FAMILY_BRANCH_POWER:
            return {
                "source_family": normalized_family,
                "bucket_key": self.branch_power_day_bucket(),
                "fill_func": self.fill_branch_power_day_latest,
            }
        if normalized_family == FAMILY_BRANCH_CURRENT:
            return {
                "source_family": normalized_family,
                "bucket_key": self.branch_power_day_bucket(),
                "fill_func": self.fill_branch_current_day_latest,
            }
        if normalized_family == FAMILY_BRANCH_SWITCH:
            return {
                "source_family": normalized_family,
                "bucket_key": self.branch_power_day_bucket(),
                "fill_func": self.fill_branch_switch_day_latest,
            }
        if normalized_family == FAMILY_BUILDING_FULL_CABINET_POWER:
            return {
                "source_family": normalized_family,
                "bucket_key": self.building_full_cabinet_power_day_bucket(),
                "fill_func": self.fill_building_full_cabinet_power_day_latest,
            }
        if normalized_family == FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY:
            return {
                "source_family": normalized_family,
                "bucket_key": self.air_conditioner_temperature_humidity_day_bucket(),
                "fill_func": self.fill_air_conditioner_temperature_humidity_day_latest,
            }
        if normalized_family == FAMILY_CHILLER_MODE_SWITCH:
            return {
                "source_family": normalized_family,
                "bucket_key": self.current_chiller_mode_switch_bucket(),
                "fill_func": self.fill_chiller_mode_switch_latest,
            }
        if normalized_family == FAMILY_ALARM_EVENT:
            bucket_key = self._auto_alarm_bucket()
            if not bucket_key:
                return {
                    "accepted": False,
                    "source_family": normalized_family,
                    "bucket_key": "",
                    "fill_func": None,
                    "reason": "bucket_unavailable",
                }
            return {
                "source_family": normalized_family,
                "bucket_key": bucket_key,
                "fill_func": self.fill_alarm_event_latest,
            }
        return {
            "accepted": False,
            "source_family": normalized_family,
            "bucket_key": "",
            "fill_func": None,
            "reason": "unsupported_family",
        }

    def _latest_refresh_bucket_kind(self, source_family: str) -> str:
        normalized_family = self._normalize_source_family(source_family)
        if normalized_family in {
            FAMILY_BRANCH_POWER,
            FAMILY_BRANCH_CURRENT,
            FAMILY_BRANCH_SWITCH,
            FAMILY_BUILDING_FULL_CABINET_POWER,
            FAMILY_AIR_CONDITIONER_TEMPERATURE_HUMIDITY,
        }:
            return "daily"
        return "latest"

    def _date_text_from_bucket_key(self, bucket_key: str) -> str:
        bucket_dt = _parse_hour_bucket(str(bucket_key or "").strip())
        if bucket_dt is not None:
            return bucket_dt.strftime("%Y-%m-%d")
        text = str(bucket_key or "").strip()
        digits = "".join(ch for ch in text if ch.isdigit())
        if len(digits) >= 8:
            try:
                return datetime.strptime(digits[:8], "%Y%m%d").strftime("%Y-%m-%d")
            except ValueError:
                return ""
        return text if len(text) == 10 and text.count("-") == 2 else ""

    def _latest_refresh_existing_entry(
        self,
        *,
        source_family: str,
        building: str,
        bucket_key: str,
    ) -> Dict[str, Any] | None:
        if self.store is None:
            return None
        normalized_family = self._normalize_source_family(source_family)
        bucket_kind = self._latest_refresh_bucket_kind(normalized_family)
        duty_date = bucket_key if bucket_kind == "daily" else ""
        ready_entry = self._get_ready_entry(
            source_family=normalized_family,
            building=building,
            bucket_kind=bucket_kind,
            bucket_key=bucket_key,
            duty_date=duty_date,
            duty_shift="",
        )
        if ready_entry and self._resolve_entry_file_path(ready_entry) is not None:
            return ready_entry

        bucket_date = self._date_text_from_bucket_key(bucket_key)
        candidates: List[Dict[str, Any]] = []
        for family_name in self._source_family_candidates(normalized_family):
            rows = self.store.list_source_cache_entries(
                source_family=family_name,
                building=building,
                status="ready",
                limit=200,
            )
            candidates.extend(row for row in rows if isinstance(row, dict))
        for row in candidates:
            row_bucket_kind = str(row.get("bucket_kind", "") or "").strip().lower()
            row_bucket_key = str(row.get("bucket_key", "") or "").strip()
            row_duty_date = str(row.get("duty_date", "") or "").strip()
            matched = row_bucket_kind == bucket_kind and row_bucket_key == bucket_key
            if normalized_family in {FAMILY_MONTHLY_REPORT, FAMILY_TOP5_MONTHLY_REPORT} and bucket_date:
                matched = matched or (row_duty_date == bucket_date and row_bucket_kind in {"latest", "date"})
            elif bucket_kind == "daily":
                matched = matched or (row_duty_date == bucket_key and row_bucket_kind in {"daily", "day"})
            if matched and self._resolve_entry_file_path(row) is not None:
                return row
        return None

    def _candidate_existing_latest_paths(
        self,
        *,
        source_family: str,
        building: str,
        bucket_key: str,
    ) -> List[Dict[str, str]]:
        normalized_family = self._normalize_source_family(source_family)
        bucket_kind = self._latest_refresh_bucket_kind(normalized_family)
        suffix = ".json" if normalized_family == FAMILY_ALARM_EVENT or normalized_family in INSPECTION_REPORT_TEMPLATES or normalized_family in REPORT_JSON_FAMILIES else ".xlsx"
        if normalized_family in INSPECTION_REPORT_TEMPLATES:
            parsed_bucket = _parse_hour_bucket(bucket_key)
            if parsed_bucket is None or parsed_bucket.strftime("%Y-%m-%d %H") != bucket_key:
                return []
        contexts: List[Dict[str, str]] = [
            {
                "bucket_kind": bucket_kind,
                "bucket_key": bucket_key,
                "duty_date": bucket_key[:10] if normalized_family in INSPECTION_REPORT_TEMPLATES else (bucket_key if bucket_kind == "daily" else ""),
                "duty_shift": "",
            }
        ]
        if normalized_family in HANDOVER_FAMILIES:
            contexts[0].update(self._infer_handover_duty_context_from_bucket_key(bucket_key))
        if normalized_family == FAMILY_CHILLER_MODE_SWITCH:
            contexts = [
                {
                    "bucket_kind": bucket_kind,
                    "bucket_key": recent_bucket,
                    "duty_date": "",
                    "duty_shift": "",
                }
                for recent_bucket in self._recent_chiller_mode_switch_buckets(bucket_key)
            ]
        bucket_date = self._date_text_from_bucket_key(bucket_key)
        if normalized_family in {FAMILY_MONTHLY_REPORT, FAMILY_TOP5_MONTHLY_REPORT} and bucket_date:
            contexts.extend(
                [
                    {
                        "bucket_kind": "latest",
                        "bucket_key": bucket_key,
                        "duty_date": bucket_date,
                        "duty_shift": "",
                    },
                    {
                        "bucket_kind": "date",
                        "bucket_key": bucket_date,
                        "duty_date": bucket_date,
                        "duty_shift": "",
                    },
                ]
            )
        output: List[Dict[str, str]] = []
        seen: set[str] = set()
        for context in contexts:
            info = build_source_artifact_path(
                source_family=normalized_family,
                building=building,
                suffix=suffix,
                bucket_kind=context["bucket_kind"],
                bucket_key=context["bucket_key"],
                duty_date=context["duty_date"],
                duty_shift=context["duty_shift"],
            )
            relative_path = info.relative_path.as_posix()
            if relative_path in seen:
                continue
            seen.add(relative_path)
            output.append({**context, "relative_path": relative_path})
        return output

    def _scan_existing_latest_file_candidates(
        self,
        *,
        source_family: str,
        building: str,
        bucket_key: str,
    ) -> List[Dict[str, Any]]:
        if self.shared_root is None or str(self.shared_root).replace("\\", "/").startswith("//"):
            return []
        normalized_family = self._normalize_source_family(source_family)
        suffix = ".json" if normalized_family == FAMILY_ALARM_EVENT or normalized_family in INSPECTION_REPORT_TEMPLATES or normalized_family in REPORT_JSON_FAMILIES else ".xlsx"
        contexts = self._candidate_existing_latest_paths(
            source_family=normalized_family,
            building=building,
            bucket_key=bucket_key,
        )
        output: List[Dict[str, Any]] = []
        seen_paths: set[str] = set()

        def _bucket_segment_from_relative(relative_path: str) -> str:
            parts = Path(str(relative_path or "").replace("\\", "/")).parts
            return str(parts[-2]) if len(parts) >= 2 else ""

        def _month_segment_from_relative(relative_path: str) -> str:
            parts = Path(str(relative_path or "").replace("\\", "/")).parts
            return str(parts[-3]) if len(parts) >= 3 else ""

        def _add_candidate(context: Dict[str, str], candidate: Path) -> None:
            try:
                if candidate.suffix.lower() != suffix.lower():
                    return
                if str(building or "").strip() not in candidate.name:
                    return
                if not _is_accessible_cached_file(candidate):
                    return
                key = str(candidate.resolve(strict=False)).casefold()
                if key in seen_paths:
                    return
                seen_paths.add(key)
                try:
                    mtime = float(candidate.stat().st_mtime)
                except OSError:
                    mtime = 0.0
                output.append({"context": context, "path": candidate, "mtime": mtime})
            except OSError:
                return

        for context in contexts:
            relative_path = str(context.get("relative_path", "") or "").strip()
            if not relative_path:
                continue
            exact_dir = self._resolve_relative_path_under_shared_root(str(Path(relative_path).parent))
            if exact_dir is not None and exact_dir.exists() and exact_dir.is_dir():
                try:
                    for candidate in exact_dir.iterdir():
                        _add_candidate(context, candidate)
                except OSError as exc:
                    self._emit(
                        "[共享缓存] 内网端扫描目标时间桶目录失败: "
                        f"family={normalized_family} building={building} dir={exact_dir}, error={exc}"
                    )

        if output:
            return output

        try:
            family_root = self._family_root(normalized_family)
        except Exception:
            return []

        if normalized_family in {FAMILY_HANDOVER_LOG, FAMILY_HANDOVER_CAPACITY_REPORT}:
            bucket_date = self._date_text_from_bucket_key(bucket_key)
            date_digits = "".join(ch for ch in str(bucket_date or "") if ch.isdigit())[:8]
            if len(date_digits) == 8:
                month_dir = family_root / date_digits[:6]
                shift_dirs = [
                    ("", "交接班"),
                    ("day", "白班"),
                    ("night", "夜班"),
                ]
                for duty_shift, shift_text in shift_dirs:
                    exact_dir = month_dir / f"{date_digits}--{shift_text}"
                    if not exact_dir.exists() or not exact_dir.is_dir():
                        continue
                    context = {
                        "bucket_kind": "latest",
                        "bucket_key": bucket_key,
                        "duty_date": bucket_date,
                        "duty_shift": duty_shift,
                    }
                    try:
                        for candidate in exact_dir.iterdir():
                            _add_candidate(context, candidate)
                    except OSError as exc:
                        self._emit(
                            "[共享缓存] 内网端扫描交接班日期目录失败: "
                            f"family={normalized_family} building={building} dir={exact_dir}, error={exc}"
                        )
                if output:
                    output.sort(
                        key=lambda item: (
                            float(item.get("mtime", 0.0) or 0.0) if isinstance(item, dict) else 0.0,
                            str(item.get("path", "") or "") if isinstance(item, dict) else "",
                        ),
                        reverse=True,
                    )
                    return output

        if normalized_family == FAMILY_MONTHLY_REPORT:
            bucket_date = self._date_text_from_bucket_key(bucket_key)
            month_segment = ""
            if bucket_date:
                digits = "".join(ch for ch in bucket_date if ch.isdigit())
                month_segment = digits[:6]
            if not month_segment:
                month_segment = datetime.now().strftime("%Y%m")
            month_dir = family_root / month_segment
            if month_dir.exists() and month_dir.is_dir():
                pattern = f"*--月报*{building}*{suffix}"
                scanned = 0
                try:
                    best_candidate: Path | None = None
                    best_key: tuple[float, str] = (0.0, "")
                    for candidate in month_dir.rglob(pattern):
                        scanned += 1
                        if scanned > 5000:
                            self._emit(
                                "[共享缓存] 内网端扫描月报月份目录达到上限，停止继续扫描: "
                                f"building={building} dir={month_dir}"
                            )
                            break
                        if not candidate.is_file():
                            continue
                        try:
                            candidate_key = (candidate.stat().st_mtime, str(candidate))
                        except OSError:
                            continue
                        if candidate_key > best_key:
                            best_candidate = candidate
                            best_key = candidate_key
                    if best_candidate is not None:
                        candidate = best_candidate
                        name_digits = "".join(ch for ch in candidate.name if ch.isdigit())
                        duty_date = ""
                        if len(name_digits) >= 8:
                            try:
                                duty_date = datetime.strptime(name_digits[:8], "%Y%m%d").strftime("%Y-%m-%d")
                            except ValueError:
                                duty_date = ""
                        context = {
                            "bucket_kind": "latest",
                            "bucket_key": bucket_key,
                            "duty_date": duty_date,
                            "duty_shift": "",
                        }
                        _add_candidate(context, candidate)
                except OSError as exc:
                    self._emit(
                        "[共享缓存] 内网端扫描月报月份目录失败: "
                        f"building={building} dir={month_dir}, error={exc}"
                    )
            if output:
                return output

        for context in contexts:
            relative_path = str(context.get("relative_path", "") or "").strip()
            bucket_segment = _bucket_segment_from_relative(relative_path)
            month_segment = _month_segment_from_relative(relative_path)
            if not bucket_segment or not month_segment:
                continue
            month_dir = family_root / month_segment
            if not month_dir.exists() or not month_dir.is_dir():
                continue
            pattern = f"*{building}*{suffix}"
            scanned = 0
            try:
                for candidate in month_dir.rglob(pattern):
                    scanned += 1
                    if scanned > 5000:
                        self._emit(
                            "[共享缓存] 内网端扫描月份目录达到上限，停止继续扫描: "
                            f"family={normalized_family} building={building} dir={month_dir}"
                        )
                        break
                    if bucket_segment not in str(candidate):
                        continue
                    _add_candidate(context, candidate)
            except OSError as exc:
                self._emit(
                    "[共享缓存] 内网端扫描月份目录失败: "
                    f"family={normalized_family} building={building} dir={month_dir}, error={exc}"
                )
        return output

    def _register_existing_latest_file_if_present(
        self,
        *,
        source_family: str,
        building: str,
        bucket_key: str,
        allow_directory_scan: bool = True,
    ) -> Dict[str, Any] | None:
        if self.shared_root is None:
            return None
        normalized_family = self._normalize_source_family(source_family)
        for context in self._candidate_existing_latest_paths(
            source_family=normalized_family,
            building=building,
            bucket_key=bucket_key,
        ):
            relative_path = str(context.get("relative_path", "") or "").strip()
            candidate = self._resolve_relative_path_under_shared_root(relative_path)
            if candidate is None or not _is_accessible_cached_file(candidate):
                continue
            try:
                metadata = {"family": normalized_family, "building": building,
                            "recovered_from_existing_file": True, "recovered_at": _now_text()}
                if normalized_family in INSPECTION_REPORT_TEMPLATES:
                    doc = self._read_inspection_document(candidate, building=building, family=normalized_family, bucket=bucket_key)
                    metadata["point_overrides"] = doc.get("point_overrides", {})
                    metadata["value_time"] = doc.get("value_time", "")
                    if not self._inspection_selection_matches(doc, metadata):
                        continue
                return self.store_existing_source_file(
                    source_family=normalized_family,
                    building=building,
                    bucket_kind=str(context.get("bucket_kind", "") or "").strip(),
                    bucket_key=str(context.get("bucket_key", "") or "").strip(),
                    duty_date=str(context.get("duty_date", "") or "").strip(),
                    duty_shift=str(context.get("duty_shift", "") or "").strip(),
                    source_path=candidate,
                    metadata=metadata,
                )
            except Exception as exc:  # noqa: BLE001
                self._emit(
                    "[共享缓存] 现有源文件登记失败，将继续补采: "
                    f"family={normalized_family} building={building} path={candidate}, error={exc}"
                )
        if normalized_family in HANDOVER_FAMILIES:
            recovered = self.recover_handover_excel(source_family=normalized_family, building=building,
                                                    bucket_kind="latest", bucket_key=bucket_key)
            if recovered:
                return recovered
        if not allow_directory_scan or normalized_family in INSPECTION_REPORT_TEMPLATES:
            return None
        for scanned in self._scan_existing_latest_file_candidates(
            source_family=normalized_family,
            building=building,
            bucket_key=bucket_key,
        ):
            context = scanned.get("context", {}) if isinstance(scanned, dict) else {}
            candidate = scanned.get("path") if isinstance(scanned, dict) else None
            if not isinstance(context, dict) or not isinstance(candidate, Path):
                continue
            try:
                entry = self.store_existing_source_file(
                    source_family=normalized_family,
                    building=building,
                    bucket_kind=str(context.get("bucket_kind", "") or "").strip(),
                    bucket_key=str(context.get("bucket_key", "") or "").strip(),
                    duty_date=str(context.get("duty_date", "") or "").strip(),
                    duty_shift=str(context.get("duty_shift", "") or "").strip(),
                    source_path=candidate,
                    metadata={
                        "family": normalized_family,
                        "building": building,
                        "recovered_from_existing_file": True,
                        "recovered_by_directory_scan": True,
                        "recovered_at": _now_text(),
                    },
                )
                self._emit(
                    "[共享缓存] 内网端扫描到现有源文件并补登记索引: "
                    f"family={normalized_family} building={building} path={candidate}"
                )
                return entry
            except Exception as exc:  # noqa: BLE001
                self._emit(
                    "[共享缓存] 扫描到的现有源文件登记失败，将继续补采: "
                    f"family={normalized_family} building={building} path={candidate}, error={exc}"
                )
        return None

    def _existing_latest_refresh_result(
        self,
        *,
        source_family: str,
        building: str,
        bucket_key: str,
        allow_directory_scan: bool = True,
    ) -> Dict[str, Any] | None:
        normalized_family = self._normalize_source_family(source_family)
        ready_entry = self._latest_refresh_existing_entry(
            source_family=normalized_family,
            building=building,
            bucket_key=bucket_key,
        )
        recovered = False
        if ready_entry is None:
            ready_entry = self._register_existing_latest_file_if_present(
                source_family=normalized_family,
                building=building,
                bucket_key=bucket_key,
                allow_directory_scan=allow_directory_scan,
            )
            recovered = ready_entry is not None
        if not ready_entry:
            return None
        file_path = self._resolve_entry_file_path(ready_entry)
        if file_path is None:
            return None
        return {
            "accepted": False,
            "running": False,
            "reason": "already_ready",
            "scope": "single_building_family",
            "source_family": normalized_family,
            "building": building,
            "bucket_key": bucket_key,
            "bucket_kind": str(ready_entry.get("bucket_kind", "") or "").strip(),
            "relative_path": str(ready_entry.get("relative_path", "") or "").strip(),
            "file_path": str(file_path),
            "downloaded_at": str(ready_entry.get("downloaded_at", "") or "").strip(),
            "recovered_from_existing_file": recovered,
        }

    def _run_building_latest_refresh_background(
        self,
        *,
        source_family: str,
        building: str,
        bucket_key: str,
        fill_func: Callable[..., Any],
        thread_key: tuple[str, str, str, str],
        force_refresh: bool = False,
    ) -> None:
        try:
            force_download = force_refresh or self._normalize_source_family(source_family) == FAMILY_TOP5_MONTHLY_REPORT
            existing_result = None if force_download else self._existing_latest_refresh_result(
                source_family=source_family,
                building=building,
                bucket_key=bucket_key,
                allow_directory_scan=source_family not in ENERGY_REPORT_LABELS,
            )
            if existing_result is not None:
                with self._lock:
                    self._ensure_light_family_cache_unlocked(
                        source_family=source_family,
                        bucket_key=bucket_key,
                        buildings=[building],
                    )
                    self._set_light_building_status_unlocked(
                        source_family=source_family,
                        building=building,
                        bucket_key=bucket_key,
                        payload={
                            "status": "ready",
                            "ready": True,
                            "downloaded_at": str(existing_result.get("downloaded_at", "") or _now_text()),
                            "last_error": "",
                            "relative_path": str(existing_result.get("relative_path", "") or ""),
                            "resolved_file_path": str(existing_result.get("file_path", "") or ""),
                            "started_at": "",
                            "blocked": False,
                            "blocked_reason": "",
                            "next_probe_at": "",
                        },
                    )
                    self._recompute_family_status_from_light_unlocked(
                        source_family=source_family,
                        bucket_key=bucket_key,
                    )
                self._emit(
                    "[共享缓存] 补采后台跳过，现有源文件已就绪: "
                    f"family={source_family} building={building} bucket={bucket_key} "
                    f"path={existing_result.get('relative_path') or existing_result.get('file_path')}"
                )
                return
            self._refresh_family_bucket(
                source_family=source_family,
                bucket_key=bucket_key,
                fill_func=fill_func,
                force_retry_failed=True,
                buildings=[building],
                force_refresh_existing=True,
            )
        except Exception as exc:  # noqa: BLE001
            error_text = str(exc)
            with self._lock:
                self._last_error = error_text
                self._set_light_building_status_unlocked(
                    source_family=source_family,
                    building=building,
                    bucket_key=bucket_key,
                    payload={
                        "status": "failed",
                        "ready": False,
                        "downloaded_at": "",
                        "last_error": error_text,
                        "relative_path": self._failed_marker_relative_path(
                            source_family=source_family,
                            bucket_kind="latest",
                            bucket_key=bucket_key,
                            building=building,
                        ),
                        "resolved_file_path": "",
                        "started_at": "",
                        "blocked": False,
                        "blocked_reason": "",
                        "next_probe_at": "",
                    },
                )
                self._recompute_family_status_from_light_unlocked(
                    source_family=source_family,
                    bucket_key=bucket_key,
                )
            self._record_failed_entry(
                source_family=source_family,
                building=building,
                bucket_kind="latest",
                bucket_key=bucket_key,
                error_text=error_text,
                metadata={"family": source_family, "building": building},
            )
            self._emit(f"[共享缓存] 单楼 latest 拉取失败 family={source_family} building={building}: {exc}")
        finally:
            with self._lock:
                self._building_latest_refresh_threads.pop(thread_key, None)

    def start_building_latest_refresh(
        self,
        *,
        source_family: str,
        building: str,
        target_bucket_key: str = "",
        force_refresh: bool = False,
    ) -> Dict[str, Any]:
        if not self.enabled or self.role_mode != "internal" or self.store is None:
            return {"accepted": False, "running": False, "reason": "disabled"}
        building_name = str(building or "").strip()
        if not building_name or building_name not in self._family_buildings(source_family):
            return {"accepted": False, "running": False, "reason": "invalid_building"}
        target = self._resolve_latest_refresh_target(
            source_family=source_family,
            target_bucket_key=target_bucket_key,
        )
        normalized_family = str(target.get("source_family", "") or "").strip()
        if force_refresh and normalized_family not in ENERGY_REPORT_LABELS and normalized_family not in INSPECTION_REPORT_TEMPLATES:
            raise ValueError("强制补采仅支持月度能耗报表和巡检源文件")
        bucket_key = str(target.get("bucket_key", "") or "").strip()
        fill_func = target.get("fill_func")
        if not fill_func:
            return {
                "accepted": False,
                "running": False,
                "reason": str(target.get("reason", "") or "unsupported_family").strip() or "unsupported_family",
                "scope": "single_building_family",
                "source_family": normalized_family,
                "building": building_name,
                "bucket_key": bucket_key,
            }
        thread_key = (normalized_family, building_name, "latest", bucket_key)
        with self._lock:
            active_started_at = str(self._active_latest_downloads.get(thread_key, "") or "").strip()
            active_thread = self._building_latest_refresh_threads.get(thread_key)
            if active_started_at or (active_thread and active_thread.is_alive()):
                return {
                    "accepted": False,
                    "running": True,
                    "reason": "already_running",
                    "scope": "single_building_family",
                    "source_family": normalized_family,
                    "building": building_name,
                    "bucket_key": bucket_key,
                }
        force_download = force_refresh or normalized_family == FAMILY_TOP5_MONTHLY_REPORT
        existing_result = None if force_download else self._existing_latest_refresh_result(
            source_family=normalized_family,
            building=building_name,
            bucket_key=bucket_key,
            allow_directory_scan=False,
        )
        if existing_result is not None:
            with self._lock:
                self._ensure_light_family_cache_unlocked(
                    source_family=normalized_family,
                    bucket_key=bucket_key,
                    buildings=[building_name],
                )
                self._set_light_building_status_unlocked(
                    source_family=normalized_family,
                    building=building_name,
                    bucket_key=bucket_key,
                    payload={
                        "status": "ready",
                        "ready": True,
                        "downloaded_at": str(existing_result.get("downloaded_at", "") or _now_text()),
                        "last_error": "",
                        "relative_path": str(existing_result.get("relative_path", "") or ""),
                        "resolved_file_path": str(existing_result.get("file_path", "") or ""),
                        "started_at": "",
                        "blocked": False,
                        "blocked_reason": "",
                        "next_probe_at": "",
                    },
                )
                self._recompute_family_status_from_light_unlocked(
                    source_family=normalized_family,
                    bucket_key=bucket_key,
                )
            self._emit(
                "[共享缓存] 补采跳过，现有源文件已就绪: "
                f"family={normalized_family} building={building_name} bucket={bucket_key} "
                f"path={existing_result.get('relative_path') or existing_result.get('file_path')}"
            )
            return existing_result
        with self._lock:
            active_started_at = str(self._active_latest_downloads.get(thread_key, "") or "").strip()
            active_thread = self._building_latest_refresh_threads.get(thread_key)
            if active_started_at or (active_thread and active_thread.is_alive()):
                return {
                    "accepted": False,
                    "running": True,
                    "reason": "already_running",
                    "scope": "single_building_family",
                    "source_family": normalized_family,
                    "building": building_name,
                    "bucket_key": bucket_key,
                }
            started_at = _now_text()
            self._ensure_light_family_cache_unlocked(
                source_family=normalized_family,
                bucket_key=bucket_key,
                buildings=[building_name],
            )
            self._set_light_building_status_unlocked(
                source_family=normalized_family,
                building=building_name,
                bucket_key=bucket_key,
                payload={
                    "status": "downloading",
                    "ready": False,
                    "downloaded_at": "",
                    "last_error": "",
                    "relative_path": "",
                    "resolved_file_path": "",
                    "started_at": started_at,
                    "blocked": False,
                    "blocked_reason": "",
                    "next_probe_at": "",
                },
            )
            self._recompute_family_status_from_light_unlocked(
                source_family=normalized_family,
                bucket_key=bucket_key,
            )
            thread = threading.Thread(
                target=self._run_building_latest_refresh_background,
                kwargs={
                    "source_family": normalized_family,
                    "building": building_name,
                    "bucket_key": bucket_key,
                    "fill_func": fill_func,
                    "thread_key": thread_key,
                    **({"force_refresh": True} if force_refresh else {}),
                },
                name=f"shared-source-cache-{normalized_family}-{building_name}",
                daemon=True,
            )
            self._building_latest_refresh_threads[thread_key] = thread
            thread.start()
        return {
            "accepted": True,
            "running": True,
            "reason": "started",
            "scope": "single_building_family",
            "source_family": normalized_family,
            "building": building_name,
            "bucket_key": bucket_key,
        }

    def _start_scheduled_refresh(self, name: str, action: Callable[[], None]) -> None:
        def run() -> None:
            try:
                action()
            except Exception as exc:  # noqa: BLE001
                with self._lock:
                    self._last_error = str(exc)
                    self._last_run_at = _now_text()
                self._emit(f"[共享缓存] 定时采集异常 name={name}: {exc}")
            finally:
                with self._lock:
                    if self._scheduled_refresh_threads.get(name) is threading.current_thread():
                        self._scheduled_refresh_threads.pop(name, None)

        with self._lock:
            if self._stop_event.is_set() or name in self._scheduled_refresh_threads:
                return
            thread = threading.Thread(target=run, name=f"shared-source-cache-{name}", daemon=True)
            self._scheduled_refresh_threads[name] = thread
            try:
                thread.start()
            except Exception:
                self._scheduled_refresh_threads.pop(name, None)
                raise

    def _loop(self) -> None:
        startup_done = False
        while not self._stop_event.is_set():
            try:
                if not self.enabled or self.role_mode != "internal" or self.store is None:
                    self._stop_event.wait(self.check_interval_sec)
                    continue
                startup = self.run_on_startup and not startup_done
                bucket = self.current_hour_bucket()
                if startup or bucket != self._current_hour_bucket:
                    self._start_scheduled_refresh(
                        f"current-hour-{bucket}", lambda bucket=bucket: self._run_current_bucket_once(bucket)
                    )
                self._start_scheduled_refresh("monthly", self._run_monthly_report_file_if_due)
                self._start_scheduled_refresh("top5-monthly", self._run_top5_monthly_report_file_if_due)
                self._start_scheduled_refresh("alarm", self._run_alarm_bucket_if_due)
                self._start_scheduled_refresh(
                    f"chiller-{self.current_chiller_mode_switch_bucket()}",
                    lambda startup=startup: self._run_chiller_mode_switch_if_due(force=startup)
                )
                self._start_scheduled_refresh("temperature-humidity", self._run_temperature_humidity_file_if_due)
                self._start_scheduled_refresh("daily", self._run_daily_source_files_if_due)
                self._start_scheduled_refresh("inspection-retry", self._retry_inspection_data_if_needed)
                self._start_scheduled_refresh("energy-report", self._run_energy_report_files_if_due)
                if startup:
                    startup_done = True
                if startup_done:
                    handover_status = self._family_status.get(FAMILY_HANDOVER_LOG, {})
                    monthly_status = self._family_status.get(FAMILY_MONTHLY_REPORT, {})
                    alarm_status = self._family_status.get(FAMILY_ALARM_EVENT, {})
                    chiller_mode_switch_status = self._family_status.get(FAMILY_CHILLER_MODE_SWITCH, {})
                    daily_source_refresh = self._daily_source_refresh
                    top5_monthly_source_refresh = self._top5_monthly_source_refresh
                    signature = "|".join(
                        [
                            self._current_hour_bucket,
                            ",".join(str(item) for item in handover_status.get("blocked_buildings", []) or []),
                            ",".join(str(item) for item in monthly_status.get("blocked_buildings", []) or []),
                            ",".join(str(item) for item in alarm_status.get("blocked_buildings", []) or []),
                            ",".join(str(item) for item in chiller_mode_switch_status.get("blocked_buildings", []) or []),
                            ",".join(str(item) for item in daily_source_refresh.get("blocked_units", []) or []),
                            ",".join(str(item) for item in daily_source_refresh.get("failed_units", []) or []),
                            ",".join(str(item) for item in top5_monthly_source_refresh.get("blocked_buildings", []) or []),
                            ",".join(str(item) for item in top5_monthly_source_refresh.get("failed_buildings", []) or []),
                            str(bool(self._last_error)),
                        ]
                    )
                    if signature != self._last_scheduler_log_signature:
                        self._last_scheduler_log_signature = signature
                        if (
                            handover_status.get("blocked_buildings")
                            or monthly_status.get("blocked_buildings")
                            or alarm_status.get("blocked_buildings")
                            or chiller_mode_switch_status.get("blocked_buildings")
                            or daily_source_refresh.get("blocked_units")
                            or daily_source_refresh.get("failed_units")
                            or top5_monthly_source_refresh.get("blocked_buildings")
                            or top5_monthly_source_refresh.get("failed_buildings")
                        ):
                            blocked = (
                                list(handover_status.get("blocked_buildings", []) or [])
                                + list(monthly_status.get("blocked_buildings", []) or [])
                                + list(alarm_status.get("blocked_buildings", []) or [])
                                + list(chiller_mode_switch_status.get("blocked_buildings", []) or [])
                                + list(daily_source_refresh.get("blocked_units", []) or [])
                                + list(daily_source_refresh.get("failed_units", []) or [])
                                + list(top5_monthly_source_refresh.get("blocked_buildings", []) or [])
                                + list(top5_monthly_source_refresh.get("failed_buildings", []) or [])
                            )
                            self._emit(
                                f"[共享缓存] 调度等待/重试源文件: 小时桶={self._current_hour_bucket}, "
                                f"告警桶={str(alarm_status.get('current_bucket', '') or '').strip() or '-'}, 楼栋={' / '.join(blocked)}"
                            )
                        elif not self._last_error:
                            self._emit(
                                f"[共享缓存] 小时预下载调度运行中: bucket={self._current_hour_bucket}, "
                                f"告警定时桶={str(alarm_status.get('current_bucket', '') or '').strip() or '-'}, "
                                f"制冷模式切换桶={str(chiller_mode_switch_status.get('current_bucket', '') or '').strip() or '-'}"
                            )
            except Exception as exc:  # noqa: BLE001
                self._last_error = str(exc)
                self._last_run_at = _now_text()
            self._stop_event.wait(self.check_interval_sec)
