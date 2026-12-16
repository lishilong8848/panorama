from __future__ import annotations

import copy
import json
import re
import sys
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List

from app.config.config_adapter import adapt_runtime_config, normalize_role_mode, resolve_shared_bridge_paths
from app.config.config_runtime_service import ConfigRuntimeService
from app.config.secret_masking import load_masked_settings
from app.config.runtime_role import apply_forced_role_mode, forced_role_mode_from_env, role_mode_label
from app.config.settings_loader import load_bootstrap_settings, save_settings
from app.core.app_state import AppStateRepository
from app.modules.inspection_data.service.retrigger_watchdog import InspectionRetriggerWatchdog
from app.modules.network.service.wifi_switch_service import WifiSwitchService
from app.modules.feishu.service.feishu_auth_resolver import configure_feishu_auth_source
from app.modules.report_pipeline.service.job_service import JobService
from app.modules.internal_bridge_http.service.alarm_relay import AlarmRelay
from app.modules.shared_bridge.service.shared_bridge_runtime_service import SharedBridgeRuntimeService
from app.modules.report_pipeline.service.shared_bridge_waiting_job_helper import is_scheduled_day_metric_single
from app.modules.shared_bridge.service.bridge_status_presenter import (
    apply_external_source_cache_backfill_overlays,
)
from app.modules.report_pipeline.service.system_alert_log_upload_service import (
    SystemAlertLogUploadService,
)
from app.modules.system_screenshot_upload.service.system_screenshot_demand_poller import (
    SystemScreenshotDemandPoller,
)
from app.modules.scheduler.service.apscheduler_orchestrator import (
    ApschedulerHandoverSchedulerManager,
    ApschedulerOrchestrator,
    ApschedulerSchedulerFacade,
)
from app.modules.updater.service.updater_service import UpdaterService
from app.modules.scheduler.service.inspection_data_scheduler import InspectionDataScheduler
from app.config.inspection_data_config import normalize_inspection_scheduler
from app.modules.inspection_data.service.live_requests import linked_mode
from app.shared.utils.cached_json_file import load_cached_json, save_cached_json
from app.shared.utils.file_utils import (
    canonicalize_windows_path_for_compare,
    normalize_windows_path_text,
    resolve_windows_network_path,
    windows_paths_point_to_same_location,
)
from app.shared.utils.runtime_temp_workspace import resolve_runtime_state_root
from pipeline_utils import get_app_dir, get_bundle_dir


APP_VERSION = "web-3.0.0"
_STARTUP_ROLE_HANDOFF_FILE_NAME = "startup_role_handoff.json"
_STARTUP_ROLE_HANDOFF_TTL = timedelta(minutes=5)
_EXTERNAL_SCHEDULER_AUTOSTART_FILE_NAME = "external_scheduler_autostart_state.json"
_EXTERNAL_SCHEDULER_AUTOSTART_ITEMS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("inspection_data_upload", "巡检数据处理", ("features", "inspection_data_upload", "scheduler")),
    ("auto_flow", "每日用电明细自动流程", ("common", "scheduler")),
    ("handover", "交接班调度", ("features", "handover_log", "scheduler")),
    ("wet_bulb_collection", "湿球温度定时采集", ("features", "wet_bulb_collection", "scheduler")),
    ("chiller_mode_upload", "制冷模式参数上传", ("features", "chiller_mode_upload", "scheduler")),
    ("day_metric_upload", "12项独立上传", ("features", "day_metric_upload", "scheduler")),
    ("branch_power_upload", "自动上传支路功率", ("features", "branch_power_upload", "scheduler")),
    ("alarm_event_upload", "告警信息上传", ("features", "alarm_export", "scheduler")),
    ("system_screenshot_upload", "系统截图上传", ("features", "system_screenshot_upload", "scheduler")),
    (
        "temperature_humidity_upload",
        "空调温湿度上传",
        ("features", "temperature_humidity_upload", "scheduler"),
    ),
    ("top5_power_report", "TOP5功率文件生成", ("features", "handover_log", "top5_power_report", "scheduler")),
    ("monthly_change_report", "月度变更统计表", ("features", "handover_log", "monthly_change_report", "scheduler")),
    ("monthly_event_report", "月度事件统计表", ("features", "handover_log", "monthly_event_report", "scheduler")),
    ("alarm_rule_export_upload", "告警规则附件上传", ("features", "alarm_rule_export_upload", "scheduler")),
)
_EXTERNAL_SCHEDULER_AUTOSTART_PATHS = {
    key: path for key, _label, path in _EXTERNAL_SCHEDULER_AUTOSTART_ITEMS
}
_EXTERNAL_SCHEDULER_OBJECT_ATTRS = {
    "inspection_data_upload": "inspection_data_upload_scheduler",
    "auto_flow": "scheduler",
    "handover": "handover_scheduler_manager",
    "wet_bulb_collection": "wet_bulb_collection_scheduler",
    "chiller_mode_upload": "chiller_mode_upload_scheduler",
    "day_metric_upload": "day_metric_upload_scheduler",
    "branch_power_upload": "branch_power_upload_scheduler",
    "alarm_event_upload": "alarm_event_upload_scheduler",
    "system_screenshot_upload": "system_screenshot_upload_scheduler",
    "temperature_humidity_upload": "temperature_humidity_upload_scheduler",
    "top5_power_report": "top5_power_report_scheduler",
    "monthly_change_report": "monthly_change_report_scheduler",
    "monthly_event_report": "monthly_event_report_scheduler",
    "alarm_rule_export_upload": "alarm_rule_export_upload_scheduler",
}
_EXTERNAL_SCHEDULER_LEGACY_EXIT_SOURCE_HINTS = (
    "退出快照",
    "退出当前系统",
    "用户退出当前系统",
)
_TOP5_SCHEDULER_DEFAULTS: Dict[str, Any] = {
    "enabled": True,
    "auto_start_in_gui": True,
    "day_of_month": 3,
    "run_time": "09:30:00",
    "check_interval_sec": 30,
    "catch_up_if_missed": False,
    "retry_failed_on_next_tick": True,
    "state_file": "top5_power_report_scheduler_state.json",
}


def _normalize_top5_scheduler_cfg(value: Any) -> Dict[str, Any]:
    raw = value if isinstance(value, dict) else {}
    cfg = {**_TOP5_SCHEDULER_DEFAULTS, **raw}
    try:
        day_of_month = max(1, min(31, int(cfg.get("day_of_month", 3) or 3)))
    except (TypeError, ValueError):
        day_of_month = 3
    run_time = str(cfg.get("run_time", "") or "").strip() or "09:30:00"
    legacy_default = (
        day_of_month == 3
        and run_time == "03:00:00"
        and raw.get("auto_start_in_gui") is False
    )
    if legacy_default:
        run_time = "09:30:00"
        cfg["auto_start_in_gui"] = True
    cfg["enabled"] = bool(cfg.get("enabled", True))
    cfg["auto_start_in_gui"] = bool(cfg.get("auto_start_in_gui", True))
    cfg["day_of_month"] = day_of_month
    cfg["run_time"] = run_time
    cfg["catch_up_if_missed"] = False
    return cfg


_WARNING_RE = re.compile(r"(^|:)\s*(?:\w+)?Warning:", re.IGNORECASE)
_LEADING_LOG_TIMESTAMP_RE = re.compile(r"^\[\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\]\s*")
_ERROR_PATTERNS = (
    "traceback (most recent call last):",
    "exception",
    "[文件流程失败]",
    " error",
    "错误",
    "失败",
)


@dataclass
class AppContainer:
    config: Dict[str, Any]
    runtime_config: Dict[str, Any]
    config_path: Path
    frontend_mode: str
    frontend_root: Path
    frontend_assets_dir: Path
    job_service: JobService
    wifi_service: WifiSwitchService | None = None
    scheduler_orchestrator: ApschedulerOrchestrator | None = None
    scheduler: ApschedulerSchedulerFacade | None = None
    scheduler_callback: Callable[[str], tuple[bool, str]] | None = None
    handover_scheduler_manager: ApschedulerHandoverSchedulerManager | None = None
    handover_scheduler_callback: Callable[[str, str], tuple[bool, str]] | None = None
    wet_bulb_collection_scheduler: ApschedulerSchedulerFacade | None = None
    wet_bulb_collection_scheduler_callback: Callable[[str], tuple[bool, str]] | None = None
    chiller_mode_upload_scheduler: ApschedulerSchedulerFacade | None = None
    chiller_mode_upload_scheduler_callback: Callable[[str], tuple[bool, str]] | None = None
    day_metric_upload_scheduler: ApschedulerSchedulerFacade | None = None
    day_metric_upload_scheduler_callback: Callable[[str], tuple[bool, str]] | None = None
    branch_power_upload_scheduler: ApschedulerSchedulerFacade | None = None
    branch_power_upload_scheduler_callback: Callable[[str], tuple[bool, str]] | None = None
    alarm_event_upload_scheduler: ApschedulerSchedulerFacade | None = None
    alarm_event_upload_scheduler_callback: Callable[[str], tuple[bool, str]] | None = None
    system_screenshot_upload_scheduler: ApschedulerSchedulerFacade | None = None
    system_screenshot_upload_scheduler_callback: Callable[[str], tuple[bool, str]] | None = None
    system_screenshot_demand_poller: SystemScreenshotDemandPoller | None = None
    temperature_humidity_upload_scheduler: ApschedulerSchedulerFacade | None = None
    inspection_data_upload_scheduler: InspectionDataScheduler | None = None
    inspection_retrigger_watchdog: InspectionRetriggerWatchdog | None = None
    inspection_retrigger_shutdown: bool = False
    _inspection_retrigger_lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    _inspection_live_lock: threading.RLock = field(default_factory=threading.RLock, repr=False)
    energy_report_upload_scheduler: ApschedulerSchedulerFacade | None = None
    temperature_humidity_upload_scheduler_callback: Callable[[str], tuple[bool, str]] | None = None
    top5_power_report_scheduler: ApschedulerSchedulerFacade | None = None
    top5_power_report_scheduler_callback: Callable[[str], tuple[bool, str]] | None = None
    alarm_rule_export_upload_scheduler: ApschedulerSchedulerFacade | None = None
    alarm_rule_export_upload_scheduler_callback: Callable[[str], tuple[bool, str]] | None = None
    monthly_change_report_scheduler: ApschedulerSchedulerFacade | None = None
    monthly_change_report_scheduler_callback: Callable[[str], tuple[bool, str]] | None = None
    monthly_event_report_scheduler: ApschedulerSchedulerFacade | None = None
    monthly_event_report_scheduler_callback: Callable[[str], tuple[bool, str]] | None = None
    updater_service: UpdaterService | None = None
    updater_restart_callback: Callable[[Dict[str, Any]], tuple[bool, str]] | None = None
    alert_log_uploader: SystemAlertLogUploadService | None = None
    shared_bridge_service: SharedBridgeRuntimeService | None = None
    app_state_repository: AppStateRepository | None = None
    config_runtime_service: ConfigRuntimeService | None = None
    runtime_status_coordinator: Any | None = None
    system_logs: List[str] = field(default_factory=list)
    system_log_entries: List[Dict[str, Any]] = field(default_factory=list)
    version: str = APP_VERSION
    runtime_services_armed: bool = False
    external_scheduler_autostart_runtime_state: Dict[str, Any] = field(default_factory=dict)
    _system_log_lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    _system_log_next_id: int = 0
    alarm_relay: AlarmRelay = field(default_factory=AlarmRelay, init=False, repr=False)

    def _configured_deployment_snapshot(self) -> Dict[str, Any]:
        common = self.config.get("common", {}) if isinstance(self.config, dict) else {}
        deployment = common.get("deployment", {}) if isinstance(common, dict) else {}
        if not isinstance(deployment, dict):
            deployment = {}
        forced_role_mode = forced_role_mode_from_env()
        role_mode = forced_role_mode or str(deployment.get("role_mode", "") or "").strip().lower()
        if role_mode not in {"internal", "external"}:
            role_mode = ""
        last_started_role_mode = forced_role_mode or str(deployment.get("last_started_role_mode", "") or "").strip().lower()
        if last_started_role_mode not in {"internal", "external"}:
            last_started_role_mode = ""
        node_id = str(deployment.get("node_id", "") or "").strip()
        node_label = role_mode_label(forced_role_mode) if forced_role_mode else str(deployment.get("node_label", "") or "").strip()
        if not node_label and role_mode == "internal":
            node_label = "内网端"
        if not node_label and role_mode == "external":
            node_label = "外网端"
        return {
            "role_mode": role_mode,
            "last_started_role_mode": last_started_role_mode,
            "node_id": node_id,
            "node_label": node_label,
        }

    def _shared_bridge_runtime_deployment_snapshot(self) -> Dict[str, Any]:
        service = self.shared_bridge_service
        if service is None:
            return {}
        try:
            snapshot = service.get_deployment_snapshot()
        except Exception:  # noqa: BLE001
            return {}
        return snapshot if isinstance(snapshot, dict) else {}

    def _shared_bridge_runtime_role_mode(self) -> str:
        snapshot = self._shared_bridge_runtime_deployment_snapshot()
        return normalize_role_mode(snapshot.get("role_mode", "") if isinstance(snapshot, dict) else "")

    def _ensure_shared_bridge_service_matches_configured_role(self) -> None:
        configured_role_mode = normalize_role_mode(self._configured_deployment_snapshot().get("role_mode", ""))
        if configured_role_mode not in {"internal", "external"}:
            return
        if self.shared_bridge_service is None:
            self.shared_bridge_service = self._build_shared_bridge_service()
            return
        runtime_role_mode = self._shared_bridge_runtime_role_mode()
        if runtime_role_mode == configured_role_mode:
            return
        self._stop_shared_bridge_for_rebuild()
        self.shared_bridge_service = self._build_shared_bridge_service()

    def _stop_shared_bridge_for_rebuild(self) -> None:
        if self.shared_bridge_service is None:
            return
        result = self.shared_bridge_service.stop()
        if not isinstance(result, dict) or result.get("running", False):
            raise RuntimeError("旧共享桥接仍在关闭，暂不能重建；请稍后重新加载配置")

    def _ensure_runtime_dependencies_initialized(self) -> None:
        progress_callback = getattr(self, "runtime_activation_progress_callback", None)

        def _report_progress(step: str) -> None:
            if callable(progress_callback):
                try:
                    progress_callback(str(step or "").strip())
                except Exception:  # noqa: BLE001
                    pass

        _report_progress("initializing_wifi_service")
        if not self.wifi_service:
            self.wifi_service = WifiSwitchService(self.runtime_config)
        _report_progress("configuring_job_service")
        if self.app_state_repository is None:
            _report_progress("initializing_app_state_repository")
            self.app_state_repository = AppStateRepository(
                runtime_config=self.runtime_config,
                app_dir=get_app_dir(),
            )
        try:
            self.app_state_repository.ensure_ready()
        except Exception as exc:  # noqa: BLE001
            self.add_system_log(f"[状态库] 初始化失败: {exc}")
        self.ensure_config_runtime_service()
        self.job_service.configure_app_state_repository(self.app_state_repository)
        self.job_service.configure_task_engine(
            runtime_config=self.runtime_config,
            app_dir=get_app_dir(),
            config_snapshot_getter=lambda: self.runtime_config,
            current_ssid_getter=lambda: self.wifi_service.current_ssid() if self.wifi_service else "",
        )
        _report_progress("binding_job_log_sink")
        self.job_service.set_global_log_sink(
            lambda line: self.add_system_log(
                line,
                source="job",
                write_console=False,
            )
        )
        if not self.scheduler:
            _report_progress("building_monthly_scheduler")
            self.scheduler = self._build_scheduler()
        if not self.handover_scheduler_manager:
            _report_progress("building_handover_scheduler_manager")
            self.handover_scheduler_manager = self._build_handover_scheduler_manager()
        if not self.wet_bulb_collection_scheduler:
            _report_progress("building_wet_bulb_scheduler")
            self.wet_bulb_collection_scheduler = self._build_wet_bulb_collection_scheduler()
        if not self.chiller_mode_upload_scheduler:
            _report_progress("building_chiller_mode_upload_scheduler")
            self.chiller_mode_upload_scheduler = self._build_chiller_mode_upload_scheduler()
        if not self.day_metric_upload_scheduler:
            _report_progress("building_day_metric_scheduler")
            self.day_metric_upload_scheduler = self._build_day_metric_upload_scheduler()
        if not self.branch_power_upload_scheduler:
            _report_progress("building_branch_power_scheduler")
            self.branch_power_upload_scheduler = self._build_branch_power_upload_scheduler()
        if not self.alarm_event_upload_scheduler:
            _report_progress("building_alarm_scheduler")
            self.alarm_event_upload_scheduler = self._build_alarm_event_upload_scheduler()
        if not self.system_screenshot_upload_scheduler:
            _report_progress("building_system_screenshot_upload_scheduler")
            self.system_screenshot_upload_scheduler = self._build_system_screenshot_upload_scheduler()
        if not self.system_screenshot_demand_poller:
            _report_progress("building_system_screenshot_demand_poller")
            self.system_screenshot_demand_poller = self._build_system_screenshot_demand_poller()
        if not self.temperature_humidity_upload_scheduler:
            _report_progress("building_temperature_humidity_upload_scheduler")
            self.temperature_humidity_upload_scheduler = self._build_temperature_humidity_upload_scheduler()
        if not self.inspection_data_upload_scheduler:
            _report_progress("building_inspection_data_upload_scheduler")
            self.inspection_data_upload_scheduler = self._build_inspection_data_upload_scheduler()
        if not self.top5_power_report_scheduler:
            _report_progress("building_top5_power_report_scheduler")
            self.top5_power_report_scheduler = self._build_top5_power_report_scheduler()
        if not self.alarm_rule_export_upload_scheduler:
            _report_progress("building_alarm_rule_export_upload_scheduler")
            self.alarm_rule_export_upload_scheduler = self._build_alarm_rule_export_upload_scheduler()
        if not self.monthly_change_report_scheduler:
            _report_progress("building_monthly_change_scheduler")
            self.monthly_change_report_scheduler = self._build_monthly_change_report_scheduler()
        if not self.monthly_event_report_scheduler:
            _report_progress("building_monthly_event_scheduler")
            self.monthly_event_report_scheduler = self._build_monthly_event_report_scheduler()
        if not self.updater_service:
            _report_progress("building_updater_service")
            self.updater_service = self._build_updater_service()
        if not self.shared_bridge_service:
            _report_progress("building_shared_bridge_service")
            self.shared_bridge_service = self._build_shared_bridge_service()
        if not self.alert_log_uploader:
            _report_progress("building_alert_log_uploader")
            paths_cfg = self.runtime_config.get("paths", {}) if isinstance(self.runtime_config, dict) else {}
            runtime_state_root = (
                str(paths_cfg.get("runtime_state_root", "") or "").strip()
                if isinstance(paths_cfg, dict)
                else ""
            )
            self.alert_log_uploader = SystemAlertLogUploadService(
                config_getter=lambda: self.config,
                active_job_id_getter=self.job_service.active_job_id,
                emit_log=lambda text: self.add_system_log(
                    text,
                    source="uploader",
                    suppress_alert_upload=True,
                ),
                runtime_state_root=runtime_state_root,
                mark_uploaded=self.mark_system_log_entries_uploaded,
            )
        if self.scheduler_callback and self.scheduler:
            _report_progress("binding_monthly_scheduler_callback")
            self.scheduler.run_callback = self.scheduler_callback
        if self.handover_scheduler_callback and self.handover_scheduler_manager:
            _report_progress("binding_handover_scheduler_callback")
            self.handover_scheduler_manager.set_run_callback(self.handover_scheduler_callback)
        if self.wet_bulb_collection_scheduler_callback and self.wet_bulb_collection_scheduler:
            _report_progress("binding_wet_bulb_scheduler_callback")
            self.wet_bulb_collection_scheduler.run_callback = self.wet_bulb_collection_scheduler_callback
        if self.chiller_mode_upload_scheduler_callback and self.chiller_mode_upload_scheduler:
            _report_progress("binding_chiller_mode_upload_scheduler_callback")
            self.chiller_mode_upload_scheduler.run_callback = self.chiller_mode_upload_scheduler_callback
        if self.day_metric_upload_scheduler_callback and self.day_metric_upload_scheduler:
            _report_progress("binding_day_metric_scheduler_callback")
            self.day_metric_upload_scheduler.run_callback = self.day_metric_upload_scheduler_callback
        if self.branch_power_upload_scheduler_callback and self.branch_power_upload_scheduler:
            _report_progress("binding_branch_power_scheduler_callback")
            self.branch_power_upload_scheduler.run_callback = self.branch_power_upload_scheduler_callback
        if self.alarm_event_upload_scheduler_callback and self.alarm_event_upload_scheduler:
            _report_progress("binding_alarm_scheduler_callback")
            self.alarm_event_upload_scheduler.run_callback = self.alarm_event_upload_scheduler_callback
        if self.system_screenshot_upload_scheduler_callback and self.system_screenshot_upload_scheduler:
            _report_progress("binding_system_screenshot_upload_scheduler_callback")
            self.system_screenshot_upload_scheduler.run_callback = self.system_screenshot_upload_scheduler_callback
        if self.temperature_humidity_upload_scheduler_callback and self.temperature_humidity_upload_scheduler:
            _report_progress("binding_temperature_humidity_upload_scheduler_callback")
            self.temperature_humidity_upload_scheduler.run_callback = (
                self.temperature_humidity_upload_scheduler_callback
            )
        if self.top5_power_report_scheduler_callback and self.top5_power_report_scheduler:
            _report_progress("binding_top5_power_report_scheduler_callback")
            self.top5_power_report_scheduler.run_callback = self.top5_power_report_scheduler_callback
        if self.alarm_rule_export_upload_scheduler_callback and self.alarm_rule_export_upload_scheduler:
            _report_progress("binding_alarm_rule_export_upload_scheduler_callback")
            self.alarm_rule_export_upload_scheduler.run_callback = self.alarm_rule_export_upload_scheduler_callback
        if self.monthly_change_report_scheduler_callback and self.monthly_change_report_scheduler:
            _report_progress("binding_monthly_change_scheduler_callback")
            self.monthly_change_report_scheduler.run_callback = self.monthly_change_report_scheduler_callback
        if self.monthly_event_report_scheduler_callback and self.monthly_event_report_scheduler:
            _report_progress("binding_monthly_event_scheduler_callback")
            self.monthly_event_report_scheduler.run_callback = self.monthly_event_report_scheduler_callback
        if self.updater_restart_callback and self.updater_service:
            _report_progress("binding_updater_restart_callback")
            self.updater_service.restart_callback = self.updater_restart_callback
        _report_progress("runtime_dependencies_initialized")

    def _console_cfg(self) -> Dict[str, Any]:
        return self.config.get("common", {}).get("console", {}) if isinstance(self.config, dict) else {}

    @staticmethod
    def _classify_log_level(text: str) -> str:
        raw = str(text or "").strip()
        lowered = raw.lower()
        if any(pattern in lowered for pattern in _ERROR_PATTERNS):
            return "error"
        if _WARNING_RE.search(raw) or "deprecationwarning:" in lowered or "userwarning:" in lowered:
            return "warning"
        return "info"

    @staticmethod
    def _normalize_log_source(*, source: str, level: str, text: str) -> str:
        raw_source = str(source or "").strip().lower() or "system"
        lowered = str(text or "").lower()
        if raw_source == "uploader":
            return "uploader"
        if level == "warning" and ("warning:" in lowered or _WARNING_RE.search(str(text or ""))):
            return "python_warning"
        if raw_source in {"system", "job", "python_warning", "uploader"}:
            return raw_source
        return "system"

    def _trim_system_log_buffers(self) -> None:
        max_size = int(self._console_cfg().get("log_buffer_size", 5000))
        max_items = max(100, max_size)
        raw_overflow = len(self.system_logs) - max_items
        if raw_overflow > 0:
            del self.system_logs[:raw_overflow]
        entry_overflow = len(self.system_log_entries) - max_items
        if entry_overflow > 0:
            del self.system_log_entries[:entry_overflow]

    def add_system_log(
        self,
        text: str,
        *,
        source: str = "system",
        write_console: bool = True,
        suppress_alert_upload: bool = False,
    ) -> None:
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        raw_text = _LEADING_LOG_TIMESTAMP_RE.sub("", str(text or "").strip()).strip()
        line = f"[{timestamp}] {raw_text}"
        level = self._classify_log_level(raw_text)
        normalized_source = self._normalize_log_source(source=source, level=level, text=raw_text)
        if write_console:
            print(line)
        entry: Dict[str, Any] = {}
        with self._system_log_lock:
            self._system_log_next_id += 1
            entry = {
                "id": self._system_log_next_id,
                "timestamp": timestamp,
                "level": level,
                "source": normalized_source,
                "line": line,
                "uploaded": False,
            }
            self.system_logs.append(line)
            self.system_log_entries.append(entry)
            self._trim_system_log_buffers()
        if level in {"warning", "error"} and self.alert_log_uploader and not suppress_alert_upload:
            try:
                self.alert_log_uploader.enqueue_entry(entry)
            except Exception:  # noqa: BLE001
                pass
        coordinator = getattr(self, "runtime_status_coordinator", None)
        if coordinator is not None:
            try:
                coordinator.observe_log_line(raw_text)
            except Exception:  # noqa: BLE001
                pass

    def get_system_log_entries(
        self,
        *,
        levels: set[str] | None = None,
        limit: int = 200,
    ) -> List[Dict[str, Any]]:
        normalized_levels = {str(item or "").strip().lower() for item in (levels or set()) if str(item or "").strip()}
        with self._system_log_lock:
            items = list(self.system_log_entries)
        if normalized_levels:
            items = [item for item in items if str(item.get("level", "")).strip().lower() in normalized_levels]
        return [copy.deepcopy(item) for item in items[-max(1, int(limit or 1)) :]]

    def system_log_next_offset(self) -> int:
        with self._system_log_lock:
            return int(self._system_log_next_id)

    def _job_busy_for_feature_prefixes(self, *feature_prefixes: str):
        prefixes = tuple(
            str(item or "").strip()
            for item in feature_prefixes
            if str(item or "").strip()
        )

        def _busy() -> bool:
            return self.job_service.has_active_jobs_for_feature_prefixes(prefixes)

        return _busy

    def mark_system_log_entries_uploaded(self, entry_ids: List[int]) -> None:
        target_ids = {int(item) for item in entry_ids if int(item or 0) > 0}
        if not target_ids:
            return
        with self._system_log_lock:
            for item in self.system_log_entries:
                if int(item.get("id", 0) or 0) in target_ids:
                    item["uploaded"] = True

    def ensure_scheduler_orchestrator(self) -> ApschedulerOrchestrator:
        if self.scheduler_orchestrator is None:
            self.scheduler_orchestrator = ApschedulerOrchestrator(emit_log=self.add_system_log)
        return self.scheduler_orchestrator

    def _runtime_state_root_text(self) -> str:
        paths_cfg = self.runtime_config.get("paths", {}) if isinstance(self.runtime_config, dict) else {}
        if not isinstance(paths_cfg, dict):
            return "runtime_state"
        return str(paths_cfg.get("runtime_state_root", "") or "").strip() or "runtime_state"

    def _build_scheduler(self) -> ApschedulerSchedulerFacade:
        scheduler_cfg = self.runtime_config.get("scheduler", {})
        if not isinstance(scheduler_cfg, dict):
            scheduler_cfg = {}
        scheduler_cfg = dict(scheduler_cfg)
        if str(scheduler_cfg.get("run_time", "") or "").strip() in {"00:10", "00:10:00"}:
            scheduler_cfg["run_time"] = "02:30:00"
        return ApschedulerSchedulerFacade(
            scheduler_key="auto_flow",
            feature="auto_flow",
            scheduler_cfg=scheduler_cfg,
            runtime_state_root=self._runtime_state_root_text(),
            emit_log=self.add_system_log,
            run_callback=self.scheduler_callback or self._scheduler_run_callback,
            is_busy=lambda: False,
            orchestrator=self.ensure_scheduler_orchestrator(),
            schedule_kind="daily",
            source_name="每日用电明细自动流程",
        )

    def _build_handover_scheduler_manager(self) -> ApschedulerHandoverSchedulerManager:
        return ApschedulerHandoverSchedulerManager(
            config=self.runtime_config,
            emit_log=self.add_system_log,
            run_callback=self.handover_scheduler_callback or self._handover_scheduler_run_callback,
            is_busy=lambda: False,
            orchestrator=self.ensure_scheduler_orchestrator(),
        )

    def _build_wet_bulb_collection_scheduler(self) -> ApschedulerSchedulerFacade:
        wet_cfg = self.runtime_config.get("wet_bulb_collection", {})
        if not isinstance(wet_cfg, dict):
            wet_cfg = {}
        scheduler_cfg = wet_cfg.get("scheduler", {})
        if not isinstance(scheduler_cfg, dict):
            scheduler_cfg = {}
        return ApschedulerSchedulerFacade(
            scheduler_key="wet_bulb_collection",
            feature="wet_bulb_collection",
            scheduler_cfg={"minute_offset": 35, **scheduler_cfg},
            runtime_state_root=self._runtime_state_root_text(),
            emit_log=self.add_system_log,
            run_callback=self.wet_bulb_collection_scheduler_callback or self._wet_bulb_collection_scheduler_run_callback,
            is_busy=lambda: False,
            orchestrator=self.ensure_scheduler_orchestrator(),
            schedule_kind="interval",
            source_name="湿球温度定时采集",
        )

    def _build_chiller_mode_upload_scheduler(self) -> ApschedulerSchedulerFacade:
        chiller_cfg = self.runtime_config.get("chiller_mode_upload", {})
        if not isinstance(chiller_cfg, dict):
            chiller_cfg = {}
        scheduler_cfg = chiller_cfg.get("scheduler", {})
        if not isinstance(scheduler_cfg, dict):
            scheduler_cfg = {}
        scheduler_cfg = dict(scheduler_cfg)
        scheduler_cfg["retry_failed_on_next_tick"] = False
        return ApschedulerSchedulerFacade(
            scheduler_key="chiller_mode_upload",
            feature="chiller_mode_upload",
            scheduler_cfg=scheduler_cfg,
            runtime_state_root=self._runtime_state_root_text(),
            emit_log=self.add_system_log,
            run_callback=self.chiller_mode_upload_scheduler_callback or self._chiller_mode_upload_scheduler_run_callback,
            is_busy=self._job_busy_for_feature_prefixes("chiller_mode_upload"),
            orchestrator=self.ensure_scheduler_orchestrator(),
            schedule_kind="interval",
            source_name="制冷模式参数上传",
        )

    def _build_day_metric_upload_scheduler(self) -> ApschedulerSchedulerFacade:
        day_metric_cfg = self.runtime_config.get("day_metric_upload", {})
        if not isinstance(day_metric_cfg, dict):
            day_metric_cfg = {}
        scheduler_cfg = day_metric_cfg.get("scheduler", {})
        if not isinstance(scheduler_cfg, dict):
            scheduler_cfg = {}
        return ApschedulerSchedulerFacade(
            scheduler_key="day_metric_upload",
            feature="day_metric_upload",
            scheduler_cfg=scheduler_cfg,
            runtime_state_root=self._runtime_state_root_text(),
            emit_log=self.add_system_log,
            run_callback=self.day_metric_upload_scheduler_callback or self._day_metric_upload_scheduler_run_callback,
            is_busy=self._day_metric_upload_scheduler_busy,
            orchestrator=self.ensure_scheduler_orchestrator(),
            schedule_kind="interval",
            source_name="12项独立上传",
        )

    def _day_metric_upload_scheduler_busy(self) -> bool:
        jobs = self.job_service.list_jobs(
            limit=1000, statuses=("queued", "running", "waiting_resource"), include_results=False,
        )
        for job in jobs:
            if not str(job.get("feature") or "").startswith("day_metric"):
                continue
            if (
                job.get("status") == "waiting_resource"
                and job.get("wait_reason") == "waiting:shared_bridge"
                and is_scheduled_day_metric_single(job)
            ):
                continue
            return True
        return False

    def _build_branch_power_upload_scheduler(self) -> ApschedulerSchedulerFacade:
        features = self.config.get("features", {}) if isinstance(self.config, dict) else {}
        branch_cfg = features.get("branch_power_upload", {}) if isinstance(features, dict) else {}
        if not isinstance(branch_cfg, dict):
            branch_cfg = {}
        scheduler_cfg = branch_cfg.get("scheduler", {})
        if not isinstance(scheduler_cfg, dict):
            scheduler_cfg = {}
        scheduler_cfg = dict(scheduler_cfg)
        scheduler_cfg["interval_minutes"] = 1440
        scheduler_cfg["retry_failed_on_next_tick"] = False
        if "minute_offset" not in scheduler_cfg and "start_minute" not in scheduler_cfg and "run_minute" not in scheduler_cfg:
            scheduler_cfg["minute_offset"] = 240
        try:
            raw_minute = int(scheduler_cfg.get("minute_offset", scheduler_cfg.get("start_minute", scheduler_cfg.get("run_minute", 240))) or 0)
        except Exception:  # noqa: BLE001
            raw_minute = 240
        if raw_minute == 30:
            raw_minute = 240
        scheduler_cfg["minute_offset"] = min(1439, max(0, raw_minute))
        return ApschedulerSchedulerFacade(
            scheduler_key="branch_power_upload",
            feature="branch_power_upload",
            scheduler_cfg=scheduler_cfg,
            runtime_state_root=self._runtime_state_root_text(),
            emit_log=self.add_system_log,
            run_callback=self.branch_power_upload_scheduler_callback or self._branch_power_upload_scheduler_run_callback,
            is_busy=self._job_busy_for_feature_prefixes("branch_power"),
            orchestrator=self.ensure_scheduler_orchestrator(),
            schedule_kind="interval",
            source_name="自动上传支路功率",
        )

    def _build_alarm_event_upload_scheduler(self) -> ApschedulerSchedulerFacade:
        alarm_cfg = self.runtime_config.get("alarm_export", {})
        if not isinstance(alarm_cfg, dict):
            alarm_cfg = {}
        scheduler_cfg = alarm_cfg.get("scheduler", {})
        if not isinstance(scheduler_cfg, dict):
            scheduler_cfg = {}
        return ApschedulerSchedulerFacade(
            scheduler_key="alarm_event_upload",
            feature="alarm_event_upload",
            scheduler_cfg=scheduler_cfg,
            runtime_state_root=self._runtime_state_root_text(),
            emit_log=self.add_system_log,
            run_callback=self.alarm_event_upload_scheduler_callback or self._alarm_event_upload_scheduler_run_callback,
            is_busy=self._job_busy_for_feature_prefixes("alarm_event_upload"),
            orchestrator=self.ensure_scheduler_orchestrator(),
            schedule_kind="daily",
            source_name="告警信息上传",
        )

    def _build_system_screenshot_upload_scheduler(self) -> ApschedulerSchedulerFacade:
        screenshot_cfg = self.runtime_config.get("system_screenshot_upload", {})
        if not isinstance(screenshot_cfg, dict):
            screenshot_cfg = {}
        scheduler_cfg = screenshot_cfg.get("scheduler", {})
        if not isinstance(scheduler_cfg, dict):
            scheduler_cfg = {}
        return ApschedulerSchedulerFacade(
            scheduler_key="system_screenshot_upload",
            feature="system_screenshot_upload",
            scheduler_cfg=scheduler_cfg,
            runtime_state_root=self._runtime_state_root_text(),
            emit_log=self.add_system_log,
            run_callback=self.system_screenshot_upload_scheduler_callback
            or self._system_screenshot_upload_scheduler_run_callback,
            is_busy=self._job_busy_for_feature_prefixes("system_screenshot_upload"),
            orchestrator=self.ensure_scheduler_orchestrator(),
            schedule_kind="daily",
            source_name="系统截图上传",
        )

    def _build_system_screenshot_demand_poller(self) -> SystemScreenshotDemandPoller:
        return SystemScreenshotDemandPoller(
            runtime_config_getter=lambda: self.runtime_config,
            job_service=self.job_service,
            emit_log=self.add_system_log,
            role_mode_getter=lambda: str(self._configured_deployment_snapshot().get("role_mode", "") or ""),
        )

    def _build_inspection_data_upload_scheduler(self) -> InspectionDataScheduler:
        return InspectionDataScheduler(
            scheduler_key="inspection_data_upload", feature="inspection_data_upload",
            scheduler_cfg={**self.runtime_config.get("inspection_data_upload", {}).get("scheduler", {}),
                           **({"enabled": False} if linked_mode(self.runtime_config) else {})},
            runtime_state_root=self._runtime_state_root_text(), emit_log=self.add_system_log,
            run_callback=self._submit_inspection_data_upload,
            lookup_job=self._lookup_inspection_data_job,
            find_slot_job=self._find_inspection_data_slot_job,
            # A scheduled batch can queue behind scoped retries without being overtaken by later retries.
            is_busy=lambda: bool(self.job_service.find_active_job_by_dedupe_key("inspection_data_upload")),
            orchestrator=self.ensure_scheduler_orchestrator(), schedule_kind="daily",
            source_name="巡检数据处理",
        )

    def _submit_inspection_data_upload(self, slot: str):
        if linked_mode(self.runtime_config):
            raise ValueError("巡检联动已启用，固定时点上传已停用")
        from app.config.inspection_data_config import inspection_hour_bucket

        if slot[:10] != datetime.now().strftime("%Y-%m-%d"):
            raise ValueError("巡检快照不补传历史调度日期")
        bucket = inspection_hour_bucket(datetime.fromisoformat(slot))
        if bucket != inspection_hour_bucket(datetime.now()):
            raise ValueError("巡检调度时段已结束，不派发旧时段")
        if self._configured_deployment_snapshot().get("role_mode") != "external":
            raise ValueError("巡检数据处理仅允许在外网端执行")
        if not self.runtime_config.get("inspection_data_upload", {}).get("enabled", True):
            raise ValueError("巡检数据处理模块已关闭")
        job = self.job_service.start_worker_job(
            name=f"巡检数据处理 {slot}", worker_handler="inspection_data_upload",
            worker_payload={
                "source_date": slot[:10], "dry_run": False,
                "source_bucket_key": bucket,
            },
            resource_keys=["inspection_data_upload:D", "inspection_data_upload:E"], priority="scheduler",
            feature="inspection_data_upload", dedupe_key="inspection_data_upload",
            submitted_by="scheduler",
        )
        return self.job_service.get_job_state(job.job_id) or job

    def trigger_inspection_data_upload_now(self, source: str = "测点配置变更", *, building: str) -> Dict[str, Any]:
        """持久登记本楼的测点变更，并按本楼的任务资源派发补传。"""
        if building not in ("D楼", "E楼"):
            raise ValueError("巡检补传必须指定D楼或E楼")
        if self._configured_deployment_snapshot().get("role_mode") != "external":
            return {"ok": False, "skipped": "巡检数据处理仅允许在外网端执行"}
        if not self.runtime_config.get("inspection_data_upload", {}).get("enabled", True):
            return {"ok": False, "skipped": "巡检数据处理模块已关闭"}
        from app.modules.inspection_data.service.point_settings import request_inspection_upload_retrigger

        request_inspection_upload_retrigger(self.runtime_config, reason=source, building=building)
        return {**self._dispatch_inspection_retrigger(building), "building": building}

    def _submit_inspection_retrigger(self, *, building: str):
        from app.config.inspection_data_config import inspection_hour_bucket

        now = datetime.now()
        job = self.job_service.start_worker_job(
            name=f"{building}巡检数据处理补派 {now:%Y-%m-%d %H:%M:%S}", worker_handler="inspection_data_upload",
            worker_payload={
                "source_date": now.strftime("%Y-%m-%d"), "dry_run": False,
                "source_bucket_key": inspection_hour_bucket(now), "retrigger": True,
                "building": building,
            },
            resource_keys=[f"inspection_data_upload:{building[0]}"], priority="scheduler",
            feature="inspection_data_upload",
            dedupe_key=f"inspection_data_upload:retrigger:{building[0]}",
            submitted_by="config-save",
        )
        return self.job_service.get_job_state(job.job_id) or job

    def dispatch_inspection_live_requests(self):
        from app.modules.inspection_data.service.live_requests import dispatch_live_requests

        if self.inspection_retrigger_shutdown:
            return
        with self._inspection_live_lock:
            dispatch_live_requests(self)

    def dispatch_pending_inspection_retrigger(self) -> Dict[str, Any]:
        scoped = [self._dispatch_inspection_retrigger(building) for building in ("D楼", "E楼")]
        return {"ok": any(result.get("ok") for result in scoped)}

    def _dispatch_inspection_retrigger(self, building: str) -> Dict[str, Any]:
        """巡检未消费的补派标记：队列空闲时提交排队补派接班。

        覆盖“补派任务运行中再保存、任务内接续达到上限退出”等并发窗口：
        标记持久留在磁盘，本方法保证它最终一定有可执行的后续任务接手，
        且不会与在跑/在等的同类任务叠加（串行与去重语义保留）。
        """
        if self._configured_deployment_snapshot().get("role_mode") != "external":
            return {"ok": False, "skipped": "巡检数据处理仅允许在外网端执行"}
        if not self.runtime_config.get("inspection_data_upload", {}).get("enabled", True):
            return {"ok": False, "skipped": "巡检数据处理模块已关闭"}
        watchdog = self.inspection_retrigger_watchdog
        if watchdog is not None and watchdog.is_stopped():
            return {"ok": False, "skipped": "补传巡检已停止（关闭中），不再派发"}
        from app.modules.inspection_data.service.point_settings import (
            point_config_retry_pending,
            read_inspection_upload_retrigger,
            read_inspection_retrigger_dispatch_state,
            record_inspection_retrigger_dispatch,
        )

        marker = read_inspection_upload_retrigger(self.runtime_config, building=building)
        if not marker:
            return {"ok": False, "skipped": "无待补派标记"}
        if point_config_retry_pending(self.runtime_config, building):
            return {"ok": False, "skipped": "飞书测点配置核验退避中，待补传标记保留"}
        dedupe_key = f"inspection_data_upload:retrigger:{building[0]}"
        if self.job_service.find_active_job_by_dedupe_key(dedupe_key):
            return {"ok": False, "skipped": "已有排队补派等待"}
        # Jobs persisted before per-building resources used a single shared key.
        for legacy_key in ("inspection_data_upload", "inspection_data_upload:retrigger"):
            active = self.job_service.find_active_job_by_dedupe_key(legacy_key) or {}
            if "inspection_data_upload:global" in (active.get("resource_keys") or ()):
                return {"ok": False, "skipped": "旧版全楼上传尚未结束，待补传标记保留"}
        feature_cfg = self.runtime_config.get("inspection_data_upload", {})
        try:
            min_gap = float(feature_cfg.get("retrigger_min_interval_sec", 60))
        except (TypeError, ValueError):
            min_gap = 60.0
        dispatch = read_inspection_retrigger_dispatch_state(self.runtime_config, building=building)
        last_dispatch = dispatch.get("last_dispatch_at")
        force_id = marker.get("force_id")
        new_confirmation = force_id and force_id != dispatch.get("force_id")
        if (not new_confirmation and isinstance(last_dispatch, (int, float))
                and datetime.now().timestamp() - last_dispatch < min_gap):
            return {"ok": False, "skipped": "补派重试冷却中，稍后再检查"}
        try:
            job = self._submit_inspection_retrigger(building=building)
        except Exception as exc:
            self.add_system_log(f"[巡检数据处理] 巡检补派提交失败：{exc}")
            return {"ok": False, "error": str(exc)}
        record_inspection_retrigger_dispatch(self.runtime_config, force_id=force_id, building=building)
        self.add_system_log(f"[巡检数据处理] {building}待补传任务已提交")
        return {"ok": True, "job_id": job.job_id}

    def _build_inspection_retrigger_watchdog(self) -> InspectionRetriggerWatchdog:
        from itertools import cycle
        from time import monotonic

        from app.modules.inspection_data.service.point_config_bitable import POINT_CONFIG_TABLES
        from app.modules.inspection_data.service.point_settings import refresh_cloud_point_settings

        interval = self.runtime_config.get("inspection_data_upload", {}).get(
            "retrigger_watchdog_interval_sec", 10)
        try:
            interval = float(interval)
        except (TypeError, ValueError):
            interval = 10.0
        next_check = 0.0
        buildings = cycle(POINT_CONFIG_TABLES)
        previous_errors = {}

        def poll_and_dispatch():
            nonlocal next_check
            if linked_mode(self.runtime_config):
                try:
                    self.dispatch_inspection_live_requests()
                except Exception:
                    self.add_system_log("[巡检数据处理] 按需请求等待恢复，不影响测点配置补传")
            now = monotonic()
            if (now >= next_check
                    and self._configured_deployment_snapshot().get("role_mode") == "external"
                    and self.runtime_config.get("inspection_data_upload", {}).get("enabled", True)):
                building = next(buildings)
                try:
                    _, _, errors = refresh_cloud_point_settings(self.runtime_config, buildings=(building,), use_cache=True)
                    error = errors.get(building)
                except Exception as exc:
                    error = str(exc)
                if error and previous_errors.get(building) != error:
                    self.add_system_log(f"[巡检数据处理] {building}飞书测点配置待核验：{error}")
                previous_errors[building] = error
                next_check = monotonic() + 15
            return self.dispatch_pending_inspection_retrigger()

        return InspectionRetriggerWatchdog(
            dispatch=poll_and_dispatch,
            interval_sec=interval,
            emit_log=self.add_system_log,
        )

    def start_inspection_retrigger_watchdog(self, source: str = "手动") -> Dict[str, Any]:
        with self._inspection_retrigger_lock:
            if self.inspection_retrigger_shutdown:
                return {"ok": False, "running": False, "reason": "shutdown_started"}
            if not self.inspection_retrigger_watchdog:
                self.inspection_retrigger_watchdog = self._build_inspection_retrigger_watchdog()
            result = self.inspection_retrigger_watchdog.start()
        self.add_system_log(
            f"[巡检数据处理] {source}补传巡检: running={bool(result.get('running'))}, "
            f"reason={result.get('reason', '-')}")
        return result

    def stop_inspection_retrigger_watchdog(
        self, source: str = "手动", timeout: float | None = None, *, closing: bool = False,
    ) -> Dict[str, Any]:
        with self._inspection_retrigger_lock:
            if closing:
                self.inspection_retrigger_shutdown = True
            if self.inspection_retrigger_watchdog:
                result = self.inspection_retrigger_watchdog.stop(timeout=timeout)
            else:
                result = {"ok": True, "running": False, "reason": "not_initialized"}
        self.add_system_log(
            f"[巡检数据处理] {source}补传巡检停止: running={bool(result.get('running'))}")
        return result

    def _lookup_inspection_data_job(self, job_id: str):
        job = self.job_service.get_job_state(job_id)
        if job is not None:
            return job
        try:
            return self.job_service.get_job(job_id)
        except KeyError:
            return None

    def _find_inspection_data_slot_job(self, slot: str, attempt_at: str):
        # shortcut: bounded recovery scan; add an indexed slot lookup for higher task volume.
        jobs = self.job_service.list_jobs(limit=1000)
        for job in jobs:
            if (job.get("feature") == "inspection_data_upload"
                    and job.get("name") == f"巡检数据处理 {slot}"
                    and str(job.get("created_at", "")) >= attempt_at):
                return self._lookup_inspection_data_job(job["job_id"])
        if len(jobs) >= 1000:
            raise RuntimeError("巡检派发恢复超出任务历史窗口，请人工核查后重试")
        return None

    def start_inspection_data_upload_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if linked_mode(self.runtime_config):
            raise ValueError("巡检联动已启用，固定时点上传已停用")
        if self._configured_deployment_snapshot().get("role_mode") != "external":
            raise ValueError("巡检数据处理调度仅允许在外网端启动")
        if not self.runtime_config.get("inspection_data_upload", {}).get("enabled", True):
            raise ValueError("巡检数据处理模块已关闭")
        if not self.inspection_data_upload_scheduler:
            self.inspection_data_upload_scheduler = self._build_inspection_data_upload_scheduler()
        result = self.inspection_data_upload_scheduler.start()
        self.add_system_log(f"[巡检数据处理调度] {source}启动: {result['reason']}")
        return result

    def stop_inspection_data_upload_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        result = self.inspection_data_upload_scheduler.stop() if self.inspection_data_upload_scheduler else {
            "stopped": False, "running": False, "reason": "not_initialized",
        }
        self.add_system_log(f"[巡检数据处理调度] {source}停止")
        return result

    def rebuild_inspection_data_upload_scheduler(self, source: str = "配置热重载") -> Dict[str, Any]:
        feature_cfg = self.runtime_config.get("inspection_data_upload", {})
        cfg = normalize_inspection_scheduler({**feature_cfg.get("scheduler", {}),
                                             **({"enabled": False} if linked_mode(self.runtime_config) else {})})
        scheduler = self.inspection_data_upload_scheduler
        was_running = bool(scheduler and scheduler.is_running())
        if scheduler:
            scheduler.reconfigure(cfg)
        else:
            self.inspection_data_upload_scheduler = self._build_inspection_data_upload_scheduler()
        action = {"started": False, "running": False, "reason": "disabled"}
        if (self._configured_deployment_snapshot().get("role_mode") == "external"
                and feature_cfg.get("enabled", True) and cfg["enabled"] and cfg["run_times"]
                and (was_running or (self.runtime_services_armed and cfg["auto_start_in_gui"]))):
            action = self.start_inspection_data_upload_scheduler(source=source)
        return {"reloaded": True, "was_running": was_running, "action": action}

    def inspection_data_upload_scheduler_status(self) -> Dict[str, Any]:
        scheduler = self.inspection_data_upload_scheduler
        cfg = normalize_inspection_scheduler({**self.runtime_config.get("inspection_data_upload", {}).get("scheduler", {}),
                                             **({"enabled": False} if linked_mode(self.runtime_config) else {})})
        payload = scheduler.get_runtime_snapshot() if scheduler else {
            "enabled": cfg["enabled"], "running": False, "status": "未初始化",
            "run_times": cfg["run_times"], "next_run_time": "", "last_trigger_at": "",
            "last_trigger_result": "",
        }
        payload.update(self.external_scheduler_runtime_memory_fields("inspection_data_upload"))
        payload.update(executor_bound=callable(self._submit_inspection_data_upload),
                       callback_name="_submit_inspection_data_upload")
        return self._record_scheduler_runtime_snapshot("inspection_data_upload", "inspection_data_upload", payload)

    def _submit_energy_report_upload(self, source: str) -> tuple[bool, str]:
        from app.modules.feishu.service.feishu_auth_resolver import require_feishu_auth_settings
        from app.modules.report_pipeline.service.energy_report_upload_service import (
            FEATURE, SOURCE_WAIT_REASON, EnergyReportSourcePending, EnergyReportUploadService,
            defer_source_retry, energy_report_check_open, pending_periods, source_manifest, source_retry_due,
        )

        if self._configured_deployment_snapshot().get("role_mode") != "external":
            return False, "skip:disabled"
        if self.runtime_config.get("energy_report_upload", {}).get("enabled", True) is not True:
            return False, "skip:disabled"
        now = datetime.now()
        if not energy_report_check_open(now):
            return False, "skip:before_energy_report_check"
        periods = pending_periods(self.runtime_config, now)
        if not periods:
            return False, "skip:already_not_due_or_completed"
        try:
            require_feishu_auth_settings(self.runtime_config)
        except ValueError:
            self.add_system_log("[月度能耗报表上传] 等待配置中心填写飞书鉴权")
            return False, "skip:disabled"
        service = EnergyReportUploadService(self.runtime_config)
        active = {period: self.job_service.find_active_job_by_dedupe_key(f"{FEATURE}:{period}") for period in periods}
        if any(job and job.get("wait_reason") != SOURCE_WAIT_REASON for job in active.values()):
            return False, "skip:busy"

        def source_log(text: str) -> None:
            self.add_system_log(text, suppress_alert_upload=True)

        for period in periods:
            if not source_retry_due(self.runtime_config, period, datetime.now()):
                continue
            dedupe_key = f"{FEATURE}:{period}"
            waiting_job = active[period]
            try:
                paths = service.source_paths(period, request_missing=True, log=source_log)
            except EnergyReportSourcePending as exc:
                retry = defer_source_retry(self.runtime_config, period, str(exc), now=datetime.now())
                if not waiting_job:
                    waiting_job = self.job_service.create_waiting_worker_job(
                        name=f"月度能耗报表上传 {period}", worker_handler=FEATURE,
                        worker_payload={"period": period}, resource_keys=["network:external", FEATURE],
                        priority="scheduler", feature=FEATURE, dedupe_key=dedupe_key, submitted_by="scheduler",
                        wait_reason=SOURCE_WAIT_REASON, summary=retry["summary"],
                    ).to_dict()
                source_log(f"[月度能耗报表上传] {period} {retry['summary']}：{exc}")
                if retry["alert"]:
                    self.job_service.fail_waiting_job(
                        waiting_job["job_id"], error_text=f"{period} 内网源文件持续未就绪：{exc}；已保留月份，后续自动重试",
                    )
                continue
            except (OSError, RuntimeError, ValueError) as exc:
                self.add_system_log(f"[月度能耗报表上传] 等待内网源文件 {period}: {exc}")
                continue
            payload = {"period": period, "source_manifest": source_manifest(paths)}
            if waiting_job:
                job = self.job_service.resume_waiting_worker_job(waiting_job["job_id"], worker_payload=payload)
                return True, job.job_id
            job = self.job_service.start_worker_job(
                name=f"月度能耗报表上传 {period}", worker_handler=FEATURE,
                worker_payload=payload, resource_keys=["network:external", FEATURE], priority="scheduler",
                feature=FEATURE, dedupe_key=dedupe_key, submitted_by="scheduler",
            )
            return True, job.job_id
        return False, "skip:source_not_ready"

    def start_energy_report_upload_scheduler(self) -> None:
        if self.energy_report_upload_scheduler is None:
            self.energy_report_upload_scheduler = ApschedulerSchedulerFacade(
                scheduler_key="energy_report_upload", feature="energy_report_upload",
                scheduler_cfg={"enabled": True, "interval_minutes": 5},
                runtime_state_root=self._runtime_state_root_text(), emit_log=self.add_system_log,
                run_callback=self._submit_energy_report_upload,
                # Let the callback retry jobs that are still waiting for source files.
                is_busy=lambda: self.job_service.has_active_jobs_for_feature_prefixes(
                    ("energy_report_upload",), include_waiting=False,
                ),
                orchestrator=self.ensure_scheduler_orchestrator(), schedule_kind="interval",
                source_name="月度能耗报表上传",
            )
        self.energy_report_upload_scheduler.start()

    def stop_energy_report_upload_scheduler(self, source: str = "关闭自动") -> Dict[str, Any]:
        if self.energy_report_upload_scheduler:
            return self.energy_report_upload_scheduler.stop()
        return {"stopped": False, "reason": "not_initialized"}

    def _build_temperature_humidity_upload_scheduler(self) -> ApschedulerSchedulerFacade:
        upload_cfg = self.runtime_config.get("temperature_humidity_upload", {})
        if not isinstance(upload_cfg, dict):
            upload_cfg = {}
        scheduler_cfg = upload_cfg.get("scheduler", {})
        if not isinstance(scheduler_cfg, dict):
            scheduler_cfg = {}
        return ApschedulerSchedulerFacade(
            scheduler_key="temperature_humidity_upload",
            feature="temperature_humidity_upload",
            scheduler_cfg=scheduler_cfg,
            runtime_state_root=self._runtime_state_root_text(),
            emit_log=self.add_system_log,
            run_callback=self.temperature_humidity_upload_scheduler_callback
            or self._temperature_humidity_upload_scheduler_run_callback,
            is_busy=self._job_busy_for_feature_prefixes("temperature_humidity_upload"),
            orchestrator=self.ensure_scheduler_orchestrator(),
            schedule_kind="daily",
            source_name="空调温湿度上传",
        )

    def _build_top5_power_report_scheduler(self) -> ApschedulerSchedulerFacade:
        handover_cfg = self.runtime_config.get("handover_log", {})
        if not isinstance(handover_cfg, dict):
            handover_cfg = {}
        top5_cfg = handover_cfg.get("top5_power_report", {})
        if not isinstance(top5_cfg, dict):
            top5_cfg = {}
        scheduler_cfg = _normalize_top5_scheduler_cfg(top5_cfg.get("scheduler", {}))
        return ApschedulerSchedulerFacade(
            scheduler_key="top5_power_report",
            feature="top5_power_report",
            scheduler_cfg=scheduler_cfg,
            runtime_state_root=self._runtime_state_root_text(),
            emit_log=self.add_system_log,
            run_callback=self.top5_power_report_scheduler_callback or self._top5_power_report_scheduler_run_callback,
            # Each report has its own job resource lock; TOP5 must not block its companion report.
            is_busy=lambda: False,
            orchestrator=self.ensure_scheduler_orchestrator(),
            schedule_kind="monthly",
            source_name="TOP5功率文件生成",
        )

    def _build_alarm_rule_export_upload_scheduler(self) -> ApschedulerSchedulerFacade:
        upload_cfg = self.runtime_config.get("alarm_rule_export_upload", {})
        if not isinstance(upload_cfg, dict):
            upload_cfg = {}
        scheduler_cfg = upload_cfg.get("scheduler", {})
        if not isinstance(scheduler_cfg, dict):
            scheduler_cfg = {}
        return ApschedulerSchedulerFacade(
            scheduler_key="alarm_rule_export_upload",
            feature="alarm_rule_export_upload",
            scheduler_cfg=scheduler_cfg,
            runtime_state_root=self._runtime_state_root_text(),
            emit_log=self.add_system_log,
            run_callback=self.alarm_rule_export_upload_scheduler_callback
            or self._alarm_rule_export_upload_scheduler_run_callback,
            is_busy=self._job_busy_for_feature_prefixes("alarm_rule_export_upload"),
            orchestrator=self.ensure_scheduler_orchestrator(),
            schedule_kind="monthly",
            source_name="告警规则附件上传",
        )

    def _build_monthly_change_report_scheduler(self) -> ApschedulerSchedulerFacade:
        handover_cfg = self.runtime_config.get("handover_log", {})
        if not isinstance(handover_cfg, dict):
            handover_cfg = {}
        monthly_cfg = handover_cfg.get("monthly_change_report", {})
        if not isinstance(monthly_cfg, dict):
            monthly_cfg = {}
        scheduler_cfg = monthly_cfg.get("scheduler", {})
        if not isinstance(scheduler_cfg, dict):
            scheduler_cfg = {}
        return ApschedulerSchedulerFacade(
            scheduler_key="monthly_change_report",
            feature="monthly_change_report",
            scheduler_cfg=scheduler_cfg,
            runtime_state_root=self._runtime_state_root_text(),
            emit_log=self.add_system_log,
            run_callback=self.monthly_change_report_scheduler_callback or self._monthly_change_report_scheduler_run_callback,
            is_busy=self._job_busy_for_feature_prefixes("monthly_change_report"),
            orchestrator=self.ensure_scheduler_orchestrator(),
            schedule_kind="monthly",
            source_name="月度变更统计表处理",
        )

    def _build_monthly_event_report_scheduler(self) -> ApschedulerSchedulerFacade:
        handover_cfg = self.runtime_config.get("handover_log", {})
        if not isinstance(handover_cfg, dict):
            handover_cfg = {}
        monthly_cfg = handover_cfg.get("monthly_event_report", {})
        if not isinstance(monthly_cfg, dict):
            monthly_cfg = {}
        scheduler_cfg = monthly_cfg.get("scheduler", {})
        if not isinstance(scheduler_cfg, dict):
            scheduler_cfg = {}
        return ApschedulerSchedulerFacade(
            scheduler_key="monthly_event_report",
            feature="monthly_event_report",
            scheduler_cfg=scheduler_cfg,
            runtime_state_root=self._runtime_state_root_text(),
            emit_log=self.add_system_log,
            run_callback=self.monthly_event_report_scheduler_callback or self._monthly_event_report_scheduler_run_callback,
            is_busy=self._job_busy_for_feature_prefixes("monthly_event_report"),
            orchestrator=self.ensure_scheduler_orchestrator(),
            schedule_kind="monthly",
            source_name="月度事件统计表处理",
        )

    def _build_updater_service(self) -> UpdaterService:
        return UpdaterService(
            config=self.runtime_config,
            emit_log=self.add_system_log,
            restart_callback=self.updater_restart_callback,
            is_busy=self.job_service.has_running_jobs,
        )

    def _build_shared_bridge_service(self) -> SharedBridgeRuntimeService:
        return SharedBridgeRuntimeService(
            runtime_config=self.runtime_config,
            app_version=self.version,
            job_service=self.job_service,
            emit_log=self.add_system_log,
            app_state_repository=self.app_state_repository,
            request_runtime_status_refresh=lambda reason: (
                getattr(self, "runtime_status_coordinator", None).request_refresh(reason=str(reason or "").strip() or "shared_bridge_runtime")
                if getattr(self, "runtime_status_coordinator", None) is not None
                and callable(getattr(getattr(self, "runtime_status_coordinator", None), "request_refresh", None))
                else None
            ),
        )

    def _scheduler_run_callback(self, source: str) -> tuple[bool, str]:
        return False, "调度回调尚未绑定执行器"

    def _handover_scheduler_run_callback(self, slot: str, source: str) -> tuple[bool, str]:
        return False, f"交接班调度回调尚未绑定执行器(slot={slot}, source={source})"

    def _wet_bulb_collection_scheduler_run_callback(self, source: str) -> tuple[bool, str]:
        return False, f"湿球温度定时采集调度回调尚未绑定执行器(source={source})"

    def _chiller_mode_upload_scheduler_run_callback(self, source: str) -> tuple[bool, str]:
        return False, f"制冷模式参数上传调度回调尚未绑定执行器(source={source})"

    def _day_metric_upload_scheduler_run_callback(self, source: str) -> tuple[bool, str]:
        return False, f"12项独立上传调度回调尚未绑定执行器(source={source})"

    def _branch_power_upload_scheduler_run_callback(self, source: str) -> tuple[bool, str]:
        return False, f"自动上传支路功率调度回调尚未绑定执行器(source={source})"

    def _alarm_event_upload_scheduler_run_callback(self, source: str) -> tuple[bool, str]:
        return False, f"告警信息上传调度回调尚未绑定执行器(source={source})"

    def _system_screenshot_upload_scheduler_run_callback(self, source: str) -> tuple[bool, str]:
        return False, f"系统截图上传调度回调尚未绑定执行器(source={source})"

    def _temperature_humidity_upload_scheduler_run_callback(self, source: str) -> tuple[bool, str]:
        return False, f"空调温湿度上传调度回调尚未绑定执行器(source={source})"

    def _top5_power_report_scheduler_run_callback(self, source: str) -> tuple[bool, str]:
        return False, f"TOP5功率文件生成调度回调尚未绑定执行器(source={source})"

    def _alarm_rule_export_upload_scheduler_run_callback(self, source: str) -> tuple[bool, str]:
        return False, f"告警规则附件上传调度回调尚未绑定执行器(source={source})"

    def _monthly_change_report_scheduler_run_callback(self, source: str) -> tuple[bool, str]:
        return False, f"月度变更统计表调度回调尚未绑定执行器(source={source})"

    def _monthly_event_report_scheduler_run_callback(self, source: str) -> tuple[bool, str]:
        return False, f"月度事件统计表调度回调尚未绑定执行器(source={source})"

    def _is_placeholder_callback(self, callback: Any, placeholder: Any | None = None) -> bool:
        if callback is None:
            return True
        placeholder = placeholder or self._scheduler_run_callback
        cb_func = getattr(callback, "__func__", None)
        cb_self = getattr(callback, "__self__", None)
        ph_func = getattr(placeholder, "__func__", None)
        ph_self = getattr(placeholder, "__self__", None)
        if cb_func is not None and ph_func is not None:
            return cb_func is ph_func and cb_self is ph_self
        return callback is placeholder

    def is_scheduler_executor_bound(self) -> bool:
        callback = None
        if self.scheduler:
            callback = getattr(self.scheduler, "run_callback", None)
        if callback is None:
            callback = self.scheduler_callback
        return not self._is_placeholder_callback(callback)

    def scheduler_executor_name(self) -> str:
        callback = None
        if self.scheduler:
            callback = getattr(self.scheduler, "run_callback", None)
        if callback is None:
            callback = self.scheduler_callback
        if callback is None:
            callback = self._scheduler_run_callback
        name = getattr(callback, "__name__", "")
        if not name:
            name = getattr(getattr(callback, "__func__", None), "__name__", "")
        return str(name or "-")

    def is_handover_scheduler_executor_bound(self) -> bool:
        callback = self.handover_scheduler_callback
        return callable(callback)

    def handover_scheduler_executor_name(self) -> str:
        callback = self.handover_scheduler_callback
        if callback is None:
            return "-"
        name = getattr(callback, "__name__", "")
        if not name:
            name = getattr(getattr(callback, "__func__", None), "__name__", "")
        return str(name or "-")

    def is_wet_bulb_collection_scheduler_executor_bound(self) -> bool:
        callback = self.wet_bulb_collection_scheduler_callback
        return callable(callback)

    def wet_bulb_collection_scheduler_executor_name(self) -> str:
        callback = self.wet_bulb_collection_scheduler_callback
        if callback is None:
            return "-"
        name = getattr(callback, "__name__", "")
        if not name:
            name = getattr(getattr(callback, "__func__", None), "__name__", "")
        return str(name or "-")

    def is_chiller_mode_upload_scheduler_executor_bound(self) -> bool:
        callback = None
        if self.chiller_mode_upload_scheduler:
            callback = getattr(self.chiller_mode_upload_scheduler, "run_callback", None)
        if callback is None:
            callback = self.chiller_mode_upload_scheduler_callback
        return not self._is_placeholder_callback(callback, self._chiller_mode_upload_scheduler_run_callback)

    def chiller_mode_upload_scheduler_executor_name(self) -> str:
        callback = None
        if self.chiller_mode_upload_scheduler:
            callback = getattr(self.chiller_mode_upload_scheduler, "run_callback", None)
        if callback is None:
            callback = self.chiller_mode_upload_scheduler_callback
        if callback is None:
            callback = self._chiller_mode_upload_scheduler_run_callback
        name = getattr(callback, "__name__", "")
        if not name:
            name = getattr(getattr(callback, "__func__", None), "__name__", "")
        return str(name or "-")

    def is_day_metric_upload_scheduler_executor_bound(self) -> bool:
        callback = None
        if self.day_metric_upload_scheduler:
            callback = getattr(self.day_metric_upload_scheduler, "run_callback", None)
        if callback is None:
            callback = self.day_metric_upload_scheduler_callback
        return not self._is_placeholder_callback(callback, self._day_metric_upload_scheduler_run_callback)

    def day_metric_upload_scheduler_executor_name(self) -> str:
        callback = None
        if self.day_metric_upload_scheduler:
            callback = getattr(self.day_metric_upload_scheduler, "run_callback", None)
        if callback is None:
            callback = self.day_metric_upload_scheduler_callback
        if callback is None:
            callback = self._day_metric_upload_scheduler_run_callback
        name = getattr(callback, "__name__", "")
        if not name:
            name = getattr(getattr(callback, "__func__", None), "__name__", "")
        return str(name or "-")

    def is_branch_power_upload_scheduler_executor_bound(self) -> bool:
        callback = None
        if self.branch_power_upload_scheduler:
            callback = getattr(self.branch_power_upload_scheduler, "run_callback", None)
        if callback is None:
            callback = self.branch_power_upload_scheduler_callback
        return not self._is_placeholder_callback(callback, self._branch_power_upload_scheduler_run_callback)

    def branch_power_upload_scheduler_executor_name(self) -> str:
        callback = None
        if self.branch_power_upload_scheduler:
            callback = getattr(self.branch_power_upload_scheduler, "run_callback", None)
        if callback is None:
            callback = self.branch_power_upload_scheduler_callback
        if callback is None:
            callback = self._branch_power_upload_scheduler_run_callback
        name = getattr(callback, "__name__", "")
        if not name:
            name = getattr(getattr(callback, "__func__", None), "__name__", "")
        return str(name or "-")

    def is_alarm_event_upload_scheduler_executor_bound(self) -> bool:
        callback = None
        if self.alarm_event_upload_scheduler:
            callback = getattr(self.alarm_event_upload_scheduler, "run_callback", None)
        if callback is None:
            callback = self.alarm_event_upload_scheduler_callback
        return not self._is_placeholder_callback(callback, self._alarm_event_upload_scheduler_run_callback)

    def alarm_event_upload_scheduler_executor_name(self) -> str:
        callback = None
        if self.alarm_event_upload_scheduler:
            callback = getattr(self.alarm_event_upload_scheduler, "run_callback", None)
        if callback is None:
            callback = self.alarm_event_upload_scheduler_callback
        if callback is None:
            callback = self._alarm_event_upload_scheduler_run_callback
        name = getattr(callback, "__name__", "")
        if not name:
            name = getattr(getattr(callback, "__func__", None), "__name__", "")
        return str(name or "-")

    def is_system_screenshot_upload_scheduler_executor_bound(self) -> bool:
        callback = None
        if self.system_screenshot_upload_scheduler:
            callback = getattr(self.system_screenshot_upload_scheduler, "run_callback", None)
        if callback is None:
            callback = self.system_screenshot_upload_scheduler_callback
        return not self._is_placeholder_callback(callback, self._system_screenshot_upload_scheduler_run_callback)

    def system_screenshot_upload_scheduler_executor_name(self) -> str:
        callback = None
        if self.system_screenshot_upload_scheduler:
            callback = getattr(self.system_screenshot_upload_scheduler, "run_callback", None)
        if callback is None:
            callback = self.system_screenshot_upload_scheduler_callback
        if callback is None:
            callback = self._system_screenshot_upload_scheduler_run_callback
        name = getattr(callback, "__name__", "")
        if not name:
            name = getattr(getattr(callback, "__func__", None), "__name__", "")
        return str(name or "-")

    def is_temperature_humidity_upload_scheduler_executor_bound(self) -> bool:
        callback = None
        if self.temperature_humidity_upload_scheduler:
            callback = getattr(self.temperature_humidity_upload_scheduler, "run_callback", None)
        if callback is None:
            callback = self.temperature_humidity_upload_scheduler_callback
        return not self._is_placeholder_callback(
            callback,
            self._temperature_humidity_upload_scheduler_run_callback,
        )

    def temperature_humidity_upload_scheduler_executor_name(self) -> str:
        callback = None
        if self.temperature_humidity_upload_scheduler:
            callback = getattr(self.temperature_humidity_upload_scheduler, "run_callback", None)
        if callback is None:
            callback = self.temperature_humidity_upload_scheduler_callback
        if callback is None:
            callback = self._temperature_humidity_upload_scheduler_run_callback
        name = getattr(callback, "__name__", "")
        if not name:
            name = getattr(getattr(callback, "__func__", None), "__name__", "")
        return str(name or "-")

    def is_top5_power_report_scheduler_executor_bound(self) -> bool:
        callback = None
        if self.top5_power_report_scheduler:
            callback = getattr(self.top5_power_report_scheduler, "run_callback", None)
        if callback is None:
            callback = self.top5_power_report_scheduler_callback
        return not self._is_placeholder_callback(callback, self._top5_power_report_scheduler_run_callback)

    def top5_power_report_scheduler_executor_name(self) -> str:
        callback = None
        if self.top5_power_report_scheduler:
            callback = getattr(self.top5_power_report_scheduler, "run_callback", None)
        if callback is None:
            callback = self.top5_power_report_scheduler_callback
        if callback is None:
            callback = self._top5_power_report_scheduler_run_callback
        name = getattr(callback, "__name__", "")
        if not name:
            name = getattr(getattr(callback, "__func__", None), "__name__", "")
        return str(name or "-")

    def is_alarm_rule_export_upload_scheduler_executor_bound(self) -> bool:
        callback = None
        if self.alarm_rule_export_upload_scheduler:
            callback = getattr(self.alarm_rule_export_upload_scheduler, "run_callback", None)
        if callback is None:
            callback = self.alarm_rule_export_upload_scheduler_callback
        return not self._is_placeholder_callback(callback, self._alarm_rule_export_upload_scheduler_run_callback)

    def alarm_rule_export_upload_scheduler_executor_name(self) -> str:
        callback = None
        if self.alarm_rule_export_upload_scheduler:
            callback = getattr(self.alarm_rule_export_upload_scheduler, "run_callback", None)
        if callback is None:
            callback = self.alarm_rule_export_upload_scheduler_callback
        if callback is None:
            callback = self._alarm_rule_export_upload_scheduler_run_callback
        name = getattr(callback, "__name__", "") or getattr(getattr(callback, "__func__", None), "__name__", "")
        return str(name or "-")

    def is_monthly_change_report_scheduler_executor_bound(self) -> bool:
        callback = self.monthly_change_report_scheduler_callback
        return callable(callback)

    def monthly_change_report_scheduler_executor_name(self) -> str:
        callback = self.monthly_change_report_scheduler_callback
        if callback is None:
            return "-"
        name = getattr(callback, "__name__", "")
        if not name:
            name = getattr(getattr(callback, "__func__", None), "__name__", "")
        return str(name or "-")

    def is_monthly_event_report_scheduler_executor_bound(self) -> bool:
        callback = self.monthly_event_report_scheduler_callback
        return callable(callback)

    def monthly_event_report_scheduler_executor_name(self) -> str:
        callback = self.monthly_event_report_scheduler_callback
        if callback is None:
            return "-"
        name = getattr(callback, "__name__", "")
        if not name:
            name = getattr(getattr(callback, "__func__", None), "__name__", "")
        return str(name or "-")

    @staticmethod
    def _runtime_action_reason_text(reason: Any) -> str:
        text = str(reason or "").strip().lower()
        if text == "already_running":
            return "已在运行"
        if text == "disabled":
            return "未启用"
        if text in {"disabled_or_switching", "disabled_or_unselected"}:
            return "当前未启用共享桥接"
        if text == "started":
            return "已启动"
        if text == "partial_started":
            return "部分已启动"
        if text == "not_running":
            return "当前未运行"
        if text == "stopped":
            return "已停止"
        if text == "not_initialized":
            return "尚未初始化"
        return str(reason or "").strip() or "-"

    def set_scheduler_callback(self, callback: Callable[[str], tuple[bool, str]]) -> None:
        self.scheduler_callback = callback
        if self.scheduler:
            self.scheduler.run_callback = callback

    def set_handover_scheduler_callback(self, callback: Callable[[str, str], tuple[bool, str]]) -> None:
        self.handover_scheduler_callback = callback
        if self.handover_scheduler_manager:
            self.handover_scheduler_manager.set_run_callback(callback)

    def set_wet_bulb_collection_scheduler_callback(self, callback: Callable[[str], tuple[bool, str]]) -> None:
        self.wet_bulb_collection_scheduler_callback = callback
        if self.wet_bulb_collection_scheduler:
            self.wet_bulb_collection_scheduler.run_callback = callback

    def set_chiller_mode_upload_scheduler_callback(self, callback: Callable[[str], tuple[bool, str]]) -> None:
        self.chiller_mode_upload_scheduler_callback = callback
        if self.chiller_mode_upload_scheduler:
            self.chiller_mode_upload_scheduler.run_callback = callback

    def set_day_metric_upload_scheduler_callback(self, callback: Callable[[str], tuple[bool, str]]) -> None:
        self.day_metric_upload_scheduler_callback = callback
        if self.day_metric_upload_scheduler:
            self.day_metric_upload_scheduler.run_callback = callback

    def set_branch_power_upload_scheduler_callback(self, callback: Callable[[str], tuple[bool, str]]) -> None:
        self.branch_power_upload_scheduler_callback = callback
        if self.branch_power_upload_scheduler:
            self.branch_power_upload_scheduler.run_callback = callback

    def set_alarm_event_upload_scheduler_callback(self, callback: Callable[[str], tuple[bool, str]]) -> None:
        self.alarm_event_upload_scheduler_callback = callback
        if self.alarm_event_upload_scheduler:
            self.alarm_event_upload_scheduler.run_callback = callback

    def set_system_screenshot_upload_scheduler_callback(self, callback: Callable[[str], tuple[bool, str]]) -> None:
        self.system_screenshot_upload_scheduler_callback = callback
        if self.system_screenshot_upload_scheduler:
            self.system_screenshot_upload_scheduler.run_callback = callback

    def set_temperature_humidity_upload_scheduler_callback(
        self,
        callback: Callable[[str], tuple[bool, str]],
    ) -> None:
        self.temperature_humidity_upload_scheduler_callback = callback
        if self.temperature_humidity_upload_scheduler:
            self.temperature_humidity_upload_scheduler.run_callback = callback

    def set_top5_power_report_scheduler_callback(self, callback: Callable[[str], tuple[bool, str]]) -> None:
        self.top5_power_report_scheduler_callback = callback
        if self.top5_power_report_scheduler:
            self.top5_power_report_scheduler.run_callback = callback

    def set_alarm_rule_export_upload_scheduler_callback(self, callback: Callable[[str], tuple[bool, str]]) -> None:
        self.alarm_rule_export_upload_scheduler_callback = callback
        if self.alarm_rule_export_upload_scheduler:
            self.alarm_rule_export_upload_scheduler.run_callback = callback

    def set_monthly_change_report_scheduler_callback(self, callback: Callable[[str], tuple[bool, str]]) -> None:
        self.monthly_change_report_scheduler_callback = callback
        if self.monthly_change_report_scheduler:
            self.monthly_change_report_scheduler.run_callback = callback

    def set_monthly_event_report_scheduler_callback(self, callback: Callable[[str], tuple[bool, str]]) -> None:
        self.monthly_event_report_scheduler_callback = callback
        if self.monthly_event_report_scheduler:
            self.monthly_event_report_scheduler.run_callback = callback

    def set_updater_restart_callback(self, callback: Callable[[Dict[str, Any]], tuple[bool, str]]) -> None:
        self.updater_restart_callback = callback
        if self.updater_service:
            self.updater_service.restart_callback = callback

    def request_app_restart(self, context: Dict[str, Any] | None = None) -> tuple[bool, str]:
        callback = self.updater_restart_callback
        if callback is None:
            return False, "当前未绑定程序重启回调"
        return callback(dict(context or {}))

    def _startup_role_handoff_path(self) -> Path:
        runtime_state_root = resolve_runtime_state_root(
            runtime_config=self.runtime_config,
            app_dir=get_app_dir(),
        )
        return runtime_state_root / _STARTUP_ROLE_HANDOFF_FILE_NAME

    def _external_scheduler_autostart_path(self) -> Path:
        runtime_state_root = resolve_runtime_state_root(
            runtime_config=self.runtime_config,
            app_dir=get_app_dir(),
        )
        return runtime_state_root / _EXTERNAL_SCHEDULER_AUTOSTART_FILE_NAME

    @staticmethod
    def _dict_path(root: Dict[str, Any], path: tuple[str, ...]) -> Dict[str, Any]:
        current: Any = root
        for key in path:
            if not isinstance(current, dict):
                return {}
            current = current.get(key)
        return current if isinstance(current, dict) else {}

    def _external_scheduler_autostart_snapshot(self, config: Dict[str, Any] | None = None) -> Dict[str, bool]:
        source = config if isinstance(config, dict) else self.config
        states: Dict[str, bool] = {}
        for key, _label, path in _EXTERNAL_SCHEDULER_AUTOSTART_ITEMS:
            cfg = self._dict_path(source, path)
            if key == "top5_power_report":
                cfg = _normalize_top5_scheduler_cfg(cfg)
            states[key] = bool(cfg.get("auto_start_in_gui", False)) if isinstance(cfg, dict) else False
        return states

    def _normalize_external_scheduler_states(self, states: Dict[str, Any] | None = None) -> Dict[str, bool]:
        raw = states if isinstance(states, dict) else {}
        normalized: Dict[str, bool] = {}
        for key, _label, _path in _EXTERNAL_SCHEDULER_AUTOSTART_ITEMS:
            normalized[key] = bool(raw.get(key, False))
        return normalized

    @staticmethod
    def _is_external_scheduler_legacy_exit_source(source: str) -> bool:
        text = str(source or "").strip().lower()
        if not text:
            return False
        return any(hint.lower() in text for hint in _EXTERNAL_SCHEDULER_LEGACY_EXIT_SOURCE_HINTS)

    def _write_external_scheduler_autostart_state(self, states: Dict[str, bool], *, source: str = "") -> Dict[str, Any]:
        normalized_states = self._normalize_external_scheduler_states(states)
        payload = {
            "version": 1,
            "role_mode": "external",
            "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "source": str(source or "").strip(),
            "states": normalized_states,
        }
        repository = self.app_state_repository
        if repository is not None:
            try:
                repository.put_runtime_kv("scheduler_autostart", "external", payload)
                return payload
            except Exception as exc:  # noqa: BLE001
                self.add_system_log(f"[调度] 写入SQLite调度记忆失败，降级写JSON: {exc}")
        save_cached_json(self._external_scheduler_autostart_path(), payload, indent=2, encoding="utf-8")
        return payload

    def _load_external_scheduler_autostart_payload(self) -> Dict[str, Any]:
        path = self._external_scheduler_autostart_path()
        repository = self.app_state_repository
        if repository is not None:
            try:
                payload = repository.get_runtime_kv("scheduler_autostart", "external")
                if isinstance(payload, dict) and payload:
                    return {
                        "source": str(payload.get("source", "") or "").strip(),
                        "updated_at": str(payload.get("updated_at", "") or "").strip(),
                        "states": self._normalize_external_scheduler_states(payload.get("states")),
                    }
            except Exception as exc:  # noqa: BLE001
                self.add_system_log(f"[调度] 读取SQLite调度记忆失败，尝试旧JSON: {exc}")
        if not path.exists():
            return {}
        try:
            raw = load_cached_json(path, {}, encoding="utf-8")
        except Exception as exc:  # noqa: BLE001
            self.add_system_log(f"[调度] 读取外网端调度记忆失败，已忽略: {exc}")
            return {}
        if not isinstance(raw, dict):
            return {}
        migrated = {
            "source": str(raw.get("source", "") or "").strip(),
            "updated_at": str(raw.get("updated_at", "") or "").strip(),
            "states": self._normalize_external_scheduler_states(raw.get("states")),
        }
        if repository is not None:
            try:
                repository.put_runtime_kv("scheduler_autostart", "external", raw)
                bak_path = path.with_suffix(path.suffix + ".bak")
                if not bak_path.exists():
                    try:
                        bak_path.write_text(path.read_text(encoding="utf-8"), encoding="utf-8")
                    except Exception:
                        pass
            except Exception as exc:  # noqa: BLE001
                self.add_system_log(f"[调度] 旧JSON调度记忆迁移SQLite失败，继续使用JSON: {exc}")
        return migrated

    @staticmethod
    def _safe_file_mtime(path: Path | str | None) -> float:
        if path is None:
            return 0.0
        try:
            return Path(path).stat().st_mtime
        except Exception:
            return 0.0

    def _record_scheduler_runtime_snapshot(
        self,
        scheduler_key: str,
        feature: str,
        payload: Dict[str, Any],
    ) -> Dict[str, Any]:
        repository = self.app_state_repository
        if repository is None or not isinstance(payload, dict):
            return payload
        try:
            db_payload = dict(payload)
            db_payload["feature"] = str(feature or scheduler_key or "").strip()
            db_payload["scheduler_key"] = str(scheduler_key or feature or "").strip()
            db_payload["next_run_at"] = str(db_payload.get("next_run_time", db_payload.get("next_run_at", "")) or "")
            db_payload["last_run_at"] = str(
                db_payload.get("last_trigger_at", "")
                or db_payload.get("last_run_at", "")
                or db_payload.get("last_check_at", "")
                or ""
            )
            db_payload["last_status"] = str(
                db_payload.get("last_trigger_result", "")
                or db_payload.get("last_status", "")
                or db_payload.get("last_decision", "")
                or ""
            )
            db_payload["last_error"] = str(db_payload.get("last_error", "") or "")
            repository.upsert_scheduler_job(db_payload["scheduler_key"], db_payload)
        except Exception:  # noqa: BLE001
            pass
        return payload

    def ensure_config_runtime_service(self) -> ConfigRuntimeService:
        if self.config_runtime_service is not None:
            self.config_runtime_service.configure(self.config, self.runtime_config)
            return self.config_runtime_service
        if self.app_state_repository is None:
            self.app_state_repository = AppStateRepository(
                runtime_config=self.runtime_config,
                app_dir=get_app_dir(),
            )
        try:
            self.app_state_repository.ensure_ready()
        except Exception as exc:  # noqa: BLE001
            self.add_system_log(f"[状态库] 配置运行态服务初始化时状态库不可用，已降级: {exc}")
        self.config_runtime_service = ConfigRuntimeService(
            config_path=self.config_path,
            repository=self.app_state_repository,
            save_settings_func=save_settings,
            emit_log=lambda text: self.add_system_log(text),
        )
        self.config_runtime_service.configure(self.config, self.runtime_config)
        return self.config_runtime_service

    def persist_config_snapshot(
        self,
        settings: Dict[str, Any],
        *,
        source: str = "配置保存",
        mode: str = "light",
        persist_json: bool = True,
        save_options: Dict[str, Any] | None = None,
    ) -> Dict[str, Any]:
        service = self.ensure_config_runtime_service()
        saved_config = service.apply_config_snapshot(
            settings,
            source=source,
            persist_json=persist_json,
            save_options=save_options or {},
        )
        self.apply_config_snapshot(saved_config, mode=mode)
        return copy.deepcopy(saved_config)

    def flush_config_writes(self, timeout_sec: float = 5.0) -> bool:
        service = self.config_runtime_service
        if service is None:
            return True
        return service.flush(timeout_sec=timeout_sec)

    def app_state_health_snapshot(self) -> Dict[str, Any]:
        repository = self.app_state_repository
        if repository is None:
            return {
                "ready": False,
                "reason": "app_state_not_initialized",
                "db_path": "",
                "table_counts": {},
            }
        try:
            snapshot = repository.snapshot()
            snapshot["ready"] = bool(snapshot.get("ready", False))
            return snapshot
        except Exception as exc:  # noqa: BLE001
            try:
                self.add_system_log(f"[状态库] 健康检查失败，已降级: {exc}")
            except Exception:  # noqa: BLE001
                pass
            return {
                "ready": False,
                "reason": "app_state_snapshot_failed",
                "error": str(exc),
                "db_path": str(getattr(repository, "db_path", "") or ""),
                "table_counts": {},
            }

    def scheduler_engine_snapshot(self) -> Dict[str, Any]:
        orchestrator = self.scheduler_orchestrator
        if orchestrator is None:
            return {
                "engine": "APScheduler",
                "ready": False,
                "running": False,
                "job_count": 0,
                "jobs": [],
                "next_run_time": "",
                "last_result": "not_initialized",
            }
        try:
            return orchestrator.snapshot()
        except Exception as exc:  # noqa: BLE001
            try:
                self.add_system_log(f"[调度] APScheduler 状态快照读取失败，已降级: {exc}")
            except Exception:  # noqa: BLE001
                pass
            return {
                "engine": "APScheduler",
                "ready": False,
                "running": False,
                "job_count": 0,
                "jobs": [],
                "next_run_time": "",
                "last_result": "snapshot_failed",
                "error": str(exc),
            }

    def resolve_external_scheduler_autostart_state(self, *, force_refresh: bool = False) -> Dict[str, Any]:
        cached = self.external_scheduler_autostart_runtime_state
        if not force_refresh and isinstance(cached, dict) and isinstance(cached.get("states"), dict):
            return copy.deepcopy(cached)
        config_snapshot = self._external_scheduler_autostart_snapshot()
        payload = self._load_external_scheduler_autostart_payload()
        loaded_states = self._normalize_external_scheduler_states(payload.get("states"))
        memory_source = str(payload.get("source", "") or "").strip()
        changed = False
        if not payload:
            loaded_states = dict(config_snapshot)
            memory_source = "config_fallback"
            changed = True
        elif self._safe_file_mtime(self.config_path) > self._safe_file_mtime(self._external_scheduler_autostart_path()) + 1:
            loaded_states = dict(config_snapshot)
            memory_source = "config_newer_repair"
            changed = True
        elif self._is_external_scheduler_legacy_exit_source(memory_source):
            all_disabled = all(not bool(loaded_states.get(key, False)) for key in loaded_states)
            any_config_enabled = any(bool(config_snapshot.get(key, False)) for key in config_snapshot)
            if all_disabled and any_config_enabled:
                loaded_states = dict(config_snapshot)
                memory_source = "legacy_repair"
                changed = True
        if payload:
            raw_state_values = payload.get("states")
            raw_state_values = raw_state_values if isinstance(raw_state_values, dict) else {}
            missing_keys = [key for key in config_snapshot if key not in raw_state_values]
            if missing_keys:
                for key in missing_keys:
                    loaded_states[key] = bool(config_snapshot.get(key, False))
                memory_source = memory_source or "config_fallback"
                changed = True
        top5_auto_start = bool(config_snapshot.get("top5_power_report", True))
        if bool(loaded_states.get("top5_power_report", False)) != top5_auto_start:
            loaded_states["top5_power_report"] = top5_auto_start
            memory_source = "top5_config_repair"
            changed = True
        if changed:
            try:
                self._write_external_scheduler_autostart_state(loaded_states, source=memory_source)
            except Exception as exc:  # noqa: BLE001
                self.add_system_log(f"[调度] 更新外网端调度记忆失败，不阻断主流程: {exc}")
        result = {
            "ok": True,
            "states": self._normalize_external_scheduler_states(loaded_states),
            "memory_source": memory_source or "config_fallback",
            "changed": changed,
        }
        self.external_scheduler_autostart_runtime_state = copy.deepcopy(result)
        return result

    def persist_external_scheduler_autostart_state(
        self,
        source: str = "调度状态保存",
        states: Dict[str, bool] | None = None,
    ) -> Dict[str, Any]:
        try:
            snapshot = self._normalize_external_scheduler_states(
                states if isinstance(states, dict) else self._external_scheduler_autostart_snapshot()
            )
            payload = self._write_external_scheduler_autostart_state(snapshot, source=source)
            state = {
                "ok": True,
                "states": dict(payload.get("states", {})),
                "memory_source": str(payload.get("source", "") or "").strip() or "config_fallback",
                "changed": True,
            }
            self.external_scheduler_autostart_runtime_state = copy.deepcopy(state)
            return {"ok": True, "state": payload, **state}
        except Exception as exc:  # noqa: BLE001
            self.add_system_log(f"[调度] 保存外网端调度记忆失败，不阻断主流程: {exc}")
            return {"ok": False, "error": str(exc)}

    def persist_external_scheduler_autostart_state_on_exit(self, source: str = "退出当前系统") -> Dict[str, Any]:
        resolved = self.resolve_external_scheduler_autostart_state(force_refresh=True)
        return {
            "ok": True,
            "skipped": True,
            "reason": "exit_does_not_override_memory",
            "source": source,
            "states": resolved.get("states", {}),
            "memory_source": resolved.get("memory_source", ""),
        }

    def record_external_scheduler_toggle(
        self,
        *,
        path: tuple[str, ...],
        auto_start_in_gui: bool,
        source: str = "调度开关",
    ) -> Dict[str, Any]:
        try:
            normalized_path = tuple(str(item) for item in path)
            target_key = ""
            for key, _label, item_path in _EXTERNAL_SCHEDULER_AUTOSTART_ITEMS:
                if item_path == normalized_path:
                    target_key = key
                    break
            if not target_key:
                return {"ok": True, "ignored": True, "reason": "path_not_mapped"}
            resolved = self.resolve_external_scheduler_autostart_state(force_refresh=True)
            states = self._normalize_external_scheduler_states(resolved.get("states"))
            states[target_key] = bool(auto_start_in_gui)
            return self.persist_external_scheduler_autostart_state(source=source, states=states)
        except Exception as exc:  # noqa: BLE001
            self.add_system_log(f"[调度] 记录外网端调度开关失败，不阻断主流程: {exc}")
            return {"ok": False, "error": str(exc)}

    def _effective_external_scheduler_auto_start(self, key: str, fallback: bool = False) -> bool:
        path = _EXTERNAL_SCHEDULER_AUTOSTART_PATHS.get(str(key or "").strip())
        if not path:
            return bool(fallback)
        cfg = self._dict_path(self.runtime_config, path)
        if isinstance(cfg, dict) and "auto_start_in_gui" in cfg:
            return bool(cfg.get("auto_start_in_gui", False))
        return bool(fallback)

    def external_scheduler_runtime_memory_fields(self, key: str) -> Dict[str, Any]:
        resolved = self.resolve_external_scheduler_autostart_state()
        states = self._normalize_external_scheduler_states(resolved.get("states"))
        remembered = bool(states.get(str(key or "").strip(), False))
        return {
            "remembered_enabled": remembered,
            "effective_auto_start_in_gui": self._effective_external_scheduler_auto_start(
                str(key or "").strip(),
                remembered,
            ),
            "memory_source": str(resolved.get("memory_source", "") or "config_fallback"),
        }

    def _apply_scheduler_memory_to_runtime_object(self, key: str, desired: bool) -> bool:
        attr_name = _EXTERNAL_SCHEDULER_OBJECT_ATTRS.get(str(key or "").strip())
        if not attr_name:
            return False
        scheduler_obj = getattr(self, attr_name, None)
        if scheduler_obj is None:
            return False
        changed = False
        if getattr(scheduler_obj, "auto_start_in_gui", None) is not desired:
            setattr(scheduler_obj, "auto_start_in_gui", desired)
            changed = True
        if isinstance(getattr(scheduler_obj, "cfg", None), dict) and scheduler_obj.cfg.get("auto_start_in_gui") is not desired:
            scheduler_obj.cfg["auto_start_in_gui"] = desired
            changed = True
        if isinstance(getattr(scheduler_obj, "_cfg", None), dict) and scheduler_obj._cfg.get("auto_start_in_gui") is not desired:
            scheduler_obj._cfg["auto_start_in_gui"] = desired
            changed = True
        if desired and getattr(scheduler_obj, "enabled", None) is not True:
            try:
                setattr(scheduler_obj, "enabled", True)
                changed = True
            except Exception:  # noqa: BLE001
                pass
        if desired and isinstance(getattr(scheduler_obj, "cfg", None), dict) and scheduler_obj.cfg.get("enabled") is not True:
            scheduler_obj.cfg["enabled"] = True
            changed = True
        if desired and isinstance(getattr(scheduler_obj, "_cfg", None), dict) and scheduler_obj._cfg.get("enabled") is not True:
            scheduler_obj._cfg["enabled"] = True
            changed = True
        child_schedulers = getattr(scheduler_obj, "schedulers", None)
        if isinstance(child_schedulers, dict):
            for child in child_schedulers.values():
                if child is None:
                    continue
                if getattr(child, "auto_start_in_gui", None) is not desired:
                    setattr(child, "auto_start_in_gui", desired)
                    changed = True
                if isinstance(getattr(child, "cfg", None), dict) and child.cfg.get("auto_start_in_gui") is not desired:
                    child.cfg["auto_start_in_gui"] = desired
                    changed = True
                if desired and getattr(child, "enabled", None) is not True:
                    try:
                        setattr(child, "enabled", True)
                        changed = True
                    except Exception:  # noqa: BLE001
                        pass
                if desired and isinstance(getattr(child, "cfg", None), dict) and child.cfg.get("enabled") is not True:
                    child.cfg["enabled"] = True
                    changed = True
        return changed

    def _apply_single_external_scheduler_memory(self, key: str, desired: bool) -> bool:
        path = _EXTERNAL_SCHEDULER_AUTOSTART_PATHS.get(str(key or "").strip())
        changed = False
        if path:
            scheduler_cfg = self._ensure_config_dict_path(self.runtime_config, path)
            if scheduler_cfg.get("auto_start_in_gui") is not desired:
                scheduler_cfg["auto_start_in_gui"] = desired
                changed = True
            if desired and scheduler_cfg.get("enabled") is not True:
                scheduler_cfg["enabled"] = True
                changed = True
        if self._apply_scheduler_memory_to_runtime_object(str(key or "").strip(), desired):
            changed = True
        return changed

    def apply_external_scheduler_autostart_state(self, source: str = "进入外网端") -> Dict[str, Any]:
        try:
            resolved = self.resolve_external_scheduler_autostart_state(force_refresh=True)
            states = self._normalize_external_scheduler_states(resolved.get("states"))
            changed_labels: list[str] = []
            for key, label, _path in _EXTERNAL_SCHEDULER_AUTOSTART_ITEMS:
                if self._apply_single_external_scheduler_memory(key, bool(states.get(key, False))):
                    changed_labels.append(label)
            result = {
                "ok": True,
                "changed": bool(changed_labels),
                "states": states,
                "changed_labels": changed_labels,
                "memory_source": str(resolved.get("memory_source", "") or "config_fallback"),
                "source": source,
            }
            self.external_scheduler_autostart_runtime_state = copy.deepcopy(result)
            if changed_labels:
                self.add_system_log(f"[调度] {source}: 已应用外网端调度记忆: {','.join(changed_labels)}")
            return result
        except Exception as exc:  # noqa: BLE001
            self.add_system_log(f"[调度] {source}: 应用外网端调度记忆失败，继续按当前运行态: {exc}")
            return {"ok": False, "error": str(exc)}

    @staticmethod
    def _inactive_startup_role_handoff() -> Dict[str, Any]:
        return {
            "active": False,
            "mode": "",
            "target_role_mode": "",
            "requested_at": "",
            "source": "",
            "reason": "",
            "source_startup_time": "",
            "nonce": "",
        }

    def clear_startup_role_handoff(self) -> None:
        path = self._startup_role_handoff_path()
        try:
            if path.exists():
                path.unlink()
        except Exception:  # noqa: BLE001
            pass

    def get_startup_role_handoff(self) -> Dict[str, Any]:
        inactive = self._inactive_startup_role_handoff()
        path = self._startup_role_handoff_path()
        if not path.exists():
            return inactive
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            self.clear_startup_role_handoff()
            return inactive
        if not isinstance(raw, dict):
            self.clear_startup_role_handoff()
            return inactive
        mode = str(raw.get("mode", "") or "").strip()
        target_role_mode = normalize_role_mode(raw.get("target_role_mode"))
        requested_at_text = str(raw.get("requested_at", "") or "").strip()
        source = str(raw.get("source", "") or "").strip()
        reason = str(raw.get("reason", "") or "").strip()
        source_startup_time = str(raw.get("source_startup_time", "") or "").strip()
        nonce = str(raw.get("nonce", "") or "").strip()
        if mode != "startup_role_resume" or target_role_mode not in {"internal", "external"} or not requested_at_text or not nonce:
            self.clear_startup_role_handoff()
            return inactive
        try:
            requested_at = datetime.strptime(requested_at_text, "%Y-%m-%d %H:%M:%S")
        except ValueError:
            self.clear_startup_role_handoff()
            return inactive
        if datetime.now() - requested_at > _STARTUP_ROLE_HANDOFF_TTL:
            self.clear_startup_role_handoff()
            return inactive
        return {
            "active": True,
            "mode": mode,
            "target_role_mode": target_role_mode,
            "requested_at": requested_at_text,
            "source": source,
            "reason": reason,
            "source_startup_time": source_startup_time,
            "nonce": nonce,
        }

    def write_startup_role_handoff(
        self,
        *,
        target_role_mode: str,
        source: str,
        reason: str = "",
        source_startup_time: str = "",
    ) -> Dict[str, Any]:
        normalized_role = normalize_role_mode(target_role_mode)
        if normalized_role not in {"internal", "external"}:
            raise ValueError("启动角色交接只支持 internal/external")
        payload = {
            "mode": "startup_role_resume",
            "target_role_mode": normalized_role,
            "requested_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "source": str(source or "").strip(),
            "reason": str(reason or "").strip(),
            "source_startup_time": str(source_startup_time or "").strip(),
            "nonce": uuid.uuid4().hex,
        }
        save_cached_json(self._startup_role_handoff_path(), payload, indent=2, encoding="utf-8")
        return self.get_startup_role_handoff()

    def start_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if not self.scheduler:
            self.scheduler = self._build_scheduler()
        result = self.scheduler.start()
        self.add_system_log(
            f"[调度] {source}启动请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}, "
            f"executor_bound={self.is_scheduler_executor_bound()}, "
            f"callback={self.scheduler_executor_name()}"
        )
        return result

    def start_role_runtime_services(self, source: str = "启动确认") -> Dict[str, Any]:
        role_mode = str(self._configured_deployment_snapshot().get("role_mode", "") or "").strip().lower()
        progress_callback = getattr(self, "runtime_activation_progress_callback", None)

        def _report_progress(step: str) -> None:
            if callable(progress_callback):
                try:
                    progress_callback(str(step or "").strip())
                except Exception:  # noqa: BLE001
                    pass

        _report_progress("ensuring_runtime_dependencies")
        self._ensure_runtime_dependencies_initialized()
        _report_progress("ensuring_shared_bridge_role")
        self._ensure_shared_bridge_service_matches_configured_role()
        external_scheduler_autostart_state: Dict[str, Any] = {}
        if role_mode == "external":
            _report_progress("applying_external_scheduler_autostart_state")
            external_scheduler_autostart_state = self.apply_external_scheduler_autostart_state(source=source)
        else:
            self.external_scheduler_autostart_runtime_state = {
                "ok": True,
                "states": self._normalize_external_scheduler_states({}),
                "memory_source": "internal_role_ignored",
                "changed": False,
            }
        self.runtime_services_armed = True

        self.add_system_log(
            f"[调度] 启动阶段执行器状态: executor_bound={self.is_scheduler_executor_bound()}, "
            f"callback={self.scheduler_executor_name()}"
        )
        if role_mode == "internal":
            self.add_system_log("[调度] 当前为内网端，启动时不自动开启月报调度")
        elif self.scheduler and self.scheduler.enabled and self.scheduler.auto_start_in_gui:
            _report_progress("starting_monthly_scheduler")
            self.start_scheduler(source=source)
        else:
            self.add_system_log("[调度] 启动时未自动开启")

        self.add_system_log(
            f"[交接班调度] 启动阶段执行器状态: executor_bound={self.is_handover_scheduler_executor_bound()}, "
            f"callback={self.handover_scheduler_executor_name()}"
        )
        handover_status = self.handover_scheduler_status()
        if role_mode == "internal":
            self.add_system_log("[交接班调度] 当前为内网端，启动时不自动开启")
        elif bool(handover_status.get("enabled", False)):
            handover_cfg = self.runtime_config.get("handover_log", {})
            if not isinstance(handover_cfg, dict):
                handover_cfg = {}
            handover_scheduler_cfg = handover_cfg.get("scheduler", {})
            if not isinstance(handover_scheduler_cfg, dict):
                handover_scheduler_cfg = {}
            if bool(handover_scheduler_cfg.get("auto_start_in_gui", False)):
                _report_progress("starting_handover_scheduler")
                self.start_handover_scheduler(source=source)
            else:
                self.add_system_log("[交接班调度] 启动时未自动开启")
        else:
            self.add_system_log("[交接班调度] 已禁用")

        self.add_system_log(
            f"[湿球温度定时采集调度] 启动阶段执行器状态: executor_bound={self.is_wet_bulb_collection_scheduler_executor_bound()}, "
            f"callback={self.wet_bulb_collection_scheduler_executor_name()}"
        )
        wet_bulb_status = self.wet_bulb_collection_scheduler_status()
        if role_mode == "internal":
            self.add_system_log("[湿球温度定时采集调度] 当前为内网端，启动时不自动开启")
        elif bool(wet_bulb_status.get("enabled", False)):
            wet_bulb_cfg = self.runtime_config.get("wet_bulb_collection", {})
            if not isinstance(wet_bulb_cfg, dict):
                wet_bulb_cfg = {}
            wet_bulb_scheduler_cfg = wet_bulb_cfg.get("scheduler", {})
            if not isinstance(wet_bulb_scheduler_cfg, dict):
                wet_bulb_scheduler_cfg = {}
            if bool(wet_bulb_scheduler_cfg.get("auto_start_in_gui", False)):
                _report_progress("starting_wet_bulb_scheduler")
                self.start_wet_bulb_collection_scheduler(source=source)
            else:
                self.add_system_log("[湿球温度定时采集调度] 启动时未自动开启")
        else:
            self.add_system_log("[湿球温度定时采集调度] 已禁用")

        self.add_system_log(
            f"[制冷模式参数上传调度] 启动阶段执行器状态: executor_bound={self.is_chiller_mode_upload_scheduler_executor_bound()}, "
            f"callback={self.chiller_mode_upload_scheduler_executor_name()}"
        )
        chiller_mode_status = self.chiller_mode_upload_scheduler_status()
        if role_mode == "internal":
            self.add_system_log("[制冷模式参数上传调度] 当前为内网端，启动时不自动开启")
        elif bool(chiller_mode_status.get("enabled", False)):
            chiller_mode_cfg = self.runtime_config.get("chiller_mode_upload", {})
            if not isinstance(chiller_mode_cfg, dict):
                chiller_mode_cfg = {}
            chiller_mode_scheduler_cfg = chiller_mode_cfg.get("scheduler", {})
            if not isinstance(chiller_mode_scheduler_cfg, dict):
                chiller_mode_scheduler_cfg = {}
            if bool(chiller_mode_scheduler_cfg.get("auto_start_in_gui", False)):
                _report_progress("starting_chiller_mode_upload_scheduler")
                self.start_chiller_mode_upload_scheduler(source=source)
            else:
                self.add_system_log("[制冷模式参数上传调度] 启动时未自动开启")
        else:
            self.add_system_log("[制冷模式参数上传调度] 已禁用")

        self.add_system_log(
            f"[12项独立上传调度] 启动阶段执行器状态: executor_bound={self.is_day_metric_upload_scheduler_executor_bound()}, "
            f"callback={self.day_metric_upload_scheduler_executor_name()}"
        )
        day_metric_scheduler_status = self.day_metric_upload_scheduler_status()
        if role_mode == "internal":
            self.add_system_log("[12项独立上传调度] 当前为内网端，启动时不自动开启")
        elif bool(day_metric_scheduler_status.get("enabled", False)):
            day_metric_cfg = self.runtime_config.get("day_metric_upload", {})
            if not isinstance(day_metric_cfg, dict):
                day_metric_cfg = {}
            day_metric_scheduler_cfg = day_metric_cfg.get("scheduler", {})
            if not isinstance(day_metric_scheduler_cfg, dict):
                day_metric_scheduler_cfg = {}
            if bool(day_metric_scheduler_cfg.get("auto_start_in_gui", False)):
                _report_progress("starting_day_metric_scheduler")
                self.start_day_metric_upload_scheduler(source=source)
            else:
                self.add_system_log("[12项独立上传调度] 启动时未自动开启")
        else:
            self.add_system_log("[12项独立上传调度] 已禁用")

        self.add_system_log(
            f"[自动上传支路功率调度] 启动阶段执行器状态: executor_bound={self.is_branch_power_upload_scheduler_executor_bound()}, "
            f"callback={self.branch_power_upload_scheduler_executor_name()}"
        )
        branch_power_scheduler_status = self.branch_power_upload_scheduler_status()
        if role_mode == "internal":
            self.add_system_log("[自动上传支路功率调度] 当前为内网端，启动时不自动开启")
        elif bool(branch_power_scheduler_status.get("enabled", False)):
            features = self.config.get("features", {}) if isinstance(self.config, dict) else {}
            branch_power_cfg = features.get("branch_power_upload", {}) if isinstance(features, dict) else {}
            if not isinstance(branch_power_cfg, dict):
                branch_power_cfg = {}
            branch_power_scheduler_cfg = branch_power_cfg.get("scheduler", {})
            if not isinstance(branch_power_scheduler_cfg, dict):
                branch_power_scheduler_cfg = {}
            if bool(branch_power_scheduler_cfg.get("auto_start_in_gui", False)):
                _report_progress("starting_branch_power_scheduler")
                self.start_branch_power_upload_scheduler(source=source)
            else:
                self.add_system_log("[自动上传支路功率调度] 启动时未自动开启")
        else:
            self.add_system_log("[自动上传支路功率调度] 已禁用")

        self.add_system_log(
            f"[告警信息上传调度] 启动阶段执行器状态: executor_bound={self.is_alarm_event_upload_scheduler_executor_bound()}, "
            f"callback={self.alarm_event_upload_scheduler_executor_name()}"
        )
        alarm_scheduler_status = self.alarm_event_upload_scheduler_status()
        if role_mode == "internal":
            self.add_system_log("[告警信息上传调度] 当前为内网端，启动时不自动开启")
        elif bool(alarm_scheduler_status.get("enabled", False)):
            alarm_cfg = self.runtime_config.get("alarm_export", {})
            if not isinstance(alarm_cfg, dict):
                alarm_cfg = {}
            alarm_scheduler_cfg = alarm_cfg.get("scheduler", {})
            if not isinstance(alarm_scheduler_cfg, dict):
                alarm_scheduler_cfg = {}
            if bool(alarm_scheduler_cfg.get("auto_start_in_gui", False)):
                _report_progress("starting_alarm_scheduler")
                self.start_alarm_event_upload_scheduler(source=source)
            else:
                self.add_system_log("[告警信息上传调度] 启动时未自动开启")
        else:
            self.add_system_log("[告警信息上传调度] 已禁用")

        self.add_system_log(
            f"[系统截图上传调度] 启动阶段执行器状态: executor_bound={self.is_system_screenshot_upload_scheduler_executor_bound()}, "
            f"callback={self.system_screenshot_upload_scheduler_executor_name()}"
        )
        system_screenshot_status = self.system_screenshot_upload_scheduler_status()
        if role_mode == "internal":
            self.add_system_log("[系统截图上传调度] 当前为内网端，启动时不自动开启")
        elif bool(system_screenshot_status.get("enabled", False)):
            screenshot_cfg = self.runtime_config.get("system_screenshot_upload", {})
            if not isinstance(screenshot_cfg, dict):
                screenshot_cfg = {}
            screenshot_scheduler_cfg = screenshot_cfg.get("scheduler", {})
            if not isinstance(screenshot_scheduler_cfg, dict):
                screenshot_scheduler_cfg = {}
            if bool(screenshot_scheduler_cfg.get("auto_start_in_gui", False)):
                _report_progress("starting_system_screenshot_upload_scheduler")
                self.start_system_screenshot_upload_scheduler(source=source)
            else:
                self.add_system_log("[系统截图上传调度] 启动时未自动开启")
        else:
            self.add_system_log("[系统截图上传调度] 已禁用")
        screenshot_cfg = self.runtime_config.get("system_screenshot_upload", {})
        if not isinstance(screenshot_cfg, dict):
            screenshot_cfg = {}
        demand_poll_cfg = screenshot_cfg.get("demand_poll", {})
        if not isinstance(demand_poll_cfg, dict):
            demand_poll_cfg = {}
        if role_mode == "external" and bool(demand_poll_cfg.get("enabled", True)):
            _report_progress("starting_system_screenshot_demand_poller")
            self.start_system_screenshot_demand_poller(source=source)
        if role_mode == "external" and self.runtime_config.get("inspection_data_upload", {}).get("enabled", True):
            _report_progress("starting_inspection_retrigger_watchdog")
            self.start_inspection_retrigger_watchdog(source=source)
        elif role_mode == "internal":
            self.add_system_log("[系统截图上传][同步需求] 当前为内网端，启动时不自动开启轮询")
        else:
            self.add_system_log("[系统截图上传][同步需求] 轮询已禁用")

        self.add_system_log(
            "[空调温湿度上传调度] 启动阶段执行器状态: "
            f"executor_bound={self.is_temperature_humidity_upload_scheduler_executor_bound()}, "
            f"callback={self.temperature_humidity_upload_scheduler_executor_name()}"
        )
        self.rebuild_inspection_data_upload_scheduler(source=source)
        if role_mode == "external" and self.runtime_config.get("energy_report_upload", {}).get("enabled", True):
            self.start_energy_report_upload_scheduler()
        temperature_humidity_status = self.temperature_humidity_upload_scheduler_status()
        if role_mode == "internal":
            self.add_system_log("[空调温湿度上传调度] 当前为内网端，启动时不自动开启")
        elif bool(temperature_humidity_status.get("enabled", False)):
            temperature_humidity_cfg = self.runtime_config.get("temperature_humidity_upload", {})
            if not isinstance(temperature_humidity_cfg, dict):
                temperature_humidity_cfg = {}
            temperature_humidity_scheduler_cfg = temperature_humidity_cfg.get("scheduler", {})
            if not isinstance(temperature_humidity_scheduler_cfg, dict):
                temperature_humidity_scheduler_cfg = {}
            if bool(temperature_humidity_scheduler_cfg.get("auto_start_in_gui", False)):
                _report_progress("starting_temperature_humidity_upload_scheduler")
                self.start_temperature_humidity_upload_scheduler(source=source)
            else:
                self.add_system_log("[空调温湿度上传调度] 启动时未自动开启")
        else:
            self.add_system_log("[空调温湿度上传调度] 已禁用")

        self.add_system_log(
            f"[TOP5功率文件生成调度] 启动阶段执行器状态: executor_bound={self.is_top5_power_report_scheduler_executor_bound()}, "
            f"callback={self.top5_power_report_scheduler_executor_name()}"
        )
        top5_status = self.top5_power_report_scheduler_status()
        if role_mode == "internal":
            self.add_system_log("[TOP5功率文件生成调度] 当前为内网端，启动时不自动开启")
        elif bool(top5_status.get("enabled", False)):
            if bool(getattr(self.top5_power_report_scheduler, "auto_start_in_gui", False)):
                _report_progress("starting_top5_power_report_scheduler")
                self.start_top5_power_report_scheduler(source=source)
            else:
                self.add_system_log("[TOP5功率文件生成调度] 启动时未自动开启")
        else:
            self.add_system_log("[TOP5功率文件生成调度] 已禁用")

        self.add_system_log(
            "[告警规则附件上传调度] 启动阶段执行器状态: "
            f"executor_bound={self.is_alarm_rule_export_upload_scheduler_executor_bound()}, "
            f"callback={self.alarm_rule_export_upload_scheduler_executor_name()}"
        )
        alarm_rule_status = self.alarm_rule_export_upload_scheduler_status()
        if role_mode == "internal":
            self.add_system_log("[告警规则附件上传调度] 当前为内网端，启动时不自动开启")
        elif bool(alarm_rule_status.get("enabled", False)):
            if bool(getattr(self.alarm_rule_export_upload_scheduler, "auto_start_in_gui", False)):
                _report_progress("starting_alarm_rule_export_upload_scheduler")
                self.start_alarm_rule_export_upload_scheduler(source=source)
            else:
                self.add_system_log("[告警规则附件上传调度] 启动时未自动开启")
        else:
            self.add_system_log("[告警规则附件上传调度] 已禁用")

        self.add_system_log(
            f"[月度变更统计表调度] 启动阶段执行器状态: executor_bound={self.is_monthly_change_report_scheduler_executor_bound()}, "
            f"callback={self.monthly_change_report_scheduler_executor_name()}"
        )
        monthly_change_status = self.monthly_change_report_scheduler_status()
        if role_mode == "internal":
            self.add_system_log("[月度变更统计表调度] 当前为内网端，启动时不自动开启")
        elif bool(monthly_change_status.get("enabled", False)):
            handover_cfg = self.runtime_config.get("handover_log", {})
            if not isinstance(handover_cfg, dict):
                handover_cfg = {}
            monthly_change_cfg = handover_cfg.get("monthly_change_report", {})
            if not isinstance(monthly_change_cfg, dict):
                monthly_change_cfg = {}
            monthly_change_scheduler_cfg = monthly_change_cfg.get("scheduler", {})
            if not isinstance(monthly_change_scheduler_cfg, dict):
                monthly_change_scheduler_cfg = {}
            if bool(monthly_change_scheduler_cfg.get("auto_start_in_gui", False)):
                _report_progress("starting_monthly_change_scheduler")
                self.start_monthly_change_report_scheduler(source=source)
            else:
                self.add_system_log("[月度变更统计表调度] 启动时未自动开启")
        else:
            self.add_system_log("[月度变更统计表调度] 已禁用")

        self.add_system_log(
            f"[月度事件统计表调度] 启动阶段执行器状态: executor_bound={self.is_monthly_event_report_scheduler_executor_bound()}, "
            f"callback={self.monthly_event_report_scheduler_executor_name()}"
        )
        monthly_event_status = self.monthly_event_report_scheduler_status()
        if role_mode == "internal":
            self.add_system_log("[月度事件统计表调度] 当前为内网端，启动时不自动开启")
        elif bool(monthly_event_status.get("enabled", False)):
            handover_cfg = self.runtime_config.get("handover_log", {})
            if not isinstance(handover_cfg, dict):
                handover_cfg = {}
            monthly_event_cfg = handover_cfg.get("monthly_event_report", {})
            if not isinstance(monthly_event_cfg, dict):
                monthly_event_cfg = {}
            monthly_event_scheduler_cfg = monthly_event_cfg.get("scheduler", {})
            if not isinstance(monthly_event_scheduler_cfg, dict):
                monthly_event_scheduler_cfg = {}
            if bool(monthly_event_scheduler_cfg.get("auto_start_in_gui", False)):
                _report_progress("starting_monthly_event_scheduler")
                self.start_monthly_event_report_scheduler(source=source)
            else:
                self.add_system_log("[月度事件统计表调度] 启动时未自动开启")
        else:
            self.add_system_log("[月度事件统计表调度] 已禁用")

        if self.updater_service and self.updater_service.enabled:
            _report_progress("starting_updater")
            self.start_updater(source=source)
        else:
            self.add_system_log("[更新] 启动时未自动开启")

        if role_mode != "internal" and self.alert_log_uploader:
            _report_progress("starting_alert_log_uploader")
            self.start_alert_log_uploader(source=source)
        _report_progress("starting_shared_bridge")
        self.start_shared_bridge(source=source)
        if role_mode == "external":
            self.alarm_relay.start(self)
        _report_progress("runtime_services_started")
        return {
            "ok": True,
            "armed": True,
            "role_mode": role_mode,
            "external_scheduler_autostart_state": external_scheduler_autostart_state,
        }

    @staticmethod
    def _ensure_config_dict_path(root: Dict[str, Any], path: tuple[str, ...]) -> Dict[str, Any]:
        current = root
        for key in path:
            next_value = current.get(key)
            if not isinstance(next_value, dict):
                next_value = {}
                current[key] = next_value
            current = next_value
        return current

    def _persist_running_scheduler_autostart_flags(self, source: str = "退出当前系统") -> Dict[str, Any]:
        """Persist currently running schedulers as auto-start for the next role entry."""
        entries: list[tuple[str, tuple[str, ...], bool, Any]] = [
            (
                "自动流程调度",
                ("common", "scheduler"),
                bool(self.scheduler.is_running()) if self.scheduler else False,
                self.scheduler,
            ),
            (
                "交接班调度",
                ("features", "handover_log", "scheduler"),
                bool(self.handover_scheduler_manager.is_running()) if self.handover_scheduler_manager else False,
                self.handover_scheduler_manager,
            ),
            (
                "湿球温度定时采集调度",
                ("features", "wet_bulb_collection", "scheduler"),
                bool(self.wet_bulb_collection_scheduler.is_running()) if self.wet_bulb_collection_scheduler else False,
                self.wet_bulb_collection_scheduler,
            ),
            (
                "12项独立上传调度",
                ("features", "day_metric_upload", "scheduler"),
                bool(self.day_metric_upload_scheduler.is_running()) if self.day_metric_upload_scheduler else False,
                self.day_metric_upload_scheduler,
            ),
            (
                "自动上传支路功率调度",
                ("features", "branch_power_upload", "scheduler"),
                bool(self.branch_power_upload_scheduler.is_running()) if self.branch_power_upload_scheduler else False,
                self.branch_power_upload_scheduler,
            ),
            (
                "告警信息上传调度",
                ("features", "alarm_export", "scheduler"),
                bool(self.alarm_event_upload_scheduler.is_running()) if self.alarm_event_upload_scheduler else False,
                self.alarm_event_upload_scheduler,
            ),
            (
                "系统截图上传调度",
                ("features", "system_screenshot_upload", "scheduler"),
                bool(self.system_screenshot_upload_scheduler.is_running())
                if self.system_screenshot_upload_scheduler
                else False,
                self.system_screenshot_upload_scheduler,
            ),
            (
                "巡检数据处理调度", ("features", "inspection_data_upload", "scheduler"),
                bool(self.inspection_data_upload_scheduler and self.inspection_data_upload_scheduler.is_running()),
                self.inspection_data_upload_scheduler,
            ),
            (
                "空调温湿度上传调度",
                ("features", "temperature_humidity_upload", "scheduler"),
                bool(self.temperature_humidity_upload_scheduler.is_running())
                if self.temperature_humidity_upload_scheduler
                else False,
                self.temperature_humidity_upload_scheduler,
            ),
            (
                "告警规则附件上传调度",
                ("features", "alarm_rule_export_upload", "scheduler"),
                bool(self.alarm_rule_export_upload_scheduler.is_running())
                if self.alarm_rule_export_upload_scheduler
                else False,
                self.alarm_rule_export_upload_scheduler,
            ),
            (
                "月度变更统计表调度",
                ("features", "handover_log", "monthly_change_report", "scheduler"),
                bool(self.monthly_change_report_scheduler.is_running()) if self.monthly_change_report_scheduler else False,
                self.monthly_change_report_scheduler,
            ),
            (
                "月度事件统计表调度",
                ("features", "handover_log", "monthly_event_report", "scheduler"),
                bool(self.monthly_event_report_scheduler.is_running()) if self.monthly_event_report_scheduler else False,
                self.monthly_event_report_scheduler,
            ),
        ]
        running_entries = [entry for entry in entries if entry[2]]
        if not running_entries:
            return {"ok": True, "changed": False, "saved": []}

        try:
            merged = copy.deepcopy(self.config if isinstance(self.config, dict) else {})
            saved_labels: list[str] = []
            for label, path, _running, scheduler_obj in running_entries:
                scheduler_cfg = self._ensure_config_dict_path(merged, path)
                changed = False
                if scheduler_cfg.get("auto_start_in_gui") is not True:
                    scheduler_cfg["auto_start_in_gui"] = True
                    changed = True
                if scheduler_cfg.get("enabled") is not True:
                    scheduler_cfg["enabled"] = True
                    changed = True
                if changed:
                    saved_labels.append(label)
                if scheduler_obj is not None:
                    try:
                        setattr(scheduler_obj, "auto_start_in_gui", True)
                        setattr(scheduler_obj, "enabled", True)
                        if isinstance(getattr(scheduler_obj, "cfg", None), dict):
                            scheduler_obj.cfg["auto_start_in_gui"] = True
                            scheduler_obj.cfg["enabled"] = True
                        if isinstance(getattr(scheduler_obj, "_cfg", None), dict):
                            scheduler_obj._cfg["auto_start_in_gui"] = True
                            scheduler_obj._cfg["enabled"] = True
                        child_schedulers = getattr(scheduler_obj, "schedulers", None)
                        if isinstance(child_schedulers, dict):
                            for child in child_schedulers.values():
                                try:
                                    setattr(child, "auto_start_in_gui", True)
                                    setattr(child, "enabled", True)
                                    if isinstance(getattr(child, "cfg", None), dict):
                                        child.cfg["auto_start_in_gui"] = True
                                        child.cfg["enabled"] = True
                                except Exception:  # noqa: BLE001
                                    pass
                    except Exception:  # noqa: BLE001
                        pass
            if not saved_labels:
                return {"ok": True, "changed": False, "saved": []}
            saved_config = self.persist_config_snapshot(
                merged,
                source=f"{source}:运行调度自动启动状态",
                mode="light",
                persist_json=True,
            )
            self.add_system_log(
                f"[调度] {source}: 已保存当前运行调度为下次自动启动: {','.join(saved_labels)}"
            )
            return {"ok": True, "changed": True, "saved": saved_labels}
        except Exception as exc:  # noqa: BLE001
            self.add_system_log(f"[调度] {source}: 保存当前运行调度状态失败，不阻断退出: {exc}")
            return {"ok": False, "changed": False, "saved": [], "error": str(exc)}

    def stop_role_runtime_services(self, source: str = "退出当前系统") -> Dict[str, Any]:
        self.alarm_relay.stop()
        role_mode = str(self.deployment_snapshot().get("role_mode", "") or "").strip().lower()
        results: Dict[str, Any] = {}
        cancelled_jobs: list[str] = []
        failed_cancellations: list[Dict[str, str]] = []
        scheduler_autostart_persist = {
            "ok": True,
            "skipped": True,
            "reason": "exit_does_not_override_memory",
        }
        external_scheduler_autostart_state = self.persist_external_scheduler_autostart_state_on_exit(
            source=f"{source}:退出不覆盖记忆"
        )

        results["inspection_retrigger_watchdog"] = self.stop_inspection_retrigger_watchdog(source=source)
        active_job_ids: list[str] = []
        try:
            active_job_ids = list(self.job_service.active_job_ids(include_waiting=True))
        except Exception as exc:  # noqa: BLE001
            failed_cancellations.append({"job_id": "*", "error": str(exc)})
        cancel_job = getattr(self.job_service, "cancel_job", None)
        if callable(cancel_job):
            for job_id in active_job_ids:
                job_text = str(job_id or "").strip()
                if not job_text:
                    continue
                try:
                    cancel_job(job_text)
                    cancelled_jobs.append(job_text)
                except Exception as exc:  # noqa: BLE001
                    failed_cancellations.append({"job_id": job_text, "error": str(exc)})

        stop_actions = (
            ("energy_report_upload_scheduler", self.stop_energy_report_upload_scheduler),
            ("inspection_data_upload_scheduler", self.stop_inspection_data_upload_scheduler),
            ("scheduler", self.stop_scheduler),
            ("handover_scheduler", self.stop_handover_scheduler),
            ("wet_bulb_collection_scheduler", self.stop_wet_bulb_collection_scheduler),
            ("chiller_mode_upload_scheduler", self.stop_chiller_mode_upload_scheduler),
            ("day_metric_upload_scheduler", self.stop_day_metric_upload_scheduler),
            ("branch_power_upload_scheduler", self.stop_branch_power_upload_scheduler),
            ("alarm_event_upload_scheduler", self.stop_alarm_event_upload_scheduler),
            ("system_screenshot_upload_scheduler", self.stop_system_screenshot_upload_scheduler),
            ("system_screenshot_demand_poller", self.stop_system_screenshot_demand_poller),
            (
                "temperature_humidity_upload_scheduler",
                self.stop_temperature_humidity_upload_scheduler,
            ),
            ("top5_power_report_scheduler", self.stop_top5_power_report_scheduler),
            ("alarm_rule_export_upload_scheduler", self.stop_alarm_rule_export_upload_scheduler),
            ("monthly_change_report_scheduler", self.stop_monthly_change_report_scheduler),
            ("monthly_event_report_scheduler", self.stop_monthly_event_report_scheduler),
            ("scheduler_orchestrator", self.shutdown_scheduler_orchestrator),
            ("updater", self.stop_updater),
            ("alert_log_uploader", self.stop_alert_log_uploader),
            ("shared_bridge", self.stop_shared_bridge),
        )
        for key, action in stop_actions:
            try:
                results[key] = action(source=source)
            except Exception as exc:  # noqa: BLE001
                results[key] = {"ok": False, "error": str(exc)}

        try:
            self.job_service.shutdown_task_engine()
            results["task_engine"] = {"ok": True, "stopped": True}
        except Exception as exc:  # noqa: BLE001
            results["task_engine"] = {"ok": False, "error": str(exc)}

        self.runtime_services_armed = False
        role_label = "内网端" if role_mode == "internal" else "外网端" if role_mode == "external" else "当前角色"
        self.add_system_log(
            f"[启动] {source}: 已退出{role_label}运行时, "
            f"cancelled_jobs={len(cancelled_jobs)}, failed_cancellations={len(failed_cancellations)}"
        )
        return {
            "ok": True,
            "armed": False,
            "role_mode": role_mode,
            "cancelled_jobs": cancelled_jobs,
            "failed_cancellations": failed_cancellations,
            "scheduler_autostart_persist": scheduler_autostart_persist,
            "external_scheduler_autostart_state": external_scheduler_autostart_state,
            "results": results,
        }

    def stop_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if self.scheduler:
            result = self.scheduler.stop()
        else:
            result = {"stopped": False, "running": False, "reason": "not_initialized"}
        self.add_system_log(
            f"[调度] {source}停止请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}"
        )
        return result

    def start_handover_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if not self.handover_scheduler_manager:
            self.handover_scheduler_manager = self._build_handover_scheduler_manager()
        result = self.handover_scheduler_manager.start()
        self.add_system_log(
            f"[交接班调度] {source}启动请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}, "
            f"executor_bound={self.is_handover_scheduler_executor_bound()}, "
            f"callback={self.handover_scheduler_executor_name()}"
        )
        return result

    def stop_handover_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if self.handover_scheduler_manager:
            result = self.handover_scheduler_manager.stop()
        else:
            result = {"stopped": False, "running": False, "reason": "not_initialized"}
        self.add_system_log(
            f"[交接班调度] {source}停止请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}"
        )
        return result

    def start_wet_bulb_collection_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if not self.wet_bulb_collection_scheduler:
            self.wet_bulb_collection_scheduler = self._build_wet_bulb_collection_scheduler()
        result = self.wet_bulb_collection_scheduler.start()
        self.add_system_log(
            f"[湿球温度定时采集调度] {source}启动请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}, "
            f"executor_bound={self.is_wet_bulb_collection_scheduler_executor_bound()}, "
            f"callback={self.wet_bulb_collection_scheduler_executor_name()}"
        )
        return result

    def stop_wet_bulb_collection_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if self.wet_bulb_collection_scheduler:
            result = self.wet_bulb_collection_scheduler.stop()
        else:
            result = {"stopped": False, "running": False, "reason": "not_initialized"}
        self.add_system_log(
            f"[湿球温度定时采集调度] {source}停止请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}"
        )
        return result

    def start_chiller_mode_upload_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if not self.chiller_mode_upload_scheduler:
            self.chiller_mode_upload_scheduler = self._build_chiller_mode_upload_scheduler()
        result = self.chiller_mode_upload_scheduler.start()
        self.add_system_log(
            f"[制冷模式参数上传调度] {source}启动请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}, "
            f"executor_bound={self.is_chiller_mode_upload_scheduler_executor_bound()}, "
            f"callback={self.chiller_mode_upload_scheduler_executor_name()}"
        )
        return result

    def stop_chiller_mode_upload_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if self.chiller_mode_upload_scheduler:
            result = self.chiller_mode_upload_scheduler.stop()
        else:
            result = {"stopped": False, "running": False, "reason": "not_initialized"}
        self.add_system_log(
            f"[制冷模式参数上传调度] {source}停止请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}"
        )
        return result

    def start_day_metric_upload_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if not self.day_metric_upload_scheduler:
            self.day_metric_upload_scheduler = self._build_day_metric_upload_scheduler()
        result = self.day_metric_upload_scheduler.start()
        self.add_system_log(
            f"[12项独立上传调度] {source}启动请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}, "
            f"executor_bound={self.is_day_metric_upload_scheduler_executor_bound()}, "
            f"callback={self.day_metric_upload_scheduler_executor_name()}"
        )
        return result

    def stop_day_metric_upload_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if self.day_metric_upload_scheduler:
            result = self.day_metric_upload_scheduler.stop()
        else:
            result = {"stopped": False, "running": False, "reason": "not_initialized"}
        self.add_system_log(
            f"[12项独立上传调度] {source}停止请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}"
        )
        return result

    def start_branch_power_upload_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if not self.branch_power_upload_scheduler:
            self.branch_power_upload_scheduler = self._build_branch_power_upload_scheduler()
        result = self.branch_power_upload_scheduler.start()
        self.add_system_log(
            f"[自动上传支路功率调度] {source}启动请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}, "
            f"executor_bound={self.is_branch_power_upload_scheduler_executor_bound()}, "
            f"callback={self.branch_power_upload_scheduler_executor_name()}"
        )
        return result

    def stop_branch_power_upload_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if self.branch_power_upload_scheduler:
            result = self.branch_power_upload_scheduler.stop()
        else:
            result = {"stopped": False, "running": False, "reason": "not_initialized"}
        self.add_system_log(
            f"[自动上传支路功率调度] {source}停止请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}"
        )
        return result

    def start_alarm_event_upload_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if not self.alarm_event_upload_scheduler:
            self.alarm_event_upload_scheduler = self._build_alarm_event_upload_scheduler()
        result = self.alarm_event_upload_scheduler.start()
        self.add_system_log(
            f"[告警信息上传调度] {source}启动请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}, "
            f"executor_bound={self.is_alarm_event_upload_scheduler_executor_bound()}, "
            f"callback={self.alarm_event_upload_scheduler_executor_name()}"
        )
        return result

    def stop_alarm_event_upload_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if self.alarm_event_upload_scheduler:
            result = self.alarm_event_upload_scheduler.stop()
        else:
            result = {"stopped": False, "running": False, "reason": "not_initialized"}
        self.add_system_log(
            f"[告警信息上传调度] {source}停止请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}"
        )
        return result

    def start_system_screenshot_upload_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if not self.system_screenshot_upload_scheduler:
            self.system_screenshot_upload_scheduler = self._build_system_screenshot_upload_scheduler()
        result = self.system_screenshot_upload_scheduler.start()
        self.add_system_log(
            f"[系统截图上传调度] {source}启动请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}, "
            f"executor_bound={self.is_system_screenshot_upload_scheduler_executor_bound()}, "
            f"callback={self.system_screenshot_upload_scheduler_executor_name()}"
        )
        return result

    def rebuild_system_screenshot_upload_scheduler(self, source: str = "配置热重载") -> Dict[str, Any]:
        was_running = self.system_screenshot_upload_scheduler.is_running() if self.system_screenshot_upload_scheduler else False
        if self.system_screenshot_upload_scheduler:
            self.system_screenshot_upload_scheduler.stop()
        self.system_screenshot_upload_scheduler = self._build_system_screenshot_upload_scheduler()
        if self.system_screenshot_upload_scheduler_callback:
            self.system_screenshot_upload_scheduler.run_callback = self.system_screenshot_upload_scheduler_callback
        screenshot_cfg = self.runtime_config.get("system_screenshot_upload", {})
        if not isinstance(screenshot_cfg, dict):
            screenshot_cfg = {}
        scheduler_cfg = screenshot_cfg.get("scheduler", {})
        if not isinstance(scheduler_cfg, dict):
            scheduler_cfg = {}
        should_start = was_running or bool(scheduler_cfg.get("auto_start_in_gui", False))
        action: Dict[str, Any] = {"started": False, "running": False, "reason": "not_auto_started"}
        if should_start:
            action = self.start_system_screenshot_upload_scheduler(source=source)
        self.add_system_log(
            "[系统截图上传调度] 已按最新配置重建: "
            f"was_running={was_running}, auto_start={bool(scheduler_cfg.get('auto_start_in_gui', False))}, "
            f"action={action}"
        )
        return {
            "reloaded": True,
            "was_running": was_running,
            "auto_start_in_gui": bool(scheduler_cfg.get("auto_start_in_gui", False)),
            "action": action,
        }

    def stop_system_screenshot_upload_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if self.system_screenshot_upload_scheduler:
            result = self.system_screenshot_upload_scheduler.stop()
        else:
            result = {"stopped": False, "running": False, "reason": "not_initialized"}
        self.add_system_log(
            f"[系统截图上传调度] {source}停止请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}"
        )
        return result

    def start_system_screenshot_demand_poller(self, source: str = "手动") -> Dict[str, Any]:
        if not self.system_screenshot_demand_poller:
            self.system_screenshot_demand_poller = self._build_system_screenshot_demand_poller()
        result = self.system_screenshot_demand_poller.start()
        self.add_system_log(
            "[系统截图上传][同步需求] "
            f"{source}启动请求: reason={result.get('reason', '-')}, running={bool(result.get('running', False))}"
        )
        return result

    def stop_system_screenshot_demand_poller(self, source: str = "手动") -> Dict[str, Any]:
        if self.system_screenshot_demand_poller:
            result = self.system_screenshot_demand_poller.stop()
        else:
            result = {"ok": True, "running": False, "reason": "not_initialized"}
        self.add_system_log(
            "[系统截图上传][同步需求] "
            f"{source}停止请求: reason={result.get('reason', '-')}, running={bool(result.get('running', False))}"
        )
        return result

    def start_temperature_humidity_upload_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if not self.temperature_humidity_upload_scheduler:
            self.temperature_humidity_upload_scheduler = self._build_temperature_humidity_upload_scheduler()
        result = self.temperature_humidity_upload_scheduler.start()
        self.add_system_log(
            f"[空调温湿度上传调度] {source}启动请求: "
            f"原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}, "
            f"executor_bound={self.is_temperature_humidity_upload_scheduler_executor_bound()}, "
            f"callback={self.temperature_humidity_upload_scheduler_executor_name()}"
        )
        return result

    def rebuild_temperature_humidity_upload_scheduler(
        self,
        source: str = "配置热重载",
    ) -> Dict[str, Any]:
        was_running = (
            self.temperature_humidity_upload_scheduler.is_running()
            if self.temperature_humidity_upload_scheduler
            else False
        )
        if self.temperature_humidity_upload_scheduler:
            self.temperature_humidity_upload_scheduler.stop()
        self.temperature_humidity_upload_scheduler = self._build_temperature_humidity_upload_scheduler()
        if self.temperature_humidity_upload_scheduler_callback:
            self.temperature_humidity_upload_scheduler.run_callback = (
                self.temperature_humidity_upload_scheduler_callback
            )
        upload_cfg = self.runtime_config.get("temperature_humidity_upload", {})
        if not isinstance(upload_cfg, dict):
            upload_cfg = {}
        scheduler_cfg = upload_cfg.get("scheduler", {})
        if not isinstance(scheduler_cfg, dict):
            scheduler_cfg = {}
        should_start = was_running or bool(scheduler_cfg.get("auto_start_in_gui", False))
        action: Dict[str, Any] = {
            "started": False,
            "running": False,
            "reason": "not_auto_started",
        }
        if should_start:
            action = self.start_temperature_humidity_upload_scheduler(source=source)
        self.add_system_log(
            "[空调温湿度上传调度] 已按最新配置重建: "
            f"was_running={was_running}, "
            f"auto_start={bool(scheduler_cfg.get('auto_start_in_gui', False))}, "
            f"action={action}"
        )
        return {
            "reloaded": True,
            "was_running": was_running,
            "auto_start_in_gui": bool(scheduler_cfg.get("auto_start_in_gui", False)),
            "action": action,
        }

    def stop_temperature_humidity_upload_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if self.temperature_humidity_upload_scheduler:
            result = self.temperature_humidity_upload_scheduler.stop()
        else:
            result = {"stopped": False, "running": False, "reason": "not_initialized"}
        self.add_system_log(
            f"[空调温湿度上传调度] {source}停止请求: "
            f"原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}"
        )
        return result

    def start_monthly_change_report_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if not self.monthly_change_report_scheduler:
            self.monthly_change_report_scheduler = self._build_monthly_change_report_scheduler()
        result = self.monthly_change_report_scheduler.start()
        self.add_system_log(
            f"[月度变更统计表调度] {source}启动请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}, "
            f"executor_bound={self.is_monthly_change_report_scheduler_executor_bound()}, "
            f"callback={self.monthly_change_report_scheduler_executor_name()}"
        )
        return result

    def stop_monthly_change_report_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if self.monthly_change_report_scheduler:
            result = self.monthly_change_report_scheduler.stop()
        else:
            result = {"stopped": False, "running": False, "reason": "not_initialized"}
        self.add_system_log(
            f"[月度变更统计表调度] {source}停止请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}"
        )
        return result

    def start_top5_power_report_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if not self.top5_power_report_scheduler:
            self.top5_power_report_scheduler = self._build_top5_power_report_scheduler()
        result = self.top5_power_report_scheduler.start()
        self.add_system_log(
            f"[TOP5功率文件生成调度] {source}启动请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}, "
            f"executor_bound={self.is_top5_power_report_scheduler_executor_bound()}, "
            f"callback={self.top5_power_report_scheduler_executor_name()}"
        )
        return result

    def stop_top5_power_report_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if self.top5_power_report_scheduler:
            result = self.top5_power_report_scheduler.stop()
        else:
            result = {"stopped": False, "running": False, "reason": "not_initialized"}
        self.add_system_log(
            f"[TOP5功率文件生成调度] {source}停止请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}"
        )
        return result

    def start_alarm_rule_export_upload_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if not self.alarm_rule_export_upload_scheduler:
            self.alarm_rule_export_upload_scheduler = self._build_alarm_rule_export_upload_scheduler()
        result = self.alarm_rule_export_upload_scheduler.start()
        self.add_system_log(
            f"[告警规则附件上传调度] {source}启动请求: "
            f"原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}, "
            f"executor_bound={self.is_alarm_rule_export_upload_scheduler_executor_bound()}, "
            f"callback={self.alarm_rule_export_upload_scheduler_executor_name()}"
        )
        return result

    def stop_alarm_rule_export_upload_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if self.alarm_rule_export_upload_scheduler:
            result = self.alarm_rule_export_upload_scheduler.stop()
        else:
            result = {"stopped": False, "running": False, "reason": "not_initialized"}
        self.add_system_log(
            f"[告警规则附件上传调度] {source}停止请求: "
            f"原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}"
        )
        return result

    def start_monthly_event_report_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if not self.monthly_event_report_scheduler:
            self.monthly_event_report_scheduler = self._build_monthly_event_report_scheduler()
        result = self.monthly_event_report_scheduler.start()
        self.add_system_log(
            f"[月度事件统计表调度] {source}启动请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}, "
            f"executor_bound={self.is_monthly_event_report_scheduler_executor_bound()}, "
            f"callback={self.monthly_event_report_scheduler_executor_name()}"
        )
        return result

    def stop_monthly_event_report_scheduler(self, source: str = "手动") -> Dict[str, Any]:
        if self.monthly_event_report_scheduler:
            result = self.monthly_event_report_scheduler.stop()
        else:
            result = {"stopped": False, "running": False, "reason": "not_initialized"}
        self.add_system_log(
            f"[月度事件统计表调度] {source}停止请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}"
        )
        return result

    def shutdown_scheduler_orchestrator(self, source: str = "关闭自动") -> Dict[str, Any]:
        if not self.scheduler_orchestrator:
            return {"stopped": False, "running": False, "reason": "not_initialized"}
        try:
            self.scheduler_orchestrator.shutdown()
            return {"stopped": True, "running": False, "reason": "stopped", "source": source}
        except Exception as exc:  # noqa: BLE001
            self.add_system_log(f"[调度] {source}停止 APScheduler 编排器失败: {exc}")
            return {"stopped": False, "running": True, "reason": "failed", "error": str(exc)}

    def start_updater(self, source: str = "自动") -> Dict[str, Any]:
        self.ensure_updater_service()
        result = self.updater_service.start()
        self.add_system_log(
            f"[更新] {source}启动请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}"
        )
        return result

    def ensure_updater_service(self) -> UpdaterService:
        if not self.updater_service:
            self.updater_service = self._build_updater_service()
            if self.updater_restart_callback:
                self.updater_service.restart_callback = self.updater_restart_callback
        return self.updater_service

    def stop_updater(self, source: str = "自动") -> Dict[str, Any]:
        if self.updater_service:
            result = self.updater_service.stop()
        else:
            result = {"stopped": False, "running": False, "reason": "not_initialized"}
        self.add_system_log(
            f"[更新] {source}停止请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}"
        )
        return result

    @staticmethod
    def _shared_bridge_reason_text(reason: Any) -> str:
        return AppContainer._runtime_action_reason_text(reason)

    def start_shared_bridge(self, source: str = "自动") -> Dict[str, Any]:
        self._ensure_shared_bridge_service_matches_configured_role()
        if not self.shared_bridge_service:
            self.shared_bridge_service = self._build_shared_bridge_service()
        result = self.shared_bridge_service.start()
        self.add_system_log(
            f"[共享桥接] {source}启动请求: 原因={self._shared_bridge_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}"
        )
        return result

    def stop_shared_bridge(self, source: str = "自动") -> Dict[str, Any]:
        if self.shared_bridge_service:
            result = self.shared_bridge_service.stop()
        else:
            result = {"stopped": False, "running": False, "reason": "not_initialized"}
        self.add_system_log(
            f"[共享桥接] {source}停止请求: 原因={self._shared_bridge_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}"
        )
        return result

    def deployment_snapshot(self) -> Dict[str, Any]:
        configured = self._configured_deployment_snapshot()
        if not self.shared_bridge_service:
            return configured
        if not self.runtime_services_armed:
            return configured
        runtime_snapshot = self._shared_bridge_runtime_deployment_snapshot()
        if not isinstance(runtime_snapshot, dict):
            return configured
        configured_role_mode = normalize_role_mode(configured.get("role_mode", ""))
        runtime_role_mode = normalize_role_mode(runtime_snapshot.get("role_mode", ""))
        if (
            configured_role_mode in {"internal", "external"}
            and runtime_role_mode in {"internal", "external"}
            and configured_role_mode != runtime_role_mode
        ):
            return configured
        return {
            **configured,
            **{
                "role_mode": str(runtime_role_mode or configured.get("role_mode", "")).strip().lower(),
                "node_id": str(runtime_snapshot.get("node_id", "") or configured.get("node_id", "")).strip(),
                "node_label": str(runtime_snapshot.get("node_label", "") or configured.get("node_label", "")).strip(),
            },
        }

    def shared_bridge_snapshot(self, *, mode: str = "external_full") -> Dict[str, Any]:
        if not self.shared_bridge_service:
            deployment = self.deployment_snapshot()
            runtime_shared_bridge = {}
            if isinstance(self.runtime_config, dict):
                runtime_shared_bridge = self.runtime_config.get("shared_bridge", {})
            if not isinstance(runtime_shared_bridge, dict) or not runtime_shared_bridge:
                common_cfg = self.config.get("common", {}) if isinstance(self.config, dict) else {}
                runtime_shared_bridge = common_cfg.get("shared_bridge", {}) if isinstance(common_cfg, dict) else {}
            resolved_bridge = resolve_shared_bridge_paths(runtime_shared_bridge, deployment.get("role_mode"))
            bridge_enabled = bool(resolved_bridge.get("enabled", False))
            bridge_root = str(resolved_bridge.get("root_dir", "") or "").strip()
            bridge_active = bool(bridge_enabled and bridge_root)
            snapshot = {
                "enabled": bridge_enabled,
                "role_mode": str(deployment.get("role_mode", "") or "").strip(),
                "root_dir": bridge_root,
                "db_status": "stopped" if bridge_active else "disabled",
                "last_error": "",
                "last_poll_at": "",
                "last_cleanup_at": "",
                "cleanup_deleted_tasks": 0,
                "cleanup_deleted_entries": 0,
                "cleanup_deleted_files": 0,
                "pending_internal": 0,
                "pending_external": 0,
                "problematic": 0,
                "task_count": 0,
                "node_count": 0,
                "node_heartbeat_ok": False,
                "agent_status": "stopped" if bridge_active else "disabled",
                "background_task_count": 0,
                "background_running_count": 0,
                "background_tasks": [],
                "heartbeat_interval_sec": 5,
                "poll_interval_sec": 2,
                "internal_alert_status": {
                    "buildings": [],
                    "active_count": 0,
                    "last_notified_at": "",
                },
            }
        else:
            snapshot = self.shared_bridge_service.get_health_snapshot(mode=mode)
            if str(mode or "").strip().lower() == "external_full":
                try:
                    internal_source_cache = (
                        snapshot.get("internal_source_cache", {})
                        if isinstance(snapshot.get("internal_source_cache", {}), dict)
                        else {}
                    )
                    display_overview = (
                        internal_source_cache.get("display_overview", {})
                        if isinstance(internal_source_cache.get("display_overview", {}), dict)
                        else {}
                    )
                    if display_overview:
                        tasks = []
                        get_cached_tasks = getattr(self.shared_bridge_service, "get_cached_tasks", None)
                        if callable(get_cached_tasks):
                            tasks = get_cached_tasks(limit=60)
                        if not tasks:
                            list_tasks = getattr(self.shared_bridge_service, "list_tasks", None)
                            if callable(list_tasks):
                                tasks = list_tasks(limit=60)
                        if tasks:
                            internal_source_cache = dict(internal_source_cache)
                            internal_source_cache["display_overview"] = apply_external_source_cache_backfill_overlays(
                                display_overview,
                                tasks,
                            )
                            snapshot = dict(snapshot)
                            snapshot["internal_source_cache"] = internal_source_cache
                except Exception:
                    pass
        role_mode = str(snapshot.get("role_mode", "") or self.deployment_snapshot().get("role_mode", "")).strip().lower()
        if role_mode != "internal":
            snapshot = dict(snapshot)
            snapshot["internal_download_pool"] = {
                "enabled": False,
                "browser_ready": False,
                "page_slots": [],
                "active_buildings": [],
                "last_error": "",
            }
        return snapshot

    def alert_log_uploader_snapshot(self) -> Dict[str, Any]:
        if not self.alert_log_uploader:
            return {
                "running": False,
                "pending_lines": 0,
                "queue_file_size_bytes": 0,
                "oldest_pending_at": "",
                "last_flush_at": "",
                "last_error": "",
            }
        return self.alert_log_uploader.runtime_snapshot()

    def task_engine_snapshot(self) -> Dict[str, Any]:
        return self.job_service.task_engine_runtime_snapshot()

    def updater_snapshot(self) -> Dict[str, Any]:
        if not self.updater_service:
            return {
                "running": False,
                "last_check_at": "",
                "last_result": "",
                "last_error": "",
                "local_version": "",
                "remote_version": "",
                "update_mode": "patch_zip",
                "app_root_dir": "",
                "persistent_user_data_dir": "",
                "git_available": False,
                "git_repo_detected": False,
                "branch": "",
                "local_commit": "",
                "remote_commit": "",
                "worktree_dirty": False,
                "dirty_files": [],
                "source_kind": "remote",
                "source_label": "远端正式更新源",
                "local_release_revision": 0,
                "remote_release_revision": 0,
                "update_available": False,
                "force_apply_available": False,
                "restart_required": False,
                "dependency_sync_status": "idle",
                "dependency_sync_error": "",
                "dependency_sync_at": "",
                "queued_apply": {
                    "queued": False,
                    "mode": "",
                    "queued_at": "",
                    "reason": "",
                },
                "state_path": "",
                "mirror_ready": False,
                "mirror_version": "",
                "mirror_manifest_path": "",
                "last_publish_at": "",
                "last_publish_error": "",
                "approved_commit": "",
                "approved_manifest": {},
                "internal_peer": {},
            }
        return self.updater_service.get_runtime_snapshot()

    def shared_root_diagnostic_snapshot(
        self,
        *,
        shared_bridge_snapshot: Dict[str, Any] | None = None,
        updater_snapshot: Dict[str, Any] | None = None,
    ) -> Dict[str, Any]:
        deployment = self.deployment_snapshot()
        role_mode = str(deployment.get("role_mode", "") or "").strip().lower()
        role_label = str(deployment.get("node_label", "") or "").strip() or (
            "内网端" if role_mode == "internal" else "外网端" if role_mode == "external" else "当前角色"
        )
        runtime_shared_bridge = {}
        if isinstance(self.runtime_config, dict):
            runtime_shared_bridge = self.runtime_config.get("shared_bridge", {})
        if not isinstance(runtime_shared_bridge, dict) or not runtime_shared_bridge:
            common_cfg = self.config.get("common", {}) if isinstance(self.config, dict) else {}
            runtime_shared_bridge = common_cfg.get("shared_bridge", {}) if isinstance(common_cfg, dict) else {}
        resolved_bridge = resolve_shared_bridge_paths(runtime_shared_bridge, role_mode)
        internal_root = normalize_windows_path_text(resolved_bridge.get("internal_root_dir", ""))
        external_root = normalize_windows_path_text(resolved_bridge.get("external_root_dir", ""))
        active_root = normalize_windows_path_text(resolved_bridge.get("root_dir", ""))

        bridge_snapshot = dict(shared_bridge_snapshot) if isinstance(shared_bridge_snapshot, dict) else {}
        bridge_runtime_root = normalize_windows_path_text(bridge_snapshot.get("root_dir", "")) or active_root
        updater_runtime = dict(updater_snapshot) if isinstance(updater_snapshot, dict) else {}
        updater_root = ""
        if self.updater_service is not None:
            updater_root = normalize_windows_path_text(getattr(self.updater_service, "shared_bridge_root", ""))
        if not updater_root:
            updater_root = active_root

        internal_canonical = canonicalize_windows_path_for_compare(internal_root)
        external_canonical = canonicalize_windows_path_for_compare(external_root)
        active_canonical = canonicalize_windows_path_for_compare(bridge_runtime_root)
        updater_canonical = canonicalize_windows_path_for_compare(updater_root)

        configured_complete = bool(internal_root and external_root and active_root)
        internal_external_consistent = bool(
            internal_canonical and external_canonical and internal_canonical == external_canonical
        )
        active_matches_role = bool(
            active_canonical
            and (
                windows_paths_point_to_same_location(active_root, internal_root if role_mode == "internal" else external_root)
                if role_mode in {"internal", "external"}
                else False
            )
        )
        updater_matches_bridge = bool(
            active_canonical and updater_canonical and active_canonical == updater_canonical
        )
        alias_same_root = internal_external_consistent and internal_root != external_root

        tone = "success"
        status = "consistent"
        status_text = "共享目录配置一致"
        summary_text = "内外网与更新镜像当前都指向同一共享目录。"
        if not configured_complete:
            tone = "danger"
            status = "misconfigured"
            status_text = "共享目录配置不完整"
            summary_text = "内网、外网或当前角色的共享目录配置仍有缺失。"
        elif not internal_external_consistent:
            tone = "danger"
            status = "mismatch"
            status_text = "内外网共享目录不一致"
            summary_text = "内网和外网当前配置指向了不同共享目录，补采与跟随更新会失效。"
        elif not active_matches_role:
            tone = "danger"
            status = "role_mismatch"
            status_text = "当前角色共享目录异常"
            summary_text = "当前角色运行时使用的共享目录与角色配置不一致，请检查角色切换后的配置。"
        elif not updater_matches_bridge:
            tone = "warning"
            status = "updater_mismatch"
            status_text = "更新镜像目录与共享桥接目录不一致"
            summary_text = "更新链和共享桥接当前没有落到同一共享目录，自动跟随更新可能失效。"
        elif alias_same_root:
            tone = "info"
            status = "alias_match"
            status_text = "路径写法不同但目录一致"
            summary_text = "内外网路径文本不同，例如映射盘与 UNC，但归一后仍是同一共享目录。"

        return {
            "role_mode": role_mode,
            "role_label": role_label,
            "status": status,
            "status_text": status_text,
            "tone": tone,
            "summary_text": summary_text,
            "source_kind": str(updater_runtime.get("source_kind", "") or ""),
            "paths": [
                {
                    "key": "internal_root",
                    "label": "内网共享目录",
                    "path": internal_root,
                    "canonical_path": resolve_windows_network_path(internal_root),
                },
                {
                    "key": "external_root",
                    "label": "外网共享目录",
                    "path": external_root,
                    "canonical_path": resolve_windows_network_path(external_root),
                },
                {
                    "key": "active_root",
                    "label": "当前角色共享目录",
                    "path": bridge_runtime_root,
                    "canonical_path": resolve_windows_network_path(bridge_runtime_root),
                },
                {
                    "key": "updater_root",
                    "label": "更新镜像共享目录",
                    "path": updater_root,
                    "canonical_path": resolve_windows_network_path(updater_root),
                },
            ],
            "items": [
                {
                    "label": "当前角色",
                    "value": role_label,
                    "tone": "info",
                },
                {
                    "label": "路径一致性",
                    "value": status_text,
                    "tone": tone,
                },
                {
                    "label": "共享桥接目录",
                    "value": bridge_runtime_root or "未配置",
                    "tone": "success" if bridge_runtime_root else "danger",
                },
                {
                    "label": "更新镜像目录",
                    "value": updater_root or "未配置",
                    "tone": "success" if updater_root else "danger",
                },
            ],
            "notes": [
                "当前角色运行值和 updater 实际共享目录都来自后端运行时，不是前端推测值。",
                "若内外网目录文本不同但状态为“路径写法不同但目录一致”，通常是映射盘和 UNC 的正常差异。",
            ],
        }

    def start_alert_log_uploader(self, source: str = "自动") -> Dict[str, Any]:
        if not self.alert_log_uploader:
            return {"started": False, "running": False, "reason": "not_initialized"}
        result = self.alert_log_uploader.start()
        self.add_system_log(
            f"[系统告警上报] {source}启动请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}",
            source="uploader",
            suppress_alert_upload=True,
        )
        return result

    def stop_alert_log_uploader(self, source: str = "自动") -> Dict[str, Any]:
        if not self.alert_log_uploader:
            return {"stopped": False, "running": False, "reason": "not_initialized"}
        result = self.alert_log_uploader.stop()
        self.add_system_log(
            f"[系统告警上报] {source}停止请求: 原因={self._runtime_action_reason_text(result.get('reason', '-'))}, "
            f"running={bool(result.get('running', False))}",
            source="uploader",
            suppress_alert_upload=True,
        )
        return result

    def scheduler_status(self) -> Dict[str, Any]:
        memory_fields = self.external_scheduler_runtime_memory_fields("auto_flow")
        if not self.scheduler:
            payload = {
                "enabled": False,
                "running": False,
                "status": "未初始化",
                "next_run_time": "",
                "last_check_at": "",
                "last_decision": "",
                "last_trigger_at": "",
                "last_trigger_result": "",
                "state_path": "",
                "state_exists": False,
                **memory_fields,
            }
            return self._record_scheduler_runtime_snapshot("auto_flow", "auto_flow", payload)
        runtime = self.scheduler.get_runtime_snapshot()
        payload = {
            "enabled": bool(self.scheduler.enabled),
            "status": self.scheduler.status_text(),
            "next_run_time": self.scheduler.next_run_text(),
            **runtime,
            **memory_fields,
        }
        return self._record_scheduler_runtime_snapshot("auto_flow", "auto_flow", payload)

    def handover_scheduler_status(self) -> Dict[str, Any]:
        memory_fields = self.external_scheduler_runtime_memory_fields("handover")
        if not self.handover_scheduler_manager:
            payload = {
                "enabled": False,
                "running": False,
                "status": "未初始化",
                "slots": {},
                "state_paths": {},
                **memory_fields,
            }
            return self._record_scheduler_runtime_snapshot("handover", "handover", payload)
        snapshot = self.handover_scheduler_manager.get_runtime_snapshot()
        payload = {
            **snapshot,
            **memory_fields,
        }
        return self._record_scheduler_runtime_snapshot("handover", "handover", payload)

    def handover_scheduler_diagnostics(self, limit: int = 50) -> Dict[str, Any]:
        if not self.handover_scheduler_manager:
            return {
                "ok": True,
                "config": {},
                "running": False,
                "status": "未初始化",
                "slots": {},
                "executor_bound": self.is_handover_scheduler_executor_bound(),
                "callback_name": self.handover_scheduler_executor_name(),
            }
        data = self.handover_scheduler_manager.get_diagnostics(limit=limit)
        data["ok"] = True
        data["executor_bound"] = self.is_handover_scheduler_executor_bound()
        data["callback_name"] = self.handover_scheduler_executor_name()
        return data

    def wet_bulb_collection_scheduler_status(self) -> Dict[str, Any]:
        memory_fields = self.external_scheduler_runtime_memory_fields("wet_bulb_collection")
        if not self.wet_bulb_collection_scheduler:
            payload = {
                "enabled": False,
                "running": False,
                "status": "未初始化",
                "next_run_time": "",
                "last_check_at": "",
                "last_decision": "",
                "last_trigger_at": "",
                "last_trigger_result": "",
                "state_path": "",
                "state_exists": False,
                **memory_fields,
            }
            return self._record_scheduler_runtime_snapshot("wet_bulb_collection", "wet_bulb_collection", payload)
        runtime = self.wet_bulb_collection_scheduler.get_runtime_snapshot()
        payload = {
            "enabled": bool(self.wet_bulb_collection_scheduler.enabled),
            **runtime,
            **memory_fields,
        }
        return self._record_scheduler_runtime_snapshot("wet_bulb_collection", "wet_bulb_collection", payload)

    def chiller_mode_upload_scheduler_status(self) -> Dict[str, Any]:
        memory_fields = self.external_scheduler_runtime_memory_fields("chiller_mode_upload")
        if not self.chiller_mode_upload_scheduler:
            payload = {
                "enabled": False,
                "running": False,
                "status": "未初始化",
                "next_run_time": "",
                "last_check_at": "",
                "last_decision": "",
                "last_trigger_at": "",
                "last_trigger_result": "",
                "state_path": "",
                "state_exists": False,
                **memory_fields,
            }
            return self._record_scheduler_runtime_snapshot("chiller_mode_upload", "chiller_mode_upload", payload)
        runtime = self.chiller_mode_upload_scheduler.get_runtime_snapshot()
        payload = {
            "enabled": bool(self.chiller_mode_upload_scheduler.enabled),
            **runtime,
            **memory_fields,
        }
        return self._record_scheduler_runtime_snapshot("chiller_mode_upload", "chiller_mode_upload", payload)

    def day_metric_upload_scheduler_status(self) -> Dict[str, Any]:
        memory_fields = self.external_scheduler_runtime_memory_fields("day_metric_upload")
        if not self.day_metric_upload_scheduler:
            payload = {
                "enabled": False,
                "running": False,
                "status": "未初始化",
                "next_run_time": "",
                "last_check_at": "",
                "last_decision": "",
                "last_trigger_at": "",
                "last_trigger_result": "",
                "state_path": "",
                "state_exists": False,
                **memory_fields,
            }
            return self._record_scheduler_runtime_snapshot("day_metric_upload", "day_metric_upload", payload)
        runtime = self.day_metric_upload_scheduler.get_runtime_snapshot()
        payload = {
            "enabled": bool(self.day_metric_upload_scheduler.enabled),
            "status": self.day_metric_upload_scheduler.status_text(),
            "next_run_time": self.day_metric_upload_scheduler.next_run_text(),
            **runtime,
            **memory_fields,
        }
        return self._record_scheduler_runtime_snapshot("day_metric_upload", "day_metric_upload", payload)

    def branch_power_upload_scheduler_status(self) -> Dict[str, Any]:
        memory_fields = self.external_scheduler_runtime_memory_fields("branch_power_upload")
        if not self.branch_power_upload_scheduler:
            payload = {
                "enabled": False,
                "running": False,
                "status": "未初始化",
                "next_run_time": "",
                "last_check_at": "",
                "last_decision": "",
                "last_trigger_at": "",
                "last_trigger_result": "",
                "state_path": "",
                "state_exists": False,
                **memory_fields,
            }
            return self._record_scheduler_runtime_snapshot("branch_power_upload", "branch_power_upload", payload)
        runtime = self.branch_power_upload_scheduler.get_runtime_snapshot()
        scheduler_cfg = dict(getattr(self.branch_power_upload_scheduler, "cfg", {}) or {})
        payload = {
            "enabled": bool(self.branch_power_upload_scheduler.enabled),
            "status": self.branch_power_upload_scheduler.status_text(),
            "next_run_time": self.branch_power_upload_scheduler.next_run_text(),
            "interval_minutes": int(scheduler_cfg.get("interval_minutes", 0) or 0),
            "minute_offset": int(scheduler_cfg.get("minute_offset", 0) or 0),
            "check_interval_sec": int(scheduler_cfg.get("check_interval_sec", 0) or 0),
            **runtime,
            **memory_fields,
        }
        return self._record_scheduler_runtime_snapshot("branch_power_upload", "branch_power_upload", payload)

    def alarm_event_upload_scheduler_status(self) -> Dict[str, Any]:
        memory_fields = self.external_scheduler_runtime_memory_fields("alarm_event_upload")
        if not self.alarm_event_upload_scheduler:
            payload = {
                "enabled": False,
                "running": False,
                "status": "未初始化",
                "next_run_time": "",
                "last_check_at": "",
                "last_decision": "",
                "last_trigger_at": "",
                "last_trigger_result": "",
                "state_path": "",
                "state_exists": False,
                **memory_fields,
            }
            return self._record_scheduler_runtime_snapshot("alarm_event_upload", "alarm_event_upload", payload)
        runtime = self.alarm_event_upload_scheduler.get_runtime_snapshot()
        payload = {
            "enabled": bool(self.alarm_event_upload_scheduler.enabled),
            "status": self.alarm_event_upload_scheduler.status_text(),
            "next_run_time": self.alarm_event_upload_scheduler.next_run_text(),
            **runtime,
            **memory_fields,
        }
        return self._record_scheduler_runtime_snapshot("alarm_event_upload", "alarm_event_upload", payload)

    def system_screenshot_upload_scheduler_status(self) -> Dict[str, Any]:
        memory_fields = self.external_scheduler_runtime_memory_fields("system_screenshot_upload")
        demand_poll_status = (
            self.system_screenshot_demand_poller.status_snapshot()
            if self.system_screenshot_demand_poller
            else {
                "enabled": False,
                "running": False,
                "last_poll_at": "",
                "last_hit_count": 0,
                "last_submitted_job_id": "",
                "last_error": "",
                "last_decision": "未初始化",
            }
        )
        if not self.system_screenshot_upload_scheduler:
            payload = {
                "enabled": False,
                "running": False,
                "status": "未初始化",
                "next_run_time": "",
                "last_check_at": "",
                "last_decision": "",
                "last_trigger_at": "",
                "last_trigger_result": "",
                "state_path": "",
                "state_exists": False,
                "demand_poll": demand_poll_status,
                **memory_fields,
            }
            return self._record_scheduler_runtime_snapshot(
                "system_screenshot_upload",
                "system_screenshot_upload",
                payload,
            )
        runtime = self.system_screenshot_upload_scheduler.get_runtime_snapshot()
        payload = {
            "enabled": bool(self.system_screenshot_upload_scheduler.enabled),
            "status": self.system_screenshot_upload_scheduler.status_text(),
            "next_run_time": self.system_screenshot_upload_scheduler.next_run_text(),
            "demand_poll": demand_poll_status,
            **runtime,
            **memory_fields,
        }
        return self._record_scheduler_runtime_snapshot(
            "system_screenshot_upload",
            "system_screenshot_upload",
            payload,
        )

    def temperature_humidity_upload_scheduler_status(self) -> Dict[str, Any]:
        memory_fields = self.external_scheduler_runtime_memory_fields("temperature_humidity_upload")
        if not self.temperature_humidity_upload_scheduler:
            payload = {
                "enabled": False,
                "running": False,
                "status": "未初始化",
                "next_run_time": "",
                "last_check_at": "",
                "last_decision": "",
                "last_trigger_at": "",
                "last_trigger_result": "",
                "state_path": "",
                "state_exists": False,
                **memory_fields,
            }
            return self._record_scheduler_runtime_snapshot(
                "temperature_humidity_upload",
                "temperature_humidity_upload",
                payload,
            )
        runtime = self.temperature_humidity_upload_scheduler.get_runtime_snapshot()
        payload = {
            "enabled": bool(self.temperature_humidity_upload_scheduler.enabled),
            "status": self.temperature_humidity_upload_scheduler.status_text(),
            "next_run_time": self.temperature_humidity_upload_scheduler.next_run_text(),
            **runtime,
            **memory_fields,
        }
        return self._record_scheduler_runtime_snapshot(
            "temperature_humidity_upload",
            "temperature_humidity_upload",
            payload,
        )

    def top5_power_report_scheduler_status(self) -> Dict[str, Any]:
        memory_fields = self.external_scheduler_runtime_memory_fields("top5_power_report")
        if not self.top5_power_report_scheduler:
            payload = {
                "enabled": False,
                "running": False,
                "status": "未初始化",
                "next_run_time": "",
                "last_check_at": "",
                "last_decision": "",
                "last_trigger_at": "",
                "last_trigger_result": "",
                "state_path": "",
                "state_exists": False,
                **memory_fields,
            }
            return self._record_scheduler_runtime_snapshot("top5_power_report", "top5_power_report", payload)
        runtime = self.top5_power_report_scheduler.get_runtime_snapshot()
        payload = {
            "enabled": bool(self.top5_power_report_scheduler.enabled),
            **runtime,
            **memory_fields,
        }
        return self._record_scheduler_runtime_snapshot("top5_power_report", "top5_power_report", payload)

    def alarm_rule_export_upload_scheduler_status(self) -> Dict[str, Any]:
        memory_fields = self.external_scheduler_runtime_memory_fields("alarm_rule_export_upload")
        if not self.alarm_rule_export_upload_scheduler:
            payload = {
                "enabled": False,
                "running": False,
                "status": "未初始化",
                "next_run_time": "",
                "last_check_at": "",
                "last_decision": "",
                "last_trigger_at": "",
                "last_trigger_result": "",
                "state_path": "",
                "state_exists": False,
                **memory_fields,
            }
            return self._record_scheduler_runtime_snapshot(
                "alarm_rule_export_upload", "alarm_rule_export_upload", payload
            )
        payload = {
            "enabled": bool(self.alarm_rule_export_upload_scheduler.enabled),
            **self.alarm_rule_export_upload_scheduler.get_runtime_snapshot(),
            **memory_fields,
        }
        return self._record_scheduler_runtime_snapshot(
            "alarm_rule_export_upload", "alarm_rule_export_upload", payload
        )

    def monthly_event_report_scheduler_status(self) -> Dict[str, Any]:
        memory_fields = self.external_scheduler_runtime_memory_fields("monthly_event_report")
        if not self.monthly_event_report_scheduler:
            payload = {
                "enabled": False,
                "running": False,
                "status": "未初始化",
                "next_run_time": "",
                "last_check_at": "",
                "last_decision": "",
                "last_trigger_at": "",
                "last_trigger_result": "",
                "state_path": "",
                "state_exists": False,
                **memory_fields,
            }
            return self._record_scheduler_runtime_snapshot("monthly_event_report", "monthly_event_report", payload)
        runtime = self.monthly_event_report_scheduler.get_runtime_snapshot()
        payload = {
            "enabled": bool(self.monthly_event_report_scheduler.enabled),
            **runtime,
            **memory_fields,
        }
        return self._record_scheduler_runtime_snapshot("monthly_event_report", "monthly_event_report", payload)

    def monthly_change_report_scheduler_status(self) -> Dict[str, Any]:
        memory_fields = self.external_scheduler_runtime_memory_fields("monthly_change_report")
        if not self.monthly_change_report_scheduler:
            payload = {
                "enabled": False,
                "running": False,
                "status": "未初始化",
                "next_run_time": "",
                "last_check_at": "",
                "last_decision": "",
                "last_trigger_at": "",
                "last_trigger_result": "",
                "state_path": "",
                "state_exists": False,
                **memory_fields,
            }
            return self._record_scheduler_runtime_snapshot("monthly_change_report", "monthly_change_report", payload)
        runtime = self.monthly_change_report_scheduler.get_runtime_snapshot()
        payload = {
            "enabled": bool(self.monthly_change_report_scheduler.enabled),
            **runtime,
            **memory_fields,
        }
        return self._record_scheduler_runtime_snapshot("monthly_change_report", "monthly_change_report", payload)

    def record_wet_bulb_collection_external_run(
        self,
        *,
        status: str,
        source: str,
        detail: str = "",
        duration_ms: int = 0,
    ) -> None:
        if not self.wet_bulb_collection_scheduler:
            return
        self.wet_bulb_collection_scheduler.record_external_run(
            status=status,
            source=source,
            detail=detail,
            duration_ms=duration_ms,
        )

    def record_chiller_mode_upload_external_run(
        self,
        *,
        status: str,
        source: str,
        detail: str = "",
        duration_ms: int = 0,
    ) -> None:
        if not self.chiller_mode_upload_scheduler:
            return
        self.chiller_mode_upload_scheduler.record_external_run(
            status=status,
            source=source,
            detail=detail,
            duration_ms=duration_ms,
        )

    def record_alarm_event_upload_external_run(
        self,
        *,
        status: str,
        source: str,
        detail: str = "",
        duration_ms: int = 0,
    ) -> None:
        if not self.alarm_event_upload_scheduler:
            return
        self.alarm_event_upload_scheduler.record_external_run(
            status=status,
            source=source,
            detail=detail,
            duration_ms=duration_ms,
        )

    def record_auto_flow_external_run(
        self,
        *,
        status: str,
        source: str,
        detail: str = "",
        duration_ms: int = 0,
    ) -> None:
        if not self.scheduler:
            return
        self.scheduler.record_external_run(
            status=status,
            source=source,
            detail=detail,
            duration_ms=duration_ms,
        )

    def record_day_metric_upload_external_run(
        self,
        *,
        status: str,
        source: str,
        detail: str = "",
        duration_ms: int = 0,
    ) -> None:
        if not self.day_metric_upload_scheduler:
            return
        self.day_metric_upload_scheduler.record_external_run(
            status=status,
            source=source,
            detail=detail,
            duration_ms=duration_ms,
        )

    def record_branch_power_upload_external_run(
        self,
        *,
        status: str,
        source: str,
        detail: str = "",
        duration_ms: int = 0,
    ) -> None:
        if not self.branch_power_upload_scheduler:
            return
        self.branch_power_upload_scheduler.record_external_run(
            status=status,
            source=source,
            detail=detail,
            duration_ms=duration_ms,
        )

    def record_system_screenshot_upload_external_run(
        self,
        *,
        status: str,
        source: str,
        detail: str = "",
        duration_ms: int = 0,
    ) -> None:
        if not self.system_screenshot_upload_scheduler:
            return
        self.system_screenshot_upload_scheduler.record_external_run(
            status=status,
            source=source,
            detail=detail,
            duration_ms=duration_ms,
        )

    def record_temperature_humidity_upload_external_run(
        self,
        *,
        status: str,
        source: str,
        detail: str = "",
        duration_ms: int = 0,
    ) -> None:
        if not self.temperature_humidity_upload_scheduler:
            return
        self.temperature_humidity_upload_scheduler.record_external_run(
            status=status,
            source=source,
            detail=detail,
            duration_ms=duration_ms,
        )

    def record_monthly_event_report_external_run(
        self,
        *,
        status: str,
        source: str,
        detail: str = "",
        duration_ms: int = 0,
    ) -> None:
        if not self.monthly_event_report_scheduler:
            return
        self.monthly_event_report_scheduler.record_external_run(
            status=status,
            source=source,
            detail=detail,
            duration_ms=duration_ms,
        )

    def record_monthly_change_report_external_run(
        self,
        *,
        status: str,
        source: str,
        detail: str = "",
        duration_ms: int = 0,
    ) -> None:
        if not self.monthly_change_report_scheduler:
            return
        self.monthly_change_report_scheduler.record_external_run(
            status=status,
            source=source,
            detail=detail,
            duration_ms=duration_ms,
        )

    def _apply_runtime_config_snapshot(self, settings: Dict[str, Any]) -> None:
        self.config = copy.deepcopy(settings)
        configure_feishu_auth_source(lambda: self.config)
        self.runtime_config = adapt_runtime_config(self.config)
        self.runtime_config["_config_path"] = str(self.config_path)
        if self.config_runtime_service is not None:
            self.config_runtime_service.configure(self.config, self.runtime_config)
        self.job_service.update_log_buffer_size(int(self._console_cfg().get("log_buffer_size", 5000)))
        self.wifi_service = WifiSwitchService(self.runtime_config)
        self.job_service.configure_task_engine(
            runtime_config=self.runtime_config,
            app_dir=get_app_dir(),
            config_snapshot_getter=lambda: self.runtime_config,
            current_ssid_getter=lambda: self.wifi_service.current_ssid() if self.wifi_service else "",
        )

    def apply_config_snapshot(self, settings: Dict[str, Any], *, mode: str = "light") -> None:
        normalized_mode = str(mode or "light").strip().lower() or "light"
        if normalized_mode == "full":
            self.reload_config(settings)
            return
        if normalized_mode != "light":
            raise ValueError(f"unsupported config apply mode: {mode}")
        previous_inspection = copy.deepcopy(self.runtime_config.get("inspection_data_upload", {}))
        previous_role = self._configured_deployment_snapshot().get("role_mode")
        self._apply_runtime_config_snapshot(settings)
        if self.inspection_data_upload_scheduler and (
            previous_inspection != self.runtime_config.get("inspection_data_upload", {})
            or previous_role != self._configured_deployment_snapshot().get("role_mode")
        ):
            self.rebuild_inspection_data_upload_scheduler()

    def reload_config(self, settings: Dict[str, Any]) -> None:
        self._apply_runtime_config_snapshot(settings)

        was_running = self.scheduler.is_running() if self.scheduler else False
        was_handover_running = (
            self.handover_scheduler_manager.is_running() if self.handover_scheduler_manager else False
        )
        was_wet_bulb_running = (
            self.wet_bulb_collection_scheduler.is_running() if self.wet_bulb_collection_scheduler else False
        )
        was_chiller_mode_upload_running = (
            self.chiller_mode_upload_scheduler.is_running() if self.chiller_mode_upload_scheduler else False
        )
        was_day_metric_upload_running = (
            self.day_metric_upload_scheduler.is_running() if self.day_metric_upload_scheduler else False
        )
        was_branch_power_upload_running = (
            self.branch_power_upload_scheduler.is_running() if self.branch_power_upload_scheduler else False
        )
        was_alarm_event_upload_running = (
            self.alarm_event_upload_scheduler.is_running() if self.alarm_event_upload_scheduler else False
        )
        was_system_screenshot_upload_running = (
            self.system_screenshot_upload_scheduler.is_running() if self.system_screenshot_upload_scheduler else False
        )
        was_temperature_humidity_upload_running = (
            self.temperature_humidity_upload_scheduler.is_running()
            if self.temperature_humidity_upload_scheduler
            else False
        )
        was_top5_power_report_running = (
            self.top5_power_report_scheduler.is_running() if self.top5_power_report_scheduler else False
        )
        was_alarm_rule_export_upload_running = (
            self.alarm_rule_export_upload_scheduler.is_running()
            if self.alarm_rule_export_upload_scheduler
            else False
        )
        was_monthly_change_report_running = (
            self.monthly_change_report_scheduler.is_running() if self.monthly_change_report_scheduler else False
        )
        was_monthly_event_report_running = (
            self.monthly_event_report_scheduler.is_running() if self.monthly_event_report_scheduler else False
        )
        was_alert_log_uploader_running = self.alert_log_uploader.is_running() if self.alert_log_uploader else False
        was_shared_bridge_running = self.shared_bridge_service.is_running() if self.shared_bridge_service else False
        previous_role_mode = (
            str(self.shared_bridge_service.get_deployment_snapshot().get("role_mode", "") or "").strip().lower()
            if self.shared_bridge_service
            else ""
        )
        self._stop_shared_bridge_for_rebuild()
        if self.scheduler:
            self.scheduler.stop()
        self.rebuild_inspection_data_upload_scheduler()
        if self.handover_scheduler_manager:
            self.handover_scheduler_manager.stop()
        if self.wet_bulb_collection_scheduler:
            self.wet_bulb_collection_scheduler.stop()
        if self.chiller_mode_upload_scheduler:
            self.chiller_mode_upload_scheduler.stop()
        if self.day_metric_upload_scheduler:
            self.day_metric_upload_scheduler.stop()
        if self.branch_power_upload_scheduler:
            self.branch_power_upload_scheduler.stop()
        if self.alarm_event_upload_scheduler:
            self.alarm_event_upload_scheduler.stop()
        if self.system_screenshot_upload_scheduler:
            self.system_screenshot_upload_scheduler.stop()
        if self.temperature_humidity_upload_scheduler:
            self.temperature_humidity_upload_scheduler.stop()
        if self.top5_power_report_scheduler:
            self.top5_power_report_scheduler.stop()
        if self.alarm_rule_export_upload_scheduler:
            self.alarm_rule_export_upload_scheduler.stop()
        if self.monthly_change_report_scheduler:
            self.monthly_change_report_scheduler.stop()
        if self.monthly_event_report_scheduler:
            self.monthly_event_report_scheduler.stop()
        if self.updater_service:
            self.updater_service.stop()
        if self.alert_log_uploader:
            self.alert_log_uploader.stop()
        self.scheduler = self._build_scheduler()
        self.handover_scheduler_manager = self._build_handover_scheduler_manager()
        self.wet_bulb_collection_scheduler = self._build_wet_bulb_collection_scheduler()
        self.chiller_mode_upload_scheduler = self._build_chiller_mode_upload_scheduler()
        self.day_metric_upload_scheduler = self._build_day_metric_upload_scheduler()
        self.branch_power_upload_scheduler = self._build_branch_power_upload_scheduler()
        self.alarm_event_upload_scheduler = self._build_alarm_event_upload_scheduler()
        self.system_screenshot_upload_scheduler = self._build_system_screenshot_upload_scheduler()
        self.temperature_humidity_upload_scheduler = self._build_temperature_humidity_upload_scheduler()
        self.top5_power_report_scheduler = self._build_top5_power_report_scheduler()
        self.alarm_rule_export_upload_scheduler = self._build_alarm_rule_export_upload_scheduler()
        self.monthly_change_report_scheduler = self._build_monthly_change_report_scheduler()
        self.monthly_event_report_scheduler = self._build_monthly_event_report_scheduler()
        self.updater_service = self._build_updater_service()
        self.shared_bridge_service = self._build_shared_bridge_service()
        paths_cfg = self.runtime_config.get("paths", {}) if isinstance(self.runtime_config, dict) else {}
        runtime_state_root = str(paths_cfg.get("runtime_state_root", "") or "").strip() if isinstance(paths_cfg, dict) else ""
        self.alert_log_uploader = SystemAlertLogUploadService(
            config_getter=lambda: self.config,
            active_job_id_getter=self.job_service.active_job_id,
            emit_log=lambda text: self.add_system_log(
                text,
                source="uploader",
                suppress_alert_upload=True,
            ),
            runtime_state_root=runtime_state_root,
            mark_uploaded=self.mark_system_log_entries_uploaded,
        )
        if self.scheduler_callback:
            self.scheduler.run_callback = self.scheduler_callback
        if self.handover_scheduler_callback:
            self.handover_scheduler_manager.set_run_callback(self.handover_scheduler_callback)
        if self.wet_bulb_collection_scheduler_callback:
            self.wet_bulb_collection_scheduler.run_callback = self.wet_bulb_collection_scheduler_callback
        if self.chiller_mode_upload_scheduler_callback:
            self.chiller_mode_upload_scheduler.run_callback = self.chiller_mode_upload_scheduler_callback
        if self.day_metric_upload_scheduler_callback:
            self.day_metric_upload_scheduler.run_callback = self.day_metric_upload_scheduler_callback
        if self.branch_power_upload_scheduler_callback:
            self.branch_power_upload_scheduler.run_callback = self.branch_power_upload_scheduler_callback
        if self.alarm_event_upload_scheduler_callback:
            self.alarm_event_upload_scheduler.run_callback = self.alarm_event_upload_scheduler_callback
        if self.system_screenshot_upload_scheduler_callback:
            self.system_screenshot_upload_scheduler.run_callback = self.system_screenshot_upload_scheduler_callback
        if self.temperature_humidity_upload_scheduler_callback:
            self.temperature_humidity_upload_scheduler.run_callback = (
                self.temperature_humidity_upload_scheduler_callback
            )
        if self.top5_power_report_scheduler_callback:
            self.top5_power_report_scheduler.run_callback = self.top5_power_report_scheduler_callback
        if self.alarm_rule_export_upload_scheduler_callback:
            self.alarm_rule_export_upload_scheduler.run_callback = self.alarm_rule_export_upload_scheduler_callback
        if self.monthly_change_report_scheduler_callback:
            self.monthly_change_report_scheduler.run_callback = self.monthly_change_report_scheduler_callback
        if self.monthly_event_report_scheduler_callback:
            self.monthly_event_report_scheduler.run_callback = self.monthly_event_report_scheduler_callback
        if self.updater_restart_callback:
            self.updater_service.restart_callback = self.updater_restart_callback
        self.job_service.set_global_log_sink(
            lambda line: self.add_system_log(
                line,
                source="job",
                write_console=False,
            )
        )

        auto_start = bool(self.runtime_config.get("scheduler", {}).get("auto_start_in_gui", False))
        handover_cfg = self.runtime_config.get("handover_log", {})
        if not isinstance(handover_cfg, dict):
            handover_cfg = {}
        handover_scheduler_cfg = handover_cfg.get("scheduler", {})
        if not isinstance(handover_scheduler_cfg, dict):
            handover_scheduler_cfg = {}
        handover_auto_start = bool(handover_scheduler_cfg.get("auto_start_in_gui", False))
        wet_bulb_cfg = self.runtime_config.get("wet_bulb_collection", {})
        if not isinstance(wet_bulb_cfg, dict):
            wet_bulb_cfg = {}
        wet_bulb_scheduler_cfg = wet_bulb_cfg.get("scheduler", {})
        if not isinstance(wet_bulb_scheduler_cfg, dict):
            wet_bulb_scheduler_cfg = {}
        wet_bulb_auto_start = bool(wet_bulb_scheduler_cfg.get("auto_start_in_gui", False))
        chiller_mode_cfg = self.runtime_config.get("chiller_mode_upload", {})
        if not isinstance(chiller_mode_cfg, dict):
            chiller_mode_cfg = {}
        chiller_mode_scheduler_cfg = chiller_mode_cfg.get("scheduler", {})
        if not isinstance(chiller_mode_scheduler_cfg, dict):
            chiller_mode_scheduler_cfg = {}
        chiller_mode_auto_start = bool(chiller_mode_scheduler_cfg.get("auto_start_in_gui", False))
        day_metric_cfg = self.runtime_config.get("day_metric_upload", {})
        if not isinstance(day_metric_cfg, dict):
            day_metric_cfg = {}
        day_metric_scheduler_cfg = day_metric_cfg.get("scheduler", {})
        if not isinstance(day_metric_scheduler_cfg, dict):
            day_metric_scheduler_cfg = {}
        day_metric_auto_start = bool(day_metric_scheduler_cfg.get("auto_start_in_gui", False))
        features_cfg = self.config.get("features", {}) if isinstance(self.config, dict) else {}
        branch_power_cfg = features_cfg.get("branch_power_upload", {}) if isinstance(features_cfg, dict) else {}
        if not isinstance(branch_power_cfg, dict):
            branch_power_cfg = {}
        branch_power_scheduler_cfg = branch_power_cfg.get("scheduler", {})
        if not isinstance(branch_power_scheduler_cfg, dict):
            branch_power_scheduler_cfg = {}
        branch_power_auto_start = bool(branch_power_scheduler_cfg.get("auto_start_in_gui", False))
        alarm_event_cfg = self.runtime_config.get("alarm_export", {})
        if not isinstance(alarm_event_cfg, dict):
            alarm_event_cfg = {}
        alarm_event_scheduler_cfg = alarm_event_cfg.get("scheduler", {})
        if not isinstance(alarm_event_scheduler_cfg, dict):
            alarm_event_scheduler_cfg = {}
        alarm_event_auto_start = bool(alarm_event_scheduler_cfg.get("auto_start_in_gui", False))
        monthly_change_cfg = self.runtime_config.get("handover_log", {})
        if not isinstance(monthly_change_cfg, dict):
            monthly_change_cfg = {}
        monthly_change_report_cfg = monthly_change_cfg.get("monthly_change_report", {})
        if not isinstance(monthly_change_report_cfg, dict):
            monthly_change_report_cfg = {}
        monthly_change_scheduler_cfg = monthly_change_report_cfg.get("scheduler", {})
        if not isinstance(monthly_change_scheduler_cfg, dict):
            monthly_change_scheduler_cfg = {}
        monthly_change_auto_start = bool(monthly_change_scheduler_cfg.get("auto_start_in_gui", False))
        monthly_event_cfg = self.runtime_config.get("handover_log", {})
        if not isinstance(monthly_event_cfg, dict):
            monthly_event_cfg = {}
        monthly_event_report_cfg = monthly_event_cfg.get("monthly_event_report", {})
        if not isinstance(monthly_event_report_cfg, dict):
            monthly_event_report_cfg = {}
        monthly_event_scheduler_cfg = monthly_event_report_cfg.get("scheduler", {})
        if not isinstance(monthly_event_scheduler_cfg, dict):
            monthly_event_scheduler_cfg = {}
        monthly_event_auto_start = bool(monthly_event_scheduler_cfg.get("auto_start_in_gui", False))
        if was_running or (self.runtime_services_armed and auto_start):
            self.scheduler.start()
        if was_handover_running or (self.runtime_services_armed and handover_auto_start):
            self.handover_scheduler_manager.start()
        if was_wet_bulb_running or (self.runtime_services_armed and wet_bulb_auto_start):
            self.wet_bulb_collection_scheduler.start()
        if was_chiller_mode_upload_running or (self.runtime_services_armed and chiller_mode_auto_start):
            self.chiller_mode_upload_scheduler.start()
        if was_day_metric_upload_running or (self.runtime_services_armed and day_metric_auto_start):
            self.day_metric_upload_scheduler.start()
        if was_branch_power_upload_running or (self.runtime_services_armed and branch_power_auto_start):
            self.branch_power_upload_scheduler.start()
        if was_alarm_event_upload_running or (self.runtime_services_armed and alarm_event_auto_start):
            self.alarm_event_upload_scheduler.start()
        system_screenshot_cfg = self.runtime_config.get("system_screenshot_upload", {})
        if not isinstance(system_screenshot_cfg, dict):
            system_screenshot_cfg = {}
        system_screenshot_scheduler_cfg = system_screenshot_cfg.get("scheduler", {})
        if not isinstance(system_screenshot_scheduler_cfg, dict):
            system_screenshot_scheduler_cfg = {}
        system_screenshot_auto_start = bool(system_screenshot_scheduler_cfg.get("auto_start_in_gui", False))
        if was_system_screenshot_upload_running or (self.runtime_services_armed and system_screenshot_auto_start):
            self.system_screenshot_upload_scheduler.start()
        temperature_humidity_cfg = self.runtime_config.get("temperature_humidity_upload", {})
        if not isinstance(temperature_humidity_cfg, dict):
            temperature_humidity_cfg = {}
        temperature_humidity_scheduler_cfg = temperature_humidity_cfg.get("scheduler", {})
        if not isinstance(temperature_humidity_scheduler_cfg, dict):
            temperature_humidity_scheduler_cfg = {}
        temperature_humidity_auto_start = bool(
            temperature_humidity_scheduler_cfg.get("auto_start_in_gui", False)
        )
        if was_temperature_humidity_upload_running or (
            self.runtime_services_armed and temperature_humidity_auto_start
        ):
            self.temperature_humidity_upload_scheduler.start()
        top5_auto_start = bool(getattr(self.top5_power_report_scheduler, "auto_start_in_gui", False))
        if was_top5_power_report_running or (self.runtime_services_armed and top5_auto_start):
            self.top5_power_report_scheduler.start()
        alarm_rule_auto_start = bool(
            getattr(self.alarm_rule_export_upload_scheduler, "auto_start_in_gui", False)
        )
        if was_alarm_rule_export_upload_running or (
            self.runtime_services_armed and alarm_rule_auto_start
        ):
            self.alarm_rule_export_upload_scheduler.start()
        if was_monthly_change_report_running or (self.runtime_services_armed and monthly_change_auto_start):
            self.monthly_change_report_scheduler.start()
        if was_monthly_event_report_running or (self.runtime_services_armed and monthly_event_auto_start):
            self.monthly_event_report_scheduler.start()
        updater_cfg = self.runtime_config.get("updater", {})
        if not isinstance(updater_cfg, dict):
            updater_cfg = {}
        if self.runtime_services_armed and bool(updater_cfg.get("enabled", True)):
            self.updater_service.start()
        if self.runtime_services_armed and was_alert_log_uploader_running and self.alert_log_uploader:
            self.alert_log_uploader.start()
        new_role_mode = str(self.shared_bridge_service.get_deployment_snapshot().get("role_mode", "") or "").strip().lower()
        bridge_cfg = self.runtime_config.get("shared_bridge", {}) if isinstance(self.runtime_config, dict) else {}
        if not isinstance(bridge_cfg, dict):
            bridge_cfg = {}
        resolved_bridge = resolve_shared_bridge_paths(bridge_cfg, new_role_mode)
        shared_bridge_configured = bool(
            resolved_bridge.get("enabled", False)
            and str(resolved_bridge.get("root_dir", "") or "").strip()
        )
        if (
            self.runtime_services_armed
            and previous_role_mode == new_role_mode
            and (was_shared_bridge_running or shared_bridge_configured)
        ):
            self.shared_bridge_service.start()
        elif previous_role_mode != new_role_mode:
            self.add_system_log(f"[共享桥接] 角色模式已变更: {previous_role_mode} -> {new_role_mode}，需重启后完全生效")


def _resolve_frontend_dist() -> Path:
    candidates = [
        get_app_dir() / "web" / "frontend" / "dist",
        get_app_dir() / "web_frontend" / "dist",
        get_bundle_dir() / "web" / "frontend" / "dist",
        get_bundle_dir() / "web_frontend" / "dist",
        Path(__file__).resolve().parent.parent.parent / "web" / "frontend" / "dist",
        Path(__file__).resolve().parent.parent.parent / "web_frontend" / "dist",
    ]
    for path in candidates:
        if (path / "index.html").exists():
            return path
    raise FileNotFoundError(f"找不到前端dist目录: {candidates}")


def _resolve_frontend_source() -> Path:
    candidates = [
        get_app_dir() / "web" / "frontend" / "src",
        Path(__file__).resolve().parent.parent.parent / "web" / "frontend" / "src",
    ]
    for path in candidates:
        if (path / "index.html").exists():
            return path
    raise FileNotFoundError(f"找不到前端src目录: {candidates}")


def _assert_runtime_assets(mode: str, root: Path, assets_dir: Path) -> None:
    missing: List[str] = []
    if not (root / "index.html").exists():
        missing.append(str(root / "index.html"))
    for name in ("app.js", "style.css", "vue.global.prod.js"):
        if not (assets_dir / name).exists():
            missing.append(str(assets_dir / name))
    if missing:
        raise FileNotFoundError(
            f"前端资源不完整(mode={mode})，缺少: {missing}. "
            f"当前 root={root}, assets={assets_dir}"
        )


def _resolve_frontend_runtime() -> tuple[str, Path, Path]:
    if getattr(sys, "frozen", False):
        root = _resolve_frontend_dist()
        assets_dir = root / "assets"
        _assert_runtime_assets("dist", root, assets_dir)
        return "dist", root, assets_dir

    root = _resolve_frontend_source()
    assets_dir = root
    _assert_runtime_assets("source", root, assets_dir)
    return "source", root, assets_dir


def build_container() -> AppContainer:
    _, cfg_path = load_masked_settings()
    raw_cfg = load_bootstrap_settings(cfg_path)
    runtime_cfg = adapt_runtime_config(apply_forced_role_mode(raw_cfg))
    runtime_cfg["_config_path"] = str(cfg_path)
    frontend_mode, frontend_root, frontend_assets_dir = _resolve_frontend_runtime()
    console_cfg = raw_cfg.get("common", {}).get("console", {}) if isinstance(raw_cfg, dict) else {}
    job_service = JobService(log_buffer_size=int(console_cfg.get("log_buffer_size", 5000)))

    container = AppContainer(
        config=raw_cfg,
        runtime_config=runtime_cfg,
        config_path=cfg_path,
        frontend_mode=frontend_mode,
        frontend_root=frontend_root,
        frontend_assets_dir=frontend_assets_dir,
        job_service=job_service,
    )
    configure_feishu_auth_source(lambda: container.config)
    container.add_system_log(
        f"Web控制台已就绪, 前端模式={container.frontend_mode}, "
        f"root={container.frontend_root}, assets={container.frontend_assets_dir}"
    )
    return container
