from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
import copy
import re
import time
from types import SimpleNamespace
from typing import Any, Callable, Dict, List

from handover_log_module.core.formatter import build_metric_text
from handover_log_module.core.models import BuildingResult, RunSummary
from handover_log_module.core.shift_window import build_duty_window, format_duty_date_text, parse_duty_date
from handover_log_module.repository.alarm_json_repository import AlarmJsonRepository
from handover_log_module.repository.change_management_repository import ChangeRowsByBuilding
from handover_log_module.repository.event_sections_repository import EventQueryByBuilding
from handover_log_module.repository.exercise_management_repository import ExerciseRowsByBuilding
from handover_log_module.repository.maintenance_management_repository import MaintenanceRowsByBuilding
from handover_log_module.repository.other_important_work_repository import OtherImportantWorkRowsByBuilding
from handover_log_module.repository.shift_roster_repository import (
    ShiftRosterAssignment,
    ShiftRosterRepository,
)
from handover_log_module.service.change_management_payload_builder import ChangeManagementPayloadBuilder
from handover_log_module.service.event_category_payload_builder import EventCategoryPayloadBuilder
from handover_log_module.service.exercise_management_payload_builder import ExerciseManagementPayloadBuilder
from handover_log_module.service.training_management_payload_builder import TrainingManagementPayloadBuilder
from handover_log_module.service.handover_download_service import HandoverDownloadService
from handover_log_module.service.handover_generation_guard import guard_generation
from handover_log_module.service.handover_capacity_report_service import HandoverCapacityReportService
from handover_log_module.service.handover_cabinet_shift_record_bitable_export_service import (
    HandoverCabinetShiftRecordBitableExportService,
)
from handover_log_module.service.handover_extract_service import HandoverExtractService
from handover_log_module.service.handover_fill_service import HandoverFillService
from handover_log_module.service.handover_source_file_cache_service import HandoverSourceFileCacheService
from handover_log_module.service.maintenance_management_payload_builder import MaintenanceManagementPayloadBuilder
from handover_log_module.service.other_important_work_payload_builder import OtherImportantWorkPayloadBuilder
from handover_log_module.service.review_session_service import ReviewSessionService, reuse_generated_report_pair
from handover_log_module.service.review_document_state_service import ReviewDocumentStateService
from handover_log_module.service.review_link_delivery_service import ReviewLinkDeliveryService
from handover_log_module.service.source_data_attachment_bitable_export_service import (
    SourceDataAttachmentBitableExportService,
)


def _norm(value: Any, default: str = "-") -> str:
    text = str(value or "").strip()
    return text if text else default


def _followup_reason_text(value: Any) -> str:
    text = str(value or "").strip().lower()
    mapping = {
        "disabled": "配置已禁用",
        "missing_duty_context": "缺少班次上下文",
        "night_shift_disabled": "夜班上传已禁用",
        "await_all_confirmed": "等待楼栋确认",
        "already_uploaded": "已按当前版本完成上传",
        "missing_source_file": "源数据文件不存在",
        "missing_source_file_cache": "源文件缓存不存在",
        "list_existing_failed": "读取旧记录失败",
        "upload_error": "上传失败",
    }
    return mapping.get(text, text or "-")


_ATTENTION_HANDOVER_SECTION_NAME = "三、注意事项交接"
_ATTENTION_HANDOVER_DEFAULT_ITEMS = (
    "各班根据室外湿球温度及时调整制冷单元模式",
    "各班的重要事件和注意项交接在交接班记录保存四个班",
    "每周日夜班清点工具包，对讲机及仪表设备，周一早班检查",
)
_ALARM_DUTY_SHIFT_WINDOWS = {
    "day": {"start": "09:00:00", "end": "18:00:00"},
    "night": {"start": "18:00:00", "end_next_day": "09:00:00"},
}


@dataclass
class HandoverQueryContext:
    duty_date: str
    duty_shift: str
    target_buildings: List[str]
    roster_assignments: Dict[str, ShiftRosterAssignment] = field(default_factory=dict)
    long_day_values_by_building: Dict[str, Dict[str, str]] = field(default_factory=dict)
    engineer_directory_records: List[Dict[str, str]] = field(default_factory=list)
    event_query_by_building: EventQueryByBuilding | None = None
    change_rows_by_building: ChangeRowsByBuilding | None = None
    exercise_rows_by_building: ExerciseRowsByBuilding | None = None
    maintenance_rows_by_building: MaintenanceRowsByBuilding | None = None
    other_important_work_rows_by_building: OtherImportantWorkRowsByBuilding | None = None
    # 培训接口“每次生成只拉取一次”的预加载结果（{taskId: (notice, item)}，含所有楼），按楼分发；
    # None 表示未预加载（各楼 build 回退为自行拉取），{} 表示已拉取但无数据/预加载失败。
    training_items: Dict[str, Any] | None = None


class HandoverOrchestrator:
    def _run_building_jobs(self, jobs, emit_log):
        unique_jobs = {}
        for job in jobs:
            key = (job["building"], job.get("duty_date"), job.get("duty_shift"))
            previous = unique_jobs.get(key)
            if previous is not None:
                if (previous["data_file"], previous.get("capacity_source_file")) != (job["data_file"], job.get("capacity_source_file")):
                    raise ValueError(f"{job['building']} 同班次收到不同源文件，未启动重复生成，请检查源文件索引")
                emit_log(f"[交接班][批次去重] 已合并重复楼栋条目 building={job['building']}, duty={key[1]}/{key[2]}")
                continue
            unique_jobs[key] = job
        jobs = list(unique_jobs.values())

        def generate(job):
            building = job["building"]
            started = time.monotonic()
            emit_log(f"[交接班][并行生成] 开始 building={building}")
            try:
                worker = HandoverOrchestrator(copy.deepcopy(self.config))
                args = copy.deepcopy({key: value for key, value in job.items() if key != "emit_log"})
                return worker.run_from_existing_file(**args, emit_log=emit_log)
            finally:
                emit_log(f"[交接班][并行生成] 结束 building={building}, elapsed_sec={time.monotonic() - started:.1f}")

        if not jobs:
            return
        with ThreadPoolExecutor(max_workers=min(5, len(jobs)), thread_name_prefix="handover-generate") as executor:
            futures = [(job, executor.submit(generate, job)) for job in jobs]
            # Preserve the original result order; workers execute concurrently.
            for job, future in futures:
                try:
                    result = future.result()
                except Exception as exc:
                    emit_log(f"[交接班][并行生成] 失败 building={job['building']}: {exc}")
                    failed = RunSummary(mode="from_existing_file")
                    failed.results.append(BuildingResult(building=job["building"], data_file=job["data_file"], success=False, errors=[str(exc)]))
                    failed.failed_count = 1
                    result = failed.to_dict()
                yield job["building"], job["data_file"], result

    def __init__(self, config: Dict[str, Any]) -> None:
        self.config = config
        self._download_service = HandoverDownloadService(config)
        self._capacity_report_service = HandoverCapacityReportService(config)
        self._extract_service = HandoverExtractService(config)
        self._fill_service = HandoverFillService(config)
        self._alarm_json_repo = AlarmJsonRepository(config)
        self._shift_roster_repo = ShiftRosterRepository(config)
        self._event_category_builder = EventCategoryPayloadBuilder(config)
        self._change_management_builder = ChangeManagementPayloadBuilder(
            config,
            shift_roster_repo=self._shift_roster_repo,
        )
        self._exercise_management_builder = ExerciseManagementPayloadBuilder(config)
        self._maintenance_management_builder = MaintenanceManagementPayloadBuilder(
            config,
            shift_roster_repo=self._shift_roster_repo,
        )
        self._other_important_work_builder = OtherImportantWorkPayloadBuilder(
            config,
            shift_roster_repo=self._shift_roster_repo,
        )
        self._source_data_attachment_export_service = SourceDataAttachmentBitableExportService(config)
        self._cabinet_shift_record_export_service = HandoverCabinetShiftRecordBitableExportService(config)
        self._source_file_cache_service = HandoverSourceFileCacheService(config)
        self._review_session_service = ReviewSessionService(config)
        self._review_link_delivery_service = ReviewLinkDeliveryService(config)
        self._outdoor_temperature_alert_sent_keys: set[str] = set()

    def _deployment_role_mode(self) -> str:
        text = str(self.config.get("_deployment_role_mode", "") or "").strip().lower()
        if text in {"internal", "external"}:
            return text
        return ""

    def _build_alarm_duty_window(self, *, duty_date: str, duty_shift: str):
        return build_duty_window(
            duty_date=duty_date,
            duty_shift=duty_shift,
            shift_windows=_ALARM_DUTY_SHIFT_WINDOWS,
        )

    def _managed_source_cache_service(self) -> HandoverSourceFileCacheService:
        service = getattr(self, "_source_file_cache_service", None)
        if isinstance(service, HandoverSourceFileCacheService):
            return service
        service = HandoverSourceFileCacheService(self.config)
        self._source_file_cache_service = service
        return service

    @staticmethod
    def _serialize_metric_origin_payload(metric_key: str, hit: Any) -> Dict[str, Any]:
        payload = hit if isinstance(hit, dict) else {}

        def _value(name: str, default: Any = "") -> Any:
            if isinstance(payload, dict):
                return payload.get(name, default)
            return getattr(hit, name, default)

        return {
            "metric_key": str(metric_key or "").strip(),
            "row_index": int(_value("row_index", 0) or 0),
            "d_name": str(_value("d_name", "") or "").strip(),
            "b_norm": str(_value("b_norm", "") or "").strip(),
            "c_norm": str(_value("c_norm", "") or "").strip(),
            "b_text": str(_value("b_text", "") or "").strip(),
            "c_text": str(_value("c_text", "") or "").strip(),
        }

    @classmethod
    def _build_metric_origin_context(
        cls,
        *,
        hits: Dict[str, Any] | None,
        effective_config: Dict[str, Any] | None,
    ) -> Dict[str, Any]:
        hits_map = hits if isinstance(hits, dict) else {}
        by_metric_id: Dict[str, Dict[str, Any]] = {}
        for metric_key, hit in hits_map.items():
            metric_id = str(metric_key or "").strip()
            if not metric_id:
                continue
            by_metric_id[metric_id] = cls._serialize_metric_origin_payload(metric_id, hit)

        by_target_cell: Dict[str, Dict[str, Any]] = {}
        effective = effective_config if isinstance(effective_config, dict) else {}
        cell_mapping = effective.get("cell_mapping", {})
        if isinstance(cell_mapping, dict):
            for metric_key, cell_name in cell_mapping.items():
                metric_id = str(metric_key or "").strip()
                target_cell = str(cell_name or "").strip().upper()
                if not metric_id or not target_cell:
                    continue
                payload = by_metric_id.get(metric_id)
                if not isinstance(payload, dict):
                    continue
                by_target_cell[target_cell] = {
                    **payload,
                    "metric_key": metric_id,
                }
        return {
            "by_metric_id": by_metric_id,
            "by_target_cell": by_target_cell,
        }

    @staticmethod
    def _assignment_has_people(assignment: ShiftRosterAssignment | None) -> bool:
        if assignment is None:
            return False
        return bool(
            str(assignment.current_people or "").strip()
            or str(assignment.next_people or "").strip()
            or str(assignment.next_first_person or "").strip()
        )

    def _build_alarm_fallback(self) -> Dict[str, str]:
        fixed_cfg = self.config.get("template_fixed_fill", {})
        fail_cfg = fixed_cfg.get("on_alarm_query_fail", {}) if isinstance(fixed_cfg, dict) else {}
        return {
            "total": str(fail_cfg.get("total", "0")).strip() or "0",
            "unrecovered": str(fail_cfg.get("unrecovered", "0")).strip() or "0",
            "accept_desc": str(fail_cfg.get("accept_desc", "/")).strip() or "/",
        }

    def _build_fixed_cell_values(
        self,
        *,
        duty_date: str,
        duty_shift: str,
        alarm_total: str,
        alarm_unrecovered: str,
        alarm_accept_desc: str,
    ) -> Dict[str, str]:
        fixed_cfg = self.config.get("template_fixed_fill", {})
        if not isinstance(fixed_cfg, dict):
            fixed_cfg = {}
        shift_text_cfg = fixed_cfg.get("shift_text", {}) if isinstance(fixed_cfg.get("shift_text", {}), dict) else {}

        date_cell = str(fixed_cfg.get("date_cell", "B2")).strip() or "B2"
        shift_cell = str(fixed_cfg.get("shift_cell", "F2")).strip() or "F2"
        alarm_total_cell = str(fixed_cfg.get("alarm_total_cell", "B15")).strip() or "B15"
        alarm_unrecovered_cell = str(fixed_cfg.get("alarm_unrecovered_cell", "D15")).strip() or "D15"
        alarm_accept_desc_cell = str(fixed_cfg.get("alarm_accept_desc_cell", "F15")).strip() or "F15"

        date_text_format = str(fixed_cfg.get("date_text_format", "{year}年{month}月{day}日")).strip() or "{year}年{month}月{day}日"
        default_shift_text = "白班" if duty_shift == "day" else "夜班"
        shift_text = str(shift_text_cfg.get(duty_shift, default_shift_text)).strip() or default_shift_text
        duty_date_text = format_duty_date_text(duty_date, date_text_format)

        return {
            date_cell: duty_date_text,
            shift_cell: shift_text,
            alarm_total_cell: str(alarm_total).strip(),
            alarm_unrecovered_cell: str(alarm_unrecovered).strip(),
            alarm_accept_desc_cell: str(alarm_accept_desc).strip() or "/",
        }

    @staticmethod
    def _valid_cell(cell: Any) -> str:
        text = str(cell or "").strip().upper()
        if not text:
            return ""
        return text if re.fullmatch(r"[A-Z]+[1-9]\d*", text) else ""

    def _resolve_target_buildings(self, buildings: List[str] | None) -> List[str]:
        if buildings:
            target: List[str] = []
            for item in buildings:
                b = str(item or "").strip()
                if b and b not in target:
                    target.append(b)
            return target

        target: List[str] = []
        sites = self.config.get("sites", [])
        if isinstance(sites, list):
            for site in sites:
                if not isinstance(site, dict):
                    continue
                if not bool(site.get("enabled", False)):
                    continue
                b = str(site.get("building", "")).strip()
                if b and b not in target:
                    target.append(b)
        return target

    def _build_query_context(
        self,
        *,
        buildings: List[str],
        duty_date: str,
        duty_shift: str,
        emit_log: Callable[[str], None],
        preloaded_roster_assignments: Dict[str, ShiftRosterAssignment] | None = None,
        prefetch_roster: bool = True,
    ) -> HandoverQueryContext:
        target_buildings = self._resolve_target_buildings(buildings)
        context = HandoverQueryContext(
            duty_date=str(duty_date or "").strip(),
            duty_shift=str(duty_shift or "").strip().lower(),
            target_buildings=target_buildings,
            roster_assignments=dict(preloaded_roster_assignments or {}),
        )
        if not context.duty_date or not context.duty_shift or not target_buildings:
            return context

        def _load_shift_roster_bundle() -> Dict[str, Any]:
            bundle: Dict[str, Any] = {}
            if prefetch_roster and not context.roster_assignments:
                try:
                    bundle["roster_assignments"] = self._shift_roster_repo.query_assignments(
                        buildings=target_buildings,
                        duty_date=context.duty_date,
                        duty_shift=context.duty_shift,
                        emit_log=emit_log,
                    )
                except Exception as exc:  # noqa: BLE001
                    emit_log(f"[交接班][排班查询] 预取失败，后续按单楼兜底查询: {exc}")
                    bundle["roster_assignments"] = {}
            try:
                bundle["long_day_values_by_building"] = self._shift_roster_repo.query_long_day_cell_values_grouped(
                    buildings=target_buildings,
                    duty_date=context.duty_date,
                    duty_shift=context.duty_shift,
                    emit_log=emit_log,
                )
            except Exception as exc:  # noqa: BLE001
                emit_log(f"[交接班][长白岗查询] 批量预取失败，后续按单楼兜底查询: {exc}")
                bundle["long_day_values_by_building"] = {}
            try:
                bundle["engineer_directory_records"] = self._shift_roster_repo.list_engineer_directory(
                    duty_date=context.duty_date,
                    duty_shift=context.duty_shift,
                    emit_log=emit_log,
                )
            except Exception as exc:  # noqa: BLE001
                emit_log(f"[交接班][工程师目录] 批量预取失败，后续按单楼兜底读取: {exc}")
                bundle["engineer_directory_records"] = []
            return bundle

        task_specs = {
            "shift_roster_bundle": (
                _load_shift_roster_bundle,
                "[交接班][排班查询] 批量预取失败，后续按单楼兜底查询",
            ),
            "event_query_by_building": (
                lambda: self._event_category_builder.repo.load_current_shift_events_grouped(
                    buildings=target_buildings,
                    duty_date=context.duty_date,
                    duty_shift=context.duty_shift,
                    emit_log=emit_log,
                ),
                "[交接班][事件分类] 批量预取失败，后续按单楼兜底读取",
            ),
            "change_rows_by_building": (
                lambda: self._change_management_builder.repo.list_current_shift_rows_grouped(
                    buildings=target_buildings,
                    duty_date=context.duty_date,
                    duty_shift=context.duty_shift,
                    emit_log=emit_log,
                )[0],
                "[交接班][变更管理] 批量预取失败，后续按单楼兜底读取",
            ),
            "exercise_rows_by_building": (
                lambda: self._exercise_management_builder.repo.list_current_shift_rows_grouped(
                    buildings=target_buildings,
                    duty_date=context.duty_date,
                    duty_shift=context.duty_shift,
                    emit_log=emit_log,
                )[0],
                "[交接班][演练管理] 批量预取失败，后续按单楼兜底读取",
            ),
            "maintenance_rows_by_building": (
                lambda: self._maintenance_management_builder.repo.list_current_shift_rows_grouped(
                    buildings=target_buildings,
                    duty_date=context.duty_date,
                    duty_shift=context.duty_shift,
                    emit_log=emit_log,
                )[0],
                "[交接班][维护管理] 批量预取失败，后续按单楼兜底读取",
            ),
            "other_important_work_rows_by_building": (
                lambda: self._other_important_work_builder.repo.list_current_shift_rows_grouped(
                    buildings=target_buildings,
                    duty_date=context.duty_date,
                    duty_shift=context.duty_shift,
                    emit_log=emit_log,
                )[0],
                "[交接班][其他重要工作] 批量预取失败，后续按单楼兜底读取",
            ),
            "training_items": (
                lambda: self._preload_training_items(context.duty_date, emit_log),
                "[交接班][培训管理] 批量预取失败，已按空培训继续（可在审核页刷新重试）",
            ),
        }
        max_workers = min(4, max(1, len(task_specs)))
        with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="handover-prefetch") as executor:
            future_to_name = {
                executor.submit(loader): (name, failure_message)
                for name, (loader, failure_message) in task_specs.items()
            }
            for future in as_completed(future_to_name):
                name, failure_message = future_to_name[future]
                try:
                    payload = future.result()
                except Exception as exc:  # noqa: BLE001
                    emit_log(f"{failure_message}: {exc}")
                    continue
                if name == "shift_roster_bundle":
                    bundle = payload if isinstance(payload, dict) else {}
                    if "roster_assignments" in bundle and not context.roster_assignments:
                        context.roster_assignments = dict(bundle.get("roster_assignments", {}) or {})
                    context.long_day_values_by_building = dict(bundle.get("long_day_values_by_building", {}) or {})
                    context.engineer_directory_records = list(bundle.get("engineer_directory_records", []) or [])
                    continue
                setattr(context, name, payload)
        return context

    def _preload_training_items(self, duty_date: str, emit_log: Callable[[str], None]) -> Dict[str, Any]:
        """生成前拉取一次培训接口（room=南通，一次返回所有楼），供各楼 build(preloaded_items=...) 复用。

        失败按空处理（返回 {}）：不阻断生成，各楼培训留空，操作者可在审核页“刷新”重试。
        返回 {} 而非 None，避免各楼 build 回退为自行拉取导致一次生成打多次接口。
        """
        try:
            return TrainingManagementPayloadBuilder(self.config).preload(duty_date=duty_date, emit_log=emit_log)
        except Exception as exc:  # noqa: BLE001
            emit_log(f"[交接班][培训管理] 批量预取失败，已按空培训继续，可在审核页刷新重试: {exc}")
            return {}

    def _build_shift_roster_fixed_values(
        self,
        *,
        building: str,
        duty_date: str,
        duty_shift: str,
        emit_log: Callable[[str], None],
        assignment: ShiftRosterAssignment | None = None,
        preloaded_long_day_values: Dict[str, str] | None = None,
    ) -> Dict[str, str]:
        roster_cfg = self.config.get("shift_roster", {})
        if not isinstance(roster_cfg, dict) or not bool(roster_cfg.get("enabled", True)):
            return {}

        cells_cfg = roster_cfg.get("cells", {})
        if not isinstance(cells_cfg, dict):
            cells_cfg = {}
        current_cell = self._valid_cell(cells_cfg.get("current_people", "C3")) or "C3"
        next_cell = self._valid_cell(cells_cfg.get("next_people", "G3")) or "G3"
        next_first_cells_raw = cells_cfg.get("next_first_person_cells", ["H52", "H53", "H54", "H55"])
        next_first_cells: List[str] = []
        if isinstance(next_first_cells_raw, list):
            for raw in next_first_cells_raw:
                cell = self._valid_cell(raw)
                if cell and cell not in next_first_cells:
                    next_first_cells.append(cell)
        if not next_first_cells:
            next_first_cells = ["H52", "H53", "H54", "H55"]

        try:
            roster = assignment if self._assignment_has_people(assignment) else self._shift_roster_repo.query_assignment(
                building=building,
                duty_date=duty_date,
                duty_shift=duty_shift,
                emit_log=emit_log,
            )
        except Exception as exc:  # noqa: BLE001
            emit_log(f"[交接班][排班查询] building={building} 查询失败，按留空继续: {exc}")
            roster = ShiftRosterAssignment("", "", "", "", "", 0)

        fixed: Dict[str, str] = {
            current_cell: str(roster.current_people or "").strip(),
            next_cell: str(roster.next_people or "").strip(),
        }
        first_name = str(roster.next_first_person or "").strip()
        for cell in next_first_cells:
            fixed[cell] = first_name

        emit_log(
            f"[交接班][排班填充] building={building}, duty={duty_date}/{duty_shift}, "
            f"当前班组={'有' if fixed.get(current_cell) else '空'}, 下个班组={'有' if fixed.get(next_cell) else '空'}, "
            f"下班首人={'有' if first_name else '空'}"
        )
        if isinstance(preloaded_long_day_values, dict) and preloaded_long_day_values:
            fixed.update(
                {
                    str(cell).strip().upper(): str(value or "").strip()
                    for cell, value in preloaded_long_day_values.items()
                    if self._valid_cell(cell)
                }
            )
        else:
            try:
                fixed.update(
                    self._shift_roster_repo.query_long_day_cell_values(
                        building=building,
                        duty_date=duty_date,
                        duty_shift=duty_shift,
                        emit_log=emit_log,
                    )
                )
            except Exception as exc:  # noqa: BLE001
                emit_log(f"[交接班][长白岗查询] building={building} 查询失败，按留空继续: {exc}")
        return fixed

    @staticmethod
    def _find_cell_value_case_insensitive(values: Dict[str, Any] | None, cell_name: str) -> str:
        if not isinstance(values, dict):
            return ""
        target = str(cell_name or "").strip().upper()
        if not target:
            return ""
        for raw_key, raw_val in values.items():
            key = str(raw_key or "").strip().upper()
            if key == target:
                return str(raw_val or "").strip()
        return ""

    @staticmethod
    def _build_attention_handover_default_payloads(next_people_text: str) -> Dict[str, Any]:
        follower_text = str(next_people_text or "").strip() or "/"
        return {
            _ATTENTION_HANDOVER_SECTION_NAME: [
                {"cells": {"B": item, "H": follower_text}}
                for item in _ATTENTION_HANDOVER_DEFAULT_ITEMS
            ]
        }

    def _build_attention_handover_payloads(
        self,
        *,
        building: str,
        next_people_text: str,
        emit_log: Callable[[str], None],
    ) -> Dict[str, Any]:
        try:
            saved_rows = ReviewDocumentStateService(
                self.config,
                emit_log=emit_log,
            ).get_attention_handover_defaults(building)
        except Exception as exc:  # noqa: BLE001
            emit_log(f"[交接班][注意事项交接] 读取持久默认值失败，使用内置默认值: building={building}, error={exc}")
            saved_rows = None
        if saved_rows is not None:
            emit_log(
                f"[交接班][注意事项交接] 使用审核页保存内容: "
                f"building={building}, rows={len(saved_rows)}"
            )
            return {_ATTENTION_HANDOVER_SECTION_NAME: saved_rows}
        return self._build_attention_handover_default_payloads(next_people_text)

    @staticmethod
    def _safe_alarm_count(value: Any, default_text: str) -> int:
        try:
            return max(0, int(value))
        except Exception:  # noqa: BLE001
            try:
                return max(0, int(str(default_text or "0").strip() or "0"))
            except Exception:  # noqa: BLE001
                return 0

    def _build_alarm_summary_payload(
        self,
        *,
        source: str,
        building: str,
        start_time: str,
        end_time: str,
        fallback: Dict[str, str],
        total_text: str,
        unrecovered_text: str,
        accept_desc_text: str,
        alarm_summary: Any | None = None,
        coverage_ok: bool = True,
        fallback_used: bool = False,
        error: str = "",
    ) -> Dict[str, Any]:
        return {
            "source": str(source or "").strip(),
            "building": str(building or "").strip(),
            "window_start": str(start_time or "").strip(),
            "window_end": str(end_time or "").strip(),
            "total_count": self._safe_alarm_count(
                getattr(alarm_summary, "total_count", total_text),
                fallback.get("total", "0"),
            ),
            "unrecovered_count": self._safe_alarm_count(
                getattr(alarm_summary, "unrecovered_count", unrecovered_text),
                fallback.get("unrecovered", "0"),
            ),
            "accept_description": str(accept_desc_text or "").strip() or fallback.get("accept_desc", "/"),
            "source_kind": str(getattr(alarm_summary, "source_kind", "") or "").strip(),
            "selection_scope": str(getattr(alarm_summary, "selection_scope", "") or "").strip(),
            "selected_downloaded_at": str(getattr(alarm_summary, "selected_downloaded_at", "") or "").strip(),
            "query_start": str(getattr(alarm_summary, "query_start", "") or "").strip(),
            "query_end": str(getattr(alarm_summary, "query_end", "") or "").strip(),
            "coverage_ok": bool(coverage_ok),
            "fallback_used": bool(fallback_used),
            "error": str(error or "").strip(),
        }

    def _build_fixed_values_with_alarm(
        self,
        *,
        building: str,
        duty_date: str,
        duty_shift: str,
        start_time: str,
        end_time: str,
        emit_log: Callable[[str], None],
        roster_assignment: ShiftRosterAssignment | None = None,
        include_roster: bool = True,
        preloaded_long_day_values: Dict[str, str] | None = None,
        alarm_selection_snapshot: Dict[str, Any] | None = None,
        alarm_document_cache: Dict[str, Dict[str, Any]] | None = None,
    ) -> tuple[Dict[str, str], datetime, Dict[str, Any]]:
        fallback = self._build_alarm_fallback()
        total_text = fallback["total"]
        unrecovered_text = fallback["unrecovered"]
        accept_desc_text = fallback["accept_desc"]
        alarm_summary_payload: Dict[str, Any] = {}
        try:
            alarm_summary = self._alarm_json_repo.query_alarm_summary(
                building=building,
                start_time=start_time,
                end_time=end_time,
                emit_log=emit_log,
                selection_snapshot=alarm_selection_snapshot,
                document_cache=alarm_document_cache,
            )
            total_text = str(alarm_summary.total_count)
            unrecovered_text = str(alarm_summary.unrecovered_count)
            accept_desc_text = str(alarm_summary.accept_description or "").strip() or fallback["accept_desc"]
            alarm_summary_payload = self._build_alarm_summary_payload(
                source="alarm_json",
                building=building,
                start_time=start_time,
                end_time=end_time,
                fallback=fallback,
                total_text=total_text,
                unrecovered_text=unrecovered_text,
                accept_desc_text=accept_desc_text,
                alarm_summary=alarm_summary,
                coverage_ok=bool(getattr(alarm_summary, "coverage_ok", True)),
                fallback_used=bool(getattr(alarm_summary, "fallback_used", False)),
                error=str(getattr(alarm_summary, "error", "") or "").strip(),
            )
        except Exception as exc:  # noqa: BLE001
            emit_log(f"[交接班][告警JSON] building={building} 读取失败，按兜底填充: {exc}")
            # Zero is a confirmed count, not a substitute for a failed source query.
            total_text = unrecovered_text = "/"
            if accept_desc_text == "/":
                accept_desc_text = "告警数据未就绪，请核对"
            alarm_summary_payload = self._build_alarm_summary_payload(
                source="alarm_json",
                building=building,
                start_time=start_time,
                end_time=end_time,
                fallback=fallback,
                total_text=total_text,
                unrecovered_text=unrecovered_text,
                accept_desc_text=accept_desc_text,
                coverage_ok=False,
                fallback_used=True,
                error=str(exc),
            )

        fixed_cell_values = self._build_fixed_cell_values(
            duty_date=duty_date,
            duty_shift=duty_shift,
            alarm_total=total_text,
            alarm_unrecovered=unrecovered_text,
            alarm_accept_desc=accept_desc_text,
        )
        if include_roster:
            fixed_cell_values.update(
                self._build_shift_roster_fixed_values(
                    building=building,
                    duty_date=duty_date,
                    duty_shift=duty_shift,
                    emit_log=emit_log,
                    assignment=roster_assignment,
                    preloaded_long_day_values=preloaded_long_day_values,
                )
            )
        duty_day = parse_duty_date(duty_date)
        date_ref_override = datetime(duty_day.year, duty_day.month, duty_day.day, 0, 0, 0)
        return fixed_cell_values, date_ref_override, alarm_summary_payload

    def _infer_duty_by_now(self, now: datetime | None = None) -> tuple[str, str]:
        cursor = now or datetime.now()
        second_of_day = cursor.hour * 3600 + cursor.minute * 60 + cursor.second
        if second_of_day < 9 * 3600:
            day = cursor.date() - timedelta(days=1)
            return day.strftime("%Y-%m-%d"), "night"
        if second_of_day < 18 * 3600:
            return cursor.strftime("%Y-%m-%d"), "day"
        return cursor.strftime("%Y-%m-%d"), "night"

    def _is_current_duty_context(
        self,
        *,
        duty_date: str,
        duty_shift: str,
        now: datetime | None = None,
    ) -> bool:
        current_duty_date, current_duty_shift = self._infer_duty_by_now(now=now)
        return (
            str(duty_date or "").strip() == current_duty_date
            and str(duty_shift or "").strip().lower() == current_duty_shift
        )

    def _extract_outdoor_temperature_cells_from_source(
        self,
        *,
        building: str,
        data_file: str,
        emit_log: Callable[[str], None],
    ) -> Dict[str, str]:
        building_text = str(building or "").strip()
        data_file_text = str(data_file or "").strip()
        if not building_text or not data_file_text:
            return {}
        try:
            extracted = self._extract_service.extract(building=building_text, data_file=data_file_text)
            hits = extracted.get("hits", {}) if isinstance(extracted, dict) else {}
            effective_config = extracted.get("effective_config", {}) if isinstance(extracted, dict) else {}
            format_templates = (
                effective_config.get("format_templates", {})
                if isinstance(effective_config, dict) and isinstance(effective_config.get("format_templates", {}), dict)
                else {}
            )
            cells = {
                "B7": build_metric_text(
                    "outdoor_temp",
                    hits=hits,
                    templates=format_templates,
                    effective_config=effective_config,
                ),
                "D7": build_metric_text(
                    "wet_bulb",
                    hits=hits,
                    templates=format_templates,
                    effective_config=effective_config,
                ),
            }
            return {cell: str(value or "").strip() for cell, value in cells.items() if str(value or "").strip()}
        except Exception as exc:  # noqa: BLE001
            try:
                emit_log(
                    "[交接班][室外温湿度] 共享值预提取失败 "
                    f"building={building_text}, file={Path(data_file_text).name}, error={exc}"
                )
            except Exception:  # noqa: BLE001
                pass
            return {}

    @staticmethod
    def _parse_temperature_number(value: Any) -> float | None:
        text = str(value or "").strip().replace(",", "")
        if not text:
            return None
        match = re.search(r"-?\d+(?:\.\d+)?", text)
        if not match:
            return None
        try:
            return float(match.group(0))
        except ValueError:
            return None

    def _validate_outdoor_temperature_cells(self, cells: Dict[str, Any]) -> Dict[str, Any]:
        dry_raw = str((cells or {}).get("B7", "") or "").strip()
        wet_raw = str((cells or {}).get("D7", "") or "").strip()
        dry_value = self._parse_temperature_number(dry_raw)
        wet_value = self._parse_temperature_number(wet_raw)
        if not dry_raw:
            return {"valid": False, "reason": "缺干球", "dry_raw": dry_raw, "wet_raw": wet_raw}
        if not wet_raw:
            return {"valid": False, "reason": "缺湿球", "dry_raw": dry_raw, "wet_raw": wet_raw}
        if dry_value is None:
            return {"valid": False, "reason": "干球数值不可解析", "dry_raw": dry_raw, "wet_raw": wet_raw}
        if wet_value is None:
            return {"valid": False, "reason": "湿球数值不可解析", "dry_raw": dry_raw, "wet_raw": wet_raw}
        if wet_value > dry_value:
            return {
                "valid": False,
                "reason": "湿球大于干球",
                "dry_raw": dry_raw,
                "wet_raw": wet_raw,
                "dry_value": dry_value,
                "wet_value": wet_value,
            }
        return {
            "valid": True,
            "reason": "",
            "dry_raw": dry_raw,
            "wet_raw": wet_raw,
            "dry_value": dry_value,
            "wet_value": wet_value,
        }

    def _send_outdoor_temperature_anomaly_alerts(
        self,
        *,
        duty_date: str,
        duty_shift: str,
        validation_results: List[Dict[str, Any]],
        selected_building: str,
        selected_cells: Dict[str, str],
        emit_log: Callable[[str], None],
    ) -> None:
        invalid_results = [
            item for item in validation_results
            if isinstance(item, dict) and str(item.get("building", "") or "").strip() and not bool(item.get("valid", False))
        ]
        if not invalid_results:
            return
        shift_label = "白班" if str(duty_shift or "").strip().lower() == "day" else "夜班"
        selected_label = str(selected_building or "").strip() or "无有效楼栋"
        selected_dry = str(selected_cells.get("B7", "") or "").strip() or "空"
        selected_wet = str(selected_cells.get("D7", "") or "").strip() or "空"
        client = None
        for item in invalid_results:
            building = str(item.get("building", "") or "").strip()
            reason = str(item.get("reason", "") or "").strip() or "未知异常"
            dry_raw = str(item.get("dry_raw", "") or "").strip() or "空"
            wet_raw = str(item.get("wet_raw", "") or "").strip() or "空"
            dedupe_key = "|".join([str(duty_date or ""), str(duty_shift or ""), building, reason, dry_raw, wet_raw, selected_label])
            if dedupe_key in self._outdoor_temperature_alert_sent_keys:
                continue
            try:
                snapshot = self._review_link_delivery_service._recipient_snapshot_for_building(building)  # noqa: SLF001
                recipients = snapshot.get("recipients", []) if isinstance(snapshot, dict) else []
                enabled_recipients = [row for row in recipients if isinstance(row, dict) and str(row.get("open_id", "") or "").strip()]
                if not enabled_recipients:
                    emit_log(f"[交接班][室外温湿度] 异常提醒跳过 building={building}, reason=无审核接收人")
                    self._outdoor_temperature_alert_sent_keys.add(dedupe_key)
                    continue
                if client is None:
                    client = self._review_link_delivery_service._build_feishu_client()  # noqa: SLF001
                text = (
                    "交接班室外干球/湿球温度异常\n"
                    f"班次：{duty_date} {shift_label}\n"
                    f"楼栋：{building}\n"
                    f"异常原因：{reason}\n"
                    f"原始干球：{dry_raw}\n"
                    f"原始湿球：{wet_raw}\n"
                    f"本批次采用：{selected_label} 干球={selected_dry}，湿球={selected_wet}"
                )
                for recipient in enabled_recipients:
                    open_id = str(recipient.get("open_id", "") or "").strip()
                    receive_id_type = self._review_link_delivery_service._resolve_effective_receive_id_type(open_id, "open_id")  # noqa: SLF001
                    client.send_text_message(receive_id=open_id, receive_id_type=receive_id_type, text=text)
                self._outdoor_temperature_alert_sent_keys.add(dedupe_key)
                emit_log(f"[交接班][室外温湿度] 异常提醒已发送 building={building}, reason={reason}, recipients={len(enabled_recipients)}")
            except Exception as exc:  # noqa: BLE001
                emit_log(f"[交接班][室外温湿度] 异常提醒发送失败 building={building}, reason={reason}, error={exc}")

    def _resolve_shared_outdoor_temperature_cells(
        self,
        success_items: List[Dict[str, Any]],
        *,
        duty_date: str = "",
        duty_shift: str = "",
        emit_log: Callable[[str], None],
    ) -> Dict[str, str]:
        by_building: Dict[str, Dict[str, Any]] = {}
        for item in success_items or []:
            building = str(item.get("building", "") or "").strip()
            if building and building not in by_building:
                by_building[building] = item
        ordered_items = [by_building[building] for building in ("A楼", "B楼", "C楼", "D楼", "E楼") if building in by_building]

        validation_results: List[Dict[str, Any]] = []
        selected_cells: Dict[str, str] = {"B7": "", "D7": ""}
        selected_building = ""
        for item in ordered_items:
            building = str(item.get("building", "") or "").strip()
            data_file = str(item.get("file_path", "") or "").strip()
            cells = self._extract_outdoor_temperature_cells_from_source(
                building=building,
                data_file=data_file,
                emit_log=emit_log,
            )
            validation = self._validate_outdoor_temperature_cells(cells)
            validation["building"] = building
            validation_results.append(validation)
            if bool(validation.get("valid", False)) and not selected_building:
                selected_cells = {
                    "B7": str(cells.get("B7", "") or "").strip(),
                    "D7": str(cells.get("D7", "") or "").strip(),
                }
                selected_building = building
        try:
            if selected_building:
                emit_log(
                    "[交接班][室外温湿度] 已统一本批次共享值 "
                    f"source={selected_building}, B7={selected_cells.get('B7', '-') or '-'}, "
                    f"D7={selected_cells.get('D7', '-') or '-'}"
                )
            else:
                emit_log("[交接班][室外温湿度] 五楼均无有效干球/湿球温度，本批次共享值写空")
        except Exception:  # noqa: BLE001
            pass
        self._send_outdoor_temperature_anomaly_alerts(
            duty_date=duty_date,
            duty_shift=duty_shift,
            validation_results=validation_results,
            selected_building=selected_building,
            selected_cells=selected_cells,
            emit_log=emit_log,
        )
        return {
            "B7": selected_cells.get("B7", ""),
            "D7": selected_cells.get("D7", ""),
            "_selected_building": selected_building,
            "_resolved": "1",
        }

    def _persist_shared_outdoor_temperature_cells(
        self,
        *,
        batch_key: str,
        shared_outdoor_cells: Dict[str, Any],
        emit_log: Callable[[str], None],
    ) -> None:
        if not str(batch_key or "").strip() or not shared_outdoor_cells.get("_resolved"):
            return
        try:
            outdoor_state = self._review_session_service.get_outdoor_temperature_state(batch_key=batch_key)
            outdoor_block = (
                outdoor_state.get("shared_blocks", {}).get("outdoor_temperature", {})
                if isinstance(outdoor_state, dict)
                else {}
            )
            if int(outdoor_block.get("revision", 0) or 0) <= 0:
                self._review_session_service.save_outdoor_temperature(
                    batch_key=batch_key,
                    building=str(shared_outdoor_cells.get("_selected_building", "") or "system").strip() or "system",
                    cells={cell: shared_outdoor_cells.get(cell, "") for cell in ("B7", "D7")},
                )
        except Exception as exc:  # noqa: BLE001
            emit_log(f"[交接班][室外温湿度] 共享审核块写入失败，继续生成: {exc}")

    @staticmethod
    def _merge_shared_outdoor_cells_into_prebuilt(
        prebuilt_fixed: Dict[str, tuple[Dict[str, str], datetime, ShiftRosterAssignment | None, Dict[str, Any]]],
        shared_outdoor_cells: Dict[str, Any],
    ) -> None:
        if not shared_outdoor_cells.get("_resolved"):
            return
        for building_key, prebuilt in list(prebuilt_fixed.items()):
            fixed_values, date_ref_override, assignment, alarm_summary_payload = prebuilt
            merged_fixed = dict(fixed_values or {})
            for cell_name in ("B7", "D7"):
                merged_fixed[cell_name] = str(shared_outdoor_cells.get(cell_name, "") or "").strip()
            prebuilt_fixed[building_key] = (
                merged_fixed,
                date_ref_override,
                assignment,
                alarm_summary_payload,
            )

    @staticmethod
    def _previous_duty_context(*, duty_date: str, duty_shift: str) -> tuple[str, str]:
        duty_day = parse_duty_date(duty_date)
        shift_text = str(duty_shift or "").strip().lower()
        if shift_text == "day":
            return (duty_day - timedelta(days=1)).strftime("%Y-%m-%d"), "night"
        return duty_day.strftime("%Y-%m-%d"), "day"

    def _build_alarm_summary_for_window(
        self,
        *,
        building: str,
        start_time: str,
        end_time: str,
        emit_log: Callable[[str], None],
        alarm_selection_snapshot: Dict[str, Any] | None = None,
        alarm_document_cache: Dict[str, Dict[str, Any]] | None = None,
    ) -> Dict[str, Any]:
        fallback = self._build_alarm_fallback()
        total_text = fallback["total"]
        unrecovered_text = fallback["unrecovered"]
        accept_desc_text = fallback["accept_desc"]
        try:
            alarm_summary = self._alarm_json_repo.query_alarm_summary(
                building=building,
                start_time=start_time,
                end_time=end_time,
                emit_log=emit_log,
                selection_snapshot=alarm_selection_snapshot,
                document_cache=alarm_document_cache,
            )
            total_text = str(alarm_summary.total_count)
            unrecovered_text = str(alarm_summary.unrecovered_count)
            accept_desc_text = str(alarm_summary.accept_description or "").strip() or fallback["accept_desc"]
            return self._build_alarm_summary_payload(
                source="alarm_json",
                building=building,
                start_time=start_time,
                end_time=end_time,
                fallback=fallback,
                total_text=total_text,
                unrecovered_text=unrecovered_text,
                accept_desc_text=accept_desc_text,
                alarm_summary=alarm_summary,
                coverage_ok=bool(getattr(alarm_summary, "coverage_ok", True)),
                fallback_used=bool(getattr(alarm_summary, "fallback_used", False)),
            )
        except Exception as exc:  # noqa: BLE001
            emit_log(f"[交接班][告警JSON] building={building} 读取失败，按兜底填充: {exc}")
            if accept_desc_text == "/":
                accept_desc_text = "告警数据未就绪，请核对"
            return self._build_alarm_summary_payload(
                source="alarm_json",
                building=building,
                start_time=start_time,
                end_time=end_time,
                fallback=fallback,
                total_text=total_text,
                unrecovered_text=unrecovered_text,
                accept_desc_text=accept_desc_text,
                coverage_ok=False,
                fallback_used=True,
                error=str(exc),
            )

    @guard_generation
    def run_from_existing_file(
        self,
        *,
        building: str,
        data_file: str,
        end_time: str | None = None,
        duty_date: str | None = None,
        duty_shift: str | None = None,
        start_time: str | None = None,
        fixed_cell_values: Dict[str, Any] | None = None,
        date_ref_override: datetime | None = None,
        roster_assignment: ShiftRosterAssignment | None = None,
        category_payloads: Dict[str, Any] | None = None,
        event_query_by_building: EventQueryByBuilding | None = None,
        change_rows_by_building: ChangeRowsByBuilding | None = None,
        exercise_rows_by_building: ExerciseRowsByBuilding | None = None,
        maintenance_rows_by_building: MaintenanceRowsByBuilding | None = None,
        other_important_work_rows_by_building: OtherImportantWorkRowsByBuilding | None = None,
        training_items: Dict[str, Any] | None = None,
        long_day_values: Dict[str, str] | None = None,
        engineer_directory_records: List[Dict[str, str]] | None = None,
        alarm_selection_snapshot: Dict[str, Any] | None = None,
        alarm_document_cache: Dict[str, Dict[str, Any]] | None = None,
        alarm_summary_payload: Dict[str, Any] | None = None,
        capacity_source_file: str | None = None,
        source_mode: str = "from_file",
        auto_send_review_link: bool = True,
        only_if_missing: bool = False,
        protect_confirmed: bool = False,
        emit_log: Callable[[str], None] = print,
    ) -> Dict[str, Any]:
        preserved_log = ""
        existing = None
        if only_if_missing or protect_confirmed:
            existing = self._review_session_service.get_session_for_building_duty_fast(building, duty_date, duty_shift)
        if only_if_missing:
            # Recheck under the per-building generation lock: another process may have finished
            # while this worker was preparing shared inputs.
            reused = reuse_generated_report_pair(existing)
            if reused:
                emit_log(f"[交接班][审核生成] {reused['session_id']} 已生成，复用现有文件，不重复生成")
                return {"results": [], "reused_report_pair": reused}
            if isinstance(existing, dict):
                if existing.get("manual_regenerated") or existing.get("confirmed"):
                    raise RuntimeError(f"{building} 已人工生成或确认，自动任务不会覆盖现有文件")
                candidate = str(existing.get("output_file") or "").strip()
                if candidate and Path(candidate).is_file() and Path(candidate).stat().st_size > 0:
                    preserved_log = candidate
        if protect_confirmed and isinstance(existing, dict) and existing.get("confirmed"):
            raise RuntimeError(f"{building} 已确认上传，未覆盖现有文件")
        summary = RunSummary(mode="from_existing_file")
        result = BuildingResult(building=building, data_file=data_file)
        duty_date_text = str(duty_date or "").strip()
        duty_shift_text = str(duty_shift or "").strip().lower()
        start_time_text = str(start_time or "").strip()
        end_time_text = str(end_time or "").strip()
        roster_applied = False
        resolved_alarm_summary = dict(alarm_summary_payload or {})

        # 无论是否传入 fixed_cell_values，只要班次上下文不完整，都先自动推断。
        if not duty_date_text or not duty_shift_text:
            inferred_date, inferred_shift = self._infer_duty_by_now()
            duty_date_text = duty_date_text or inferred_date
            duty_shift_text = duty_shift_text or inferred_shift
            emit_log(
                f"[交接班][已有数据表] 未提供完整班次参数，自动推断 duty_date={duty_date_text}, "
                f"duty_shift={duty_shift_text}"
            )

        if fixed_cell_values is None and duty_date_text and duty_shift_text:
            if not start_time_text or not end_time_text:
                duty_window = self._build_alarm_duty_window(
                    duty_date=duty_date_text,
                    duty_shift=duty_shift_text,
                )
                start_time_text = duty_window.start_time
                end_time_text = duty_window.end_time
            fixed_cell_values, date_ref_override, resolved_alarm_summary = self._build_fixed_values_with_alarm(
                building=building,
                duty_date=duty_date_text,
                duty_shift=duty_shift_text,
                start_time=start_time_text,
                end_time=end_time_text,
                emit_log=emit_log,
                roster_assignment=roster_assignment,
                preloaded_long_day_values=long_day_values,
                alarm_selection_snapshot=alarm_selection_snapshot,
                alarm_document_cache=alarm_document_cache,
            )
            roster_applied = True
            emit_log(
                f"[交接班][已有数据表] 已应用固定单元格填充 duty_date={duty_date_text}, "
                f"duty_shift={duty_shift_text}, start={start_time_text}, end={end_time_text}"
            )
        elif isinstance(fixed_cell_values, dict):
            fixed_cell_values = {
                str(k).strip(): ("" if v is None else str(v).strip())
                for k, v in fixed_cell_values.items()
                if str(k).strip()
            }

        if duty_date_text and duty_shift_text and not roster_applied:
            roster_fixed = self._build_shift_roster_fixed_values(
                building=building,
                duty_date=duty_date_text,
                duty_shift=duty_shift_text,
                emit_log=emit_log,
                assignment=roster_assignment,
                preloaded_long_day_values=long_day_values,
            )
            fixed_cell_values = dict(fixed_cell_values or {})
            fixed_cell_values.update(roster_fixed)
            if date_ref_override is None:
                duty_day = parse_duty_date(duty_date_text)
                date_ref_override = datetime(duty_day.year, duty_day.month, duty_day.day, 0, 0, 0)

        if category_payloads is None and duty_date_text and duty_shift_text:
            roster_cfg = self.config.get("shift_roster", {})
            cells_cfg = roster_cfg.get("cells", {}) if isinstance(roster_cfg, dict) else {}
            current_people_cell = str(cells_cfg.get("current_people", "C3")).strip().upper() or "C3"
            next_people_cell = str(cells_cfg.get("next_people", "G3")).strip().upper() or "G3"
            current_people_text = self._find_cell_value_case_insensitive(fixed_cell_values, current_people_cell)
            next_people_text = self._find_cell_value_case_insensitive(fixed_cell_values, next_people_cell)
            is_current_duty_context = self._is_current_duty_context(
                duty_date=duty_date_text,
                duty_shift=duty_shift_text,
            )
            combined_category_payloads: Dict[str, Any] = {}
            try:
                combined_category_payloads.update(TrainingManagementPayloadBuilder(self.config).build(
                    building=building, duty_date=duty_date_text,
                    current_people=current_people_text, next_people=next_people_text, emit_log=emit_log,
                    preloaded_items=training_items,
                ))
            except Exception as exc:  # noqa: BLE001
                emit_log(f"[交接班][培训管理] 自动读取失败，可在审核页刷新重试: {exc}")
            try:
                event_payloads = self._event_category_builder.build(
                    building=building,
                    duty_date=duty_date_text,
                    duty_shift=duty_shift_text,
                    follower_text=current_people_text,
                    is_current_duty_context=is_current_duty_context,
                    preloaded_query_result_by_building=event_query_by_building,
                    emit_log=emit_log,
                )
                if isinstance(event_payloads, dict):
                    combined_category_payloads.update(event_payloads)
            except Exception as exc:  # noqa: BLE001
                emit_log(f"[交接班][事件分类] 构建失败，按空分类继续: {exc}")
            try:
                change_payloads = self._change_management_builder.build(
                    building=building,
                    duty_date=duty_date_text,
                    duty_shift=duty_shift_text,
                    preloaded_rows_by_building=change_rows_by_building,
                    preloaded_engineers=engineer_directory_records,
                    emit_log=emit_log,
                )
                if isinstance(change_payloads, dict):
                    combined_category_payloads.update(change_payloads)
            except Exception as exc:  # noqa: BLE001
                emit_log(f"[交接班][变更管理] 构建失败，按空分类继续: {exc}")
            try:
                exercise_assignment = roster_assignment
                if exercise_assignment is None and self._exercise_management_builder.repo.get_config().get("enabled"):
                    exercise_assignment = self._shift_roster_repo.query_assignment(
                        building=building, duty_date=duty_date_text, duty_shift=duty_shift_text, emit_log=emit_log,
                    )
                exercise_payloads = self._exercise_management_builder.build(
                    building=building,
                    duty_date=duty_date_text,
                    duty_shift=duty_shift_text,
                    executor_text=current_people_text,
                    current_team=exercise_assignment.current_team if exercise_assignment else "",
                    preloaded_rows_by_building=exercise_rows_by_building,
                    emit_log=emit_log,
                )
                if isinstance(exercise_payloads, dict):
                    combined_category_payloads.update(exercise_payloads)
            except Exception as exc:  # noqa: BLE001
                emit_log(f"[交接班][演练管理] 构建失败，按空分类继续: {exc}")
            try:
                maintenance_payloads = self._maintenance_management_builder.build(
                    building=building,
                    duty_date=duty_date_text,
                    duty_shift=duty_shift_text,
                    preloaded_rows_by_building=maintenance_rows_by_building,
                    preloaded_engineers=engineer_directory_records,
                    emit_log=emit_log,
                )
                if isinstance(maintenance_payloads, dict):
                    combined_category_payloads.update(maintenance_payloads)
            except Exception as exc:  # noqa: BLE001
                emit_log(f"[交接班][维护管理] 构建失败，按空分类继续: {exc}")
            try:
                other_important_work_payloads = self._other_important_work_builder.build(
                    building=building,
                    duty_date=duty_date_text,
                    duty_shift=duty_shift_text,
                    preloaded_rows_by_building=other_important_work_rows_by_building,
                    preloaded_maintenance_rows_by_building=maintenance_rows_by_building,
                    preloaded_engineers=engineer_directory_records,
                    emit_log=emit_log,
                )
                if isinstance(other_important_work_payloads, dict):
                    combined_category_payloads.update(other_important_work_payloads)
            except Exception as exc:  # noqa: BLE001
                emit_log(f"[交接班][其他重要工作] 构建失败，按空分类继续: {exc}")
            combined_category_payloads.update(
                self._build_attention_handover_payloads(
                    building=building,
                    next_people_text=next_people_text,
                    emit_log=emit_log,
                )
            )
            category_payloads = combined_category_payloads

        result.alarm_summary = dict(resolved_alarm_summary or {})
        upload_date = _norm(duty_date_text or (end_time_text.split(" ")[0] if end_time_text else ""), "-")
        failed_stage = "数据解析"
        managed_source_file_cache: Dict[str, Any] | None = None
        previous_managed_source_path = ""

        try:
            extracted = self._extract_service.extract(building=building, data_file=data_file)
            failed_stage = "模板填充"
            normalized_category_payloads = category_payloads if isinstance(category_payloads, dict) else {}
            filled = self._fill_service.fill(
                building=building,
                data_file=data_file,
                hits=extracted["hits"],
                effective_config=extracted["effective_config"],
                duty_date=duty_date_text,
                duty_shift=duty_shift_text,
                end_time=end_time_text or None,
                fixed_cell_values=fixed_cell_values,
                date_ref_override=date_ref_override,
                category_payloads=normalized_category_payloads,
                write_output_file=not preserved_log,
                emit_log=emit_log,
            )
            result.output_file = preserved_log or filled["output_file"]
            result.fills = filled["fills"]
            result.missing_metrics = sorted(list(filled["missing_metric_to_cell"].keys()))
            metric_origin_context = self._build_metric_origin_context(
                hits=extracted.get("hits", {}),
                effective_config=extracted.get("effective_config", {}),
            )
            hvdc_source_d_name = str(
                getattr(
                    (extracted.get("hits", {}) or {}).get("hvdc_load_max"),
                    "d_name",
                    "",
                )
                or ""
            ).strip()
            session_source_data_attachment_export = {
                "status": "skipped",
                "reason": "missing_duty_context",
                "uploaded_count": 0,
                "error": "",
                "uploaded_at": "",
                "uploaded_revision": 0,
            }
            session_cabinet_shift_record_export = {
                "status": "skipped",
                "reason": "missing_duty_context",
                "record_id": "",
                "error": "",
                "uploaded_at": "",
                "updated_at": "",
                "uploaded_revision": 0,
            }
            if duty_date_text and duty_shift_text:
                session_source_data_attachment_export = (
                    self._source_data_attachment_export_service.build_deferred_state(
                        duty_shift=duty_shift_text,
                    )
                )
                session_cabinet_shift_record_export = (
                    self._cabinet_shift_record_export_service.build_deferred_state(
                        duty_shift=duty_shift_text,
                    )
                )
                emit_log(
                    "[交接班][源数据附件] 延后上传: "
                    f"building={building}, duty_date={duty_date_text}, duty_shift={duty_shift_text}, "
                    f"原因={_followup_reason_text(session_source_data_attachment_export.get('reason'))}"
                )
            else:
                emit_log(
                    "[交接班][源数据附件] 跳过: 缺少班次上下文 "
                    f"building={building}, duty_date={duty_date_text or '-'}, duty_shift={duty_shift_text or '-'}"
                )
            capacity_output_file = ""
            capacity_status = "skipped"
            capacity_error = ""
            capacity_warnings: List[str] = []
            capacity_sync: Dict[str, Any] = {}
            capacity_running_units: Dict[str, Any] = {}
            capacity_cooling_summary: Dict[str, Any] = {}
            capacity_load_rates: Dict[str, Any] = {}
            capacity_source_file_text = str(capacity_source_file or "").strip()
            if duty_date_text and duty_shift_text and result.output_file:
                if capacity_source_file_text:
                    try:
                        previous_date, previous_shift = self._previous_duty_context(
                            duty_date=duty_date_text,
                            duty_shift=duty_shift_text,
                        )
                        previous_window = self._build_alarm_duty_window(
                            duty_date=previous_date,
                            duty_shift=previous_shift,
                        )
                        previous_alarm_summary = self._build_alarm_summary_for_window(
                            building=building,
                            start_time=previous_window.start_time,
                            end_time=previous_window.end_time,
                            emit_log=emit_log,
                            alarm_selection_snapshot=alarm_selection_snapshot,
                            alarm_document_cache=alarm_document_cache,
                        )
                        capacity_result = self._capacity_report_service.generate(
                            building=building,
                            duty_date=duty_date_text,
                            duty_shift=duty_shift_text,
                            handover_output_file=result.output_file,
                            capacity_source_file=capacity_source_file_text,
                            roster_assignment=roster_assignment,
                            current_alarm_summary=resolved_alarm_summary,
                            previous_alarm_summary=previous_alarm_summary,
                            resolved_values_by_id=filled.get("resolved_values_by_id", {}),
                            metric_origin_context=metric_origin_context,
                            hvdc_source_d_name=hvdc_source_d_name,
                            emit_log=emit_log,
                        )
                        capacity_output_file = str(capacity_result.get("output_file", "") or "").strip()
                        capacity_status = str(capacity_result.get("status", "") or "success").strip() or "success"
                        capacity_error = str(capacity_result.get("error", "") or "").strip()
                        capacity_warnings = list(capacity_result.get("warnings", []) or [])
                        capacity_running_units = (
                            dict(capacity_result.get("running_units", {}))
                            if isinstance(capacity_result.get("running_units", {}), dict)
                            else {}
                        )
                        capacity_cooling_summary = (
                            dict(capacity_result.get("capacity_cooling_summary", {}))
                            if isinstance(capacity_result.get("capacity_cooling_summary", {}), dict)
                            else {}
                        )
                        capacity_sync = (
                            dict(capacity_result.get("capacity_sync", {}))
                            if isinstance(capacity_result.get("capacity_sync", {}), dict)
                            else {}
                        )
                        capacity_load_rates = (
                            dict(capacity_result.get("capacity_load_rates", {}))
                            if isinstance(capacity_result.get("capacity_load_rates", {}), dict)
                            else {}
                        )
                    except Exception as exc:  # noqa: BLE001
                        capacity_status = "failed"
                        capacity_error = str(exc)
                        emit_log(f"[交接班][容量报表] 生成失败 building={building}: {exc}")
                else:
                    capacity_status = "skipped"
                    capacity_error = "缺少交接班容量报表源文件"
            result.capacity_output_file = capacity_output_file
            result.capacity_status = capacity_status
            result.capacity_error = capacity_error
            result.capacity_warnings = list(capacity_warnings)
            capacity_required = bool(capacity_source_file_text) or only_if_missing
            capacity_ready = False
            if capacity_status.lower() in {"success", "ok"} and capacity_output_file:
                capacity_path = Path(capacity_output_file)
                try:
                    capacity_ready = capacity_path.is_file() and capacity_path.stat().st_size > 0
                except OSError:
                    pass
            if capacity_required and not capacity_ready:
                result.capacity_status = "failed"
                result.capacity_error = capacity_error or "未生成可用容量报表文件"
            review_session: Dict[str, Any] = {}
            if duty_date_text and duty_shift_text and result.output_file:
                managed_source_file_cache: Dict[str, Any] = {}
                previous_managed_source_path = ""
                if str(source_mode or "").strip().lower() == "from_file":
                    if self._deployment_role_mode() != "external":
                        session_id = self._review_session_service.build_session_id(building, duty_date_text, duty_shift_text)
                        previous_session = self._review_session_service.get_session_by_id(session_id)
                        previous_source_cache = (
                            previous_session.get("source_file_cache", {})
                            if isinstance(previous_session, dict) and isinstance(previous_session.get("source_file_cache", {}), dict)
                            else {}
                        )
                        previous_managed_source_path = str(previous_source_cache.get("stored_path", "")).strip()
                        managed_source_file_cache = self._managed_source_cache_service().persist_uploaded_source(
                            source_path=data_file,
                            building=building,
                            duty_date=duty_date_text,
                            duty_shift=duty_shift_text,
                            session_id=session_id,
                            original_name=Path(str(data_file or "").strip()).name,
                            previous_stored_path=previous_managed_source_path,
                            emit_log=emit_log,
                        )
                        result.data_file = str(managed_source_file_cache.get("stored_path", "")).strip() or result.data_file
                try:
                    review_session = self._review_session_service.register_generated_output(
                        building=building,
                        duty_date=duty_date_text,
                        duty_shift=duty_shift_text,
                        data_file=result.data_file,
                        output_file=result.output_file,
                        source_mode=source_mode,
                        source_file_cache=managed_source_file_cache,
                        source_data_attachment_export=session_source_data_attachment_export,
                        cabinet_shift_record_export=session_cabinet_shift_record_export,
                        capacity_output_file=result.capacity_output_file,
                        capacity_source_file=capacity_source_file_text,
                        capacity_status=result.capacity_status,
                        capacity_error=result.capacity_error,
                        capacity_warnings=result.capacity_warnings,
                        capacity_sync=capacity_sync,
                        capacity_running_units=capacity_running_units,
                        capacity_cooling_summary=capacity_cooling_summary,
                        capacity_load_rates=capacity_load_rates,
                    )
                    result.review_session = review_session
                    result.batch_key = str(review_session.get("batch_key", "")).strip()
                    result.confirmed = bool(review_session.get("confirmed", False))
                    result.cloud_sheet_sync = (
                        dict(review_session.get("cloud_sheet_sync", {}))
                        if isinstance(review_session.get("cloud_sheet_sync", {}), dict)
                        else {}
                    )
                    try:
                        ReviewDocumentStateService(self.config, emit_log=emit_log).ensure_document_for_session(
                            review_session, training_rows=normalized_category_payloads.get("培训管理", []),
                        )
                        try:
                            from app.modules.handover_review.api.routes import schedule_latest_review_documents_warmup

                            schedule_latest_review_documents_warmup(
                                SimpleNamespace(runtime_config=self.config, add_system_log=emit_log),
                                preferred_building=building,
                                reason="review_session_registered",
                                target_only=True,
                            )
                        except Exception as exc:  # noqa: BLE001
                            emit_log(
                                "[交接班][审核预热] 会话登记后首屏快照预热失败 "
                                f"building={building}, session_id={review_session.get('session_id', '-')}, error={exc}"
                            )
                    except Exception as exc:  # noqa: BLE001
                        emit_log(
                            "[交接班][审核SQLite] 初始化失败 "
                            f"building={building}, session_id={review_session.get('session_id', '-')}, error={exc}"
                        )
                    result.alarm_summary = dict(resolved_alarm_summary or {})
                    emit_log(
                        "[交接班][审核会话] 已登记 "
                        f"building={building}, session_id={review_session.get('session_id', '-')}, "
                        f"output={result.output_file}"
                    )
                    if auto_send_review_link and (not capacity_required or capacity_ready):
                        try:
                            delivery_state = self._review_link_delivery_service.send_for_session(
                                review_session,
                                source="auto",
                                force=False,
                                emit_log=emit_log,
                            )
                            review_session["review_link_delivery"] = delivery_state
                            result.review_session = review_session
                        except Exception as exc:  # noqa: BLE001
                            emit_log(
                                "[交接班][审核链接发送] 自动发送失败但不阻断主流程 "
                                f"building={building}, error={exc}"
                            )
                    elif not auto_send_review_link:
                        skipped_delivery_state = {
                            "status": "skipped_auto_disabled",
                            "last_attempt_at": "",
                            "last_sent_at": "",
                            "error": "本次生成已显式关闭审核链接自动发送",
                            "url": "",
                            "successful_recipients": [],
                            "failed_recipients": [],
                            "source": "auto_disabled",
                            "auto_attempted": False,
                            "auto_attempted_at": "",
                        }
                        try:
                            self._review_session_service.update_review_link_delivery(
                                session_id=str(review_session.get("session_id", "") or "").strip(),
                                review_link_delivery=skipped_delivery_state,
                            )
                            review_session["review_link_delivery"] = skipped_delivery_state
                            result.review_session = review_session
                        except Exception as exc:  # noqa: BLE001
                            emit_log(
                                "[交接班][审核链接发送] 自动发送跳过状态写入失败 "
                                f"building={building}, session_id={review_session.get('session_id', '-')}, error={exc}"
                            )
                        emit_log(
                            "[交接班][审核链接发送] 已跳过自动发送 "
                            f"building={building}, session_id={review_session.get('session_id', '-')}"
                        )
                except Exception as exc:  # noqa: BLE001
                    managed_stored_path = (
                        str(managed_source_file_cache.get("stored_path", "")).strip()
                        if isinstance(managed_source_file_cache, dict)
                        else ""
                    )
                    if (
                        managed_stored_path
                        and managed_stored_path != previous_managed_source_path
                    ):
                        self._managed_source_cache_service().remove_managed_source(
                            managed_stored_path,
                            emit_log=emit_log,
                        )
                    result.errors.append(f"审核会话登记失败: {exc}")
                    emit_log(f"[交接班][审核会话] 登记失败 building={building}: {exc}")
            if not result.alarm_summary:
                result.alarm_summary = dict(resolved_alarm_summary or {})
            if capacity_required and not capacity_ready:
                failed_stage = "容量报表"
                raise RuntimeError(f"{building} 容量报表生成失败: {result.capacity_error}")
            if capacity_required and not review_session:
                failed_stage = "审核会话登记"
                raise RuntimeError(f"{building} 成品未登记到审核页: {'；'.join(result.errors) or '未返回会话'}")
            result.success = True
            emit_log(
                "[文件上传成功] 功能=交接班日志 阶段=输出完成 楼栋="
                f"{_norm(building)} 文件={_norm(data_file)} 日期={upload_date} "
                f"详情={_norm(result.output_file)}"
            )
            summary.success_count = 1
        except Exception as exc:  # noqa: BLE001
            result.success = False
            result.errors.append(str(exc))
            summary.failed_count = 1
            summary.errors.append(str(exc))
            emit_log(
                "[文件流程失败] 功能=交接班日志 阶段="
                f"{failed_stage} 楼栋={_norm(building)} 文件={_norm(data_file)} "
                f"日期={upload_date} 错误={_norm(exc)}"
            )

        summary.results.append(result)
        return summary.to_dict()

    def _send_station_110_review_link_with_handover(
        self,
        result_summary: Dict[str, Any],
        *,
        duty_date: str = "",
        duty_shift: str = "",
        source: str,
        emit_log: Callable[[str], None],
    ) -> None:
        if not isinstance(result_summary, dict):
            return
        try:
            if int(result_summary.get("success_count", 0) or 0) <= 0:
                return
        except Exception:
            return

        duty_date_text = str(duty_date or result_summary.get("duty_date", "") or "").strip()
        duty_shift_text = str(duty_shift or result_summary.get("duty_shift", "") or "").strip().lower()
        if not duty_date_text or duty_shift_text not in {"day", "night"}:
            rows = result_summary.get("results", []) if isinstance(result_summary.get("results", []), list) else []
            for row in rows:
                if not isinstance(row, dict):
                    continue
                session = row.get("review_session", {}) if isinstance(row.get("review_session", {}), dict) else {}
                if not duty_date_text:
                    duty_date_text = str(session.get("duty_date", "") or "").strip()
                if duty_shift_text not in {"day", "night"}:
                    duty_shift_text = str(session.get("duty_shift", "") or "").strip().lower()
                if duty_date_text and duty_shift_text in {"day", "night"}:
                    break
        if not duty_date_text or duty_shift_text not in {"day", "night"}:
            emit_log(
                "[交接班][110站审核链接发送] 随楼栋审核链接发送跳过: "
                f"班次上下文不完整 duty_date={duty_date_text or '-'}, duty_shift={duty_shift_text or '-'}"
            )
            return

        try:
            batch_key = str(
                result_summary.get("batch_key", "")
                or self._review_session_service.build_batch_key(duty_date_text, duty_shift_text)
            ).strip()
            delivery = self._review_link_delivery_service.send_station_110_review_link(
                duty_date=duty_date_text,
                duty_shift=duty_shift_text,
                source=source,
                emit_log=emit_log,
            )
            delivery["batch_key"] = batch_key
            result_summary["station_110_review_link_delivery"] = delivery
        except Exception as exc:  # noqa: BLE001
            result_summary["station_110_review_link_delivery"] = {
                "building": "110站",
                "status": "failed",
                "error": str(exc),
                "duty_date": duty_date_text,
                "duty_shift": duty_shift_text,
                "batch_key": str(
                    result_summary.get("batch_key", "")
                    or self._review_session_service.build_batch_key(duty_date_text, duty_shift_text)
                ).strip(),
                "successful_recipients": [],
                "failed_recipients": [],
            }
            emit_log(
                "[交接班][110站审核链接发送] 随楼栋审核链接发送失败但不阻断主流程 "
                f"duty_date={duty_date_text}, duty_shift={duty_shift_text}, error={exc}"
            )

    def _trigger_station_h_sync_after_generation(
        self,
        result_summary: Dict[str, Any],
        *,
        duty_date: str = "",
        duty_shift: str = "",
        source: str,
        emit_log: Callable[[str], None],
    ) -> None:
        if not isinstance(result_summary, dict):
            return
        try:
            if int(result_summary.get("success_count", 0) or 0) <= 0:
                return
        except Exception:
            return

        duty_date_text = str(duty_date or result_summary.get("duty_date", "") or "").strip()
        duty_shift_text = str(duty_shift or result_summary.get("duty_shift", "") or "").strip().lower()
        if not duty_date_text or duty_shift_text not in {"day", "night"}:
            rows = result_summary.get("results", []) if isinstance(result_summary.get("results", []), list) else []
            for row in rows:
                if not isinstance(row, dict):
                    continue
                session = row.get("review_session", {}) if isinstance(row.get("review_session", {}), dict) else {}
                if not duty_date_text:
                    duty_date_text = str(session.get("duty_date", "") or "").strip()
                if duty_shift_text not in {"day", "night"}:
                    duty_shift_text = str(session.get("duty_shift", "") or "").strip().lower()
                if duty_date_text and duty_shift_text in {"day", "night"}:
                    break
        if not duty_date_text or duty_shift_text not in {"day", "night"}:
            result_summary["station_h_generation_sync"] = {
                "status": "skipped",
                "reason": "missing_duty_context",
                "source": source,
            }
            emit_log(
                "[交接班][H楼云表] 生成后同步跳过: "
                f"班次上下文不完整 duty_date={duty_date_text or '-'}, duty_shift={duty_shift_text or '-'}"
            )
            return

        batch_key = str(
            result_summary.get("batch_key", "")
            or self._review_session_service.build_batch_key(duty_date_text, duty_shift_text)
        ).strip()
        try:
            from handover_log_module.service.review_followup_trigger_service import ReviewFollowupTriggerService

            sync_result = ReviewFollowupTriggerService(self.config).trigger_station_h_sync_after_generation(
                batch_key=batch_key,
                duty_date=duty_date_text,
                duty_shift=duty_shift_text,
                emit_log=emit_log,
            )
            sync_result["source"] = source
            result_summary["station_h_generation_sync"] = sync_result
            station_result = (
                sync_result.get("station_h_sync", {})
                if isinstance(sync_result.get("station_h_sync", {}), dict)
                else {}
            )
            status = str(station_result.get("status", sync_result.get("status", "")) or "").strip().lower()
            reason = str(station_result.get("reason", sync_result.get("reason", "")) or "").strip()
            if status == "success":
                emit_log(f"[交接班][H楼云表] 已在交接班生成后同步 batch={batch_key}")
            elif reason and reason != "already_synced_once":
                emit_log(
                    f"[交接班][H楼云表] 生成后同步暂未执行 batch={batch_key}, "
                    f"status={status or '-'}, reason={reason}"
                )
        except Exception as exc:  # noqa: BLE001
            result_summary["station_h_generation_sync"] = {
                "status": "failed",
                "error": str(exc),
                "batch_key": batch_key,
                "source": source,
            }
            emit_log(f"[交接班][H楼云表] 生成后同步失败但不阻断主流程 batch={batch_key}, error={exc}")

    def _skip_manual_generated_buildings(
        self, buildings: List[str], *, duty_date: str, duty_shift: str, emit_log: Callable[[str], None]
    ) -> List[str]:
        if not duty_date or not duty_shift:
            raise ValueError("自动交接班生成缺少日期或班次，无法检查人工生成状态")
        remaining = []
        for building in buildings:
            if self._review_session_service.is_manual_regenerated_for_duty(
                building=building, duty_date=duty_date, duty_shift=duty_shift,
            ):
                emit_log(f"[交接班调度] 本楼本班次已人工生成，跳过自动生成: building={building}, duty={duty_date}/{duty_shift}")
            else:
                remaining.append(building)
        return remaining

    def run_from_existing_files(
        self,
        *,
        building_files: List[tuple[str, str]],
        capacity_building_files: List[tuple[str, str]] | None = None,
        configured_buildings: List[str] | None = None,
        end_time: str | None = None,
        duty_date: str | None = None,
        duty_shift: str | None = None,
        auto_send_review_link: bool = True,
        skip_manual_generated: bool = False,
        only_if_missing: bool = False,
        protect_confirmed: bool = False,
        emit_log: Callable[[str], None] = print,
    ) -> Dict[str, Any]:
        summary = RunSummary(mode="from_existing_files")
        selected_buildings: List[str] = []
        normalized_files: List[tuple[str, str]] = []
        capacity_file_map: Dict[str, str] = {}
        for building, data_file in building_files or []:
            building_text = str(building or "").strip()
            data_file_text = str(data_file or "").strip()
            if not building_text or not data_file_text:
                continue
            existing_file = next((path for name, path in normalized_files if name == building_text), None)
            if existing_file is not None:
                if existing_file != data_file_text:
                    raise ValueError(f"{building_text} 同批次存在不同交接班源文件，请检查源文件索引")
                emit_log(f"[交接班][批次去重] 已合并重复源文件 building={building_text}")
                continue
            normalized_files.append((building_text, data_file_text))
            if building_text not in selected_buildings:
                selected_buildings.append(building_text)
        for building, data_file in capacity_building_files or []:
            building_text = str(building or "").strip()
            data_file_text = str(data_file or "").strip()
            if building_text and data_file_text:
                capacity_file_map[building_text] = data_file_text

        configured = [
            str(item or "").strip()
            for item in (configured_buildings or self._resolve_target_buildings(None))
            if str(item or "").strip()
        ]
        skipped_buildings = [building for building in configured if building not in selected_buildings]
        if skip_manual_generated:
            duty_date = str(duty_date or "").strip()
            duty_shift = str(duty_shift or "").strip().lower()
            if not duty_date or not duty_shift:
                inferred_date, inferred_shift = self._infer_duty_by_now()
                duty_date = duty_date or inferred_date
                duty_shift = duty_shift or inferred_shift
            selected_buildings = self._skip_manual_generated_buildings(
                selected_buildings, duty_date=str(duty_date or "").strip(),
                duty_shift=str(duty_shift or "").strip().lower(), emit_log=emit_log,
            )
            normalized_files = [(building, path) for building, path in normalized_files if building in selected_buildings]
            skipped_buildings = [building for building in configured if building not in selected_buildings]
            if not selected_buildings:
                return {**summary.to_dict(), "status": "skipped", "reason": "manual_regenerated",
                        "selected_buildings": [], "skipped_buildings": skipped_buildings}
        query_context = HandoverQueryContext(
            duty_date=str(duty_date or "").strip(),
            duty_shift=str(duty_shift or "").strip().lower(),
            target_buildings=selected_buildings,
        )
        if query_context.duty_date and query_context.duty_shift and selected_buildings:
            query_context = self._build_query_context(
                buildings=selected_buildings,
                duty_date=query_context.duty_date,
                duty_shift=query_context.duty_shift,
                emit_log=emit_log,
            )
        alarm_selection_snapshot: Dict[str, Any] | None = None
        alarm_document_cache: Dict[str, Dict[str, Any]] | None = None
        if self._deployment_role_mode() == "external" and query_context.duty_date and query_context.duty_shift and selected_buildings:
            try:
                duty_window = self._build_alarm_duty_window(
                    duty_date=query_context.duty_date,
                    duty_shift=query_context.duty_shift,
                )
                alarm_document_cache = {}
                alarm_selection_snapshot = self._alarm_json_repo.ensure_window_coverage(
                    buildings=selected_buildings,
                    start_time=duty_window.start_time,
                    end_time=duty_window.end_time,
                    duty_date=query_context.duty_date,
                    duty_shift=query_context.duty_shift,
                    emit_log=emit_log,
                    document_cache=alarm_document_cache,
                )
            except Exception as exc:  # noqa: BLE001
                emit_log(f"[交接班][告警JSON] 批量选源快照构建失败，后续按单楼兜底: {exc}")

        prebuilt_fixed: Dict[str, tuple[Dict[str, str], datetime, ShiftRosterAssignment | None, Dict[str, Any]]] = {}
        prebuilt_start_time = ""
        prebuilt_end_time = ""
        if query_context.duty_date and query_context.duty_shift:
            duty_window = self._build_alarm_duty_window(
                duty_date=query_context.duty_date,
                duty_shift=query_context.duty_shift,
            )
            prebuilt_start_time = duty_window.start_time
            prebuilt_end_time = duty_window.end_time
            for building, _data_file in normalized_files:
                assignment = query_context.roster_assignments.get(building)
                try:
                    fixed_cell_values, date_ref_override, alarm_summary_payload = self._build_fixed_values_with_alarm(
                        building=building,
                        duty_date=query_context.duty_date,
                        duty_shift=query_context.duty_shift,
                        start_time=duty_window.start_time,
                        end_time=duty_window.end_time,
                        emit_log=emit_log,
                        roster_assignment=assignment,
                        include_roster=False,
                        preloaded_long_day_values=query_context.long_day_values_by_building.get(building),
                        alarm_selection_snapshot=alarm_selection_snapshot,
                        alarm_document_cache=alarm_document_cache,
                    )
                    prebuilt_fixed[building] = (fixed_cell_values, date_ref_override, assignment, alarm_summary_payload)
                except Exception as exc:  # noqa: BLE001
                    emit_log(f"[交接班][已有数据表批量] building={building} 固定值预构建失败，按单楼兜底: {exc}")

            shared_outdoor_cells = self._resolve_shared_outdoor_temperature_cells(
                [{"building": building, "file_path": data_file} for building, data_file in normalized_files],
                duty_date=query_context.duty_date,
                duty_shift=query_context.duty_shift,
                emit_log=emit_log,
            )
            if shared_outdoor_cells.get("_resolved"):
                batch_key = self._review_session_service.build_batch_key(
                    query_context.duty_date,
                    query_context.duty_shift,
                )
                self._persist_shared_outdoor_temperature_cells(
                    batch_key=batch_key,
                    shared_outdoor_cells=shared_outdoor_cells,
                    emit_log=emit_log,
                )
                self._merge_shared_outdoor_cells_into_prebuilt(prebuilt_fixed, shared_outdoor_cells)

        generation_jobs = []
        for building, data_file in normalized_files:
            try:
                fixed_cell_values: Dict[str, str] | None = None
                date_ref_override: datetime | None = None
                alarm_summary_payload: Dict[str, Any] | None = None
                assignment = query_context.roster_assignments.get(building)
                prebuilt = prebuilt_fixed.get(building)
                if prebuilt is not None:
                    fixed_cell_values, date_ref_override, assignment, alarm_summary_payload = prebuilt
                generation_jobs.append(dict(
                    building=building,
                    data_file=data_file,
                    end_time=end_time or prebuilt_end_time or None,
                    duty_date=duty_date,
                    duty_shift=duty_shift,
                    start_time=prebuilt_start_time or None,
                    fixed_cell_values=fixed_cell_values,
                    date_ref_override=date_ref_override,
                    roster_assignment=assignment,
                    event_query_by_building=query_context.event_query_by_building,
                    change_rows_by_building=query_context.change_rows_by_building,
                    exercise_rows_by_building=query_context.exercise_rows_by_building,
                    maintenance_rows_by_building=query_context.maintenance_rows_by_building,
                    other_important_work_rows_by_building=query_context.other_important_work_rows_by_building,
                    training_items=query_context.training_items,
                    long_day_values=query_context.long_day_values_by_building.get(building),
                    engineer_directory_records=query_context.engineer_directory_records,
                    alarm_selection_snapshot=alarm_selection_snapshot,
                    alarm_document_cache=alarm_document_cache,
                    alarm_summary_payload=alarm_summary_payload,
                    capacity_source_file=capacity_file_map.get(building),
                    source_mode="from_file",
                    auto_send_review_link=auto_send_review_link,
                    only_if_missing=only_if_missing,
                    protect_confirmed=protect_confirmed,
                    emit_log=emit_log,
                ))
            except Exception as exc:  # noqa: BLE001
                result = BuildingResult(building=building, data_file=data_file, success=False, errors=[str(exc)])
                summary.results.append(result)
                summary.failed_count += 1
                summary.errors.append(str(exc))
                emit_log(f"[交接班][已有数据表批量] building={building} 处理失败: {exc}")
                continue

        reused_report_pairs = {}
        for building, data_file, one in self._run_building_jobs(generation_jobs, emit_log):
            if isinstance(one.get("reused_report_pair"), dict):
                reused_report_pairs[building] = one["reused_report_pair"]
                continue
            for row in one.get("results", []):
                result = BuildingResult(
                    building=str(row.get("building", building)),
                    data_file=str(row.get("data_file", data_file)),
                    output_file=str(row.get("output_file", "")),
                    success=bool(row.get("success", False)),
                    fills=[],
                    missing_metrics=list(row.get("missing_metrics", [])),
                    cloud_sheet_sync=dict(row.get("cloud_sheet_sync", {}))
                    if isinstance(row.get("cloud_sheet_sync", {}), dict)
                    else {},
                    review_session=dict(row.get("review_session", {}))
                    if isinstance(row.get("review_session", {}), dict)
                    else {},
                    capacity_output_file=str(row.get("capacity_output_file", "")),
                    capacity_status=str(row.get("capacity_status", "")),
                    capacity_error=str(row.get("capacity_error", "")),
                    capacity_warnings=list(row.get("capacity_warnings", [])),
                    alarm_summary=dict(row.get("alarm_summary", {}))
                    if isinstance(row.get("alarm_summary", {}), dict)
                    else {},
                    batch_key=str(row.get("batch_key", "")),
                    confirmed=bool(row.get("confirmed", False)),
                    errors=list(row.get("errors", [])),
                )
                summary.results.append(result)
                if result.success:
                    summary.success_count += 1
                else:
                    summary.failed_count += 1

        result_summary = summary.to_dict()
        result_summary["selected_buildings"] = selected_buildings
        result_summary["skipped_buildings"] = skipped_buildings
        if reused_report_pairs:
            result_summary["reused_report_pairs"] = reused_report_pairs
            if not summary.results:
                return {**result_summary, "status": "skipped", "reason": "already_generated"}
        if str(duty_date or "").strip() and str(duty_shift or "").strip():
            result_summary["duty_date"] = str(duty_date or "").strip()
            result_summary["duty_shift"] = str(duty_shift or "").strip().lower()
            result_summary["batch_key"] = self._review_session_service.build_batch_key(
                result_summary["duty_date"],
                result_summary["duty_shift"],
            )
        if auto_send_review_link:
            self._send_station_110_review_link_with_handover(
                result_summary,
                duty_date=str(duty_date or "").strip(),
                duty_shift=str(duty_shift or "").strip().lower(),
                source="auto_with_handover_batch",
                emit_log=emit_log,
            )
        self._trigger_station_h_sync_after_generation(
            result_summary,
            duty_date=str(duty_date or "").strip(),
            duty_shift=str(duty_shift or "").strip().lower(),
            source="handover_generation_batch",
            emit_log=emit_log,
        )
        return result_summary

    def run_from_download(
        self,
        *,
        buildings: List[str] | None = None,
        end_time: str | None = None,
        duty_date: str | None = None,
        duty_shift: str | None = None,
        skip_manual_generated: bool = False,
        emit_log: Callable[[str], None] = print,
    ) -> Dict[str, Any]:
        summary = RunSummary(mode="from_download")
        duty_date_text = str(duty_date or "").strip()
        duty_shift_text = str(duty_shift or "").strip().lower()
        if skip_manual_generated:
            if not duty_date_text or not duty_shift_text:
                inferred_date, inferred_shift = self._infer_duty_by_now()
                duty_date_text = duty_date_text or inferred_date
                duty_shift_text = duty_shift_text or inferred_shift
                duty_date, duty_shift = duty_date_text, duty_shift_text
            target_buildings = self._resolve_target_buildings(buildings)
            buildings = self._skip_manual_generated_buildings(
                target_buildings, duty_date=duty_date_text, duty_shift=duty_shift_text, emit_log=emit_log,
            )
            if not buildings:
                return {**summary.to_dict(), "status": "skipped", "reason": "manual_regenerated",
                        "selected_buildings": [], "skipped_buildings": target_buildings}
        switched_external = False

        roster_prefetch: Dict[str, ShiftRosterAssignment] = {}
        if duty_date_text and duty_shift_text:
            prefetch_buildings = self._resolve_target_buildings(buildings)
            if prefetch_buildings:
                try:
                    roster_prefetch = self._shift_roster_repo.query_assignments(
                        buildings=prefetch_buildings,
                        duty_date=duty_date_text,
                        duty_shift=duty_shift_text,
                        emit_log=emit_log,
                    )
                except Exception as exc:  # noqa: BLE001
                    emit_log(f"[交接班][排班查询] 预取失败，后续按单楼兜底查询: {exc}")

        try:
            combined_download_result = self._download_service.run_with_capacity_report(
                buildings=buildings,
                end_time=end_time,
                duty_date=duty_date,
                duty_shift=duty_shift,
                emit_log=emit_log,
            )
            download_result = combined_download_result.get("handover", {}) if isinstance(combined_download_result.get("handover", {}), dict) else {}
            capacity_download_result = combined_download_result.get("capacity", {}) if isinstance(combined_download_result.get("capacity", {}), dict) else {}
            summary.start_time = str(download_result.get("start_time", ""))
            summary.end_time = str(download_result.get("end_time", ""))
            duty_date_text = str(download_result.get("duty_date", "")).strip() or duty_date_text
            duty_shift_text = str(download_result.get("duty_shift", "")).strip() or duty_shift_text
            if not duty_date_text or not duty_shift_text:
                inferred_date, inferred_shift = self._infer_duty_by_now()
                duty_date_text = duty_date_text or inferred_date
                duty_shift_text = duty_shift_text or inferred_shift
                emit_log(
                    "[交接班下载] 未返回完整班次上下文，已自动补齐 "
                    f"duty_date={duty_date_text}, duty_shift={duty_shift_text}"
                )
            upload_date = _norm(duty_date_text or (summary.end_time.split(" ")[0] if summary.end_time else ""))

            failed_downloads = download_result.get("failed", [])
            for item in failed_downloads:
                building = _norm(item.get("building", ""))
                error = _norm(item.get("error", "下载失败"))
                result = BuildingResult(building=building, data_file="")
                result.success = False
                result.errors.append(error)
                summary.results.append(result)
                summary.failed_count += 1
                emit_log(
                    "[文件流程失败] 功能=交接班日志 阶段=内网下载 楼栋="
                    f"{building} 文件=- 日期={upload_date} 错误={error}"
                )

            success_items = download_result.get("success_files", [])
            capacity_success_map = {
                str(item.get("building", "")).strip(): str(item.get("file_path", "")).strip()
                for item in (capacity_download_result.get("success_files", []) if isinstance(capacity_download_result.get("success_files", []), list) else [])
                if isinstance(item, dict) and str(item.get("building", "")).strip() and str(item.get("file_path", "")).strip()
            }
            success_buildings = [
                str(item.get("building", "")).strip()
                for item in success_items
                if str(item.get("building", "")).strip()
            ]
            query_context = HandoverQueryContext(
                duty_date=duty_date_text,
                duty_shift=duty_shift_text,
                target_buildings=success_buildings,
                roster_assignments=dict(roster_prefetch),
            )
            if duty_date_text and duty_shift_text and success_buildings:
                query_context = self._build_query_context(
                    buildings=success_buildings,
                    duty_date=duty_date_text,
                    duty_shift=duty_shift_text,
                    emit_log=emit_log,
                    preloaded_roster_assignments=roster_prefetch,
                    prefetch_roster=False,
                )
            alarm_selection_snapshot: Dict[str, Any] | None = None
            alarm_document_cache: Dict[str, Dict[str, Any]] | None = None
            if self._deployment_role_mode() == "external" and duty_date_text and duty_shift_text and success_buildings:
                try:
                    duty_window = self._build_alarm_duty_window(
                        duty_date=duty_date_text,
                        duty_shift=duty_shift_text,
                    )
                    alarm_document_cache = {}
                    alarm_selection_snapshot = self._alarm_json_repo.ensure_window_coverage(
                        buildings=success_buildings,
                        start_time=duty_window.start_time,
                        end_time=duty_window.end_time,
                        duty_date=duty_date_text,
                        duty_shift=duty_shift_text,
                        emit_log=emit_log,
                        document_cache=alarm_document_cache,
                    )
                except Exception as exc:  # noqa: BLE001
                    emit_log(f"[交接班][告警JSON] 选源快照构建失败，后续按单楼兜底: {exc}")
            prebuilt_fixed: Dict[str, tuple[Dict[str, str], datetime, ShiftRosterAssignment | None, Dict[str, Any]]] = {}
            if duty_date_text and duty_shift_text:
                duty_window = self._build_alarm_duty_window(
                    duty_date=duty_date_text,
                    duty_shift=duty_shift_text,
                )
                for item in success_items:
                    building = str(item.get("building", "")).strip()
                    if not building:
                        continue
                    assignment = roster_prefetch.get(building)
                    fixed_cell_values, date_ref_override, alarm_summary_payload = self._build_fixed_values_with_alarm(
                        building=building,
                        duty_date=duty_date_text,
                        duty_shift=duty_shift_text,
                        start_time=duty_window.start_time,
                        end_time=duty_window.end_time,
                        emit_log=emit_log,
                        roster_assignment=assignment,
                        include_roster=False,
                        preloaded_long_day_values=query_context.long_day_values_by_building.get(building),
                        alarm_selection_snapshot=alarm_selection_snapshot,
                        alarm_document_cache=alarm_document_cache,
                    )
                    prebuilt_fixed[building] = (fixed_cell_values, date_ref_override, assignment, alarm_summary_payload)
                shared_outdoor_cells = self._resolve_shared_outdoor_temperature_cells(
                    success_items,
                    duty_date=duty_date_text,
                    duty_shift=duty_shift_text,
                    emit_log=emit_log,
                )
                if shared_outdoor_cells.get("_resolved"):
                    batch_key = self._review_session_service.build_batch_key(duty_date_text, duty_shift_text)
                    self._persist_shared_outdoor_temperature_cells(
                        batch_key=batch_key,
                        shared_outdoor_cells=shared_outdoor_cells,
                        emit_log=emit_log,
                    )
                    self._merge_shared_outdoor_cells_into_prebuilt(prebuilt_fixed, shared_outdoor_cells)

            # 内网下载和告警查询完成后优先切回外网，再执行飞书相关填充。
            if success_items:
                try:
                    self._download_service.switch_external_after_download(emit_log)
                    switched_external = True
                except Exception as exc:  # noqa: BLE001
                    emit_log(f"[交接班下载] 切换外网异常: {exc}")

            generation_jobs = []
            for item in success_items:
                building = str(item.get("building", "")).strip()
                data_file = str(item.get("file_path", "")).strip()
                if not building or not data_file:
                    continue

                assignment = query_context.roster_assignments.get(building) or roster_prefetch.get(building)
                fixed_cell_values: Dict[str, str] | None = None
                date_ref_override: datetime | None = None
                alarm_summary_payload: Dict[str, Any] | None = None
                if duty_date_text and duty_shift_text:
                    prebuilt = prebuilt_fixed.get(building)
                    if prebuilt is not None:
                        fixed_cell_values, date_ref_override, assignment, alarm_summary_payload = prebuilt
                    else:
                        fixed_cell_values, date_ref_override, alarm_summary_payload = self._build_fixed_values_with_alarm(
                            building=building,
                            duty_date=duty_date_text,
                            duty_shift=duty_shift_text,
                            start_time=summary.start_time,
                            end_time=summary.end_time,
                            emit_log=emit_log,
                            roster_assignment=assignment,
                            include_roster=False,
                            preloaded_long_day_values=query_context.long_day_values_by_building.get(building),
                            alarm_selection_snapshot=alarm_selection_snapshot,
                            alarm_document_cache=alarm_document_cache,
                        )

                generation_jobs.append(dict(
                    building=building,
                    data_file=data_file,
                    end_time=summary.end_time or end_time,
                    duty_date=duty_date_text or None,
                    duty_shift=duty_shift_text or None,
                    start_time=summary.start_time or None,
                    fixed_cell_values=fixed_cell_values,
                    date_ref_override=date_ref_override,
                    roster_assignment=assignment,
                    category_payloads=None,
                    event_query_by_building=query_context.event_query_by_building,
                    change_rows_by_building=query_context.change_rows_by_building,
                    exercise_rows_by_building=query_context.exercise_rows_by_building,
                    maintenance_rows_by_building=query_context.maintenance_rows_by_building,
                    other_important_work_rows_by_building=query_context.other_important_work_rows_by_building,
                    training_items=query_context.training_items,
                    long_day_values=query_context.long_day_values_by_building.get(building),
                    engineer_directory_records=query_context.engineer_directory_records,
                    alarm_selection_snapshot=alarm_selection_snapshot,
                    alarm_document_cache=alarm_document_cache,
                    alarm_summary_payload=alarm_summary_payload,
                    capacity_source_file=capacity_success_map.get(building),
                    source_mode="from_download",
                    emit_log=emit_log,
                ))
            for building, data_file, one in self._run_building_jobs(generation_jobs, emit_log):
                one_results = one.get("results", [])
                for row in one_results:
                    result = BuildingResult(
                        building=str(row.get("building", building)),
                        data_file=str(row.get("data_file", data_file)),
                        output_file=str(row.get("output_file", "")),
                        success=bool(row.get("success", False)),
                        missing_metrics=list(row.get("missing_metrics", [])),
                        cloud_sheet_sync=dict(row.get("cloud_sheet_sync", {}))
                        if isinstance(row.get("cloud_sheet_sync", {}), dict)
                        else {},
                        review_session=dict(row.get("review_session", {}))
                        if isinstance(row.get("review_session", {}), dict)
                        else {},
                        capacity_output_file=str(row.get("capacity_output_file", "")),
                        capacity_status=str(row.get("capacity_status", "")),
                        capacity_error=str(row.get("capacity_error", "")),
                        capacity_warnings=list(row.get("capacity_warnings", [])),
                        alarm_summary=dict(row.get("alarm_summary", {}))
                        if isinstance(row.get("alarm_summary", {}), dict)
                        else {},
                        batch_key=str(row.get("batch_key", "")),
                        confirmed=bool(row.get("confirmed", False)),
                        errors=list(row.get("errors", [])),
                    )
                    summary.results.append(result)
                    if result.success:
                        summary.success_count += 1
                    else:
                        summary.failed_count += 1
        finally:
            if not switched_external:
                try:
                    self._download_service.switch_external_after_download(emit_log)
                except Exception as exc:  # noqa: BLE001
                    emit_log(f"[交接班下载] 切换外网异常: {exc}")

        result_summary = summary.to_dict()
        if duty_date_text:
            result_summary["duty_date"] = duty_date_text
        if duty_shift_text:
            result_summary["duty_shift"] = duty_shift_text
        self._send_station_110_review_link_with_handover(
            result_summary,
            duty_date=duty_date_text,
            duty_shift=duty_shift_text,
            source="auto_with_handover_download",
            emit_log=emit_log,
        )
        self._trigger_station_h_sync_after_generation(
            result_summary,
            duty_date=duty_date_text,
            duty_shift=duty_shift_text,
            source="handover_generation_download",
            emit_log=emit_log,
        )
        return result_summary
