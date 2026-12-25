from __future__ import annotations

import time
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Dict, List, Tuple

from app.modules.notify.service.webhook_notify_service import WebhookNotifyService
from app.modules.notify.service.top5_completion_notify_service import Top5CompletionNotifyService
from app.modules.alarm_rule_export_upload.service.alarm_rule_export_upload_service import (
    AlarmRuleExportUploadService,
)
from app.modules.system_screenshot_upload.service.system_screenshot_upload_service import (
    SystemScreenshotUploadService,
)
from app.modules.system_screenshot_upload.service.system_screenshot_demand_poller import (
    mark_demand_record_completed,
)
from app.modules.temperature_humidity_upload.service.temperature_humidity_upload_service import (
    TemperatureHumidityUploadService,
)
from app.modules.report_pipeline.service.calculation_service import CalculationService
from app.modules.report_pipeline.service.monthly_cache_continue_service import run_monthly_from_file_items
from app.modules.report_pipeline.service.orchestrator_service import OrchestratorService
from app.modules.sheet_import.service.sheet_import_service import SheetImportService
from app.modules.shared_bridge.service import shared_bridge_runtime_service as shared_bridge_runtime_module
from app.shared.utils.runtime_temp_workspace import cleanup_runtime_temp_dir
from handover_log_module.service.day_metric_standalone_upload_service import DayMetricStandaloneUploadService
from handover_log_module.api.facade import load_handover_config
from handover_log_module.repository.review_building_document_store import ReviewBuildingDocumentStore
from handover_log_module.service.handover_xlsx_write_queue_service import HandoverXlsxWriteQueueService
from handover_log_module.service.branch_power_upload_service import BranchPowerUploadService
from handover_log_module.service.review_link_delivery_service import ReviewLinkDeliveryService
from handover_log_module.service.review_document_state_service import ReviewDocumentStateService
from handover_log_module.service.review_session_service import ReviewSessionService, reuse_generated_report_pair
from handover_log_module.service.ali_monthly_over_power_attachment_service import AliMonthlyOverPowerAttachmentService
from handover_log_module.service.monthly_power_alert_report_service import MonthlyPowerAlertReportService
from handover_log_module.service.top5_power_report_service import (
    Top5PowerReportBitableUploadService,
    Top5PowerReportService,
)
from handover_log_module.service.wet_bulb_collection_service import WetBulbCollectionService
from pipeline_utils import get_app_dir


def _exception_detail(exc: BaseException) -> str:
    message = str(exc).strip()
    exception_type = type(exc).__name__
    return f"{exception_type}: {message}" if message else exception_type


def _parse_datetime_text(value: Any) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(text[:19], fmt)
        except ValueError:
            continue
    return None


def _parse_hms_text(value: Any, fallback: str) -> tuple[int, int, int]:
    text = str(value or "").strip() or fallback
    try:
        parts = [int(part) for part in text.split(":")]
        if len(parts) == 2:
            parts.append(0)
        if len(parts) >= 3:
            hour, minute, second = parts[:3]
            if 0 <= hour <= 23 and 0 <= minute <= 59 and 0 <= second <= 59:
                return hour, minute, second
    except Exception:
        pass
    if fallback != "00:00:00":
        return _parse_hms_text(fallback, "00:00:00")
    return 0, 0, 0


def _handover_scheduler_cfg(config: Dict[str, Any]) -> Dict[str, Any]:
    handover = config.get("handover_log", {}) if isinstance(config.get("handover_log", {}), dict) else {}
    scheduler = handover.get("scheduler", {}) if isinstance(handover.get("scheduler", {}), dict) else {}
    return scheduler


def _handover_scheduler_stale_after(config: Dict[str, Any], payload: Dict[str, Any]) -> datetime | None:
    explicit = _parse_datetime_text(payload.get("scheduler_stale_after"))
    if explicit is not None:
        return explicit
    slot = str(payload.get("scheduler_slot", "") or "").strip().lower()
    duty_date = str(payload.get("duty_date", "") or "").strip()
    duty_shift = str(payload.get("duty_shift", "") or "").strip().lower()
    if slot not in {"morning", "afternoon"} or not duty_date or duty_shift not in {"day", "night"}:
        return None
    try:
        duty_day = datetime.strptime(duty_date, "%Y-%m-%d").date()
    except ValueError:
        return None
    scheduler = _handover_scheduler_cfg(config)
    if slot == "morning" and duty_shift == "night":
        h, m, s = _parse_hms_text(scheduler.get("afternoon_time", "12:00:00"), "12:00:00")
        target_day = duty_day + timedelta(days=1)
        return datetime(target_day.year, target_day.month, target_day.day, h, m, s)
    if slot == "afternoon" and duty_shift == "day":
        h, m, s = _parse_hms_text(scheduler.get("morning_time", "02:00:00"), "02:00:00")
        target_day = duty_day + timedelta(days=1)
        return datetime(target_day.year, target_day.month, target_day.day, h, m, s)
    return None


def _stale_scheduled_handover_payload(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    *,
    now: datetime | None = None,
) -> Dict[str, Any]:
    slot = str(payload.get("scheduler_slot", "") or "").strip().lower()
    if slot not in {"morning", "afternoon"}:
        return {"stale": False}
    stale_after = _handover_scheduler_stale_after(config, payload)
    if stale_after is None:
        return {"stale": False, "slot": slot}
    current = now or datetime.now()
    stale = current >= stale_after
    return {
        "stale": stale,
        "slot": slot,
        "stale_after": stale_after.strftime("%Y-%m-%d %H:%M:%S"),
        "now": current.strftime("%Y-%m-%d %H:%M:%S"),
    }


def _cleanup_temp_dir(config: Dict[str, Any], payload: Dict[str, Any]) -> None:
    cleanup_dir = str(payload.get("cleanup_dir", "") or "").strip()
    if not cleanup_dir:
        return
    cleanup_runtime_temp_dir(Path(cleanup_dir), runtime_config=config, app_dir=get_app_dir())


def _review_routes():
    from app.modules.handover_review.api import routes as review_routes

    return review_routes


def _review_container(config: Dict[str, Any], emit_log: Callable[[str], None]):
    return SimpleNamespace(
        runtime_config=config,
        add_system_log=emit_log,
        config=config,
        config_path="",
        reload_config=lambda _cfg: None,
    )


def handle_handover_from_download(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    try:
        stale_check = _stale_scheduled_handover_payload(config, payload)
        if bool(stale_check.get("stale", False)):
            duty_date = str(payload.get("duty_date", "") or "").strip()
            duty_shift = str(payload.get("duty_shift", "") or "").strip().lower()
            buildings = [
                str(item or "").strip()
                for item in (payload.get("buildings") if isinstance(payload.get("buildings"), list) else [])
                if str(item or "").strip()
            ]
            emit_log(
                "[交接班调度] 自动任务已跨过下一班次生成时间，跳过旧班次生成: "
                f"slot={stale_check.get('slot', '-')}, duty_date={duty_date or '-'}, "
                f"duty_shift={duty_shift or '-'}, stale_after={stale_check.get('stale_after', '-')}, "
                f"now={stale_check.get('now', '-')}"
            )
            return {
                "status": "skipped",
                "reason": "scheduler_payload_stale",
                "duty_date": duty_date,
                "duty_shift": duty_shift,
                "buildings": buildings,
                "scheduler_stale": stale_check,
            }
        if bool(payload.get("skip_if_batch_fully_generated_and_sent", False)):
            duty_date = str(payload.get("duty_date", "") or "").strip()
            duty_shift = str(payload.get("duty_shift", "") or "").strip().lower()
            if duty_date and duty_shift:
                building_list = [
                    str(item or "").strip()
                    for item in (payload.get("buildings") if isinstance(payload.get("buildings"), list) else [])
                    if str(item or "").strip()
                ]
                try:
                    review_service = ReviewSessionService(load_handover_config(config))
                    completion = review_service.batch_generation_and_review_links_completed(
                        duty_date=duty_date,
                        duty_shift=duty_shift,
                        buildings=building_list,
                    )
                    if bool(completion.get("complete", False)):
                        try:
                            delivery_results = ReviewLinkDeliveryService(config).dispatch_pending_review_links(
                                emit_log=emit_log,
                            )
                        except Exception as exc:  # noqa: BLE001
                            delivery_results = []
                            emit_log(f"[交接班调度] 本班已完成状态下补查审核链接发送失败: {exc}")
                        emit_log(
                            "[交接班调度] 后台任务恢复前检测到本班已全量完成，跳过执行: "
                            f"duty_date={duty_date}, duty_shift={duty_shift}, "
                            f"buildings={','.join(completion.get('target_buildings', []) or building_list)}, "
                            f"review_link_dispatch={len(delivery_results)}"
                        )
                        return {
                            "status": "skipped",
                            "reason": "batch_fully_generated_and_review_links_sent",
                            "duty_date": duty_date,
                            "duty_shift": duty_shift,
                            "buildings": completion.get("target_buildings", []) or building_list,
                            "completion": completion,
                            "review_link_dispatch": delivery_results,
                        }
                except Exception as exc:  # noqa: BLE001
                    emit_log(f"[交接班调度] 检查本班全量完成状态失败，继续执行: {exc}")
        skip_manual_generated = bool(payload.get("scheduler_slot") or payload.get("skip_if_batch_fully_generated_and_sent"))
        orchestrator = OrchestratorService(config)
        if str(payload.get("resume_kind", "") or "").strip() == "shared_bridge_handover":
            raw_items = list(payload.get("building_files") or [])
            building_files: List[Tuple[str, str]] = []
            for item in raw_items:
                if not isinstance(item, dict):
                    continue
                building = str(item.get("building", "") or "").strip()
                file_path = str(item.get("file_path", "") or "").strip()
                if building and file_path:
                    building_files.append((building, file_path))
            raw_capacity_items = list(payload.get("capacity_building_files") or [])
            capacity_building_files: List[Tuple[str, str]] = []
            for item in raw_capacity_items:
                if not isinstance(item, dict):
                    continue
                building = str(item.get("building", "") or "").strip()
                file_path = str(item.get("file_path", "") or "").strip()
                if building and file_path:
                    capacity_building_files.append((building, file_path))
            return orchestrator.run_handover_from_files(
                building_files=building_files,
                capacity_building_files=capacity_building_files,
                end_time=payload.get("end_time"),
                duty_date=payload.get("duty_date"),
                duty_shift=payload.get("duty_shift"),
                skip_manual_generated=skip_manual_generated,
                only_if_missing=bool(payload.get("scheduler_slot")),
                emit_log=emit_log,
            )
        result = orchestrator.run_handover_from_download(
            buildings=payload.get("buildings"),
            end_time=payload.get("end_time"),
            duty_date=payload.get("duty_date"),
            duty_shift=payload.get("duty_shift"),
            skip_manual_generated=skip_manual_generated,
            emit_log=emit_log,
        )
        failure_summary = orchestrator.build_handover_download_failure_summary(result)
        if failure_summary:
            emit_log(
                "[交接班下载] 失败汇总告警: "
                f"buildings={str(failure_summary.get('building', '') or '-').strip() or '-'}, "
                f"detail={str(failure_summary.get('detail', '') or '-').strip() or '-'}"
            )
            notify.send_failure(
                stage="交接班日志（内网下载）",
                detail=str(failure_summary.get("detail", "") or "").strip() or "交接班内网下载存在失败楼栋",
                building=str(failure_summary.get("building", "") or "").strip() or None,
                emit_log=emit_log,
            )
        return result
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(stage="交接班日志（内网下载）", detail=str(exc), emit_log=emit_log)
        raise


def handle_day_metric_from_download(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    try:
        if str(payload.get("resume_kind", "") or "").strip() == "shared_bridge_day_metric":
            service = DayMetricStandaloneUploadService(config)
            return service.continue_from_source_files(
                selected_dates=list(payload.get("selected_dates") or []),
                buildings=list(payload.get("buildings") or []),
                source_units=list(payload.get("source_units") or []),
                building_scope=str(payload.get("building_scope", "") or "").strip() or "all_enabled",
                building=str(payload.get("building", "") or "").strip() or None,
                emit_log=emit_log,
            )
        orchestrator = OrchestratorService(config)
        return orchestrator.run_day_metric_from_download(
            selected_dates=list(payload.get("selected_dates") or []),
            building_scope=str(payload.get("building_scope", "") or "").strip(),
            building=str(payload.get("building", "") or "").strip() or None,
            emit_log=emit_log,
        )
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(
            stage="12项独立上传（内网下载）",
            detail=str(exc),
            building=str(payload.get("building", "") or "").strip() or None,
            emit_log=emit_log,
        )
        raise


def handle_branch_power_from_download(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
) -> Dict[str, Any]:
    service = BranchPowerUploadService(config)
    source_units = [item for item in list(payload.get("source_units") or []) if isinstance(item, dict)]
    target_business_date = str(
        payload.get("target_business_date", "")
        or payload.get("business_date", "")
        or ""
    ).strip()
    if not target_business_date:
        target_business_date = str(payload.get("target_bucket_key", "") or payload.get("bucket_key", "") or "").strip()
    if not target_business_date:
        raise RuntimeError("支路信息整日恢复任务缺少 target_business_date")
    target_business_date = target_business_date.replace("/", "-")[:10]
    try:
        target_business_date = datetime.strptime(target_business_date, "%Y-%m-%d").strftime("%Y-%m-%d")
    except ValueError as exc:
        raise RuntimeError("支路信息整日恢复任务 target_business_date 格式必须为 YYYY-MM-DD") from exc
    if not source_units:
        raise RuntimeError("支路信息整日恢复任务缺少共享源文件")
    return service.upload_day_from_source_files(
        business_date=target_business_date,
        source_units=source_units,
        upload_main_table=not bool(payload.get("skip_main_table", False)),
        emit_log=emit_log,
    )


def handle_wet_bulb_collection_run(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    try:
        if str(payload.get("resume_kind", "") or "").strip() == "shared_bridge_wet_bulb":
            service = WetBulbCollectionService(config)
            result = service.continue_from_source_units(
                source_units=list(payload.get("source_units") or []),
                emit_log=emit_log,
            )
            if str((result or {}).get("status", "") or "").strip().lower() == "skipped":
                normalized = dict(result or {})
                normalized["status"] = "ok"
                normalized["summary"] = str(normalized.get("summary", "") or "本次无可上传湿球温度结果，已保留目标表现有数据")
                return normalized
            return result
        orchestrator = OrchestratorService(config)
        source = str(payload.get("source", "") or "").strip() or "湿球温度定时采集"
        return orchestrator.run_wet_bulb_collection(emit_log=emit_log, source=source)
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(stage="湿球温度定时采集", detail=str(exc), emit_log=emit_log)
        raise


def handle_auto_once(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    source = str(payload.get("source", "") or "").strip() or "立即执行自动流程"
    try:
        if str(payload.get("resume_kind", "") or "").strip() == "shared_bridge_monthly_auto_once":
            return run_monthly_from_file_items(
                config,
                file_items=list(payload.get("file_items") or []),
                emit_log=emit_log,
                source_label=source,
            )
        orchestrator = OrchestratorService(config)
        return orchestrator.run_auto_once(emit_log, source=source)
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(stage=source, detail=str(exc), emit_log=emit_log)
        raise


def handle_multi_date(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    selected_dates = [str(item or "").strip() for item in list(payload.get("selected_dates") or []) if str(item or "").strip()]
    try:
        if str(payload.get("resume_kind", "") or "").strip() == "shared_bridge_monthly_multi_date":
            return run_monthly_from_file_items(
                config,
                file_items=list(payload.get("file_items") or []),
                emit_log=emit_log,
                source_label=str(payload.get("source_label", "") or "月报历史共享文件").strip() or "月报历史共享文件",
            )
        orchestrator = OrchestratorService(config)
        return orchestrator.run_multi_date(selected_dates, emit_log)
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(stage="多日期自动流程", detail=str(exc), emit_log=emit_log)
        raise


def handle_alarm_event_upload(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    mode = str(payload.get("mode", "") or "").strip().lower() or "full"
    building = str(payload.get("building", "") or "").strip()
    runtime = shared_bridge_runtime_module.SharedBridgeRuntimeService(
        runtime_config=config,
        app_version="worker",
        emit_log=emit_log,
    )
    try:
        if mode == "single_building":
            result = runtime.upload_alarm_event_source_cache_single_building_to_bitable(
                building=building,
                emit_log=emit_log,
            )
        else:
            required_bucket = str(payload.get("required_alarm_bucket") or "").strip()
            result = runtime.upload_alarm_event_source_cache_full_to_bitable(
                emit_log=emit_log, **({"required_bucket": required_bucket} if required_bucket else {}),
            )
        accepted = bool(result.get("accepted"))
        reason = str(result.get("reason", "") or "").strip().lower()
        if not accepted:
            raise RuntimeError(str(result.get("error", "") or "").strip() or "告警信息上传失败")
        if reason == "partial_completed":
            failed_entries = ", ".join(
                str(item or "").strip()
                for item in (result.get("failed_entries", []) if isinstance(result.get("failed_entries", []), list) else [])
                if str(item or "").strip()
            )
            raise RuntimeError(f"存在失败楼栋，请查看日志{f'：{failed_entries}' if failed_entries else ''}")
        return result
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(
            stage="告警信息上传",
            detail=str(exc),
            building=building or None,
            emit_log=emit_log,
        )
        raise
    finally:
        try:
            runtime.stop()
        except Exception:
            pass


def _top5_index_entries_by_building(entries: Any) -> List[Dict[str, Any]]:
    output: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for item in entries if isinstance(entries, list) else []:
        if not isinstance(item, dict):
            continue
        building = str(item.get("building", "") or "").strip()
        file_path = str(item.get("file_path", "") or "").strip()
        if not building or not file_path or building in seen:
            continue
        output.append({**item, "building": building, "file_path": file_path})
        seen.add(building)
    return output


def handle_top5_power_report(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
    runtime: Any = None,  # noqa: ANN401
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    service = Top5PowerReportService(config)
    upload_year_raw = str(payload.get("year", "") or "").strip()
    upload_month_raw = payload.get("month", None)
    if not upload_year_raw or upload_month_raw in (None, ""):
        raise RuntimeError("TOP5上传任务缺少目标年月，已拒绝使用当前年月兜底")
    upload_year, upload_month_text = Top5PowerReportBitableUploadService._validate_year_month(
        upload_year_raw,
        upload_month_raw,
    )
    upload_month = int(upload_month_text)
    payload_buildings = [
        str(item or "").strip()
        for item in (payload.get("buildings") if isinstance(payload.get("buildings"), list) else [])
        if str(item or "").strip()
    ]
    buildings = payload_buildings or service.all_buildings()
    bridge_runtime = shared_bridge_runtime_module.SharedBridgeRuntimeService(
        runtime_config=config,
        app_version="worker",
        emit_log=emit_log,
    )
    try:
        if runtime is not None:
            runtime.raise_if_cancelled()
        get_top5_monthly_by_month = getattr(bridge_runtime, "get_top5_monthly_by_month_cache_entries", None)
        if callable(get_top5_monthly_by_month):
            raw_monthly_entries = get_top5_monthly_by_month(
                year=upload_year,
                month=upload_month,
                buildings=buildings,
            )
        else:
            raw_monthly_entries = bridge_runtime.get_top5_monthly_by_date_cache_entries(
                selected_dates=[f"{upload_year}-{upload_month:02d}-01"],
                buildings=buildings,
            )
        monthly_entries = _top5_index_entries_by_building(
            raw_monthly_entries
        )
        missing_buildings = [building for building in buildings if building not in {item.get("building") for item in monthly_entries}]
        if missing_buildings:
            emit_log(
                "[TOP5功率文件生成] 所选月份 TOP5 月报源文件缺失，已请求内网端补采: "
                f"year={upload_year}, month={upload_month:02d}, buildings={','.join(missing_buildings)}"
            )
            monthly_entries = _top5_index_entries_by_building(
                bridge_runtime.refresh_top5_monthly_latest_cache_entries(
                    buildings=missing_buildings,
                    year=upload_year,
                    month=upload_month,
                    emit_log=emit_log,
                    cancel_check=runtime.raise_if_cancelled if runtime is not None else None,
                )
                + monthly_entries
            )
            if callable(get_top5_monthly_by_month):
                refreshed_month_entries = get_top5_monthly_by_month(
                    year=upload_year,
                    month=upload_month,
                    buildings=buildings,
                    require_fresh=True,
                )
            else:
                refreshed_month_entries = bridge_runtime.get_top5_monthly_by_date_cache_entries(
                    selected_dates=[f"{upload_year}-{upload_month:02d}-01"],
                    buildings=buildings,
                    require_fresh=True,
                )
            monthly_entries = _top5_index_entries_by_building(refreshed_month_entries or monthly_entries)
            missing_buildings = [building for building in buildings if building not in {item.get("building") for item in monthly_entries}]
        if missing_buildings:
            raise RuntimeError(
                "缺少所选年月 TOP5 月报源文件，未生成不完整报表: "
                f"year={upload_year}, month={upload_month:02d}, buildings={','.join(missing_buildings)}"
            )
        if runtime is not None:
            runtime.raise_if_cancelled()
        emit_log(
            "[TOP5功率文件生成] 本次源文件读取完成: "
            f"monthly={len(monthly_entries)}/{len(buildings)}, year={upload_year}, month={upload_month:02d}"
        )
        result = service.run(
            monthly_entries=monthly_entries,
            emit_log=emit_log,
        )
        if runtime is not None:
            runtime.raise_if_cancelled()
        upload_result = Top5PowerReportBitableUploadService(config).upload_report(
            file_path=str(result.get("output_file", "") or ""),
            year=upload_year,
            month=upload_month,
            emit_log=emit_log,
        )
        result["bitable_upload"] = upload_result
        output_file = str(result.get("output_file", "") or "").strip()
        file_name = str(result.get("file_name", "") or "").strip() or Path(output_file).name or "-"
        try:
            completion_notification = Top5CompletionNotifyService(config).send_completion(
                year=upload_year,
                month=upload_month,
                file_name=file_name,
                upload_result=upload_result,
                emit_log=emit_log,
            )
        except Exception as exc:  # noqa: BLE001
            completion_notification = {
                "status": "failed",
                "sent": False,
                "error": str(exc),
            }
            emit_log(f"[TOP5功率文件生成][完成通知] 发送异常但不影响任务结果: {exc}")
        result["completion_notification"] = completion_notification
        return result
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(stage="TOP5功率文件生成", detail=str(exc), emit_log=emit_log)
        raise
    finally:
        try:
            bridge_runtime.stop()
        except Exception:
            pass


def handle_top5_over_power_attachment(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
    runtime: Any = None,  # noqa: ANN401
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    now = datetime.now()
    year = str(payload.get("year", "") or now.year).strip()
    month = int(payload.get("month", 0) or now.month)
    try:
        if runtime is not None:
            runtime.raise_if_cancelled()
        service = AliMonthlyOverPowerAttachmentService(config)
        result = service.run(year=year, month=month, emit_log=emit_log)
        if runtime is not None:
            runtime.raise_if_cancelled()
        return result
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(stage="月度超功率/超功耗附件", detail=str(exc), emit_log=emit_log)
        raise


def handle_monthly_power_alert_report(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
    runtime: Any = None,  # noqa: ANN401
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    now = datetime.now()
    year = str(payload.get("year", "") or now.year).strip()
    month = int(payload.get("month", 0) or now.month)
    try:
        if runtime is not None:
            runtime.raise_if_cancelled()
        service = MonthlyPowerAlertReportService(config)
        result = service.run(year=year, month=month, emit_log=emit_log)
        if runtime is not None:
            runtime.raise_if_cancelled()
        if payload.get("upload_to_bitable") is True and result.get("status") != "skipped":
            if result.get("status") not in {"ok", "success"}:
                raise RuntimeError("月度超功率统计表生成未成功，未上传多维")
            upload_result = Top5PowerReportBitableUploadService(config).upload_report(
                file_path=str(result.get("output_file", "") or ""),
                year=year,
                month=month,
                sub_category="机柜超功耗",
                report_name="月度超功率统计表",
                emit_log=emit_log,
            )
            if upload_result.get("status") not in {"ok", "success"}:
                raise RuntimeError(f"月度超功率统计表未上传多维: {upload_result.get('reason') or upload_result}")
            result["bitable_upload"] = upload_result
        return result
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(stage="月度超功率统计表生成", detail=str(exc), emit_log=emit_log)
        raise


def handle_alarm_rule_export_upload(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
    runtime: Any = None,  # noqa: ANN401
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    period = str(payload.get("period", "") or "").strip()
    try:
        if runtime is not None:
            runtime.raise_if_cancelled()
        service = AlarmRuleExportUploadService(config)
        result = service.run(period=period, emit_log=emit_log)
        if runtime is not None:
            runtime.raise_if_cancelled()
        return result
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(stage="告警规则导出附件上传", detail=str(exc), emit_log=emit_log)
        raise


def handle_energy_report_upload(config, payload, emit_log, runtime=None):
    from app.modules.report_pipeline.service.energy_report_upload_service import (
        EnergyReportAuthPending, EnergyReportSourcePending, EnergyReportUploadService, defer_source_retry,
    )

    check_cancel = runtime.raise_if_cancelled if runtime is not None else (lambda: None)
    check_cancel()
    period = str(payload.get("period") or "")
    try:
        return EnergyReportUploadService(config).run(
            period, log=emit_log, check_cancel=check_cancel, manifest=payload.get("source_manifest"),
        )
    except EnergyReportSourcePending as exc:
        check_cancel()
        waiting_for = "飞书鉴权连接恢复" if isinstance(exc, EnergyReportAuthPending) else "内网源文件"
        result = defer_source_retry(config, period, str(exc), waiting_for=waiting_for)
        emit_log(f"[月度能耗报表上传] {period} {result['summary']}：{exc}")
        if result["alert"]:
            return {**result, "status": "failed", "error": f"{period} 等待{waiting_for}超时：{exc}；已保留月份，后续自动重试"}
        return result


def handle_system_screenshot_upload(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
    runtime: Any = None,  # noqa: ANN401
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    capture_date = str(payload.get("capture_date", "") or "").strip()
    trigger_internal_capture = payload.get("trigger_internal_capture", None)
    internal_capture_force = payload.get("internal_capture_force", None)
    try:
        if runtime is not None:
            runtime.raise_if_cancelled()
        service = SystemScreenshotUploadService(config)
        result = service.run(
            capture_date=capture_date or None,
            trigger_internal_capture=trigger_internal_capture if isinstance(trigger_internal_capture, bool) else None,
            internal_capture_force=internal_capture_force if isinstance(internal_capture_force, bool) else None,
            emit_log=emit_log,
            capture_request_id=str(payload.get("capture_request_id", "") or ""),
            runtime=runtime,
        )
        if runtime is not None:
            runtime.raise_if_cancelled()
        return result
    except Exception as exc:  # noqa: BLE001
        if runtime is None or not runtime.is_cancelled():
            notify.send_failure(stage="系统截图上传", detail=str(exc), emit_log=emit_log)
        raise


def handle_inspection_data_live_upload(config, payload, emit_log, runtime=None):
    from app.modules.inspection_data.service.live_requests import run_live_upload

    return run_live_upload(config, payload, emit_log, runtime)


def handle_inspection_data_upload(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
    runtime: Any = None,
) -> Dict[str, Any]:
    from app.modules.inspection_data.service.inspection_data_upload_service import InspectionDataUploadService

    check_cancel = runtime.raise_if_cancelled if runtime is not None else None
    if check_cancel:
        check_cancel()
    dry_run = payload.get("dry_run", False)
    if not isinstance(dry_run, bool):
        raise ValueError("dry_run 必须是布尔值")

    from app.modules.inspection_data.service.point_settings import (
        ack_inspection_upload_retrigger,
        last_inspection_upload_revision,
        read_inspection_upload_retrigger,
        record_inspection_upload_revision,
    )

    building = payload.get("building")
    if building is not None and building not in ("D楼", "E楼"):
        raise ValueError("巡检仅支持D、E楼")
    scope = {"building": building} if building else {}
    if payload.get("retrigger"):
        # A queued task from an older version may have lost the triggering
        # building. Leave its legacy marker for a regular scheduled upload.
        if building is None:
            return {"status": "skipped", "reason": "旧补传任务无楼栋，等待常规定时上传"}
        # 补派任务启动不清标记：待传请求持久保留，只有成功上传并回查覆盖到
        # 其请求修订号后才由 ack 确认清除。标记请求已被既有回执覆盖时跳过，
        # 避免重复清表重传。
        marker = read_inspection_upload_retrigger(config, **scope)
        if marker is None:
            return {"status": "skipped", "reason": "该楼无待补派版本"}
        last_revision = last_inspection_upload_revision(config, **scope)
        if (not marker.get("force_id")
                and isinstance(marker.get("revision"), int) and isinstance(last_revision, int)
                and marker["revision"] <= last_revision
                and ack_inspection_upload_retrigger(config, last_revision, **scope)):
            emit_log("[巡检数据处理] 补派标记的请求已由最近一次上传覆盖，本次补派跳过")
            return {"status": "skipped", "reason": "配置已由最近一次上传覆盖"}

    emit_event = getattr(runtime, "emit_event", None)

    def inspection_log_with_progress(message):
        emit_log(message)
        emit_event({
            "type": "progress", "stage_id": getattr(runtime, "stage_id", "main"),
            "message": str(message), "progress": 0,
        })

    inspection_log = inspection_log_with_progress if callable(emit_event) else emit_log
    inspection_log("[巡检数据处理] 正在核对测点配置和本时段内网数据")

    def run_once():
        marker_at_start = read_inspection_upload_retrigger(config, **scope) or {}
        force_id = marker_at_start.get("force_id")
        building_markers = {b: read_inspection_upload_retrigger(config, building=b) or {}
                            for b in ("D楼", "E楼")} if not building else {}
        result = InspectionDataUploadService(config).run(
            source_date=payload.get("source_date") or None,
            source_bucket_key=str(payload.get("source_bucket_key") or ""),
            log=inspection_log,
            check_cancel=check_cancel,
            dry_run=dry_run,
            **scope,
        )
        if not dry_run and isinstance(result, dict) and result.get("status") == "success":
            if building and result.get("buildings") != [building]:
                raise RuntimeError("巡检补派回执楼栋与任务不一致")
            uploaded_revision = result.get("settings_revision", result.get("uploaded_fixture_revision"))
            if isinstance(uploaded_revision, int):
                # 仅在上传成功且服务完成回查核验后记账并确认标记；
                # skipped/失败/缺失权威快照版本一律不写回执、不动标记。
                try:
                    record_inspection_upload_revision(config, uploaded_revision, **scope)
                    if not (force_id and result.get("handover_pressure_read_failed")):
                        ack_inspection_upload_retrigger(config, uploaded_revision, covered_force_id=force_id, **scope)
                    if not building:
                        for b in result.get("buildings", ()):
                            requested_force = building_markers[b].get("force_id")
                            record_inspection_upload_revision(config, uploaded_revision, building=b)
                            if not (requested_force and result.get("handover_pressure_read_failed")):
                                ack_inspection_upload_retrigger(
                                    config, uploaded_revision, covered_force_id=requested_force, building=b)
                except (OSError, ValueError):
                    emit_log("[巡检数据处理] 上传修订号记录失败，不影响本次上传结果")
        return result

    max_retriggers = 3
    retriggers = 0
    while True:
        # 临时失败、取消、跨时段退出直接抛出：标记原样保留，
        # 由补派巡检在队列空闲后按最新待传版本接手。
        result = run_once()
        if (not building or dry_run or retriggers >= max_retriggers or result.get("handover_pressure_read_failed")
                or result.get("point_config_read_failed")):
            break
        if read_inspection_upload_retrigger(config, **scope) is None:
            break
        retriggers += 1
        inspection_log("[巡检数据处理] 存在更新的待传版本，继续立即补传一次")
    if check_cancel:
        check_cancel()
    return result


def handle_temperature_humidity_upload(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
    runtime: Any = None,  # noqa: ANN401
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    source_date = str(payload.get("source_date", "") or payload.get("date", "") or "").strip()
    try:
        if runtime is not None:
            runtime.raise_if_cancelled()
        service = TemperatureHumidityUploadService(config)
        result = service.run(source_date=source_date or None, emit_log=emit_log)
        if runtime is not None:
            runtime.raise_if_cancelled()
        return result
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(stage="空调温湿度专项上传", detail=str(exc), emit_log=emit_log)
        raise


def handle_system_screenshot_demand_upload(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
    runtime: Any = None,  # noqa: ANN401
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    capture_date = str(payload.get("capture_date", "") or "").strip()
    trigger_internal_capture = payload.get("trigger_internal_capture", None)
    internal_capture_force = payload.get("internal_capture_force", None)
    try:
        if runtime is not None:
            runtime.raise_if_cancelled()
        service = SystemScreenshotUploadService(config)
        result = service.run(
            capture_date=capture_date or None,
            trigger_internal_capture=trigger_internal_capture if isinstance(trigger_internal_capture, bool) else None,
            internal_capture_force=internal_capture_force if isinstance(internal_capture_force, bool) else None,
            emit_log=emit_log,
            capture_request_id=str(payload.get("capture_request_id", "") or ""),
            runtime=runtime,
        )
        if runtime is not None:
            runtime.raise_if_cancelled()
        if not isinstance(result, dict) or str(result.get("status", "") or "").strip().lower() != "success":
            raise RuntimeError(f"系统截图上传未成功: {result}")
        mark_demand_record_completed(config, payload)
        emit_log(
            "[系统截图上传][同步需求] 已回写需求表: "
            f"record_id={str(payload.get('demand_record_id', '') or '').strip()}"
        )
        return result
    except Exception as exc:  # noqa: BLE001
        if runtime is None or not runtime.is_cancelled():
            notify.send_failure(stage="系统截图上传同步需求", detail=str(exc), emit_log=emit_log)
        raise


def handle_resume_upload(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    try:
        orchestrator = OrchestratorService(config)
        return orchestrator.run_resume_upload(
            emit_log=emit_log,
            run_id=str(payload.get("run_id", "") or "").strip() or None,
            auto_trigger=bool(payload.get("auto_trigger", False)),
        )
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(stage="断点续传", detail=str(exc), emit_log=emit_log)
        raise


def handle_manual_upload(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    try:
        service = CalculationService(config)
        return service.run_manual_upload(
            building=str(payload.get("building", "") or "").strip(),
            file_path=str(payload.get("file_path", "") or "").strip(),
            upload_date=str(payload.get("upload_date", "") or "").strip(),
            switch_external_before_upload=bool(payload.get("switch_external_before_upload", False)),
            emit_log=emit_log,
        )
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(
            stage="手动补传",
            detail=str(exc),
            building=str(payload.get("building", "") or "").strip() or None,
            emit_log=emit_log,
        )
        raise
    finally:
        _cleanup_temp_dir(config, payload)


def handle_handover_from_file(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    try:
        orchestrator = OrchestratorService(config)
        return orchestrator.run_handover_from_file(
            building=str(payload.get("building", "") or "").strip(),
            file_path=str(payload.get("file_path", "") or "").strip(),
            capacity_source_file=str(payload.get("capacity_source_file", "") or "").strip() or None,
            end_time=str(payload.get("end_time", "") or "").strip() or None,
            duty_date=str(payload.get("duty_date", "") or "").strip() or None,
            duty_shift=str(payload.get("duty_shift", "") or "").strip().lower() or None,
            emit_log=emit_log,
        )
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(
            stage="交接班日志（已有文件）",
            detail=str(exc),
            building=str(payload.get("building", "") or "").strip() or None,
            emit_log=emit_log,
        )
        raise
    finally:
        _cleanup_temp_dir(config, payload)


def handle_handover_from_files(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    raw_items = list(payload.get("building_files") or [])
    building_files: List[Tuple[str, str]] = []
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        building = str(item.get("building", "") or "").strip()
        file_path = str(item.get("file_path", "") or "").strip()
        if building and file_path:
            building_files.append((building, file_path))
    raw_capacity_items = list(payload.get("capacity_building_files") or [])
    capacity_building_files: List[Tuple[str, str]] = []
    for item in raw_capacity_items:
        if not isinstance(item, dict):
            continue
        building = str(item.get("building", "") or "").strip()
        file_path = str(item.get("file_path", "") or "").strip()
        if building and file_path:
            capacity_building_files.append((building, file_path))
    try:
        orchestrator = OrchestratorService(config)
        return orchestrator.run_handover_from_files(
            building_files=building_files,
            capacity_building_files=capacity_building_files,
            end_time=str(payload.get("end_time", "") or "").strip() or None,
            duty_date=str(payload.get("duty_date", "") or "").strip() or None,
            duty_shift=str(payload.get("duty_shift", "") or "").strip().lower() or None,
            emit_log=emit_log,
        )
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(
            stage="交接班日志（已有文件批量）",
            detail=str(exc),
            building=",".join([item[0] for item in building_files]) or None,
            emit_log=emit_log,
        )
        raise
    finally:
        _cleanup_temp_dir(config, payload)


def handle_handover_review_regenerate(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
    runtime: Any = None,  # noqa: ANN401
) -> Dict[str, Any]:
    def _text(value: Any) -> str:
        return str(value or "").strip()

    building = _text(payload.get("building"))
    session_id = _text(payload.get("session_id"))
    duty_date = _text(payload.get("duty_date"))
    duty_shift = _text(payload.get("duty_shift")).lower()
    data_file = _text(payload.get("data_file"))
    capacity_source_file = _text(payload.get("capacity_source_file"))
    client_id = _text(payload.get("client_id"))
    job_id = _text(payload.get("job_id"))
    if runtime is not None:
        runtime.raise_if_cancelled()
    if not building or not session_id or not duty_date or duty_shift not in {"day", "night"}:
        raise RuntimeError("重新生成参数不完整")
    handover_cfg = load_handover_config(config)
    review_service = ReviewSessionService(handover_cfg)
    if payload.get("only_if_missing") is True:
        existing = review_service.get_session_for_building_duty_fast(building, duty_date, duty_shift)
        reused = reuse_generated_report_pair(existing)
        if reused and reused["session_id"] == session_id:
            emit_log(f"[交接班][审核生成] {session_id} 已生成，复用现有文件，不重复生成")
            return reused
    if not data_file or not Path(data_file).exists():
        raise RuntimeError(f"交接班源文件不存在: {data_file or '-'}")
    if not capacity_source_file or not Path(capacity_source_file).exists():
        raise RuntimeError(f"交接班容量报表源文件不存在: {capacity_source_file or '-'}")

    document_state = ReviewDocumentStateService(handover_cfg, emit_log=emit_log)
    queue_service = HandoverXlsxWriteQueueService(
        handover_cfg,
        review_service=review_service,
        document_state=document_state,
        emit_log=emit_log,
    )
    emit_log(
        "[交接班][审核重生成] 开始 "
        f"building={building}, session_id={session_id}, duty={duty_date}/{duty_shift}, "
        f"source={data_file}, capacity_source={capacity_source_file}"
    )
    queue_service.wait_for_barrier(
        building=building,
        session_id=session_id,
        reason="review_regenerate_before",
        timeout_sec=120,
    )
    if runtime is not None:
        runtime.raise_if_cancelled()
    if payload.get("uploaded_sources") is True:
        current = review_service.get_session_by_id(session_id)
        if isinstance(current, dict) and current.get("confirmed"):
            raise RuntimeError("当前楼栋已确认，未使用上传的源文件覆盖本班次")

    result = OrchestratorService(config).run_handover_from_files(
        building_files=[(building, data_file)],
        capacity_building_files=[(building, capacity_source_file)],
        end_time=None,
        duty_date=duty_date,
        duty_shift=duty_shift,
        auto_send_review_link=False,
        only_if_missing=payload.get("only_if_missing") is True,
        protect_confirmed=True,
        emit_log=emit_log,
    )
    if payload.get("only_if_missing") is True:
        reused_pairs = result.get("reused_report_pairs", {})
        reused = reused_pairs.get(building) if isinstance(reused_pairs, dict) else None
        if isinstance(reused, dict) and reused.get("session_id") == session_id:
            return reused
    rows = result.get("results", []) if isinstance(result.get("results", []), list) else []
    row = next((item for item in rows if isinstance(item, dict) and _text(item.get("building")) == building), None)
    if not isinstance(row, dict) or not bool(row.get("success", False)):
        errors = row.get("errors", []) if isinstance(row, dict) and isinstance(row.get("errors", []), list) else []
        error_text = "; ".join([_text(item) for item in errors if _text(item)]) or _text(result.get("errors")) or "重新生成失败"
        raise RuntimeError(error_text)
    if _text(row.get("capacity_status")).lower() not in {"success", "ok"}:
        detail = _text(row.get("capacity_error")) or "未生成容量报表"
        raise RuntimeError(f"{building} {duty_date}/{duty_shift} 交接班容量报表生成失败: {detail}")
    review_session = row.get("review_session", {}) if isinstance(row.get("review_session", {}), dict) else {}
    regenerated_session_id = _text(review_session.get("session_id")) or session_id
    latest_session = review_service.get_session_by_id(regenerated_session_id)
    if not isinstance(latest_session, dict):
        raise RuntimeError("重新生成后未找到审核会话")
    if runtime is not None:
        runtime.raise_if_cancelled()

    ReviewBuildingDocumentStore(config=handover_cfg, building=building).delete_document(regenerated_session_id)
    document_state.ensure_document_for_session(latest_session)
    queue_service.enqueue_capacity_overlay_sync(latest_session, client_id=client_id)
    barrier = queue_service.wait_for_barrier(
        building=building,
        session_id=regenerated_session_id,
        reason="review_regenerate_capacity_overlay",
        timeout_sec=120,
    )
    if _text(barrier.get("status")).lower() != "success":
        raise RuntimeError(_text(barrier.get("error")) or "重新生成后容量表补写失败")
    if runtime is not None:
        runtime.raise_if_cancelled()
    latest_session = review_service.mark_manual_regenerated(
        building=building,
        duty_date=duty_date,
        duty_shift=duty_shift,
        job_id=job_id,
        client_id=client_id,
    )
    emit_log(
        "[交接班][审核重生成] 完成 "
        f"building={building}, session_id={regenerated_session_id}, "
        f"output={latest_session.get('output_file', '-')}, capacity={latest_session.get('capacity_output_file', '-')}"
    )
    return {
        "ok": True,
        "status": "success",
        "building": building,
        "session_id": regenerated_session_id,
        "revision": int(latest_session.get("revision", 0) or 0),
        "output_file": _text(latest_session.get("output_file")),
        "capacity_output_file": _text(latest_session.get("capacity_output_file")),
        "manual_regenerated": True,
        "result": result,
    }


def handle_day_metric_from_file(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    try:
        orchestrator = OrchestratorService(config)
        return orchestrator.run_day_metric_from_file(
            building=str(payload.get("building", "") or "").strip(),
            duty_date=str(payload.get("duty_date", "") or "").strip(),
            file_path=str(payload.get("file_path", "") or "").strip(),
            emit_log=emit_log,
        )
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(
            stage="12项独立上传（本地补录）",
            detail=str(exc),
            building=str(payload.get("building", "") or "").strip() or None,
            emit_log=emit_log,
        )
        raise


def handle_sheet_import(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    try:
        service = SheetImportService(config)
        result = service.run(
            str(payload.get("xlsx_path", "") or "").strip(),
            bool(payload.get("switch_external_before_upload", False)),
            emit_log,
        )
        if int(result.get("failed_count", 0)) > 0:
            notify.send_failure(stage="5Sheet导表", detail="存在失败Sheet，详情请查看日志", emit_log=emit_log)
        return result
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(stage="5Sheet导表", detail=str(exc), emit_log=emit_log)
        raise
    finally:
        _cleanup_temp_dir(config, payload)


def handle_day_metric_retry_unit(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
    runtime: Any = None,  # noqa: ANN401
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    try:
        if runtime is not None:
            runtime.raise_if_cancelled()
        orchestrator = OrchestratorService(config)
        return orchestrator.retry_day_metric_unit(
            mode=str(payload.get("mode", "") or "").strip().lower(),
            duty_date=str(payload.get("duty_date", "") or "").strip(),
            building=str(payload.get("building", "") or "").strip(),
            source_file=str(payload.get("source_file", "") or "").strip() or None,
            stage=str(payload.get("stage", "") or "").strip().lower() or None,
            emit_log=emit_log,
        )
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(
            stage="day_metric_retry_unit",
            detail=str(exc),
            building=str(payload.get("building", "") or "").strip() or None,
            emit_log=emit_log,
        )
        raise


def handle_day_metric_retry_failed(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
    runtime: Any = None,  # noqa: ANN401
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    try:
        if runtime is not None:
            runtime.raise_if_cancelled()
        orchestrator = OrchestratorService(config)
        return orchestrator.retry_day_metric_failed(
            mode=str(payload.get("mode", "") or "").strip().lower() or None,
            emit_log=emit_log,
        )
    except Exception as exc:  # noqa: BLE001
        notify.send_failure(stage="day_metric_retry_failed", detail=str(exc), emit_log=emit_log)
        raise


def handle_handover_followup_continue(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
    runtime: Any = None,  # noqa: ANN401
) -> Dict[str, Any]:
    notify = WebhookNotifyService(config)
    try:
        if runtime is not None:
            runtime.raise_if_cancelled()
        orchestrator = OrchestratorService(config)
        return orchestrator.run_handover_followup_continue(
            batch_key=str(payload.get("batch_key", "") or "").strip(),
            building=str(payload.get("building", "") or "").strip(),
            session_id=str(payload.get("session_id", "") or "").strip(),
            emit_log=emit_log,
        )
    except Exception as exc:  # noqa: BLE001
        detail = _exception_detail(exc)
        try:
            notify.send_failure(stage="handover_followup_continue", detail=detail, emit_log=emit_log)
        except Exception as notify_exc:  # noqa: BLE001
            emit_log(f"[交接班][后续上传] 失败通知发送异常: {_exception_detail(notify_exc)}")
        raise


def handle_handover_prepare_delivery(config, payload, emit_log, runtime=None):
    from handover_log_module.service.handover_delivery_workflow_service import HandoverDeliveryWorkflowService
    from handover_log_module.service.review_followup_trigger_service import ReviewFollowupTriggerService

    workflow = HandoverDeliveryWorkflowService(config)
    if payload.get("reuse_artifacts"):
        if runtime:
            runtime.raise_if_cancelled()
        session = workflow.review.get_session_by_id(payload["session_id"]) or {}
        manifest = workflow.state.for_session(session) if session else {}
        if not manifest.get("artifacts_ready") or manifest.get("generation_id") != payload["generation_id"]:
            raise RuntimeError("交接班成品已变化，请重新生成")
        if manifest.get("missing_cells"):
            workflow.notify_missing_cells(manifest, emit_log)
    else:
        manifest = workflow.prepare(
            payload["session_id"], payload["generation_id"], payload["expected_revision"], emit_log,
            runtime=runtime, expected_document_revision=payload.get("document_revision"),
        )
    from app.modules.inspection_data.service.handover_inspection_inputs import record_pressure_confirmation

    try:
        session = workflow.review.get_session_by_id(manifest["session_id"]) or {}
        if session.get("revision") == manifest.get("revision"):
            record_pressure_confirmation(workflow.config, session, manifest.get("document_revision"))
    except Exception as exc:  # noqa: BLE001
        emit_log(f"[交接班][巡检压力] 本轮确认登记失败: {type(exc).__name__}")
    emit_log(f"[交接班][成品] 本楼文件、图片和文本已就绪 session={manifest['session_id']}")
    followup = ReviewFollowupTriggerService(workflow.config)
    result = followup.publish_attachment_delivery(
        batch_key=manifest["batch_key"], building=manifest["building"], emit_log=emit_log,
    )
    session = workflow.review.get_session_by_id(manifest["session_id"])
    if session:
        followup._run_session_followup_exports(
            batch_key=manifest["batch_key"], sessions=[session], emit_log=emit_log,
        )
    status = result.get("status")
    return {
        "status": "partial_failed" if status in {"failed", "partial_failed"} else "blocked" if status == "pending" else "success",
        "error": result.get("error") or ("本楼成品已变化，尚未上传，请重新提交" if status == "pending" else ""),
        "attachment_delivery": workflow.state.public(workflow.state.get(manifest["session_id"])),
        "batch_upload": result,
    }


def handle_handover_refresh_station_h(config, payload, emit_log, runtime=None):
    from handover_log_module.api.facade import load_handover_config
    from handover_log_module.service.review_followup_trigger_service import ReviewFollowupTriggerService

    if runtime:
        runtime.raise_if_cancelled()
    if payload.get("manual_upload") is not True:
        return {"status": "skipped", "reason": "station_h_requires_manual_upload"}
    cfg = config if "_global_paths" in config else load_handover_config(config)
    result = ReviewFollowupTriggerService(cfg).publish_station_h_attachment(
        batch_key=payload["batch_key"], historical=bool(payload.get("historical")),
        emit_log=emit_log, runtime=runtime,
    )
    if result.get("status") not in {"success", "partial_failed", "failed"}:
        return {**result, "status": "failed", "error": result.get("error") or "H楼附件未上传"}
    return result


def handle_handover_confirm_all(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
    runtime: Any = None,  # noqa: ANN401
) -> Dict[str, Any]:
    routes = _review_routes()
    container = _review_container(config, emit_log)
    batch_key = str(payload.get("batch_key", "") or "").strip()
    if runtime is not None:
        runtime.raise_if_cancelled()
    service, _, _, followup = routes._build_review_services(container)
    emit_log(f"[交接班][审核一键全确认] 开始 batch={batch_key}")
    from handover_log_module.service.handover_delivery_workflow_service import HandoverDeliveryWorkflowService

    workflow = HandoverDeliveryWorkflowService(config)
    failures = workflow.prepare_sessions(
        service.list_batch_sessions(batch_key), emit_log, confirm_unconfirmed=True, runtime=runtime,
    )
    updated_sessions = service.list_batch_sessions(batch_key)
    from app.modules.inspection_data.service.handover_inspection_inputs import record_pressure_confirmation

    for session in updated_sessions:
        if session.get("building") not in {"D楼", "E楼"} or not session.get("confirmed"):
            continue
        try:
            manifest = workflow.state.for_session(session)
            if manifest.get("artifacts_ready") and manifest.get("revision") == session.get("revision"):
                record_pressure_confirmation(workflow.config, session, manifest.get("document_revision"))
        except Exception as exc:  # noqa: BLE001
            emit_log(f"[交接班][巡检压力] 本轮确认登记失败: {type(exc).__name__}")
    batch_status = service.get_batch_status(batch_key)
    emit_log(
        f"[交接班][审核一键全确认] batch={batch_key}, sessions={len(updated_sessions)}, all_confirmed={bool(batch_status.get('all_confirmed', False))}"
    )
    if runtime is not None:
        runtime.raise_if_cancelled()
    followup_result = followup.publish_attachment_delivery(batch_key=batch_key, emit_log=emit_log)
    emit_log(
        f"[交接班][确认后上传] batch={batch_key}, status={followup_result.get('status', '-')}, "
        f"uploaded={len(followup_result.get('uploaded_buildings', []))}, failed={len(followup_result.get('failed_buildings', []))}, "
        f"cloud_status={followup_result.get('cloud_sheet_sync', {}).get('status', '-')}"
    )
    refreshed_batch_status = routes._attach_followup_progress(followup, service.get_batch_status(batch_key))
    refreshed_sessions = service.list_batch_sessions(batch_key)
    return {
        "ok": True,
        "status": "partial_failed" if failures else (
            "success" if followup_result.get("status") == "ok" else followup_result.get("status", "failed")
        ),
        "error": "；".join(f"{item['building']}: {item['error']}" for item in failures) or followup_result.get("error", ""),
        "updated_sessions": refreshed_sessions or updated_sessions,
        "batch_status": refreshed_batch_status or routes._attach_followup_progress(followup, batch_status),
        "followup_result": followup_result,
    }


def handle_daily_report_record_rewrite(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
    runtime: Any = None,  # noqa: ANN401
) -> Dict[str, Any]:
    duty_date = str(payload.get("duty_date", "") or "").strip()
    duty_shift = str(payload.get("duty_shift", "") or "").strip().lower()
    if runtime is not None:
        runtime.raise_if_cancelled()
    routes = _review_routes()
    container = _review_container(config, emit_log)
    review_service, state_service = routes._build_daily_report_services(container)
    followup = routes.ReviewFollowupTriggerService(routes._handover_cfg(container))
    logged_failure = False
    try:
        result = followup.rewrite_daily_report_record(duty_date=duty_date, duty_shift=duty_shift, emit_log=emit_log)
    except Exception as exc:  # noqa: BLE001
        failure = routes._daily_report_failure_payload(
            fallback_error_code=str(getattr(exc, "error_code", "") or "daily_report_export_failed"),
            fallback_detail=str(getattr(exc, "error_detail", "") or str(exc)),
        )
        emit_log(
            f"[交接班][日报多维] 失败 batch={duty_date}|{duty_shift}, "
            f"code={failure['error_code'] or '-'}, error={failure['error_detail'] or failure['error']}"
        )
        logged_failure = True
        result = state_service.update_export_state(
            duty_date=duty_date,
            duty_shift=duty_shift,
            daily_report_record_export={
                **state_service.get_export_state(duty_date=duty_date, duty_shift=duty_shift),
                "status": "failed",
                "error": failure["error"],
                "error_code": failure["error_code"],
                "error_detail": failure["error_detail"],
            },
        )
    failure = routes._daily_report_failure_payload(result)
    if not logged_failure and str(result.get("status", "")).strip().lower() != "success" and (failure["error"] or failure["error_detail"]):
        emit_log(
            f"[交接班][日报多维] 失败 batch={duty_date}|{duty_shift}, "
            f"code={failure['error_code'] or '-'}, error={failure['error_detail'] or failure['error']}"
        )
    context = routes._build_daily_report_context_payload(
        review_service=review_service,
        state_service=state_service,
        duty_date=duty_date,
        duty_shift=duty_shift,
    )
    return {
        "ok": str(result.get("status", "")).strip().lower() == "success",
        "error": failure["error"],
        "error_code": failure["error_code"],
        "error_detail": failure["error_detail"],
        "daily_report_record_export": context.get("daily_report_record_export", {}),
    }


def handle_handover_cloud_retry_single(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
    runtime: Any = None,  # noqa: ANN401
) -> Dict[str, Any]:
    routes = _review_routes()
    container = _review_container(config, emit_log)
    building = str(payload.get("building", "") or "").strip()
    session_id = str(payload.get("session_id", "") or "").strip()
    target_batch_key = str(payload.get("batch_key", "") or "").strip()
    if runtime is not None:
        runtime.raise_if_cancelled()
    service, _, _, followup = routes._build_review_services(container)
    if session_id:
        result = followup.retry_cloud_sheet_for_session(session_id, emit_log=emit_log)
    else:
        result = followup.retry_cloud_sheet_for_building(building, emit_log=emit_log)
    session = result.get("session") if isinstance(result.get("session"), dict) else {}
    batch_status = result.get("batch_status") if isinstance(result.get("batch_status"), dict) else service.get_batch_status(target_batch_key)
    emit_log(f"[交接班][附件重试] building={building}, batch={session.get('batch_key', '-')}, status={result.get('status', '-')}")
    return {
        "ok": str(result.get("status", "")).strip().lower() in {"ok", "success"},
        "session": session,
        "batch_status": batch_status,
        "cloud_sheet_sync": result.get("cloud_sheet_sync", {}),
        "daily_report_record_export": result.get("daily_report_record_export", {}),
        "cabinet_shift_record_export": result.get("cabinet_shift_record_export", {}),
        "failed_buildings": result.get("failed_buildings", []),
        "status": result.get("status", ""),
        "history": routes._build_history_payload_safe(
            service,
            building=building,
            selected_session_id=str(session.get("session_id", "")).strip(),
            emit_log=emit_log,
        ),
    }


def handle_handover_cloud_retry_batch(
    config: Dict[str, Any],
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
    runtime: Any = None,  # noqa: ANN401
) -> Dict[str, Any]:
    routes = _review_routes()
    container = _review_container(config, emit_log)
    batch_key = str(payload.get("batch_key", "") or "").strip()
    if runtime is not None:
        runtime.raise_if_cancelled()
    service, _, _, followup = routes._build_review_services(container)
    result = followup.retry_failed_cloud_sheet_in_batch(batch_key, emit_log=emit_log)
    emit_log(f"[交接班][附件批量重试] batch={batch_key}, status={result.get('status', '-')}")
    batch_status = result.get("batch_status") if isinstance(result.get("batch_status"), dict) else service.get_batch_status(batch_key)
    updated_sessions = result.get("updated_sessions") if isinstance(result.get("updated_sessions"), list) else service.list_batch_sessions(batch_key)
    status = str(result.get("status", "")).strip().lower()
    return {
        "ok": status in {"ok", "success", "skipped"},
        "status": result.get("status", ""),
        "batch_key": batch_key,
        "batch_status": batch_status,
        "updated_sessions": updated_sessions,
        "cloud_sheet_sync": result.get("cloud_sheet_sync", {}),
        "daily_report_record_export": result.get("daily_report_record_export", {}),
        "cabinet_shift_record_export": result.get("cabinet_shift_record_export", {}),
        "failed_buildings": result.get("failed_buildings", []),
    }


def handle_test_echo_payload(
    config: Dict[str, Any],  # noqa: ARG001
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
) -> Dict[str, Any]:
    emit_log(f"[worker-test] payload={payload}")
    return {"echo": payload, "status": "ok"}


def handle_test_sleep(
    config: Dict[str, Any],  # noqa: ARG001
    payload: Dict[str, Any],
    emit_log: Callable[[str], None],
    runtime: Any = None,  # noqa: ANN401
) -> Dict[str, Any]:
    total_seconds = max(1.0, float(payload.get("seconds", 3) or 3))
    deadline = time.monotonic() + total_seconds
    while time.monotonic() < deadline:
        if runtime is not None:
            runtime.raise_if_cancelled()
        emit_log("[worker-test] sleep_tick")
        time.sleep(0.2)
    return {"status": "slept", "seconds": total_seconds}


HANDLER_REGISTRY: Dict[str, Callable[[Dict[str, Any], Dict[str, Any], Callable[[str], None]], Dict[str, Any]]] = {
    "handover_from_download": handle_handover_from_download,
    "day_metric_from_download": handle_day_metric_from_download,
    "branch_power_from_download": handle_branch_power_from_download,
    "wet_bulb_collection_run": handle_wet_bulb_collection_run,
    "auto_once": handle_auto_once,
    "multi_date": handle_multi_date,
    "alarm_event_upload": handle_alarm_event_upload,
    "top5_power_report": handle_top5_power_report,
    "top5_over_power_attachment": handle_top5_over_power_attachment,
    "monthly_power_alert_report": handle_monthly_power_alert_report,
    "alarm_rule_export_upload": handle_alarm_rule_export_upload,
    "energy_report_upload": handle_energy_report_upload,
    "system_screenshot_upload": handle_system_screenshot_upload,
    "temperature_humidity_upload": handle_temperature_humidity_upload,
    "inspection_data_upload": handle_inspection_data_upload,
    "inspection_data_live_upload": handle_inspection_data_live_upload,
    "system_screenshot_demand_upload": handle_system_screenshot_demand_upload,
    "resume_upload": handle_resume_upload,
    "manual_upload": handle_manual_upload,
    "handover_from_file": handle_handover_from_file,
    "handover_from_files": handle_handover_from_files,
    "handover_review_regenerate": handle_handover_review_regenerate,
    "day_metric_from_file": handle_day_metric_from_file,
    "sheet_import": handle_sheet_import,
    "day_metric_retry_unit": handle_day_metric_retry_unit,
    "day_metric_retry_failed": handle_day_metric_retry_failed,
    "handover_followup_continue": handle_handover_followup_continue,
    "handover_prepare_delivery": handle_handover_prepare_delivery,
    "handover_refresh_station_h": handle_handover_refresh_station_h,
    "handover_confirm_all": handle_handover_confirm_all,
    "daily_report_record_rewrite": handle_daily_report_record_rewrite,
    "handover_cloud_retry_single": handle_handover_cloud_retry_single,
    "handover_cloud_retry_batch": handle_handover_cloud_retry_batch,
    "test_echo_payload": handle_test_echo_payload,
    "test_sleep": handle_test_sleep,
}
