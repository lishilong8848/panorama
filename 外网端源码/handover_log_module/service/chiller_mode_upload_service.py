from __future__ import annotations

import copy
import json
import math
import re
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List

from openpyxl import load_workbook

from app.config.config_compat_cleanup import sanitize_chiller_mode_upload_config
from app.modules.feishu.service.bitable_client_runtime import FeishuBitableClient
from app.modules.feishu.service.bitable_target_resolver import BitableTargetResolver
from app.modules.feishu.service.feishu_auth_resolver import require_feishu_auth_settings
from app.modules.feishu.service.feishu_token_manager import is_feishu_connection_interruption
from handover_log_module.service.chiller_mode_focus_state_service import (
    ChillerModeFocusStateService,
)
from handover_log_module.service.hvac_bitable_sync_service import HvacBitableSyncService


class ChillerModeUploadService:
    """Upload latest chiller mode switch parameter source files to Feishu bitable."""

    SOURCE_FAMILY = "chiller_mode_switch_family"
    CREATE_FIELD_URL = "https://open.feishu.cn/open-apis/bitable/v1/apps/{app_token}/tables/{table_id}/fields"
    CHILLER_MODE_FIELD_ALIASES = ("冷机状态", "冷机模式", "冷机运行模式")

    def __init__(self, runtime_config: Dict[str, Any]) -> None:
        self.runtime_config = runtime_config if isinstance(runtime_config, dict) else {}

    @staticmethod
    def _defaults() -> Dict[str, Any]:
        return {
            "enabled": True,
            "scheduler": {
                "enabled": True,
                "auto_start_in_gui": False,
                "interval_minutes": 10,
                "check_interval_sec": 30,
                "retry_failed_on_next_tick": True,
                "state_file": "chiller_mode_upload_scheduler_state.json",
            },
            "target": {
                "app_token": "ASLxbfESPahdTKs0A9NccgbrnXc",
                "table_id": "tblkvVCNRbtMmjQg",
                "page_size": 500,
                "max_records": 5000,
                "delete_batch_size": 500,
                "create_batch_size": 100,
                "create_timeout_sec": 60,
                "create_retry_count": 3,
                "replace_existing": True,
            },
            "fields": {
                "building": "楼栋",
                "controller": "所属控制器",
                "point": "采集点",
                "value": "数据",
                "chiller_mode": "冷机模式",
            },
            "mode_value_map": {
                "1": "制冷",
                "2": "预冷",
                "3": "板换",
                "4": "停机",
            },
            "hvac_bitable_sync": {
                "enabled": True,
                "required": False,
                "dry_run": False,
                "send_mode_switch_alerts": False,
                "page_size": 500,
                "batch_size": 200,
                "base_token": "ASLxbfESPahdTKs0A9NccgbrnXc",
                "source": {
                    "table_id": "tblkvVCNRbtMmjQg",
                    "all_view_id": "vewtnp2Ay9",
                    "running_view_id": "vewSen1ncq",
                },
                "target": {
                    "table_id": "tblxOyKdyyiMTdhR",
                    "view_id": "vewyJLUSVm",
                },
                "weather": {
                    "enabled": True,
                    "latitude": 31.94,
                    "longitude": 120.98,
                    "timezone": "Asia/Shanghai",
                    "summary_hours": 8,
                    "past_days": 2,
                    "forecast_days": 2,
                    "temperature_trend_threshold_c": 0.5,
                    "precipitation_threshold_mm": 0.1,
                    "precipitation_probability_threshold": 50,
                    "timeout_seconds": 15,
                    "warnings": {
                        "enabled": True,
                        "provider": "nmc",
                        "station_id": "VHAmf",
                    },
                },
                "notifications": {
                    "mode_switch_alerts": {
                        "enabled": False,
                        "chat_id": "oc_9961bb057de8bd715447559c5e63c4f2",
                        "identity": "bot",
                        "max_items": 10,
                    },
                },
            },
        }

    @classmethod
    def _deep_merge(cls, base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
        merged = copy.deepcopy(base or {})
        for key, value in (override or {}).items():
            if isinstance(value, dict) and isinstance(merged.get(key), dict):
                merged[key] = cls._deep_merge(merged[key], value)
            else:
                merged[key] = copy.deepcopy(value)
        return merged

    def _normalize_cfg(self) -> Dict[str, Any]:
        raw = sanitize_chiller_mode_upload_config(self.runtime_config.get("chiller_mode_upload", {}))
        cfg = self._deep_merge(self._defaults(), raw)

        scheduler = cfg.get("scheduler", {}) if isinstance(cfg.get("scheduler", {}), dict) else {}
        target = cfg.get("target", {}) if isinstance(cfg.get("target", {}), dict) else {}
        fields = cfg.get("fields", {}) if isinstance(cfg.get("fields", {}), dict) else {}
        mode_map = cfg.get("mode_value_map", {}) if isinstance(cfg.get("mode_value_map", {}), dict) else {}

        cfg["enabled"] = bool(cfg.get("enabled", True))

        scheduler["enabled"] = bool(scheduler.get("enabled", True))
        scheduler["auto_start_in_gui"] = bool(scheduler.get("auto_start_in_gui", False))
        scheduler["interval_minutes"] = max(1, int(scheduler.get("interval_minutes", 10) or 10))
        scheduler["check_interval_sec"] = max(1, int(scheduler.get("check_interval_sec", 30) or 30))
        scheduler["retry_failed_on_next_tick"] = bool(scheduler.get("retry_failed_on_next_tick", True))
        scheduler["state_file"] = str(scheduler.get("state_file", "") or "").strip() or "chiller_mode_upload_scheduler_state.json"
        cfg["scheduler"] = scheduler

        target["app_token"] = str(target.get("app_token", "") or "").strip()
        target["table_id"] = str(target.get("table_id", "") or "").strip()
        target["page_size"] = max(1, int(target.get("page_size", 500) or 500))
        target["max_records"] = max(1, int(target.get("max_records", 5000) or 5000))
        target["delete_batch_size"] = max(1, int(target.get("delete_batch_size", 500) or 500))
        target["create_batch_size"] = max(1, min(100, int(target.get("create_batch_size", 100) or 100)))
        target["create_timeout_sec"] = max(5, int(target.get("create_timeout_sec", 60) or 60))
        target["create_retry_count"] = max(0, int(target.get("create_retry_count", 3) or 3))
        target["replace_existing"] = bool(target.get("replace_existing", True))
        cfg["target"] = target

        for key, default in self._defaults()["fields"].items():
            fields[key] = str(fields.get(key, default) or "").strip() or default
        cfg["fields"] = fields

        normalized_map: Dict[str, str] = {}
        defaults = self._defaults()["mode_value_map"]
        source_map = mode_map if mode_map else defaults
        for key, value in source_map.items():
            code = self._normalize_mode_code(key)
            text = str(value or "").strip()
            if code and text:
                normalized_map[code] = text
        for key, value in defaults.items():
            normalized_map.setdefault(str(key), str(value))
        cfg["mode_value_map"] = normalized_map

        hvac_sync = cfg.get("hvac_bitable_sync", {}) if isinstance(cfg.get("hvac_bitable_sync", {}), dict) else {}
        hvac_default = self._defaults()["hvac_bitable_sync"]
        cfg["hvac_bitable_sync"] = self._deep_merge(hvac_default, hvac_sync)
        return cfg

    def _new_target_resolver(self, *, propagate_connection_interruption: bool = False) -> BitableTargetResolver:
        global_feishu = require_feishu_auth_settings(self.runtime_config)
        return BitableTargetResolver(
            app_id=str(global_feishu.get("app_id", "") or "").strip(),
            app_secret=str(global_feishu.get("app_secret", "") or "").strip(),
            timeout=int(global_feishu.get("timeout", 30) or 30),
            request_retry_count=int(global_feishu.get("request_retry_count", 3) or 3),
            request_retry_interval_sec=float(global_feishu.get("request_retry_interval_sec", 2) or 2),
            propagate_connection_interruption=propagate_connection_interruption,
        )

    def build_target_descriptor(
        self, cfg: Dict[str, Any] | None = None, *, force_refresh: bool = False,
        propagate_connection_interruption: bool = False,
    ) -> Dict[str, str]:
        normalized = cfg if isinstance(cfg, dict) else self._normalize_cfg()
        target = normalized.get("target", {}) if isinstance(normalized.get("target", {}), dict) else {}
        return dict(
            self._new_target_resolver(
                **({"propagate_connection_interruption": True} if propagate_connection_interruption else {})
            ).resolve_token_pair_preview(
                configured_app_token=str(target.get("app_token", "") or "").strip(),
                table_id=str(target.get("table_id", "") or "").strip(),
                force_refresh=force_refresh,
            )
        )

    def _new_client(self, cfg: Dict[str, Any], *, target_descriptor: Dict[str, Any] | None = None) -> FeishuBitableClient:
        global_feishu = require_feishu_auth_settings(self.runtime_config)
        resolved_target = dict(target_descriptor or self.build_target_descriptor(cfg, force_refresh=True))
        operation_app_token = str(resolved_target.get("operation_app_token", "") or "").strip()
        table_id = str(resolved_target.get("table_id", "") or "").strip()
        if str(resolved_target.get("target_kind", "")).strip() not in {"base_token_pair", "wiki_token_pair"}:
            raise ValueError(str(resolved_target.get("message", "")).strip() or "制冷模式目标多维表不可用")
        if not operation_app_token or not table_id:
            raise ValueError("制冷模式目标多维表缺少 operation_app_token/table_id")
        return FeishuBitableClient(
            app_id=str(global_feishu.get("app_id", "") or "").strip(),
            app_secret=str(global_feishu.get("app_secret", "") or "").strip(),
            app_token=operation_app_token,
            calc_table_id=table_id,
            attachment_table_id=table_id,
            timeout=int(global_feishu.get("timeout", 30) or 30),
            request_retry_count=int(global_feishu.get("request_retry_count", 3) or 3),
            request_retry_interval_sec=float(global_feishu.get("request_retry_interval_sec", 2) or 2),
            date_text_to_timestamp_ms_fn=lambda **_: 0,
            canonical_metric_name_fn=lambda value: str(value or "").strip(),
            dimension_mapping={},
        )

    @staticmethod
    def _extract_created_record_ids(responses: List[Dict[str, Any]]) -> List[str]:
        record_ids: List[str] = []
        for response in responses if isinstance(responses, list) else []:
            if not isinstance(response, dict):
                continue
            payload = response.get("data", {}) if isinstance(response.get("data", {}), dict) else {}
            records = payload.get("records", [])
            if not isinstance(records, list):
                records = payload.get("items", []) if isinstance(payload.get("items", []), list) else []
            for item in records:
                if not isinstance(item, dict):
                    continue
                record_id = str(item.get("record_id", "") or "").strip()
                if record_id:
                    record_ids.append(record_id)
        return record_ids

    def _replace_target_records_safely(
        self,
        *,
        client: FeishuBitableClient,
        table_id: str,
        rows: List[Dict[str, Any]],
        target: Dict[str, Any],
        list_field_names: List[str],
        emit_log: Callable[[str], None],
        before_write: Callable[[], None] | None = None,
    ) -> tuple[int, int]:
        page_size = int(target.get("page_size", 500) or 500)
        delete_batch_size = int(target.get("delete_batch_size", 500) or 500)
        existing_record_ids = client.list_record_ids(
            table_id=table_id,
            page_size=page_size,
            field_names=list_field_names,
        )
        emit_log(
            f"[制冷模式参数上传] 已保存目标表现有记录快照: existing={len(existing_record_ids)}"
        )

        batch_size = max(1, int(target.get("create_batch_size", 100) or 100))
        total_batches = (len(rows) + batch_size - 1) // batch_size
        created_count = 0
        created_record_ids: List[str] = []
        original_timeout = int(getattr(client, "timeout", 30) or 30)
        original_retry_count = int(getattr(client, "request_retry_count", 3) or 3)
        if before_write:
            before_write()
        client.timeout = max(original_timeout, int(target.get("create_timeout_sec", 60) or 60))
        client.request_retry_count = max(
            original_retry_count,
            int(target.get("create_retry_count", 3) or 3),
        )
        try:
            for batch_index, start in enumerate(range(0, len(rows), batch_size), start=1):
                chunk = rows[start : start + batch_size]
                emit_log(
                    f"[制冷模式参数上传] 批量写入开始: batch={batch_index}/{total_batches}, "
                    f"records={len(chunk)}, uploaded={created_count}/{len(rows)}, "
                    f"timeout={client.timeout}s, retries={client.request_retry_count}"
                )
                batch_started = time.perf_counter()
                try:
                    responses = client.batch_create_records(
                        table_id=table_id,
                        fields_list=chunk,
                        batch_size=len(chunk),
                    )
                except Exception as exc:  # noqa: BLE001
                    emit_log(
                        f"[制冷模式参数上传][失败] 批量写入失败: batch={batch_index}/{total_batches}, "
                        f"uploaded={created_count}/{len(rows)}, error={exc}"
                    )
                    raise
                created_record_ids.extend(self._extract_created_record_ids(responses))
                created_count += len(chunk)
                emit_log(
                    f"[制冷模式参数上传] 批量写入进度: uploaded={created_count}/{len(rows)}, "
                    f"batch={batch_index}/{total_batches}, elapsed_ms={int((time.perf_counter() - batch_started) * 1000)}"
                )
        except Exception:
            if created_record_ids:
                try:
                    cleaned = client.batch_delete_records(
                        table_id=table_id,
                        record_ids=created_record_ids,
                        batch_size=delete_batch_size,
                    )
                    emit_log(
                        f"[制冷模式参数上传] 写入失败，已清理本次确认创建的记录: cleaned={cleaned}; "
                        f"旧记录保留={len(existing_record_ids)}"
                    )
                except Exception as cleanup_exc:  # noqa: BLE001
                    emit_log(
                        f"[制冷模式参数上传] 写入失败且新记录清理失败，旧记录仍未删除: error={cleanup_exc}"
                    )
            else:
                emit_log(
                    f"[制冷模式参数上传] 写入失败，未删除旧记录: existing={len(existing_record_ids)}"
                )
            raise
        finally:
            client.timeout = original_timeout
            client.request_retry_count = original_retry_count

        deleted_count = 0
        if bool(target.get("replace_existing", True)) and existing_record_ids:
            client.timeout = max(original_timeout, int(target.get("create_timeout_sec", 60) or 60))
            client.request_retry_count = max(
                original_retry_count,
                int(target.get("create_retry_count", 3) or 3),
            )
            try:
                deleted_count = client.batch_delete_records(
                    table_id=table_id,
                    record_ids=existing_record_ids,
                    batch_size=delete_batch_size,
                )
            except Exception as exc:  # noqa: BLE001
                emit_log(
                    f"[制冷模式参数上传][失败] 新记录已完整写入，但旧记录清理失败；"
                    f"保留新旧记录供下次重跑清理: created={created_count}, error={exc}"
                )
                raise
            finally:
                client.timeout = original_timeout
                client.request_retry_count = original_retry_count
        emit_log(
            f"[制冷模式参数上传] 安全替换完成: created={created_count}, deleted_old={deleted_count}"
        )
        return deleted_count, created_count

    @staticmethod
    def _field_name(item: Dict[str, Any]) -> str:
        if not isinstance(item, dict):
            return ""
        return str(item.get("field_name") or item.get("name") or "").strip()

    def _create_text_field(
        self,
        *,
        client: FeishuBitableClient,
        table_id: str,
        field_name: str,
    ) -> None:
        name = str(field_name or "").strip()
        if not name:
            return
        url = self.CREATE_FIELD_URL.format(app_token=client.app_token, table_id=table_id)
        client._request_json_with_auth_retry(  # noqa: SLF001
            "POST",
            url,
            payload={"field_name": name, "type": "text"},
            content_type_json=True,
        )

    def _prepare_rows_for_target_fields(
        self,
        *,
        client: FeishuBitableClient,
        table_id: str,
        cfg: Dict[str, Any],
        rows: List[Dict[str, Any]],
        emit_log: Callable[[str], None],
        before_write: Callable[[], None] | None = None,
    ) -> List[Dict[str, Any]]:
        fields = cfg.get("fields", {}) if isinstance(cfg.get("fields", {}), dict) else {}
        target_fields = client.list_fields(table_id=table_id, page_size=500)
        existing = {
            self._field_name(item)
            for item in target_fields
            if self._field_name(item)
        }
        required = [
            str(fields.get("building", "楼栋") or "楼栋").strip(),
            str(fields.get("controller", "所属控制器") or "所属控制器").strip(),
            str(fields.get("point", "采集点") or "采集点").strip(),
            str(fields.get("value", "数据") or "数据").strip(),
        ]
        missing_required = [name for name in required if name and name not in existing]
        if missing_required:
            raise ValueError(
                "制冷模式目标多维表缺少必填字段，未清表: "
                + ",".join(missing_required)
            )

        configured_mode_field = str(fields.get("chiller_mode", "冷机模式") or "冷机模式").strip()
        mode_candidates: List[str] = []
        for name in [configured_mode_field, *self.CHILLER_MODE_FIELD_ALIASES]:
            name = str(name or "").strip()
            if name and name not in mode_candidates:
                mode_candidates.append(name)
        actual_mode_field = next((name for name in mode_candidates if name in existing), "")
        has_mode_values = any(configured_mode_field in row for row in rows if isinstance(row, dict))
        if has_mode_values and not actual_mode_field:
            preferred_mode_field = "冷机状态"
            if before_write:
                before_write()
            self._create_text_field(client=client, table_id=table_id, field_name=preferred_mode_field)
            existing.add(preferred_mode_field)
            actual_mode_field = preferred_mode_field
            emit_log(f"[制冷模式参数上传] 目标表缺少冷机模式字段，已自动创建: {preferred_mode_field}")
        elif actual_mode_field and actual_mode_field != configured_mode_field:
            emit_log(
                "[制冷模式参数上传] 目标表字段名与配置不同，已自动映射: "
                f"{configured_mode_field}->{actual_mode_field}"
            )

        normalized_rows: List[Dict[str, Any]] = []
        skipped_unknown: Dict[str, int] = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            normalized = dict(row)
            if actual_mode_field and configured_mode_field in normalized and actual_mode_field != configured_mode_field:
                normalized[actual_mode_field] = normalized.pop(configured_mode_field)
            for key in list(normalized.keys()):
                if key in existing:
                    continue
                skipped_unknown[key] = skipped_unknown.get(key, 0) + 1
                normalized.pop(key, None)
            if normalized:
                normalized_rows.append(normalized)
        if skipped_unknown:
            detail = ", ".join(f"{key}={count}" for key, count in sorted(skipped_unknown.items()))
            emit_log(f"[制冷模式参数上传] 已跳过目标表不存在字段: {detail}")
        if not normalized_rows:
            raise ValueError("制冷模式目标字段校验后无可上传记录，未清表")
        return normalized_rows

    @staticmethod
    def _text(value: Any) -> str:
        if value is None:
            return ""
        return str(value).strip()

    @staticmethod
    def _normalize_number(value: Any) -> int | float | None:
        if isinstance(value, bool) or value is None:
            return None
        if isinstance(value, (int, float)):
            number = float(value)
            return int(number) if number.is_integer() else number
        text = str(value).strip()
        if not text:
            return None
        text = text.replace(",", "")
        if not re.fullmatch(r"[-+]?\d+(?:\.\d+)?", text):
            return None
        number = float(text)
        return int(number) if number.is_integer() else number

    @classmethod
    def _normalize_mode_code(cls, value: Any) -> str:
        number = cls._normalize_number(value)
        if number is not None:
            value = number
        text = str(value or "").strip()
        if not text:
            return ""
        try:
            as_float = float(text)
        except ValueError:
            return text
        if as_float.is_integer():
            return str(int(as_float))
        return str(as_float)

    @staticmethod
    def _is_header_row(controller: str, point: str, value: Any) -> bool:
        text = f"{controller} {point} {value}".strip()
        return bool(text) and ("所属控制器" in text or "采集点" in text) and "数据" in text

    @staticmethod
    def _is_chiller_mode_point(point: str) -> bool:
        normalized = re.sub(r"\s+", "", str(point or "").strip())
        return bool(normalized and "冷机" in normalized and "模式" in normalized)

    @classmethod
    def _json_source_rows(cls, path: Path, *, building: str) -> List[List[Any]]:
        def unique_object(pairs: List[tuple[str, Any]]) -> Dict[str, Any]:
            result: Dict[str, Any] = {}
            for key, value in pairs:
                if key in result:
                    raise ValueError(f"JSON 存在重复字段: {key}")
                result[key] = value
            return result

        def reject_constant(value: str) -> None:
            raise ValueError(f"JSON 存在无效数字: {value}")

        try:
            with path.open("r", encoding="utf-8-sig") as source:
                payload = json.load(source, object_pairs_hook=unique_object, parse_constant=reject_constant)
        except (ValueError, UnicodeError) as exc:
            raise ValueError(f"制冷模式源文件 JSON 格式无效: {exc}") from exc

        if not isinstance(payload, dict):
            raise ValueError("制冷模式源文件 JSON 顶层必须为对象")
        if type(payload.get("schema_version")) is not int or payload["schema_version"] != 1:
            raise ValueError("制冷模式源文件 JSON 版本无效")
        if payload.get("source_family") != cls.SOURCE_FAMILY:
            raise ValueError("制冷模式源文件 JSON 来源不匹配")
        if not isinstance(building, str) or not building.strip() or payload.get("building") != building:
            raise ValueError("制冷模式源文件 JSON 楼栋不匹配")

        sheets = payload.get("sheets")
        if not isinstance(sheets, list) or not sheets:
            raise ValueError("制冷模式源文件 JSON 工作表列表无效")
        for sheet_index, sheet in enumerate(sheets, start=1):
            if (
                not isinstance(sheet, dict)
                or not isinstance(sheet.get("name"), str)
                or not sheet["name"].strip()
                or not isinstance(sheet.get("rows"), list)
            ):
                raise ValueError(f"制冷模式源文件 JSON 第{sheet_index}个工作表无效")
            for row_index, row in enumerate(sheet["rows"], start=1):
                if not isinstance(row, list) or any(
                    isinstance(cell, (dict, list))
                    or (isinstance(cell, float) and not math.isfinite(cell))
                    for cell in row
                ):
                    raise ValueError(
                        f"制冷模式源文件 JSON 第{sheet_index}个工作表"
                        f"第{row_index}行不是有效的一维数组"
                    )
        return sheets[0]["rows"]

    def _parse_source_file(
        self,
        *,
        building: str,
        file_path: str,
        cfg: Dict[str, Any],
        emit_log: Callable[[str], None],
    ) -> Dict[str, Any]:
        path = Path(file_path)
        if not path.is_file():
            raise FileNotFoundError(f"源文件不存在: {file_path}")

        fields = cfg.get("fields", {}) if isinstance(cfg.get("fields", {}), dict) else {}
        mode_map = cfg.get("mode_value_map", {}) if isinstance(cfg.get("mode_value_map", {}), dict) else {}
        workbook = None
        try:
            if path.suffix.lower() == ".json":
                source_rows = (row[2:5] for row in self._json_source_rows(path, building=building))
            else:
                workbook = load_workbook(path, data_only=True, read_only=False)
                worksheet = workbook.worksheets[0]
                source_rows = worksheet.iter_rows(min_col=3, max_col=5, values_only=True)
            rows: List[Dict[str, Any]] = []
            skipped_rows = 0
            controller_last = ""
            mode_count = 0

            for values in source_rows:
                controller_raw = self._text(values[0] if len(values) > 0 else None)
                if controller_raw:
                    controller_last = controller_raw
                controller = controller_raw or controller_last
                point = self._text(values[1] if len(values) > 1 else None)
                value_raw = values[2] if len(values) > 2 else None
                if not controller and not point and value_raw in (None, ""):
                    continue
                if self._is_header_row(controller, point, value_raw):
                    continue
                if not point or value_raw in (None, ""):
                    skipped_rows += 1
                    continue
                value_number = self._normalize_number(value_raw)
                if value_number is None:
                    skipped_rows += 1
                    continue
                upload_fields = {
                    str(fields.get("building", "楼栋")).strip(): building,
                    str(fields.get("controller", "所属控制器")).strip(): controller,
                    str(fields.get("point", "采集点")).strip(): point,
                    str(fields.get("value", "数据")).strip(): value_number,
                }
                if self._is_chiller_mode_point(point):
                    mode_code = self._normalize_mode_code(value_number)
                    mode_text = str(mode_map.get(mode_code, "") or "").strip()
                    if mode_text:
                        upload_fields[str(fields.get("chiller_mode", "冷机模式")).strip()] = mode_text
                        mode_count += 1
                rows.append(upload_fields)

            emit_log(
                f"[制冷模式参数上传][{building}] 源文件解析完成: file={path.name}, "
                f"rows={len(rows)}, mode_rows={mode_count}, skipped={skipped_rows}"
            )
            return {
                "building": building,
                "file_path": str(path),
                "rows": rows,
                "mode_count": mode_count,
                "skipped_rows": skipped_rows,
            }
        finally:
            if workbook is not None:
                try:
                    workbook.close()
                except Exception:  # noqa: BLE001
                    pass

    def continue_from_source_units(
        self,
        *,
        source_units: List[Dict[str, Any]],
        emit_log: Callable[[str], None] = print,
        cfg: Dict[str, Any] | None = None,
        target_descriptor: Dict[str, Any] | None = None,
        before_write: Callable[[], None] | None = None,
    ) -> Dict[str, Any]:
        normalized_cfg = cfg if isinstance(cfg, dict) else self._normalize_cfg()
        run_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        deleted_count = 0
        created_count = 0
        failed_files: List[Dict[str, Any]] = []
        parsed_files: List[Dict[str, Any]] = []
        prepared_rows: List[Dict[str, Any]] = []

        if not normalized_cfg.get("enabled", True):
            emit_log("[制冷模式参数上传] 功能未启用，跳过本次处理")
            return {
                "status": "skipped",
                "run_at": run_at,
                "parsed_files": [],
                "failed_files": [],
                "deleted_count": 0,
                "created_count": 0,
                "target": dict(target_descriptor or {}),
            }

        emit_log(
            "[制冷模式参数上传] 共享源文件处理开始: "
            + "; ".join(
                f"{str(item.get('building', '') or '').strip() or '-'}={Path(str(item.get('file_path', '') or '')).name or '-'}"
                for item in source_units
                if isinstance(item, dict)
            )
        )
        write_hook = {"before_write": before_write} if before_write is not None else {}
        resolved_target = dict(target_descriptor or self.build_target_descriptor(
            normalized_cfg, force_refresh=True,
            **({"propagate_connection_interruption": True} if before_write is not None else {}),
        ))
        if str(resolved_target.get("target_kind", "")).strip() not in {"base_token_pair", "wiki_token_pair"}:
            message = str(resolved_target.get("message", "") or "").strip() or "制冷模式目标多维表不可用"
            emit_log(f"[制冷模式参数上传] 目标多维表不可用: {message}")
            return {
                "status": "failed",
                "run_at": run_at,
                "parsed_files": [],
                "failed_files": [{"building": "-", "file_path": "", "error": message}],
                "deleted_count": 0,
                "created_count": 0,
                "target": resolved_target,
            }

        seen: set[tuple[str, str]] = set()
        valid_source_units: List[Dict[str, str]] = []
        for item in source_units if isinstance(source_units, list) else []:
            if not isinstance(item, dict):
                continue
            building = str(item.get("building", "") or "").strip()
            file_path = str(item.get("file_path", "") or item.get("source_file", "") or "").strip()
            if not building or not file_path:
                failed_files.append(
                    {
                        "building": building or "-",
                        "file_path": file_path,
                        "error": "共享索引缺少楼栋或源文件路径",
                    }
                )
                continue
            dedupe_key = (building, file_path)
            if dedupe_key in seen:
                continue
            seen.add(dedupe_key)
            valid_source_units.append({"building": building, "file_path": file_path})

        if not valid_source_units and not failed_files:
            failed_files.append({"building": "-", "file_path": "", "error": "未提供有效制冷模式参数源文件"})

        for item in valid_source_units:
            building = item["building"]
            file_path = item["file_path"]
            try:
                parsed = self._parse_source_file(
                    building=building,
                    file_path=file_path,
                    cfg=normalized_cfg,
                    emit_log=emit_log,
                )
                rows = parsed.get("rows", []) if isinstance(parsed.get("rows", []), list) else []
                if not rows:
                    raise ValueError("源文件未解析出可上传数据")
                if int(parsed.get("mode_count", 0) or 0) <= 0:
                    emit_log(f"[制冷模式参数上传][{building}] 未解析到冷机模式行，本次仍上传基础采集点数据")
                parsed_files.append(
                    {
                        "building": building,
                        "file_path": file_path,
                        "row_count": len(rows),
                        "mode_count": int(parsed.get("mode_count", 0) or 0),
                        "skipped_rows": int(parsed.get("skipped_rows", 0) or 0),
                    }
                )
                prepared_rows.extend(rows)
            except Exception as exc:  # noqa: BLE001
                failed_files.append({"building": building or "-", "file_path": file_path, "error": str(exc)})
                emit_log(f"[制冷模式参数上传][{building or '-'}] 解析失败: {exc}")

        if failed_files:
            emit_log(f"[制冷模式参数上传] 存在解析失败，未清空目标多维表: failed={len(failed_files)}")
            return {
                "status": "failed",
                "run_at": run_at,
                "parsed_files": parsed_files,
                "failed_files": failed_files,
                "deleted_count": 0,
                "created_count": 0,
                "target": resolved_target,
            }

        if not prepared_rows:
            emit_log("[制冷模式参数上传] 未解析出任何可上传数据，保留目标多维表现有数据")
            return {
                "status": "skipped",
                "run_at": run_at,
                "parsed_files": parsed_files,
                "failed_files": [],
                "deleted_count": 0,
                "created_count": 0,
                "target": resolved_target,
            }

        target = normalized_cfg.get("target", {}) if isinstance(normalized_cfg.get("target", {}), dict) else {}
        max_records = max(1, int(target.get("max_records", 5000) or 5000))
        if len(prepared_rows) > max_records:
            message = f"解析记录数超过上限: records={len(prepared_rows)}, max_records={max_records}"
            emit_log(f"[制冷模式参数上传] {message}，保留目标多维表现有数据")
            return {
                "status": "failed",
                "run_at": run_at,
                "parsed_files": parsed_files,
                "failed_files": [{"building": "-", "file_path": "", "error": message}],
                "deleted_count": 0,
                "created_count": 0,
                "target": resolved_target,
            }

        client = self._new_client(normalized_cfg, target_descriptor=resolved_target)
        table_id = str(resolved_target.get("table_id", "") or "").strip()
        try:
            prepared_rows = self._prepare_rows_for_target_fields(
                client=client,
                table_id=table_id,
                cfg=normalized_cfg,
                rows=prepared_rows,
                emit_log=emit_log,
                **write_hook,
            )
        except Exception as exc:  # noqa: BLE001
            if before_write is not None and is_feishu_connection_interruption(exc):
                raise
            message = str(exc)
            emit_log(f"[制冷模式参数上传] 目标字段校验失败，未清空目标多维表: {message}")
            return {
                "status": "failed",
                "run_at": run_at,
                "parsed_files": parsed_files,
                "failed_files": [{"building": "-", "file_path": "", "error": message}],
                "deleted_count": 0,
                "created_count": 0,
                "target": resolved_target,
            }
        emit_log(
            f"[制冷模式参数上传] 全部解析成功，开始安全替换: files={len(parsed_files)}, "
            f"records={len(prepared_rows)}, table_id={table_id}; 新记录完整写入后才清理旧记录"
        )
        deleted_count, created_count = self._replace_target_records_safely(
            client=client,
            table_id=table_id,
            rows=prepared_rows,
            target=target,
            list_field_names=[
                str(normalized_cfg.get("fields", {}).get("building", "楼栋") or "楼栋").strip()
            ],
            emit_log=emit_log,
            **write_hook,
        )
        duty_focus_state: Dict[str, Any] = {}
        try:
            duty_focus_state = ChillerModeFocusStateService(
                self.runtime_config,
                emit_log=emit_log,
            ).record_rows(
                prepared_rows,
                observed_at=run_at,
                source="chiller_mode_upload",
                fields=normalized_cfg.get("fields", {}),
                mode_map=normalized_cfg.get("mode_value_map", {}),
            )
            emit_log(
                "[制冷模式参数上传] 值班关注点运行模式已更新: "
                f"batch={duty_focus_state.get('batch_key', '-')}, "
                f"buildings={','.join(duty_focus_state.get('accepted_buildings', [])) or '-'}"
            )
        except Exception as exc:  # noqa: BLE001
            emit_log(f"[制冷模式参数上传] 值班关注点状态更新失败，主上传结果保留: {exc}")
        hvac_sync_result = HvacBitableSyncService(self.runtime_config).safe_sync_after_chiller_upload(
            emit_log=emit_log,
            chiller_cfg=normalized_cfg,
        )
        return {
            "status": "ok",
            "run_at": run_at,
            "parsed_files": parsed_files,
            "failed_files": [],
            "deleted_count": deleted_count,
            "created_count": created_count,
            "target": resolved_target,
            "duty_focus_state": duty_focus_state,
            "hvac_bitable_sync": hvac_sync_result,
        }
