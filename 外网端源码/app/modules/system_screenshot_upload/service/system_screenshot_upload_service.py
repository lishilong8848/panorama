from __future__ import annotations

import copy
import mimetypes
import re
import time
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, List

from app.modules.feishu.service.bitable_client_runtime import FeishuBitableClient
from app.modules.internal_bridge_http.service.acquisition_errors import is_temporary_acquisition_error
from app.modules.internal_bridge_http.service.client import InternalBridgeHttpClient, InternalBridgeHttpError


DEFAULT_TARGETS: List[Dict[str, str]] = [
    {
        "key": "power_distribution",
        "label": "供配电系统图",
        "table_id": "tblGIz3IElh6T8vm",
    },
    {
        "key": "hvac_a",
        "label": "暖通系统图-A区",
        "table_id": "tblnnbx0tw3sFJoH",
        "partition": "A区",
    },
    {
        "key": "hvac_b",
        "label": "暖通系统图-B区",
        "table_id": "tblnnbx0tw3sFJoH",
        "partition": "B区",
    },
    {
        "key": "fuel",
        "label": "燃油系统图",
        "table_id": "tblvKzr7a7SuzYMZ",
    },
    {
        "key": "generator",
        "label": "柴发系统图",
        "table_id": "tblPzH8miDHPnjAl",
    },
    {
        "key": "weak_current",
        "label": "弱电系统图",
        "table_id": "tbly9D29sw0eT6FQ",
    },
]
DEFAULT_BUILDINGS = ["A楼", "B楼", "C楼", "D楼", "E楼"]
DEFAULT_CONFIG = {
    "enabled": True,
    "app_token": "ASLxbfESPahdTKs0A9NccgbrnXc",
    "trigger_internal_capture": True,
    "wait_capture_timeout_sec": 600,
    "wait_capture_poll_sec": 5,
    "fresh_capture_grace_sec": 180,
    "date_value_format": "{date}",
    "page_size": 500,
    "max_records": 1000,
    "delete_batch_size": 200,
    "create_batch_size": 200,
    "expected_buildings": DEFAULT_BUILDINGS,
    "fields": {
        "date": "日期",
        "building": "楼栋",
        "attachment": "截图",
        "partition": "分区",
    },
    "targets": DEFAULT_TARGETS,
}


def _dict(value: Any) -> Dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _list(value: Any) -> List[Any]:
    return value if isinstance(value, list) else []


def _expand_legacy_hvac_target(item: Dict[str, Any]) -> List[Dict[str, Any]]:
    key = str(item.get("key", "") or "").strip()
    partition = str(item.get("partition", "") or "").strip()
    if key != "hvac" or partition:
        return [item]
    base = dict(item)
    return [
        {**base, "key": "hvac_a", "label": "暖通系统图-A区", "partition": "A区"},
        {**base, "key": "hvac_b", "label": "暖通系统图-B区", "partition": "B区"},
    ]


def _deep_merge(raw: Any, defaults: Any) -> Any:
    if isinstance(defaults, dict):
        src = raw if isinstance(raw, dict) else {}
        out: Dict[str, Any] = {}
        for key, default_value in defaults.items():
            out[key] = _deep_merge(src.get(key), default_value)
        for key, value in src.items():
            if key not in out:
                out[key] = copy.deepcopy(value)
        return out
    if isinstance(defaults, list):
        return copy.deepcopy(raw) if isinstance(raw, list) else copy.deepcopy(defaults)
    return copy.deepcopy(defaults if raw is None else raw)


def _capture_date(value: Any | None = None) -> str:
    text = str(value or "").strip()
    if not text:
        return datetime.now().strftime("%Y-%m-%d")
    if re.fullmatch(r"20\d{2}-\d{2}-\d{2}", text):
        return text
    if re.fullmatch(r"20\d{6}", text):
        return f"{text[:4]}-{text[4:6]}-{text[6:]}"
    raise ValueError("截图日期必须为 YYYY-MM-DD")


def _field_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, (int, float)):
        return str(value).strip()
    if isinstance(value, list):
        return ",".join(part for part in (_field_text(item) for item in value) if part)
    if isinstance(value, dict):
        for key in ("text", "name", "value", "display_value", "link", "url"):
            text = _field_text(value.get(key))
            if text:
                return text
    return str(value).strip()


def _date_to_timestamp_ms(date_text: str) -> int:
    current = datetime.strptime(date_text, "%Y-%m-%d")
    epoch = datetime(1970, 1, 1)
    return int((current - epoch).total_seconds() * 1000) - 8 * 3600 * 1000


def _timestamp_ms_to_date_text(value: Any) -> str:
    try:
        number = int(float(str(value).strip()))
    except Exception:
        return ""
    current = datetime(1970, 1, 1) + timedelta(milliseconds=number) + timedelta(hours=8)
    return current.strftime("%Y-%m-%d")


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


def _field_name(item: Dict[str, Any]) -> str:
    return str(item.get("field_name") or item.get("name") or "").strip()


class SystemScreenshotUploadService:
    def __init__(
        self,
        runtime_config: Dict[str, Any],
        *,
        internal_client: InternalBridgeHttpClient | None = None,
        bitable_client_factory: Callable[[str], FeishuBitableClient] | None = None,
    ) -> None:
        self.runtime_config = runtime_config if isinstance(runtime_config, dict) else {}
        self._internal_client = internal_client
        self._bitable_client_factory = bitable_client_factory

    @staticmethod
    def normalize_capture_date(value: Any | None = None) -> str:
        return _capture_date(value)

    def _config(self) -> Dict[str, Any]:
        return _deep_merge(_dict(self.runtime_config.get("system_screenshot_upload")), DEFAULT_CONFIG)

    def _targets(self, cfg: Dict[str, Any]) -> List[Dict[str, str]]:
        output: List[Dict[str, str]] = []
        seen: set[str] = set()
        for item in _list(cfg.get("targets")):
            if not isinstance(item, dict):
                continue
            for expanded in _expand_legacy_hvac_target(item):
                key = str(expanded.get("key", "") or "").strip()
                label = str(expanded.get("label", "") or "").strip()
                table_id = str(expanded.get("table_id", "") or "").strip()
                partition = str(expanded.get("partition", "") or "").strip()
                if not key or not label or not table_id or key in seen:
                    continue
                seen.add(key)
                output.append({"key": key, "label": label, "table_id": table_id, "partition": partition})
        return output

    def _expected_buildings(self, cfg: Dict[str, Any]) -> List[str]:
        configured = cfg.get("expected_buildings")
        values = configured if isinstance(configured, list) else DEFAULT_BUILDINGS
        output: List[str] = []
        for item in values:
            text = str(item or "").strip()
            if text and text not in output:
                output.append(text)
        return output or list(DEFAULT_BUILDINGS)

    def _date_value(self, cfg: Dict[str, Any], capture_date: str) -> str:
        fmt = str(cfg.get("date_value_format", "{date}") or "{date}")
        year, month, day = capture_date.split("-", 2)
        try:
            return fmt.format(date=capture_date, year=year, month=month, day=day)
        except Exception:
            return capture_date

    def _make_internal_client(self) -> InternalBridgeHttpClient:
        if self._internal_client is not None:
            return self._internal_client
        client = InternalBridgeHttpClient.from_runtime_config(self.runtime_config)
        if client is None:
            raise RuntimeError("内网端 HTTP 桥接 base_url 未配置，无法读取系统截图文件")
        return client

    def _make_bitable_client(self, cfg: Dict[str, Any], table_id: str) -> FeishuBitableClient:
        if self._bitable_client_factory is not None:
            return self._bitable_client_factory(table_id)
        feishu = _dict(self.runtime_config.get("feishu"))
        app_id = str(feishu.get("app_id", "") or "").strip()
        app_secret = str(feishu.get("app_secret", "") or "").strip()
        app_token = str(cfg.get("app_token", "") or "").strip()
        if not app_token or not table_id:
            raise ValueError("系统截图上传目标 app_token/table_id 未配置")
        return FeishuBitableClient(
            app_id=app_id,
            app_secret=app_secret,
            app_token=app_token,
            calc_table_id=table_id,
            attachment_table_id=table_id,
            timeout=int(feishu.get("timeout", 30) or 30),
            request_retry_count=int(feishu.get("request_retry_count", 3) or 3),
            request_retry_interval_sec=float(feishu.get("request_retry_interval_sec", 2) or 2),
            date_text_to_timestamp_ms_fn=lambda date_text, **_: _date_to_timestamp_ms(str(date_text)),
            canonical_metric_name_fn=lambda value: str(value or "").strip(),
            dimension_mapping={},
        )

    @staticmethod
    def _field_map(client: FeishuBitableClient, table_id: str) -> Dict[str, Dict[str, Any]]:
        fields = client.list_fields(table_id)
        return {_field_name(item): item for item in fields if isinstance(item, dict) and _field_name(item)}

    @staticmethod
    def _is_date_field(field: Dict[str, Any] | None) -> bool:
        if not isinstance(field, dict):
            return False
        return str(field.get("type", "") or "").strip() in {"5", "1005"}

    @staticmethod
    def _resolve_field_name(
        field_map: Dict[str, Dict[str, Any]],
        configured_name: str,
        fallback_names: List[str],
    ) -> str:
        candidates: List[str] = []
        for item in [configured_name, *fallback_names]:
            text = str(item or "").strip()
            if text and text not in candidates:
                candidates.append(text)
        for candidate in candidates:
            if candidate in field_map:
                return candidate
        return ""

    def _date_field_value(self, field: Dict[str, Any] | None, date_value: str) -> Any:
        if self._is_date_field(field):
            source_date = date_value if re.fullmatch(r"20\d{2}-\d{2}-\d{2}", date_value) else _capture_date(date_value)
            return _date_to_timestamp_ms(source_date)
        return date_value

    def _table_record_ids(self, client: FeishuBitableClient, table_id: str, *, page_size: int) -> List[str]:
        reader = getattr(client, "list_record_ids", None)
        if callable(reader):
            return [
                str(record_id or "").strip()
                for record_id in reader(table_id, page_size=page_size)
                if str(record_id or "").strip()
            ]
        records = client.list_records(table_id, page_size=page_size, max_records=0, field_names=[])
        record_ids: List[str] = []
        for item in records:
            if not isinstance(item, dict):
                continue
            record_id = str(item.get("record_id", "") or "").strip()
            if record_id:
                record_ids.append(record_id)
        return record_ids

    @staticmethod
    def _mime_type(file_name: str, fallback: str = "") -> str:
        guessed, _ = mimetypes.guess_type(file_name)
        return guessed or fallback or "image/png"

    def run(
        self,
        *,
        capture_date: Any | None = None,
        trigger_internal_capture: bool | None = None,
        internal_capture_force: bool | None = None,
        emit_log: Callable[[str], None] | None = None,
        capture_request_id: str = "",
        runtime: Any = None,
    ) -> Dict[str, Any]:
        log = emit_log if callable(emit_log) else (lambda _msg: None)
        def check_cancelled() -> None:
            if runtime is not None:
                runtime.raise_if_cancelled()

        def wait_poll(seconds: float) -> None:
            wait_until = time.monotonic() + seconds
            while time.monotonic() < wait_until:
                check_cancelled()
                time.sleep(min(0.25, max(0, wait_until - time.monotonic())))
            check_cancelled()

        check_cancelled()
        cfg = self._config()
        if not bool(cfg.get("enabled", True)):
            return {"status": "skipped", "reason": "disabled"}

        date_text = self.normalize_capture_date(capture_date)
        date_value = self._date_value(cfg, date_text)
        targets = self._targets(cfg)
        if not targets:
            raise RuntimeError("系统截图上传目标为空")
        expected_buildings = self._expected_buildings(cfg)
        expected_pairs = {(building, target["key"]) for building in expected_buildings for target in targets}
        wait_timeout = max(1.0, float(cfg.get("wait_capture_timeout_sec", 180) or 180))
        poll_sec = max(1.0, float(cfg.get("wait_capture_poll_sec", 5) or 5))
        started_waiting = time.monotonic()
        deadline = started_waiting + wait_timeout
        hard_deadline = started_waiting + max(wait_timeout, 1800.0)

        internal = self._make_internal_client()
        should_trigger = bool(cfg.get("trigger_internal_capture", True)) if trigger_internal_capture is None else bool(trigger_internal_capture)
        force_capture = bool(internal_capture_force) if internal_capture_force is not None else False
        fresh_since: datetime | None = None
        capture_batch_id = ""
        trigger_result: Dict[str, Any] = {}
        if should_trigger:
            mode_text = "强制重截" if force_capture else "补齐缺失"
            log(f"[系统截图上传] 触发内网端截图检查 date={date_text}, mode={mode_text}")
            if force_capture:
                grace_sec = max(0, int(float(cfg.get("fresh_capture_grace_sec", 180) or 180)))
                fresh_since = (datetime.now() - timedelta(seconds=grace_sec)).replace(microsecond=0)
            trigger_result = internal.run_system_screenshot_capture(
                capture_date=date_text, force=force_capture,
                **({"request_id": capture_request_id} if capture_request_id else {}),
            )
            capture_batch_id = str(trigger_result.get("batch_id", "") or "")
            if trigger_result.get("status") == "running":
                log(f"[系统截图上传] 复用内网端正在执行的截图批次 batch_id={capture_batch_id or '-'}")
            started_at = _parse_datetime_text(trigger_result.get("started_at"))
            if force_capture and started_at is not None:
                fresh_since = started_at - timedelta(seconds=grace_sec)

        if runtime is not None:
            def cancel_capture() -> None:
                if runtime.is_cancelled() and capture_batch_id:
                    internal.cancel_system_screenshot_capture(batch_id=capture_batch_id)
            runtime.register_cleanup_hook(cancel_capture)

        by_pair: Dict[tuple[str, str], Dict[str, Any]] = {}
        missing: List[str] = []
        stale_candidates: Dict[tuple[str, str], str] = {}
        last_wait_log_at = 0.0
        last_missing: List[str] = []
        retriggered_after_join = False
        capture_retries = 0
        progress_pairs: set[tuple[str, str]] = set()
        while True:
            check_cancelled()
            try:
                listing = internal.list_system_screenshot_files(capture_date=date_text)
            except InternalBridgeHttpError as exc:
                if not is_temporary_acquisition_error(exc) or time.monotonic() >= deadline:
                    raise
                wait_poll(min(15, max(0, deadline - time.monotonic())))
                continue
            batch = _dict(listing.get("capture_batch"))
            files = listing.get("files", []) if isinstance(listing, dict) else []
            by_pair = {}
            stale_candidates = {}
            for item in files if isinstance(files, list) else []:
                if not isinstance(item, dict):
                    continue
                building = str(item.get("site_building", "") or "").strip()
                key = str(item.get("target_key", "") or "").strip()
                if building and key and item.get("file_exists") is True:
                    if force_capture and capture_batch_id:
                        if item.get("capture_batch_id") != capture_batch_id:
                            stale_candidates[(building, key)] = str(item.get("captured_at") or "")
                            continue
                    elif fresh_since is not None:
                        captured_at = _parse_datetime_text(item.get("captured_at"))
                        modified_at = _parse_datetime_text(item.get("modified_at"))
                        item_fresh_at = max(
                            [value for value in (captured_at, modified_at) if value is not None],
                            default=None,
                        )
                        if item_fresh_at is None or item_fresh_at < fresh_since:
                            stale_candidates[(building, key)] = str(item.get("captured_at") or item.get("modified_at") or "")
                            continue
                    by_pair[(building, key)] = item
            missing = [
                f"{building}/{target['label']}"
                for building in expected_buildings
                for target in targets
                if (building, target["key"]) not in by_pair
            ]
            new_pairs = (set(by_pair) & expected_pairs) - progress_pairs
            if new_pairs:
                progress_pairs.update(new_pairs)
                if capture_batch_id and batch.get("batch_id") == capture_batch_id and batch.get("status") == "running":
                    deadline = min(hard_deadline, time.monotonic() + wait_timeout)
            if not missing:
                break
            if capture_batch_id and batch.get("batch_id") == capture_batch_id:
                if batch.get("status") in {"failed", "cancelled"}:
                    detail = batch.get("error") or ','.join(missing)
                    delay = 60 * (capture_retries + 1)
                    if (batch["status"] == "failed" and should_trigger and not force_capture and capture_retries < 2
                            and date_text == datetime.now().date().isoformat()
                            and time.monotonic() + delay < hard_deadline and is_temporary_acquisition_error(detail)):
                        capture_retries += 1
                        log(f"[系统截图上传] 动环页面暂不可用，{delay} 秒后仅补齐缺图: {detail}")
                        wait_poll(delay)
                        if date_text != datetime.now().date().isoformat():
                            raise RuntimeError("截图补采等待期间当日批次已过期，未上传")
                        trigger_result = internal.run_system_screenshot_capture(capture_date=date_text, force=False)
                        capture_batch_id = str(trigger_result.get("batch_id", "") or "")
                        deadline = min(hard_deadline, time.monotonic() + wait_timeout)
                        continue
                    raise RuntimeError(f"内网端截图批次{batch['status']}: {detail}")
                if (force_capture and not retriggered_after_join
                        and trigger_result.get("status") == "running"
                        and batch.get("status") in {"success", "skipped"}):
                    # An existing daily batch may have captured only its missing targets.
                    retriggered_after_join = True
                    check_cancelled()
                    trigger_result = internal.run_system_screenshot_capture(
                        capture_date=date_text, force=True,
                        **({"request_id": capture_request_id} if capture_request_id else {}),
                    )
                    capture_batch_id = str(trigger_result.get("batch_id", "") or "")
                    progress_pairs.clear()
                    continue
            if time.monotonic() >= deadline:
                break
            wait_reason = "等待最新截图完成" if fresh_since is not None else "等待内网端截图完成"
            should_log = missing != last_missing or time.monotonic() - last_wait_log_at >= 60
            if should_log:
                log(f"[系统截图上传] {wait_reason}: missing={','.join(missing)}, batch_id={capture_batch_id or '-'}")
                last_wait_log_at = time.monotonic()
                last_missing = list(missing)
            if fresh_since is not None and should_log:
                stale = [
                    f"{building}/{target['label']}={stale_candidates.get((building, target['key']), '-')}"
                    for building in expected_buildings
                    for target in targets
                    if f"{building}/{target['label']}" in missing and (building, target["key"]) in stale_candidates
                ]
                if stale:
                    log(f"[系统截图上传] 等待本批次截图 batch_id={capture_batch_id or '-'}, fresh_since={fresh_since:%Y-%m-%d %H:%M:%S}: {','.join(stale[:8])}")
            wait_poll(poll_sec)

        if missing:
            prefix = "系统截图文件未更新到本次强制截图时间: " if fresh_since is not None else "系统截图文件缺失或为空: "
            raise RuntimeError(prefix + ",".join(missing))

        app_token = str(cfg.get("app_token", "") or "").strip()
        fields_cfg = _dict(cfg.get("fields"))
        configured_date_field = str(fields_cfg.get("date", "日期") or "").strip()
        configured_building_field = str(fields_cfg.get("building", "楼栋") or "").strip()
        configured_attachment_field = str(fields_cfg.get("attachment", "截图") or "").strip()
        configured_partition_field = str(fields_cfg.get("partition", "分区") or "").strip()
        if not configured_attachment_field:
            raise ValueError("系统截图上传附件字段配置为空")
        if not configured_building_field:
            raise ValueError("系统截图上传楼栋字段配置为空")

        prepared: List[Dict[str, Any]] = []
        for building in expected_buildings:
            for target in targets:
                check_cancelled()
                table_id = target["table_id"]
                item = by_pair[(building, target["key"])]
                file_name = str(item.get("file_name", "") or "").strip()
                content, response_name, content_type = internal.download_system_screenshot_file(
                    capture_date=date_text,
                    building=building,
                    target_key=target["key"],
                    file_name=file_name,
                )
                if not content:
                    raise RuntimeError(f"{building}/{target['label']} 截图文件为空: {file_name}")
                final_name = str(response_name or file_name).strip() or f"{building}_{target['label']}.png"
                client = self._make_bitable_client(cfg, table_id)
                field_map = self._field_map(client, table_id)
                attachment_field = self._resolve_field_name(
                    field_map,
                    configured_attachment_field,
                    ["截图", "附件"],
                )
                if not attachment_field:
                    raise RuntimeError(
                        f"{target['label']} 目标表缺少截图附件字段: "
                        f"{configured_attachment_field or '-'} / 截图 / 附件"
                    )
                building_field = configured_building_field if configured_building_field in field_map else ""
                if not building_field:
                    raise RuntimeError(f"{target['label']} 目标表缺少楼栋字段: {configured_building_field}")
                date_field = configured_date_field if configured_date_field in field_map else ""
                partition_value = str(target.get("partition", "") or "").strip()
                partition_field = ""
                if partition_value:
                    partition_field = configured_partition_field if configured_partition_field in field_map else ""
                    if not partition_field:
                        raise RuntimeError(f"{target['label']} 目标表缺少分区字段: {configured_partition_field}")
                prepared.append(
                    {
                        "building": building,
                        "target": target,
                        "table_id": table_id,
                        "client": client,
                        "field_map": field_map,
                        "attachment_field": attachment_field,
                        "building_field": building_field,
                        "date_field": date_field,
                        "partition_field": partition_field,
                        "partition_value": partition_value,
                        "content": content,
                        "file_name": final_name,
                        "mime_type": content_type or self._mime_type(final_name),
                    }
                )

        uploaded: List[Dict[str, Any]] = []
        deleted_total = 0
        table_clients: Dict[str, FeishuBitableClient] = {}
        for prepared_item in prepared:
            table_id = str(prepared_item["table_id"])
            table_clients.setdefault(table_id, prepared_item["client"])
        for table_id, client in table_clients.items():
            check_cancelled()
            record_ids = self._table_record_ids(
                client,
                table_id,
                page_size=max(1, int(cfg.get("page_size", 500) or 500)),
            )
            deleted_count = 0
            if record_ids:
                check_cancelled()
                deleted_count = client.batch_delete_records(
                    table_id,
                    record_ids,
                    batch_size=max(1, int(cfg.get("delete_batch_size", 200) or 200)),
                )
            deleted_total += deleted_count
            log(f"[系统截图上传] 已清空目标表: table={table_id}, deleted={deleted_count}")

        for prepared_item in prepared:
            check_cancelled()
            building = prepared_item["building"]
            target = prepared_item["target"]
            table_id = prepared_item["table_id"]
            client = prepared_item["client"]
            field_map = prepared_item["field_map"]
            attachment_field = prepared_item["attachment_field"]
            building_field = prepared_item["building_field"]
            date_field = prepared_item["date_field"]
            partition_field = prepared_item["partition_field"]
            partition_value = prepared_item["partition_value"]
            content = prepared_item["content"]
            final_name = prepared_item["file_name"]
            file_token = client.upload_attachment_bytes(
                file_name=final_name,
                content=content,
                mime_type=prepared_item["mime_type"],
            )
            check_cancelled()
            fields: Dict[str, Any] = {
                attachment_field: [{"file_token": file_token}],
                building_field: building,
            }
            if date_field:
                fields[date_field] = self._date_field_value(field_map.get(date_field), date_value)
            if partition_field and partition_value:
                fields[partition_field] = partition_value
            client.batch_create_records(
                table_id,
                [fields],
                batch_size=max(1, int(cfg.get("create_batch_size", 200) or 200)),
            )
            uploaded.append(
                {
                    "building": building,
                    "key": target["key"],
                    "label": target["label"],
                    "table_id": table_id,
                    "file_name": final_name,
                    "size_bytes": len(content),
                    "file_token": file_token,
                    "date_field": date_field,
                    "building_field": building_field,
                    "attachment_field": attachment_field,
                    "partition_field": partition_field,
                    "partition": partition_value,
                }
            )
            log(
                f"[系统截图上传] 已上传: {building} {target['label']} table={table_id}, "
                f"file={final_name}"
            )

        return {
            "status": "success",
            "capture_batch_id": capture_batch_id,
            "capture_date": date_text,
            "date_value": date_value,
            "app_token": app_token,
            "uploaded_count": len(uploaded),
            "deleted_count": deleted_total,
            "files": uploaded,
        }
