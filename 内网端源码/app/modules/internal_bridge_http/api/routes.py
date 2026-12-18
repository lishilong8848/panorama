from __future__ import annotations

import asyncio
from ipaddress import ip_address, ip_network
import os
import re
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Any, Dict

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse, Response
from app.config.inspection_data_config import INSPECTION_REPORT_TEMPLATES, InspectionPointRevisionConflict

from app.modules.alarm_rule_export.service.alarm_rule_export_service import (
    list_alarm_rule_export_files,
    resolve_alarm_rule_export_file,
)
from app.modules.system_screenshot_capture.service.system_screenshot_capture_service import (
    list_system_screenshot_files,
    resolve_system_screenshot_file,
    submit_system_screenshot_capture,
    cancel_system_screenshot_capture,
)
from app.modules.internal_bridge_http.service.internal_bridge_http_runner import InternalBridgeHttpTaskRunner
from app.modules.internal_bridge_http.service.alarm_snapshots import AlarmRelayIdentityChanged
from app.modules.shared_bridge.service.report_missing_notice import ReportMissingNoticeOutbox


router = APIRouter(prefix="/api/internal-bridge", tags=["internal-bridge"])

_RUNNER_ATTR = "_internal_bridge_http_runner"
_SOURCE_INDEX_MAX_CONCURRENT_REQUESTS = 8
_SOURCE_INDEX_REQUEST_SEMAPHORE = threading.BoundedSemaphore(_SOURCE_INDEX_MAX_CONCURRENT_REQUESTS)
_SOURCE_INDEX_EXECUTOR = ThreadPoolExecutor(
    max_workers=_SOURCE_INDEX_MAX_CONCURRENT_REQUESTS,
    thread_name_prefix="internal-source-index-http",
)
_SOURCE_INDEX_BUSY_RETRY_AFTER_SEC = 15
_RUNNER_INIT_LOCK = threading.Lock()
# 仅在“巡检强制补采且令牌校验通过”时透传的参数，避免其它族/其它调用路径被意外强制。
INSPECTION_FORCE_REFRESH_KWARGS: Dict[str, bool] = {"force_refresh": True}
INSPECTION_FORCE_AUTHORIZED_KWARGS: Dict[str, bool] = {"inspection_force_authorized": True}


async def _run_source_index_query(scope: str, callback):
    if not _SOURCE_INDEX_REQUEST_SEMAPHORE.acquire(blocking=False):
        return _source_index_busy_payload(scope=scope)
    semaphore = _SOURCE_INDEX_REQUEST_SEMAPHORE
    try:
        future = _SOURCE_INDEX_EXECUTOR.submit(callback)
    except BaseException:
        semaphore.release()
        raise
    # Request cancellation must not admit another query while this thread is busy.
    future.add_done_callback(lambda _future: semaphore.release())
    return await asyncio.wrap_future(future)


def _source_index_busy_payload(*, scope: str) -> Dict[str, Any]:
    return {
        "ok": False,
        "status": "busy",
        "queued": True,
        "retry_after_sec": _SOURCE_INDEX_BUSY_RETRY_AFTER_SEC,
        "message": f"内网端 {scope} 正在处理其他请求，请约 {_SOURCE_INDEX_BUSY_RETRY_AFTER_SEC} 秒后重试",
        "entries": [],
        "results": [],
        "recovering": True,
    }


def _client_host(request: Request) -> str:
    client = request.client
    return str(client.host if client else "").strip()


def _bridge_config(request: Request) -> Dict[str, Any]:
    container = getattr(request.app.state, "container", None)
    runtime_config = getattr(container, "runtime_config", {}) if container is not None else {}
    common_cfg = getattr(container, "config", {}).get("common", {}) if container is not None and isinstance(getattr(container, "config", {}), dict) else {}
    cfg = {}
    if isinstance(common_cfg, dict) and isinstance(common_cfg.get("internal_bridge_http"), dict):
        cfg.update(common_cfg.get("internal_bridge_http") or {})
    if isinstance(runtime_config, dict) and isinstance(runtime_config.get("internal_bridge_http"), dict):
        cfg.update(runtime_config.get("internal_bridge_http") or {})
    return cfg


def _require_enabled_and_authorized(request: Request) -> Dict[str, Any]:
    cfg = _bridge_config(request)
    if not bool(cfg.get("enabled", False)):
        raise HTTPException(status_code=503, detail="内网端 HTTP 桥接未启用")
    allowed_ips = cfg.get("allowed_client_ips", [])
    if isinstance(allowed_ips, list):
        normalized_ips = {str(item or "").strip() for item in allowed_ips if str(item or "").strip()}
    else:
        normalized_ips = set()
    host = _client_host(request)
    if normalized_ips and host not in normalized_ips:
        raise HTTPException(status_code=403, detail="当前客户端 IP 不允许调用内网桥接接口")
    return cfg


def _bridge_private_peer_allowed(request: Request, bridge: Dict[str, Any]) -> bool:
    # The existing bridge authorization already checked an explicit allowlist.
    allowed = bridge.get("allowed_client_ips", [])
    if isinstance(allowed, list) and any(str(item or "").strip() for item in allowed):
        return True
    try:
        peer = ip_address(_client_host(request))
    except ValueError:
        return False
    return peer.is_private and not (peer.is_unspecified or peer.is_reserved)


def _runner(request: Request) -> InternalBridgeHttpTaskRunner:
    container = getattr(request.app.state, "container", None)
    if container is None:
        raise HTTPException(status_code=503, detail="运行容器未初始化")
    service = getattr(container, "shared_bridge_service", None)
    if service is None:
        raise HTTPException(status_code=503, detail="内网共享桥接服务未初始化")
    existing = getattr(request.app.state, _RUNNER_ATTR, None)
    if isinstance(existing, InternalBridgeHttpTaskRunner):
        return existing
    with _RUNNER_INIT_LOCK:
        existing = getattr(request.app.state, _RUNNER_ATTR, None)
        if isinstance(existing, InternalBridgeHttpTaskRunner):
            return existing
        runner = InternalBridgeHttpTaskRunner(
            runtime_service=service,
            emit_log=lambda text: container.add_system_log(text, suppress_alert_upload=True),
        )
        setattr(request.app.state, _RUNNER_ATTR, runner)
        return runner


def _runtime_config(request: Request) -> Dict[str, Any]:
    container = getattr(request.app.state, "container", None)
    runtime_config = getattr(container, "runtime_config", {}) if container is not None else {}
    return runtime_config if isinstance(runtime_config, dict) else {}


def _report_missing_notice_outbox(request: Request) -> ReportMissingNoticeOutbox:
    bridge = _require_enabled_and_authorized(request)
    if not _bridge_private_peer_allowed(request, bridge):
        raise HTTPException(status_code=403, detail="当前客户端不允许处理缺测提醒")
    return ReportMissingNoticeOutbox(_runtime_config(request))


@router.post("/report-missing-notices/claim")
def claim_report_missing_notice(request: Request) -> Dict[str, Any]:
    outbox = _report_missing_notice_outbox(request)
    try:
        return {"notice": outbox.claim()}
    except (OSError, sqlite3.Error):
        raise HTTPException(status_code=503, detail="缺测提醒队列暂不可用") from None


@router.post("/report-missing-notices/ack")
def acknowledge_report_missing_notice(request: Request, payload: Dict[str, Any]) -> Dict[str, Any]:
    outbox = _report_missing_notice_outbox(request)
    notice_id, lease_token = payload.get("notice_id"), payload.get("lease_token")
    if not isinstance(notice_id, str) or not re.fullmatch(r"[a-f0-9]{64}", notice_id):
        raise HTTPException(status_code=400, detail="缺测提醒编号无效")
    if not isinstance(lease_token, str) or not re.fullmatch(r"[a-f0-9]{32}", lease_token):
        raise HTTPException(status_code=400, detail="缺测提醒领取凭证无效")
    try:
        return {"ok": outbox.acknowledge(notice_id, lease_token)}
    except (OSError, sqlite3.Error):
        raise HTTPException(status_code=503, detail="缺测提醒队列暂不可用") from None


def _alarm_rule_export_state_file(config: Dict[str, Any]) -> str | None:
    feature_cfg = config.get("alarm_rule_export", {}) if isinstance(config, dict) else {}
    if not isinstance(feature_cfg, dict):
        return None
    return str(feature_cfg.get("state_file", "") or "").strip() or None


def _system_screenshot_state_file(config: Dict[str, Any]) -> str | None:
    feature_cfg = config.get("system_screenshot_capture", {}) if isinstance(config, dict) else {}
    if not isinstance(feature_cfg, dict):
        return None
    return str(feature_cfg.get("state_file", "") or "").strip() or None


_ALARM_LAN = tuple(ip_network(cidr) for cidr in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7"))


def _alarm_source(request: Request, *, pairing: bool):
    bridge = _require_enabled_and_authorized(request)
    container = getattr(request.app.state, "container", None)
    runtime = _runtime_config(request)
    if (bridge.get("enabled") is not True or not getattr(container, "runtime_services_armed", False)
            or runtime.get("deployment", {}).get("role_mode") != "internal"):
        raise HTTPException(status_code=503, detail="告警联动不可用")
    # 即使旧桥有显式白名单，本接口仍只允许内网对端且必须独立验签。
    try:
        peer = ip_address(_client_host(request))
    except ValueError:
        raise HTTPException(status_code=403, detail="告警联动请求无效") from None
    if request.query_params or not (peer.is_loopback or any(peer in network for network in _ALARM_LAN)):
        raise HTTPException(status_code=403, detail="告警联动请求无效")
    if pairing and not peer.is_loopback:
        # Never enroll an arbitrary host from the LAN when the original bridge allows all clients.
        allowed = bridge.get("allowed_client_ips", [])
        # A dedicated sender can narrow the list, or avoid changing other HTTP bridge routes.
        # _require_enabled_and_authorized already enforced any existing bridge allowlist.
        if "LIGHTHOUSE_ALARM_RELAY_IP" in os.environ:
            allowed = [os.environ["LIGHTHOUSE_ALARM_RELAY_IP"]]
        senders = {str(x).strip() for x in allowed if str(x).strip()} if isinstance(allowed,list) else set()
        if senders != {str(peer)}:
            raise HTTPException(status_code=403, detail="请为告警联动指定唯一的外网端地址")
    if any(h in request.headers for h in ('origin','forwarded','x-forwarded-for')):
        raise HTTPException(status_code=403, detail="告警联动只允许直接连接")
    return container


@router.get("/alarm-snapshots/peer",include_in_schema=False)
def alarm_peer(request: Request) -> Response:
    public = _alarm_source(request,pairing=True).alarm_snapshots.public_identity()
    if not public:
        raise HTTPException(status_code=403, detail="当前不接受设备配对")
    return Response(public,media_type="text/plain",headers={"Cache-Control":"no-store"})


@router.get("/alarm-snapshots")
def alarm_snapshots(request: Request) -> Response:
    public = request.headers.get('x-alarm-device','')
    container = _alarm_source(request,pairing=bool(public))
    try:
        result = container.alarm_snapshots.signed_response(
            container, request.headers.get("X-Alarm-Time", ""), request.headers.get("X-Alarm-Nonce", ""),
            request.headers.get("X-Alarm-Signature", ""), public,
            clock_sync=request.headers.get("X-Alarm-Clock") == "1",
        )
    except AlarmRelayIdentityChanged:
        raise HTTPException(status_code=403, detail="外网设备绑定已变化") from None
    if result is None:
        raise HTTPException(status_code=403, detail="告警联动请求无效")
    body, signature = result
    return Response(body, media_type="application/json",
                    headers={"Cache-Control": "no-store", "X-Alarm-Signature": signature})


@router.get("/health")
def internal_bridge_health(request: Request) -> Dict[str, Any]:
    _require_enabled_and_authorized(request)
    return _runner(request).health()


@router.post("/tasks")
def create_internal_bridge_task(
    request: Request,
    payload: Dict[str, Any],
) -> Dict[str, Any]:
    _require_enabled_and_authorized(request)
    try:
        return _runner(request).create_task(payload)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/alarm-events/window-query")
def create_alarm_event_window_query_task(
    request: Request,
    payload: Dict[str, Any],
) -> Dict[str, Any]:
    _require_enabled_and_authorized(request)
    body = payload if isinstance(payload, dict) else {}
    try:
        return _runner(request).create_task(
            {
                "task_type": "create_alarm_event_window_query_task",
                "get_or_create_name": "get_or_create_alarm_event_window_query_task",
                "create_name": "create_alarm_event_window_query_task",
                "payload": {
                    "buildings": body.get("buildings", []),
                    "query_start": str(body.get("query_start", "") or "").strip(),
                    "query_end": str(body.get("query_end", "") or "").strip(),
                    "duty_date": str(body.get("duty_date", "") or "").strip(),
                    "duty_shift": str(body.get("duty_shift", "") or "").strip().lower(),
                    "requested_by": str(body.get("requested_by", "") or "").strip() or "handover_alarm_window",
                },
                "requested_by": str(body.get("requested_by", "") or "").strip() or "handover_alarm_window",
            }
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=str(exc)) from exc


def _inspection_cache(request: Request):
    _require_enabled_and_authorized(request)
    service = getattr(getattr(request.app.state, "container", None), "shared_bridge_service", None)
    cache = getattr(service, "_source_cache_service", None)
    if cache is None:
        raise HTTPException(status_code=503, detail="巡检接口缓存未初始化")
    return cache


@router.put("/inspection/point-rules")
def put_inspection_point_rules(request: Request, payload: Dict[str, Any]) -> Dict[str, Any]:
    cache = _inspection_cache(request)
    try:
        if set(payload) == {"point_overrides", "revision"}:
            revision = payload["revision"]
            if type(revision) is not int or revision <= 0:
                raise ValueError("巡检测点配置版本必须为正整数")
            return {"ok": True, "point_overrides": cache.set_inspection_point_rules(payload["point_overrides"], revision=revision),
                    "revision": revision}
        return {"ok": True, "point_overrides": cache.set_inspection_point_rules(payload)}
    except InspectionPointRevisionConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.get("/inspection/snapshot")
def get_inspection_snapshot(request: Request, source_date: str, bucket_key: str = "", building: str = "") -> Dict[str, Any]:
    cache = _inspection_cache(request)
    try:
        return cache.read_inspection_snapshot(source_date=source_date, bucket_key=bucket_key, building=building)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.get("/inspection/latest-points")
def get_latest_inspection_points(request: Request, building: str) -> Dict[str, Any]:
    cache = _inspection_cache(request)
    try:
        return cache.read_latest_inspection_points(building=building)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.get("/tasks")
def list_internal_bridge_tasks(
    request: Request,
    status: str = "",
    limit: int = 100,
) -> Dict[str, Any]:
    _require_enabled_and_authorized(request)
    try:
        tasks = _runner(request).list_tasks(status=status, limit=limit)
        return {"ok": True, "tasks": tasks}
    except HTTPException:
        raise
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/tasks/{task_id}")
def get_internal_bridge_task(
    task_id: str,
    request: Request,
) -> Dict[str, Any]:
    _require_enabled_and_authorized(request)
    task = _runner(request).get_task(task_id)
    if not isinstance(task, dict):
        raise HTTPException(status_code=404, detail="内网桥接任务不存在")
    return task


@router.post("/tasks/{task_id}/cancel")
def cancel_internal_bridge_task(
    task_id: str,
    request: Request,
) -> Dict[str, Any]:
    _require_enabled_and_authorized(request)
    cancelled = _runner(request).cancel_task(task_id)
    return {"ok": bool(cancelled), "task_id": str(task_id or "").strip(), "status": "cancelled" if cancelled else "not_found"}


@router.get("/source-index")
async def query_internal_source_index(
    request: Request,
    source_family: str = "",
    bucket_or_date: str = "",
    building: str = "",
    bucket_kind: str = "",
    duty_shift: str = "",
    status: str = "ready",
    limit: int = 50,
) -> Dict[str, Any]:
    _require_enabled_and_authorized(request)

    def query():
        runner = _runner(request)
        entries = runner.list_source_index(
            source_family=source_family,
            bucket_or_date=bucket_or_date,
            building=building,
            bucket_kind=bucket_kind,
            duty_shift=duty_shift,
            status=status,
            limit=limit,
        )
        recovering = runner.source_index_recovery_active(
            source_family=source_family,
            bucket_or_date=bucket_or_date,
            building=building,
            bucket_kind=bucket_kind,
            duty_shift=duty_shift,
        )
        return {"ok": True, "entries": entries, "recovering": recovering}

    return await _run_source_index_query("source-index", query)


@router.get("/alarm-rule-export/files")
def list_internal_alarm_rule_export_files(
    request: Request,
    period: str = "",
    building: str = "",
) -> Dict[str, Any]:
    _require_enabled_and_authorized(request)
    config = _runtime_config(request)
    return {
        "ok": True,
        **list_alarm_rule_export_files(
            config=config,
            period=period or None,
            building=building,
            state_file=_alarm_rule_export_state_file(config),
        ),
    }


@router.get("/alarm-rule-export/files/download")
def download_internal_alarm_rule_export_file(
    request: Request,
    period: str,
    building: str,
    file_name: str,
) -> FileResponse:
    _require_enabled_and_authorized(request)
    config = _runtime_config(request)
    try:
        path, _metadata = resolve_alarm_rule_export_file(
            config=config,
            period=period,
            building=building,
            file_name=file_name,
            state_file=_alarm_rule_export_state_file(config),
        )
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return FileResponse(path=str(path), filename=path.name)


@router.get("/system-screenshots/files")
def list_internal_system_screenshot_files(
    request: Request,
    capture_date: str = "",
    building: str = "",
    target_key: str = "",
) -> Dict[str, Any]:
    _require_enabled_and_authorized(request)
    config = _runtime_config(request)
    return {
        "ok": True,
        **list_system_screenshot_files(
            config=config,
            capture_date=capture_date or None,
            building=building,
            target_key=target_key,
            state_file=_system_screenshot_state_file(config),
        ),
    }


@router.get("/system-screenshots/files/download")
def download_internal_system_screenshot_file(
    request: Request,
    capture_date: str,
    target_key: str,
    building: str = "",
    file_name: str = "",
) -> FileResponse:
    _require_enabled_and_authorized(request)
    config = _runtime_config(request)
    try:
        path, metadata = resolve_system_screenshot_file(
            config=config,
            capture_date=capture_date,
            target_key=target_key,
            building=building,
            file_name=file_name,
            state_file=_system_screenshot_state_file(config),
        )
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return FileResponse(
        path=str(path),
        filename=path.name,
        media_type=str(metadata.get("content_type", "") or "image/png"),
    )


@router.post("/system-screenshots/run")
def run_internal_system_screenshot_capture(
    request: Request,
    payload: Dict[str, Any] | None = None,
) -> Dict[str, Any]:
    _require_enabled_and_authorized(request)
    body = payload if isinstance(payload, dict) else {}
    config = _runtime_config(request)
    container = getattr(request.app.state, "container", None)
    raw_emit_log = getattr(container, "add_system_log", None)
    capture_date = str(body.get("capture_date", "") or "").strip() or None
    site_building = str(body.get("site_building", "") or body.get("building", "") or "").strip() or None
    force = bool(body.get("force", False))
    wait = bool(body.get("wait", False))

    def emit_log(text: str) -> None:
        if not callable(raw_emit_log):
            return
        try:
            raw_emit_log(text, suppress_alert_upload=True)
        except TypeError:
            raw_emit_log(text)

    try:
        return submit_system_screenshot_capture(
            container=container, config=config, capture_date=capture_date,
            site_building=site_building, force=force, wait=wait, emit_log=emit_log,
            request_id=str(body.get("request_id", "") or ""),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/system-screenshots/cancel")
def cancel_internal_system_screenshot_capture(request: Request, payload: Dict[str, Any]) -> Dict[str, Any]:
    _require_enabled_and_authorized(request)
    batch_id = str(payload.get("batch_id", "") or "").strip()
    if not batch_id:
        raise HTTPException(status_code=400, detail="batch_id 不能为空")
    return cancel_system_screenshot_capture(request.app.state.container, batch_id)


@router.post("/source-index/batch")
async def query_internal_source_index_batch(
    request: Request,
    payload: Dict[str, Any],
) -> Dict[str, Any]:
    _require_enabled_and_authorized(request)

    def query():
        queries = payload.get("queries", []) if isinstance(payload, dict) else []
        default_limit = int(payload.get("default_limit", 50) or 50) if isinstance(payload, dict) else 50
        runner = _runner(request)
        results = runner.list_source_index_batch(
            queries if isinstance(queries, list) else [],
            default_limit=default_limit,
        )
        return {"ok": True, "results": results}

    return await _run_source_index_query("source-index/batch", query)


@router.post("/source-cache/refresh-latest")
def refresh_internal_latest_source_cache(
    request: Request,
    payload: Dict[str, Any],
) -> Dict[str, Any]:
    bridge = _require_enabled_and_authorized(request)
    source_family = str(payload.get("source_family", "") or "") if isinstance(payload, dict) else ""
    buildings = payload.get("buildings", []) if isinstance(payload, dict) else []
    target_bucket_key = str(payload.get("target_bucket_key", "") or "") if isinstance(payload, dict) else ""
    force_refresh = payload.get("force_refresh", False)
    try:
        if not isinstance(force_refresh, bool):
            raise ValueError("force_refresh 必须为布尔值")
        inspection_force_authorized = False
        if force_refresh and source_family.strip().lower() in INSPECTION_REPORT_TEMPLATES:
            if not _bridge_private_peer_allowed(request, bridge):
                raise HTTPException(status_code=403, detail="仅允许内网桥接客户端请求巡检强制补采")
            inspection_force_authorized = True
        return _runner(request).refresh_latest_source_cache(
            source_family=source_family,
            buildings=buildings if isinstance(buildings, list) else [],
            target_bucket_key=target_bucket_key,
            **(INSPECTION_FORCE_REFRESH_KWARGS if force_refresh else {}),
            **(INSPECTION_FORCE_AUTHORIZED_KWARGS if inspection_force_authorized else {}),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=str(exc)) from exc
