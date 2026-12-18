"""HTTP-only 外网端的实时告警转发，不进入任务、文件或报表重试队列。"""
from __future__ import annotations

import hmac
import json
import math
import os
import re
import secrets
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from app.shared.utils.runtime_temp_workspace import resolve_runtime_state_root
from pipeline_utils import get_app_dir

from app.modules.internal_bridge_http.service.alarm_transport import AlarmHttpError, INGEST_PATH, PULL_PATH, MAX_AGE, alarm_request, target
from app.modules.internal_bridge_http.service.alarm_device import Device, fingerprint, manual_key, pairing_mac
from app.modules.internal_bridge_http.service.client import InternalBridgeHttpClient
from app.modules.internal_bridge_http.service.alarm_relay_settings import (
    RelaySettings, RelaySettingsChanged, load_settings, normalize_address, save_settings,
)

INTERVAL = 10
_SCOPES = {"A", "B", "C", "D", "E", "H", "110"}
_ROW_FIELDS = {"id", "time", "point", "content", "level", "is_recover", "table"}


def _epoch_seconds(value) -> bool:
    return type(value) in (float, int) and 0 < value < 10**11


def _valid(snapshot, source: str, now: int, *, source_clock_verified: bool = False) -> bool:
    if not isinstance(snapshot, dict) or set(snapshot) != {"version", "source", "scope", "sampled_at", "rows"}:
        return False
    rows, sampled_at = snapshot["rows"], snapshot["sampled_at"]
    if (type(snapshot["version"]) is not int or snapshot["version"] != 1 or snapshot["source"] != source
            or not isinstance(snapshot["scope"], str) or snapshot["scope"] not in _SCOPES
            or type(sampled_at) is not int or not _epoch_seconds(sampled_at)
            or (not source_clock_verified and not -2 <= now - sampled_at <= MAX_AGE)
            or not isinstance(rows, list) or len(rows) > 10):
        return False
    seen = set()
    previous = math.inf
    for row in rows:
        if not isinstance(row, dict) or set(row) - {"trigger_value", "recover_time"} != _ROW_FIELDS:
            return False
        if (any(not isinstance(row[k], str) or not row[k].strip() for k in ("id", "point", "content", "table"))
                or not isinstance(row.get("trigger_value", ""), str)
                or not re.fullmatch(r"event_[0-9]{4}_(?:0[1-9]|1[0-2])", row["table"])
                or type(row["level"]) is not int or type(row["is_recover"]) is not int
                or row["is_recover"] not in (0, 1) or not _epoch_seconds(row["time"])
                or ("recover_time" in row and not _epoch_seconds(row["recover_time"]))
                or row["time"] > previous):
            return False
        identity = row["table"], row["id"]
        if identity in seen:
            return False
        previous = row["time"]
        seen.add(identity)
    return True


def send_snapshot(url: str, key: bytes, snapshot: dict, *, verify_receipt=False) -> bool:
    body = json.dumps(snapshot, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    stamp, nonce = str(int(time.time())), secrets.token_hex(16)
    if not -2 <= int(stamp) - snapshot["sampled_at"] <= MAX_AGE:
        return False
    message = f"{stamp}\n{nonce}\n".encode("ascii") + body
    raw, signature = alarm_request(url, INGEST_PATH, {
        "Content-Type": "application/json; charset=utf-8",
        "X-Alarm-Time": stamp,
        "X-Alarm-Nonce": nonce,
        "X-Alarm-Signature": hmac.digest(key, message, "sha256").hex(),
    }, body, sampled_at=snapshot["sampled_at"])
    if verify_receipt:
        expected = hmac.digest(key, f"INGEST\n{nonce}\n".encode('ascii')+raw, "sha256").hex()
        if not hmac.compare_digest(signature,expected):
            return False
    receipt = json.loads(raw)
    return isinstance(receipt, dict) and receipt.get("ok") is True and "data" in receipt


def _failure(exc):
    if isinstance(exc, AlarmHttpError):
        return exc.reason or {401: "denied", 403: "denied", 404: "not_found", 503: "unavailable"}.get(exc.status, "http_error")
    if isinstance(exc, PermissionError):
        return "identity_changed"
    if isinstance(exc, TimeoutError):
        return "timeout"
    return "unreachable" if isinstance(exc, OSError) else "unverified"


class PairedRelay:
    """Pin each host independently. Do not read alarm data until the administrator has paired."""
    def __init__(self, device, url):
        self.device = device
        self.host = url.removesuffix(INGEST_PATH)
        self._servers = {}
        self.wait_reason = 'pairing_pending'

    def _channel(self, host, link):
        path = PULL_PATH+'/peer' if link=='pull' else '/api/alarm-auto/peer'
        cached = self._servers.get(link)
        if not cached or cached[0]!=host:
            raw, _ = alarm_request(host+path,path,{'X-Alarm-Time':str(int(time.time()))})
            public = raw.decode('ascii') if link=='pull' else json.loads(raw)['data']['public']
            key = self.device.derive(public,link,client=True)
            self._servers[link] = host,public,key
        return self._servers[link][1:]

    def read(self, client=None, *, resolve_client=None):
        key = self.probe()
        if key is None:
            return None
        if resolve_client is not None:
            client = resolve_client()
        if client is None:
            self.wait_reason = "internal_unavailable"
            return None
        return self.pull(client), key

    def pull(self, client):
        try:
            source, pull = self._channel(client.base_url, 'pull')
            rows = client.alarm_snapshots(pull, self.device.public)
            self.device.pin(source, 'internal')
            return rows
        except Exception:
            # 内网重连仅重新发现内网设备，保留灯塔的独立握手和两端身份约束。
            self._servers.pop("pull", None)
            raise

    def probe(self):
        try:
            return self._probe()
        except Exception:
            self._servers.pop("push",None)
            raise

    def _probe(self):
        public,key = self._channel(self.host,'push')
        path = '/api/alarm-auto/peer'
        stamp,nonce = str(int(time.time())),secrets.token_hex(16)
        raw,sig = alarm_request(self.host+path,path,{
            'X-Alarm-Time':stamp, 'X-Alarm-Nonce':nonce, 'X-Alarm-Device':self.device.public,
            'X-Alarm-Flow':'1',
            'X-Alarm-Proof':pairing_mac(key,nonce,stamp,'request'),
        })
        status = json.loads(raw)['data']
        ready = status['ready'] is True
        paused = status.get('paused') is True and not ready
        proof = 'ready' if ready else 'paused' if paused else 'pending'
        if not hmac.compare_digest(sig,pairing_mac(key,nonce,stamp,proof)):
            raise ValueError('灯塔身份未核实')
        if ready or paused:
            self.device.pin(public,'lighthouse')
        self.wait_reason = 'paired' if ready else 'paused' if paused else 'pairing_pending'
        return key if ready else None


class AlarmRelay:
    def __init__(self, settings_path: Path | None = None):
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._lock = threading.RLock()
        self._thread = None
        self._paired = None
        self._seen = {}
        self._seen_source = {}
        self._status = {}
        self._settings_path = settings_path
        self._settings = None
        self._invalid_settings = False
        self._device = None
        self._pair_until = 0.0
        self._last_probe = float("-inf")
        self._pair_state = "not_requested"
        self._last_checked = None
        self._last_verified = None
        self._internal_state = "waiting"
        self._restart_requested = False

    def _path(self, container):
        if self._settings_path is None:
            self._settings_path = resolve_runtime_state_root(
                runtime_config=container.runtime_config, app_dir=get_app_dir()
            ) / "alarm-relay-settings.json"
        return self._settings_path

    def _load(self, container):
        if self._settings is None:
            try:
                self._settings = load_settings(self._path(container))
                self._invalid_settings = False
            except (OSError, TypeError, ValueError):
                self._invalid_settings = True
                self._settings = RelaySettings()
        return self._settings

    def _own_device(self):
        if self._device is None:
            self._device = Device("relay")
        return self._device

    def console_status(self, container):
        with self._lock:
            settings = self._load(container)
            mode, state, code = "pairing", self._pair_state, ""
            try:
                if manual_key():
                    mode, state = "legacy", "legacy"
                else:
                    code = fingerprint(self._own_device().public)
            except (KeyError, OSError, ValueError):
                state = "invalid_config"
            if self._invalid_settings:
                state = "invalid_config"
            return dict(
                address=settings.address, enabled=settings.enabled, revision=settings.revision,
                fingerprint=code, mode=mode, pair_state=state, last_checked_at=self._last_checked,
                last_verified_at=self._last_verified,
                internal_state=self._internal_state if settings.enabled else "off",
                last_forwarded_at=max((item["last_success_at"] or 0 for item in self._status.values()), default=0) or None,
                failed_scopes=sorted(scope for scope,item in self._status.items() if item["last_error"] in {"timeout", "ingest_failed", "invalid_receipt"}),
            )

    def _current_revision(self, container, revision):
        settings = self._load(container)
        if revision != settings.revision:
            raise RelaySettingsChanged("告警联动配置已更新，请刷新后再操作。")
        return settings

    def configure(self, container, address, enabled, revision):
        address = normalize_address(address)
        if enabled and not address:
            raise ValueError("请填写灯塔局域网地址。")
        with self._lock:
            before = self._current_revision(container, revision)
            new = RelaySettings(address, enabled, before.revision + 1)
            save_settings(self._path(container), new)
            self._settings = new
            self._invalid_settings = False
            self._pair_until = 0.0
            self._internal_state = "waiting"
            if address != before.address:
                self._last_verified = None
                self._paired = None
                self._seen.clear()
                self._seen_source.clear()
                self._status.clear()
                self._last_checked = None
                self._pair_state = "not_requested"
            if enabled:
                self._ensure_worker(container)
            self._wake.set()
            return self.console_status(container)

    def request_pair(self, container, revision):
        with self._lock:
            settings = self._current_revision(container, revision)
            if not settings.address:
                raise ValueError("请先保存灯塔局域网地址。")
            if manual_key():
                raise ValueError("当前沿用旧连接配置，无需发起设备配对。")
            if not self._armed(container):
                raise ValueError("外网端运行服务尚未启动，请稍后重试。")
            try:
                self._own_device()
            except (KeyError, OSError, ValueError):
                raise ValueError("外网端运行账号的设备身份暂不可用。") from None
            self._pair_until = time.monotonic() + 120
            self._pair_state = "connecting"
            self._internal_state = "waiting"
            self._ensure_worker(container)
            self._wake.set()
            return self.console_status(container)

    def local_status(self) -> dict:
        """仅保存本进程已识别楼栋的回执时间和固定错误类型。"""
        with self._lock:
            return {scope: state.copy() for scope, state in self._status.items()}

    def _record(self, scope: str, error: str) -> None:
        with self._lock:
            state = self._status.setdefault(scope, {"last_success_at": None})
            state["last_error"] = error
            if not error:
                state["last_success_at"] = int(time.time())

    def start(self, container) -> None:
        with self._lock:
            if self._thread and self._thread.is_alive() and not self._stop.is_set():
                return
            if self._settings is not None and self._settings.revision == 0:
                self._settings = None
            settings = self._load(container)
            if settings.enabled:
                self._ensure_worker(container)
            elif self._invalid_settings:
                container.add_system_log("[告警联动] 配置无效，请在部署与桥接中核对灯塔地址。",
                                         suppress_alert_upload=True)

    def _ensure_worker(self, container):
        if self._thread and self._thread.is_alive():
            if self._stop.is_set():
                self._restart_requested = True
            return
        try:
            key = manual_key()
            source = os.getenv("LIGHTHOUSE_ALARM_SOURCE","nantong")
            if not re.fullmatch(r"[a-z][a-z0-9_-]{0,31}",source):
                raise ValueError
            if key is None:
                self._own_device()
        except (KeyError, OSError, ValueError):
            self._pair_state = "invalid_config"
            return
        self._stop.clear()
        self._restart_requested = False
        self._thread = threading.Thread(target=self._worker_main,args=(container,source,key),
                                        daemon=True,name="alarm-relay")
        self._thread.start()

    def _worker_main(self, container, source, key):
        try:
            self._loop(container,source,key)
        finally:
            with self._lock:
                if self._restart_requested:
                    self._thread = None
                    self._ensure_worker(container)

    def stop(self) -> None:
        with self._lock:
            self._stop.set()
            self._wake.set()
            self._pair_until = 0.0
            self._restart_requested = False
            thread = self._thread
        if thread:
            thread.join(timeout=4)

    @staticmethod
    def _armed(container) -> bool:
        return (container.runtime_services_armed
                and container.runtime_config.get("deployment", {}).get("role_mode") == "external")

    @staticmethod
    def _enabled(container) -> bool:
        return (AlarmRelay._armed(container)
                and container.runtime_config.get("internal_bridge_http", {}).get("enabled") is True)

    @staticmethod
    def _internal_client(container):
        if AlarmRelay._enabled(container):
            return InternalBridgeHttpClient.from_runtime_config(container.runtime_config)
        return None

    def _still_enabled(self, container, revision):
        with self._lock:
            return (not self._stop.is_set() and self._settings.revision == revision
                    and self._settings.enabled and self._enabled(container))

    def _loop(self, container, source, key):
        pending = {}
        last_issue = ""
        with ThreadPoolExecutor(max_workers=7, thread_name_prefix="alarm-ingest") as pool:
            while not self._stop.is_set():
                with self._lock:
                    self._wake.clear()
                    if self._stop.is_set():
                        break
                    settings = self._settings
                    requested = self._pair_until > time.monotonic()
                    active = (settings.enabled or requested) and settings.address and self._armed(container)
                    paired = None
                    if active and key is None:
                        if self._paired is None:
                            self._paired = PairedRelay(self._device,settings.ingest_url)
                        paired = self._paired
                    delay = 1.1 - (time.monotonic() - self._last_probe)
                    if active and delay <= 0:
                        self._last_probe = time.monotonic()
                if not active:
                    self._wake.wait(INTERVAL)
                    continue
                if delay > 0:
                    self._wake.wait(delay)
                    continue
                # 灯塔验签、内网取数和各楼推送回执独立判断。内网故障不能撤销已核验的配对。
                signing_key, state = key, "legacy"
                if paired:
                    try:
                        signing_key = paired.probe()
                        state = "pending" if paired.wait_reason == "pairing_pending" else paired.wait_reason
                    except Exception as exc:
                        state = _failure(exc)
                with self._lock:
                    if settings.revision != self._settings.revision or self._stop.is_set():
                        continue
                    self._pair_state = state
                    self._last_checked = int(time.time())
                    if state in ("paired", "paused"):
                        self._last_verified = self._last_checked
                        self._pair_until = 0.0
                    if signing_key is None:
                        self._internal_state = "waiting"

                snapshots, internal = None, "waiting"
                source_clock_verified = False
                if settings.enabled and signing_key is not None:
                    try:
                        client = self._internal_client(container) if self._still_enabled(container,settings.revision) else None
                        if client is None:
                            internal = "bridge_missing"
                        else:
                            snapshots = paired.pull(client) if paired else client.alarm_snapshots(signing_key)
                            source_clock_verified = getattr(client, "alarm_source_clock_verified", False) is True
                            internal = "ready" if snapshots else "empty"
                    except Exception as exc:
                        internal = _failure(exc)
                with self._lock:
                    if settings.revision != self._settings.revision or self._stop.is_set():
                        continue
                    self._internal_state = internal
                    issue = "" if state in ("paired", "legacy") else state
                    if internal not in ("waiting", "ready", "empty"):
                        issue = "internal_" + internal
                    if snapshots is not None and self._still_enabled(container,settings.revision):
                        self._forward(container,source,settings.ingest_url,signing_key,snapshots,pool,pending,
                                      revision=settings.revision,verify_receipt=bool(paired),
                                      source_clock_verified=source_clock_verified)
                    if issue != last_issue:
                        if issue:
                            messages = {
                                "pending":"等待灯塔管理员确认设备，暂不拉取快照",
                                "paused":"灯塔已暂停告警接收，暂不拉取或转发快照",
                                "internal_bridge_missing":"请开启内网 HTTP 桥并配置内网端地址",
                                "internal_denied":"内网端拒绝取数，请核对设备身份和时钟",
                                "internal_clock_sync_failed":"内网端签名时间协商失败，下一轮重新取数",
                                "internal_relay_identity_changed":"内网端绑定的外网设备发生变化，请核对原设备",
                                "internal_collector_unready":"内网告警采集未就绪或沿用旧连接配置",
                                "internal_relay_ip_missing":"请在内网端指定唯一可信的外网端 IP",
                                "internal_ip_denied":"外网端 IP 未获内网 HTTP 桥授权",
                                "internal_bridge_off":"内网端 HTTP 桥未开启",
                                "internal_identity_changed":"内网端设备身份已变化，请管理员核对",
                                "identity_changed":"灯塔设备身份已变化，请管理员核对",
                            }
                            detail = messages.get(issue, "内网告警读取失败" if issue.startswith("internal_") else "灯塔连接核验失败")
                            container.add_system_log(f"[告警联动] {detail} ({issue})", suppress_alert_upload=True)
                            for scope in self.local_status():
                                self._record(scope, {"pending":"pairing_pending","paused":"paused"}.get(issue,"pull_failed"))
                        last_issue = issue
                self._wake.wait(INTERVAL)

    def _forward(self, container, source, url, key, snapshots, pool, pending, *, revision=None, verify_receipt=False,
                 source_clock_verified=False):
        counts = Counter(s["scope"] for s in snapshots if isinstance(s, dict) and isinstance(s.get("scope"), str))
        for scope in self.local_status().keys() - counts.keys():
            self._record(scope, "snapshot_missing")
        for snapshot in snapshots:
            scope = snapshot.get("scope") if isinstance(snapshot, dict) else None
            if not isinstance(scope, str) or scope not in _SCOPES:
                continue
            now = int(time.time())
            stamp = snapshot.get("sampled_at")
            if not _valid(snapshot, source, now, source_clock_verified=source_clock_verified) or counts[scope] != 1:
                stale = not source_clock_verified and type(stamp) is int and not -2 <= now - stamp <= MAX_AGE
                self._record(scope, "stale_snapshot" if stale else "invalid_snapshot")
                continue
            if source_clock_verified:
                # The collector checks freshness using its own clock. Only the delivery envelope uses relay time.
                if self._seen_source.get(scope) == snapshot:
                    continue
                self._seen_source[scope] = snapshot
                snapshot = dict(snapshot, sampled_at=now)
            elif stamp <= self._seen.get(scope, 0):
                if stamp < self._seen[scope]:
                    self._record(scope, "out_of_order")
                continue
            # 即使超时或回执丢失也不重发。每楼最多一个在途请求，下一轮重新拉最新。
            self._seen[scope] = snapshot["sampled_at"]
            if scope in pending and not pending[scope].done():
                continue
            pending[scope] = pool.submit(self._deliver,container,url,key,snapshot,revision=revision,verify_receipt=verify_receipt)

    def _deliver(self, container, url, key, snapshot, *, revision=None, verify_receipt=False):
        if revision is not None:
            if not self._still_enabled(container,revision):
                return
        elif self._stop.is_set() or not self._enabled(container):
            return
        try:
            ok = send_snapshot(url,key,snapshot,verify_receipt=True) if verify_receipt else send_snapshot(url,key,snapshot)
            error = "" if ok else "invalid_receipt"
        except TimeoutError:
            error = "timeout"
        except Exception:
            error = "ingest_failed"
        with self._lock:
            if revision is not None and self._settings.revision != revision:
                return
            self._record(snapshot["scope"], error)
        if error:
            container.add_system_log(f"[告警联动] {snapshot['scope']} 本轮未收到有效回执，不重试 ({error})",
                                     suppress_alert_upload=True)
