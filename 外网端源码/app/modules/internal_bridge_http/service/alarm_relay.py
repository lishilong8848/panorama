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

from app.modules.internal_bridge_http.service.alarm_transport import INGEST_PATH, PULL_PATH, MAX_AGE, alarm_request, target
from app.modules.internal_bridge_http.service.alarm_device import Device, fingerprint, manual_key, pairing_mac
from app.modules.internal_bridge_http.service.client import InternalBridgeHttpClient

INTERVAL = 10
_SCOPES = {"A", "B", "C", "D", "E", "H", "110"}
_ROW_FIELDS = {"id", "time", "point", "content", "level", "is_recover", "table"}


def _epoch_seconds(value) -> bool:
    return type(value) in (float, int) and 0 < value < 10**11


def _valid(snapshot, source: str, now: int) -> bool:
    if not isinstance(snapshot, dict) or set(snapshot) != {"version", "source", "scope", "sampled_at", "rows"}:
        return False
    rows, sampled_at = snapshot["rows"], snapshot["sampled_at"]
    if (type(snapshot["version"]) is not int or snapshot["version"] != 1 or snapshot["source"] != source
            or not isinstance(snapshot["scope"], str) or snapshot["scope"] not in _SCOPES
            or type(sampled_at) is not int or not -2 <= now - sampled_at <= MAX_AGE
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


class PairedRelay:
    """Pin each host independently. Do not read alarm data until the administrator has paired."""
    def __init__(self, device, url):
        self.device = device
        self.host = url.removesuffix(INGEST_PATH)
        self._servers = {}

    def _channel(self, host, link):
        path = PULL_PATH+'/peer' if link=='pull' else '/api/alarm-auto/peer'
        cached = self._servers.get(link)
        if not cached or cached[0]!=host:
            raw, _ = alarm_request(host+path,path,{'X-Alarm-Time':str(int(time.time()))})
            public = raw.decode('ascii') if link=='pull' else json.loads(raw)['data']['public']
            key = self.device.derive(public,link,client=True)
            self._servers[link] = host,public,key
        return self._servers[link][1:]

    def read(self, client):
        try:
            return self._read(client)
        except Exception:
            # Rediscover after a broken handshake. The persisted device bindings still apply.
            self._servers.clear()
            raise

    def _read(self, client):
        public,key = self._channel(self.host,'push')
        path = '/api/alarm-auto/peer'
        stamp,nonce = str(int(time.time())),secrets.token_hex(16)
        raw,sig = alarm_request(self.host+path,path,{
            'X-Alarm-Time':stamp, 'X-Alarm-Nonce':nonce, 'X-Alarm-Device':self.device.public,
            'X-Alarm-Proof':pairing_mac(key,nonce,stamp,'request'),
        })
        ready = json.loads(raw)['data']['ready'] is True
        if not hmac.compare_digest(sig,pairing_mac(key,nonce,stamp,'ready' if ready else 'pending')):
            raise ValueError('灯塔身份未核实')
        if not ready:
            return None
        self.device.pin(public,'lighthouse')
        source,pull = self._channel(client.base_url,'pull')
        # Only the configured address is contacted. Retain the first authenticated peer across restarts.
        rows = client.alarm_snapshots(pull,self.device.public)
        self.device.pin(source,'internal')
        return rows,key


class AlarmRelay:
    def __init__(self):
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._thread = None
        self._paired = None
        self._seen = {}
        self._status = {}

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
        if os.getenv("LIGHTHOUSE_ALARM_BRIDGE_ENABLED") != "1":
            return
        key = None
        source = os.getenv("LIGHTHOUSE_ALARM_SOURCE", "nantong")
        url = os.getenv("LIGHTHOUSE_ALARM_INGEST_URL", "")
        try:
            target(url, INGEST_PATH)
            key = manual_key()
            if not re.fullmatch(r"[a-z][a-z0-9_-]{0,31}", source):
                raise ValueError
            paired = None if key else PairedRelay(Device('relay'),url)
        except (ValueError,OSError,KeyError):
            container.add_system_log("[告警联动] 连接身份、站点或地址配置无效，转发未启动", suppress_alert_upload=True)
            return
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            self._stop.clear()
            self._paired = paired
            if self._paired:
                code = fingerprint(self._paired.device.public)
                container.add_system_log(f"[告警联动] 外网端设备识别码 {code}，首次连接请在灯塔核对确认", suppress_alert_upload=True)
            self._thread = threading.Thread(target=self._loop, args=(container, source, url, key),
                                            daemon=True, name="alarm-relay")
            self._thread.start()

    def stop(self) -> None:
        with self._lock:
            self._stop.set()
            thread = self._thread
        if thread:
            thread.join(timeout=4)

    @staticmethod
    def _enabled(container) -> bool:
        runtime = container.runtime_config
        return (container.runtime_services_armed and runtime.get("deployment", {}).get("role_mode") == "external"
                and runtime.get("internal_bridge_http", {}).get("enabled") is True)

    def _loop(self, container, source, url, key):
        pending = {}
        last_issue = ""
        with ThreadPoolExecutor(max_workers=7, thread_name_prefix="alarm-ingest") as pool:
            while not self._stop.is_set():
                start = time.monotonic()
                try:
                    if self._enabled(container):
                        client = InternalBridgeHttpClient.from_runtime_config(container.runtime_config)
                        if client is None:
                            raise ValueError("内网端地址未配置")
                        result = (client.alarm_snapshots(key), key) if key else self._paired.read(client)
                        if result is not None:
                            snapshots, signing_key = result
                            self._forward(container, source, url, signing_key, snapshots, pool, pending)
                            last_issue = ""
                        elif last_issue != "pending":
                            last_issue = "pending"
                            for scope in self.local_status():
                                self._record(scope, "pairing_pending")
                            container.add_system_log("[告警联动] 等待灯塔管理员确认设备，暂不拉取快照", suppress_alert_upload=True)
                except Exception:
                    for scope in self.local_status():
                        self._record(scope, "pull_failed")
                    if last_issue != "failed":
                        last_issue = "failed"
                        container.add_system_log("[告警联动] 设备核对或采集失败，请检查配对状态和内网地址，下一轮自动重试", suppress_alert_upload=True)
                self._stop.wait(INTERVAL - (time.monotonic() - start) % INTERVAL)

    def _forward(self, container, source, url, key, snapshots, pool, pending):
        counts = Counter(s["scope"] for s in snapshots if isinstance(s, dict) and isinstance(s.get("scope"), str))
        for scope in self.local_status().keys() - counts.keys():
            self._record(scope, "snapshot_missing")
        for snapshot in snapshots:
            scope = snapshot.get("scope") if isinstance(snapshot, dict) else None
            if not isinstance(scope, str) or scope not in _SCOPES:
                continue
            now = int(time.time())
            stamp = snapshot.get("sampled_at")
            if not _valid(snapshot, source, now) or counts[scope] != 1:
                stale = type(stamp) is int and not -2 <= now - stamp <= MAX_AGE
                self._record(scope, "stale_snapshot" if stale else "invalid_snapshot")
                continue
            if stamp <= self._seen.get(scope, 0):
                if stamp < self._seen[scope]:
                    self._record(scope, "out_of_order")
                continue
            # 即使超时或回执丢失也不重发。每楼最多一个在途请求，下一轮重新拉最新。
            self._seen[scope] = snapshot["sampled_at"]
            if scope in pending and not pending[scope].done():
                continue
            pending[scope] = pool.submit(self._deliver, container, url, key, snapshot)

    def _deliver(self, container, url, key, snapshot):
        if self._stop.is_set() or not self._enabled(container):
            return
        try:
            ok = send_snapshot(url,key,snapshot,verify_receipt=True) if self._paired else send_snapshot(url,key,snapshot)
            error = "" if ok else "invalid_receipt"
        except TimeoutError:
            error = "timeout"
        except Exception:
            error = "ingest_failed"
        self._record(snapshot["scope"], error)
        if error:
            container.add_system_log(f"[告警联动] {snapshot['scope']} 本轮未收到有效回执，不重试 ({error})",
                                     suppress_alert_upload=True)
