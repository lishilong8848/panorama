"""内网端按楼采样。专用接口只读内存，不接受查询参数，不触发临时查询。"""
from __future__ import annotations

import hmac
import json
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from app.modules.alarm_export.repository.alarm_snapshot_repository import AlarmSnapshotRepository, enabled_sites
from .alarm_device import Device, manual_key

INTERVAL = 10
MAX_AGE = 15
_PULL_PREFIX = b"GET /api/internal-bridge/alarm-snapshots\n"


class AlarmSnapshots:
    def __init__(self):
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = None
        self._latest = {}
        self._nonces = {}
        self._status = {}
        self._key = b""
        self._device = None

    def local_status(self) -> dict:
        """仅进程内查看，不进入桥接响应。"""
        with self._lock:
            return {scope: state.copy() for scope, state in self._status.items()}

    def _fail_locked(self, scope: str, reason: str) -> None:
        self._latest.pop(scope, None)
        self._status.setdefault(scope, {"last_success_at": None})["last_error"] = reason

    def start(self, container) -> None:
        if os.getenv("LIGHTHOUSE_ALARM_BRIDGE_ENABLED") != "1":
            return
        source = os.getenv("LIGHTHOUSE_ALARM_SOURCE", "nantong")
        try:
            if not re.fullmatch(r"[a-z][a-z0-9_-]{0,31}", source):
                raise ValueError
            key = manual_key()
            device = None if key else Device('internal')
        except (OSError,KeyError,ValueError):
            container.add_system_log("[告警联动] 连接身份或站点配置无效，采集未启动", suppress_alert_upload=True)
            return
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            self._key = key or b""
            self._device = device
            self._stop.clear()
            self._thread = threading.Thread(target=self._loop, args=(container, source),
                                            daemon=True, name="alarm-snapshots")
            self._thread.start()

    def stop(self) -> None:
        with self._lock:
            self._stop.set()
            self._latest.clear()
            self._key = b""
            self._device = None
            thread = self._thread
        if thread:
            thread.join(timeout=3)

    @staticmethod
    def _sites(container) -> dict:
        runtime = container.runtime_config
        if (not container.runtime_services_armed or runtime.get("deployment", {}).get("role_mode") != "internal"
                or runtime.get("internal_bridge_http", {}).get("enabled") is not True):
            return {}
        return enabled_sites(runtime)

    def _loop(self, container, source: str) -> None:
        pending = {}
        with ThreadPoolExecutor(max_workers=7, thread_name_prefix="alarm-db") as pool:
            while not self._stop.is_set():
                start = time.monotonic()
                sites = {}
                try:
                    sites = self._sites(container)
                    with self._lock:
                        for scope in self._latest.keys() - sites.keys():
                            del self._latest[scope]
                    if sites:
                        repo = AlarmSnapshotRepository(container.runtime_config)
                        for scope, host in sites.items():
                            if scope in pending and not pending[scope].done():
                                with self._lock:
                                    if not pending[scope].done():
                                        self._fail_locked(scope, "timeout")
                                continue
                            pending[scope] = pool.submit(self._sample, container, repo, source, scope, host)
                except Exception:
                    with self._lock:
                        self._latest.clear()
                        for scope in sites or self._status:
                            self._fail_locked(scope, "configuration")
                    container.add_system_log("[告警联动] 采集配置不可用，本轮跳过", suppress_alert_upload=True)
                # 与交接窗口、报表调度分离，错过的轮次不补跑。
                self._stop.wait(INTERVAL - (time.monotonic() - start) % INTERVAL)

    def _sample(self, container, repo, source: str, scope: str, host: str) -> None:
        if self._stop.is_set():
            return
        sampled_at = int(time.time())
        try:
            rows = repo.latest(host, sampled_at)
            if not isinstance(rows, list):
                raise ValueError("无有效采集结果")
            snapshot = {"version": 1, "source": source, "scope": scope, "sampled_at": sampled_at, "rows": rows}
            if not 0 <= time.time() - sampled_at < INTERVAL:
                raise TimeoutError("采集超时")
            with self._lock:
                if not self._stop.is_set():
                    self._latest[scope] = host, snapshot
                    self._status[scope] = {"last_success_at": int(time.time()), "last_error": ""}
        except Exception as exc:
            if isinstance(exc, TimeoutError):
                reason = "timeout"
            elif isinstance(exc, (ValueError, KeyError, TypeError, OverflowError)):
                reason = "invalid_data"
            else:
                reason = "db_error"
            with self._lock:
                self._fail_locked(scope, reason)
            container.add_system_log(f"[告警联动] {scope} 本轮采集不可用，已丢弃快照 ({reason})",
                                     suppress_alert_upload=True)

    def public_identity(self):
        with self._lock:
            if self._device and not self._key and not self._stop.is_set():
                return self._device.public
            return None

    def signed_response(self, container, stamp: str, nonce: str, signature: str, public: str = "") -> tuple[bytes, str] | None:
        now = int(time.time())
        if (not re.fullmatch(r"[0-9]{10}", stamp) or abs(now - int(stamp)) > MAX_AGE
                or not re.fullmatch(r"[0-9a-f]{32}", nonce) or not re.fullmatch(r"[0-9a-f]{64}", signature)):
            return None
        with self._lock:
            key = self._key
            if public:
                if not self._device or key:
                    return None
                try:
                    key = self._device.derive(public,'pull')
                except ValueError:
                    return None
            if not key or self._stop.is_set():
                return None
            expected = hmac.digest(key, _PULL_PREFIX + f"{stamp}\n{nonce}".encode("ascii"), "sha256").hex()
            if not hmac.compare_digest(expected, signature):
                return None
            self._nonces = {n: expiry for n, expiry in self._nonces.items() if expiry >= now}
            if nonce in self._nonces or len(self._nonces) >= 256:
                return None
            if public:
                try:
                    self._device.pin(public,'relay')
                except (OSError,ValueError):
                    return None
            self._nonces[nonce] = int(stamp) + MAX_AGE
            sites = self._sites(container)
            snapshots = [snap for scope, (host, snap) in self._latest.items()
                         if sites.get(scope) == host and 0 <= now - snap["sampled_at"] <= MAX_AGE]
        body = json.dumps({"ok": True, "snapshots": snapshots}, ensure_ascii=False,
                          separators=(",", ":"), allow_nan=False).encode("utf-8")
        mac = hmac.digest(key, f"RESPONSE\n{nonce}\n".encode("ascii") + body, "sha256").hex()
        return body, mac
