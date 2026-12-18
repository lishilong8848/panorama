"""内网端按楼采样。专用接口只读内存，不接受查询参数，不触发临时查询。"""
from __future__ import annotations

import hmac
import json
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from app.shared.utils.atomic_file import atomic_write_text
from app.shared.utils.runtime_temp_workspace import resolve_runtime_state_root

from app.modules.alarm_export.repository.alarm_snapshot_repository import (
    AlarmSnapshotConfigurationError,
    AlarmSnapshotRepository,
    enabled_sites,
)
from .alarm_database import (
    database_console_status,
    database_override_path,
    load_database_override,
    save_database_override,
)
from .alarm_device import Device, manual_key

INTERVAL = 10
MAX_AGE = 15
_PULL_PREFIX = b"GET /api/internal-bridge/alarm-snapshots\n"


class AlarmRelayIdentityChanged(PermissionError):
    pass


class AlarmSnapshots:
    def __init__(self, settings_path: Path | None = None):
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._settings_path = settings_path
        self._settings = None
        self._settings_error = False
        self._identity_error = False
        self._runtime_started = False
        self._generation = 0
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

    def _path(self, container) -> Path:
        if self._settings_path is None:
            self._settings_path = resolve_runtime_state_root(
                runtime_config=container.runtime_config,
            ) / "alarm-collection.json"
        return self._settings_path

    def _load_settings(self, container) -> None:
        self._settings_error = False
        try:
            saved = json.loads(self._path(container).read_text(encoding="utf-8"))
            if (not isinstance(saved, dict) or type(saved.get("enabled")) is not bool
                    or type(saved.get("device_pairing", False)) is not bool):
                raise ValueError("无效的告警采集设置")
        except FileNotFoundError:
            saved = {"enabled": os.getenv("LIGHTHOUSE_ALARM_BRIDGE_ENABLED") == "1"}
        except (OSError, ValueError):
            saved = {"enabled": False}
            self._settings_error = True
        self._settings = {"enabled": saved["enabled"], "device_pairing": saved.get("device_pairing", False)}

    def _mode(self) -> str:
        if self._settings["device_pairing"]:
            return "pairing"
        try:
            return "legacy" if manual_key() else "pairing"
        except ValueError:
            return "legacy_invalid"

    def _console_status(self, container) -> dict:
        enabled = self._settings["enabled"]
        sites = self._sites(container)
        now = time.time()
        ready = sorted(scope for scope, (host, snapshot) in self._latest.items()
                       if sites.get(scope) == host and 0 <= now - snapshot["sampled_at"] <= MAX_AGE)
        failed = sorted(scope for scope in sites if self._status.get(scope, {}).get("last_error"))
        if self._settings_error:
            state = "config_error"
        elif not enabled:
            state = "disabled"
        elif not self._runtime_started or not container.runtime_services_armed:
            state = "waiting_runtime"
        elif self._identity_error:
            state = "identity_error"
        elif container.runtime_config.get("internal_bridge_http", {}).get("enabled") is not True:
            state = "bridge_off"
        elif not sites:
            state = "no_sites"
        elif failed and not ready and all(self._status[scope]["last_error"] == "configuration" for scope in failed):
            state = "db_config_error"
        elif failed:
            state = "partial" if ready else "sample_error"
        else:
            state = "ready" if ready else "starting"
        return {
            "enabled": enabled, "state": state, "mode": self._mode(),
            "last_sample_at": max((self._latest[code][1]["sampled_at"] for code in ready), default=None),
            "scopes": ready, "failed_scopes": failed,
        }

    def console_status(self, container) -> dict:
        with self._lock:
            if self._settings is None:
                self._load_settings(container)
            return self._console_status(container)

    def configure(self, container, enabled: bool, *, device_pairing: bool = False) -> dict:
        with self._lock:
            if self._settings is None:
                self._load_settings(container)
            updated = {"enabled": enabled, "device_pairing": device_pairing or self._settings["device_pairing"]}
            pairing_changed = self._settings["device_pairing"] != updated["device_pairing"]
            if updated != self._settings or self._settings_error or not self._path(container).is_file():
                atomic_write_text(self._path(container), json.dumps(updated) + "\n", allow_overwrite_fallback=False)
            self._settings, self._settings_error = updated, False
            if pairing_changed:
                self._clear_samples()
            self._reconcile(container)
            return self._console_status(container)

    def _database_path(self, container) -> Path:
        return database_override_path(self._path(container).parent)

    def database_status(self, container) -> dict:
        with self._lock:
            return database_console_status(container.runtime_config, self._database_path(container))

    def configure_database(self, container, payload: dict) -> dict:
        with self._lock:
            runtime = container.runtime_config
            path = self._database_path(container)
            save_database_override(runtime, path, payload)
            self._invalidate_samples()
            self._wake.set()
            return database_console_status(runtime, path)

    def _invalidate_samples(self) -> None:
        # In-flight database reads must not publish after their configuration changes.
        self._generation += 1
        self._latest.clear()
        self._status.clear()

    def _clear_samples(self) -> None:
        self._invalidate_samples()
        self._key = b""
        self._device = None

    def _reconcile(self, container) -> None:
        if not self._runtime_started or not self._settings["enabled"]:
            self._clear_samples()
            self._wake.set()
            return
        if self._thread and self._thread.is_alive() and self._stop.is_set():
            return  # The exiting worker will reconcile after all of its reads have drained.
        if self._key or self._device:
            return
        self._identity_error = False
        source = os.getenv("LIGHTHOUSE_ALARM_SOURCE", "nantong")
        try:
            if not re.fullmatch(r"[a-z][a-z0-9_-]{0,31}", source):
                raise ValueError("无效的告警来源")
            key = None if self._settings["device_pairing"] else manual_key()
            self._device = None if key else Device("internal")
            self._key = key or b""
        except (OSError, KeyError, ValueError):
            self._identity_error = True
            container.add_system_log("[告警联动] 连接身份或站点配置无效，采集未启动", suppress_alert_upload=True)
            return
        if not self._thread or not self._thread.is_alive():
            self._stop.clear()
            self._thread = threading.Thread(target=self._run, args=(container, source),
                                            daemon=True, name="alarm-snapshots")
            self._thread.start()
        self._wake.set()

    def start(self, container) -> None:
        with self._lock:
            self._runtime_started = True
            if not (self._key or self._device):
                self._load_settings(container)
            self._reconcile(container)

    def stop(self) -> None:
        with self._lock:
            self._runtime_started = False
            self._stop.set()
            self._clear_samples()
            self._wake.set()
            thread = self._thread
        if thread:
            thread.join(timeout=3)

    def _run(self, container, source: str) -> None:
        try:
            self._loop(container, source)
        finally:
            with self._lock:
                if self._stop.is_set() and self._runtime_started:
                    self._thread = None
                    self._reconcile(container)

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
                with self._lock:
                    self._wake.clear()
                    if self._stop.is_set():
                        break
                    collecting = bool(self._key or self._device)
                    generation = self._generation
                if not collecting:
                    self._wake.wait()
                    continue
                start = time.monotonic()
                sites = {}
                try:
                    sites = self._sites(container)
                    with self._lock:
                        if generation != self._generation:
                            continue
                        for scope in self._latest.keys() - sites.keys():
                            del self._latest[scope]
                        if sites:
                            override = load_database_override(self._database_path(container))
                            repo = AlarmSnapshotRepository(container.runtime_config, db_override=override)
                            for scope, host in sites.items():
                                old = pending.get(scope)
                                if old and not old[1].done():
                                    if old[0] == generation:
                                        self._fail_locked(scope, "timeout")
                                    continue
                                pending[scope] = generation, pool.submit(
                                    self._sample, container, repo, source, scope, host, generation,
                                )
                except Exception as exc:
                    with self._lock:
                        if generation != self._generation:
                            continue
                        self._latest.clear()
                        for scope in sites or self._status:
                            self._fail_locked(scope, "configuration")
                    detail = f"（{exc}）" if isinstance(exc, AlarmSnapshotConfigurationError) else ""
                    container.add_system_log(f"[告警联动] 采集配置不可用，本轮跳过{detail}", suppress_alert_upload=True)
                self._wake.wait(INTERVAL - (time.monotonic() - start) % INTERVAL)

    def _sample(self, container, repo, source: str, scope: str, host: str, generation=None) -> None:
        with self._lock:
            if generation is None:
                generation = self._generation
            if self._stop.is_set() or generation != self._generation:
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
                if generation == self._generation and not self._stop.is_set():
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
                if generation != self._generation or self._stop.is_set():
                    return
                self._fail_locked(scope, reason)
            container.add_system_log(f"[告警联动] {scope} 本轮采集不可用，已丢弃快照 ({reason})",
                                     suppress_alert_upload=True)

    def public_identity(self):
        with self._lock:
            if self._device and not self._key and not self._stop.is_set():
                return self._device.public
            return None

    def signed_response(self, container, stamp: str, nonce: str, signature: str, public: str = "", *,
                        clock_sync: bool = False) -> tuple[bytes, str] | None:
        now = int(time.time())
        if (not re.fullmatch(r"[0-9]{10}", stamp)
                or not re.fullmatch(r"[0-9a-f]{32}", nonce) or not re.fullmatch(r"[0-9a-f]{64}", signature)):
            return None
        expired = abs(now - int(stamp)) > MAX_AGE
        if expired and not clock_sync:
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
            if expired:
                # A signed clock hint contains no alarm data and never enrolls a peer.
                self._nonces[nonce] = now + MAX_AGE
                body = json.dumps({"ok": False, "clock_time": now}, separators=(",", ":")).encode("utf-8")
                return body, hmac.digest(key, f"RESPONSE\n{nonce}\n".encode("ascii") + body, "sha256").hex()
            if public:
                try:
                    self._device.pin(public,'relay')
                except PermissionError:
                    if clock_sync:
                        raise AlarmRelayIdentityChanged("外网设备绑定已变化") from None
                    return None
                except (OSError,ValueError):
                    return None
            self._nonces[nonce] = int(stamp) + MAX_AGE
            sites = self._sites(container)
            snapshots = [snap for scope, (host, snap) in self._latest.items()
                         if sites.get(scope) == host and 0 <= now - snap["sampled_at"] <= MAX_AGE]
        payload = {"ok": True, "snapshots": snapshots}
        if clock_sync:
            payload["server_time"] = now
        body = json.dumps(payload, ensure_ascii=False,
                          separators=(",", ":"), allow_nan=False).encode("utf-8")
        mac = hmac.digest(key, f"RESPONSE\n{nonce}\n".encode("ascii") + body, "sha256").hex()
        return body, mac
