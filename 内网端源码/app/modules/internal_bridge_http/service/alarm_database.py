"""Private local settings for the live alarm collector."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

from app.modules.alarm_export.repository.alarm_snapshot_repository import (
    AlarmSnapshotConfigurationError,
    enabled_sites,
    snapshot_export_config,
)
from app.shared.utils.atomic_file import atomic_write_bytes
from .alarm_device import _protect


def database_override_path(runtime_root: Path) -> Path:
    # Keep the credential outside the copyable program directory and isolate each installation.
    private_root = Path(os.environ.get("LOCALAPPDATA") or Path.home() / "AppData" / "Local")
    install_id = hashlib.sha256(os.path.normcase(str(runtime_root.resolve())).encode("utf-8")).hexdigest()
    return private_root / "NantongOperations" / "alarm-database" / f"{install_id}.bin"


def _local_protection(data: bytes, *, reading: bool = False) -> bytes:
    if os.name != "nt":
        raise ValueError("需要 Windows 本机凭据保护")
    return _protect(data, reading=reading)


def _connection_fields(data: dict) -> dict:
    user = data.get("user")
    password = data.get("password")
    database = data.get("database")
    port = data.get("port")
    charset = data.get("charset")
    if not isinstance(user, str) or not user.strip() or len(user) > 128 or "\0" in user:
        raise AlarmSnapshotConfigurationError("请填写有效的数据库账号。")
    if not isinstance(password, str) or not password.strip() or len(password) > 512 or "\0" in password:
        raise AlarmSnapshotConfigurationError("请填写有效的数据库密码。")
    if not isinstance(database, str) or not database.strip() or len(database) > 64 or "\0" in database:
        raise AlarmSnapshotConfigurationError("请填写有效的数据库名称。")
    if type(port) is not int or not 1 <= port <= 65535:
        raise AlarmSnapshotConfigurationError("数据库端口应为 1 到 65535。")
    try:
        from pymysql.charset import charset_by_name
    except ImportError:
        raise AlarmSnapshotConfigurationError("告警采集缺少 PyMySQL，请先准备内网端运行时。") from None
    if not isinstance(charset, str) or len(charset) > 32 or charset_by_name(charset.strip()) is None:
        raise AlarmSnapshotConfigurationError("请选择有效的 MySQL 字符集。")
    return {"user": user.strip(), "password": password, "database": database.strip(),
            "port": port, "charset": charset.strip().lower()}


def load_database_override(path: Path) -> dict | None:
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return None
    except OSError:
        raise AlarmSnapshotConfigurationError("无法读取本机告警数据库配置") from None
    try:
        data = json.loads(_local_protection(raw, reading=True))
        if not isinstance(data, dict):
            raise ValueError("invalid local configuration")
        return _connection_fields(data)
    except (OSError, ValueError):
        raise AlarmSnapshotConfigurationError("本机告警数据库配置无法解密或读取，请重新保存账号和密码") from None


def database_console_status(runtime: dict, path: Path) -> dict:
    legacy = snapshot_export_config(runtime)["db"]
    try:
        private = load_database_override(path)
    except AlarmSnapshotConfigurationError:
        profile = {**legacy, "password": ""}
        source = "unreadable"
    else:
        profile = private or legacy
        source = "local" if private else (
            "existing" if all(isinstance(profile.get(k), str) and profile[k].strip()
                              for k in ("user", "password", "database")) else "unconfigured"
        )
    port = profile.get("port", 3306)
    try:
        port = int(port)
    except (TypeError, ValueError):
        port = 3306
    return {
        "user": str(profile.get("user") or ""),
        "database": str(profile.get("database") or ""),
        "port": port if 1 <= port <= 65535 else 3306,
        "charset": str(profile.get("charset") or "utf8mb4"),
        "password_saved": isinstance(profile.get("password"), str) and bool(profile["password"].strip()),
        "scopes": sorted(enabled_sites(runtime)),
        "source": source,
    }


def save_database_override(runtime: dict, path: Path, payload: dict) -> None:
    if not isinstance(payload, dict) or set(payload) - {"user", "database", "port", "charset", "password"}:
        raise AlarmSnapshotConfigurationError("告警数据库配置格式有误。")
    data = dict(payload)
    if data.get("password", "") == "":
        current = load_database_override(path) or snapshot_export_config(runtime)["db"]
        data["password"] = current.get("password", "")
    profile = _connection_fields(data)
    try:
        encrypted = _local_protection(json.dumps(profile, ensure_ascii=False).encode("utf-8"))
    except (OSError, ValueError):
        raise OSError("无法使用当前 Windows 用户保护数据库配置") from None
    atomic_write_bytes(path, encrypted, allow_overwrite_fallback=False)
