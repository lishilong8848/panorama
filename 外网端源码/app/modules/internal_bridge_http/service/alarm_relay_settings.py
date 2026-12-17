"""Local relay settings. Existing deployments use process settings until the first page save."""
from dataclasses import asdict, dataclass
from ipaddress import ip_address
import json
import os
from pathlib import Path
from urllib.parse import urlsplit

from app.shared.utils.atomic_file import atomic_write_text
from app.modules.internal_bridge_http.service.alarm_transport import INGEST_PATH, _lan, target


class RelaySettingsChanged(ValueError):
    pass


@dataclass(frozen=True)
class RelaySettings:
    address: str = ""
    enabled: bool = False
    revision: int = 0

    @property
    def ingest_url(self) -> str:
        return self.address + INGEST_PATH


def normalize_address(value: str) -> str:
    if not isinstance(value,str) or len(value)>256:
        raise ValueError("请输入有效的灯塔局域网地址。")
    value = value.strip()
    if not value:
        return ""
    bare_address = "://" not in value
    if bare_address:
        value = "http://" + value
    try:
        parts = urlsplit(value)
        if parts.path not in ("", "/", INGEST_PATH):
            raise ValueError
        origin = f"{parts.scheme}://{parts.netloc}"
        if bare_address and parts.port is None:
            origin += ":18766"
        target(origin + INGEST_PATH, INGEST_PATH)
        if "?" in value or "#" in value:
            raise ValueError
        host = parts.hostname
        try:
            literal = ip_address(host)
        except ValueError:
            literal = None
        if literal is not None and not _lan(host):
            raise ValueError
        return origin
    except ValueError:
        raise ValueError("请输入灯塔局域网地址，可包含 http(s):// 和端口。") from None


def load_settings(path: Path) -> RelaySettings:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        env_url = os.getenv("LIGHTHOUSE_ALARM_INGEST_URL", "")
        enabled = os.getenv("LIGHTHOUSE_ALARM_BRIDGE_ENABLED") == "1"
        if env_url:
            target(env_url, INGEST_PATH)
        elif enabled:
            raise ValueError("请填写灯塔局域网地址。")
        return RelaySettings(env_url.removesuffix(INGEST_PATH), enabled)
    if (not isinstance(data,dict) or set(data)!={"address","enabled","revision"}
            or type(data["revision"]) is not int or data["revision"] < 1
            or type(data["enabled"]) is not bool):
        raise ValueError("告警联动设置文件无效。")
    address = normalize_address(data["address"])
    if data["enabled"] and not address:
        raise ValueError("请填写灯塔局域网地址。")
    return RelaySettings(address,data["enabled"],data["revision"])


def save_settings(path: Path, settings: RelaySettings) -> None:
    atomic_write_text(path,json.dumps(asdict(settings),ensure_ascii=False),allow_overwrite_fallback=False)
