"""告警专用的直连 HTTP。禁止系统代理、重定向、自动重试和非 LAN 目标。"""
from __future__ import annotations

import http.client
import ipaddress
import json
import socket
import time
from urllib.parse import urlsplit

INGEST_PATH = "/api/alarm-auto/ingest"
PULL_PATH = "/api/internal-bridge/alarm-snapshots"


MAX_AGE = 15
_LAN = tuple(ipaddress.ip_network(cidr) for cidr in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7"))


class AlarmHttpError(ValueError):
    """Only fixed diagnostic codes leave the transport. Never expose the peer's body."""
    def __init__(self, status: int, reason: str = ""):
        super().__init__(f"告警联动 HTTP 返回异常 ({status})")
        self.status = status
        self.reason = reason

    @classmethod
    def from_response(cls, path, response):
        reason = ""
        if path in (PULL_PATH, PULL_PATH + "/peer") and response.status in (403, 503):
            try:
                detail = json.loads(response.read(1024)).get("detail")
                reason = {
                    (403, "当前不接受设备配对"): "collector_unready",
                    (403, "请为告警联动指定唯一的外网端地址"): "relay_ip_missing",
                    (403, "当前客户端 IP 不允许调用内网桥接接口"): "ip_denied",
                    (403, "外网设备绑定已变化"): "relay_identity_changed",
                    (503, "内网端 HTTP 桥接未启用"): "bridge_off",
                }.get((response.status, detail), "")
            except (ValueError, AttributeError, TypeError, OSError, http.client.HTTPException):
                pass
        return cls(response.status, reason)


def _lan(host: str) -> bool:
    address = ipaddress.ip_address(host)
    return address.is_loopback or any(address in network for network in _LAN)


def target(url: str, path: str):
    url_parts = urlsplit(url)
    if (url_parts.scheme not in ("http", "https") or not url_parts.hostname
            or url_parts.username is not None or url_parts.password is not None
            or url_parts.path != path or "?" in url or "#" in url or "\\" in url
            or url_parts.port == 0 or any(ord(c) <= 32 or ord(c) == 127 for c in url)):
        raise ValueError("告警联动 URL 无效")
    return url_parts


def alarm_request(url: str, path: str, headers: dict, body: bytes | None = None, *,
                  sampled_at: int | None = None, local_issued_at: int | None = None) -> tuple[bytes, str]:
    parts = target(url, path)
    addresses = socket.getaddrinfo(parts.hostname, parts.port, type=socket.SOCK_STREAM)
    if not addresses or not all(_lan(addr[4][0]) for addr in addresses):
        raise ValueError("告警联动仅限内网")
    transport = http.client.HTTPSConnection if parts.scheme == "https" else http.client.HTTPConnection
    conn = transport(parts.hostname, parts.port, timeout=3)
    try:
        conn.connect()
        if not _lan(conn.sock.getpeername()[0]):
            raise ValueError("告警联动对端无效")
        # 解析地址或建立连接期间，原本有效的一轮也可能过期。
        now = int(time.time())
        issued_at = int(headers["X-Alarm-Time"]) if local_issued_at is None else local_issued_at
        if abs(now - issued_at) > MAX_AGE or (
                sampled_at is not None and not -2 <= now - sampled_at <= MAX_AGE):
            raise ValueError("告警快照已过期")
        conn.request("GET" if body is None else "POST", path, body=body, headers=headers)
        with conn.getresponse() as response:
            if response.status != 200:
                raise AlarmHttpError.from_response(path, response)
            raw = response.read(1024 * 1024 + 1)
            if len(raw) > 1024 * 1024:
                raise ValueError("告警联动响应超限")
            return raw, response.getheader("X-Alarm-Signature", "")
    finally:
        conn.close()
