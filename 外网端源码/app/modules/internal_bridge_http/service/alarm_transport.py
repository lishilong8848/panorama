"""告警专用的直连 HTTP。禁止系统代理、重定向、自动重试和非 LAN 目标。"""
from __future__ import annotations

import http.client
import ipaddress
import socket
import time
from urllib.parse import urlsplit

INGEST_PATH = "/api/alarm-auto/ingest"
PULL_PATH = "/api/internal-bridge/alarm-snapshots"


MAX_AGE = 15
_LAN = tuple(ipaddress.ip_network(cidr) for cidr in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7"))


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
                  sampled_at: int | None = None) -> tuple[bytes, str]:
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
        if abs(now - int(headers["X-Alarm-Time"])) > MAX_AGE or (
                sampled_at is not None and not -2 <= now - sampled_at <= MAX_AGE):
            raise ValueError("告警快照已过期")
        conn.request("GET" if body is None else "POST", path, body=body, headers=headers)
        with conn.getresponse() as response:
            if response.status != 200:
                raise ValueError("告警联动 HTTP 返回异常")
            raw = response.read(1024 * 1024 + 1)
            if len(raw) > 1024 * 1024:
                raise ValueError("告警联动响应超限")
            return raw, response.getheader("X-Alarm-Signature", "")
    finally:
        conn.close()
