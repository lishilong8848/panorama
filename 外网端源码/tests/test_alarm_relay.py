from __future__ import annotations

import hashlib
import hmac
import json
import re
import secrets
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app.bootstrap.container import AppContainer
from app.modules.internal_bridge_http.service import alarm_relay, alarm_transport, client as bridge_client
from app.modules.internal_bridge_http.service.alarm_relay import AlarmRelay, INTERVAL, send_snapshot
from app.modules.internal_bridge_http.service.client import InternalBridgeHttpClient, InternalBridgeHttpError


def snapshot(scope="A", stamp=None):
    now = int(time.time()) if stamp is None else stamp
    return {"version": 1, "source": "nantong", "scope": scope, "sampled_at": now, "rows": [
        {"id": str(i), "time": now - i - 0.125, "point": "大楼/设备/风机", "content": '告警\n值 "高"',
         "level": 5, "is_recover": i % 2, "table": "event_2026_12", "trigger_value": "0.00"}
        for i in range(10)
    ]}


def mac(key, raw):
    return hmac.new(key, raw, hashlib.sha256).hexdigest()


@pytest.fixture
def peer():
    state = SimpleNamespace(key=secrets.token_bytes(32), pulls=[], posts=[], snapshots=[snapshot()],
                            broken=False, corrupt=False, status=200, receipt={"ok": True, "data": {}},
                            posted=threading.Event())

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def reply(self, body, status=200, signature=None):
            self.send_response(status)
            if signature:
                self.send_header("X-Alarm-Signature", signature)
            if status == 302:
                self.send_header("Location", "/redirected")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            state.pulls.append((self.path, self.headers, time.monotonic()))
            if state.broken:
                self.connection.shutdown(socket.SHUT_RDWR)
                return
            nonce = self.headers["X-Alarm-Nonce"]
            raw = json.dumps({"ok": True, "snapshots": state.snapshots}, ensure_ascii=False).encode("utf-8")
            signature = mac(state.key, f"RESPONSE\n{nonce}\n".encode("ascii") + raw)
            self.reply(raw + (b" " if state.corrupt else b""), signature=signature)

        def do_POST(self):
            raw = self.rfile.read(int(self.headers["Content-Length"]))
            state.posts.append((self.path, self.headers, raw))
            self.reply(json.dumps(state.receipt).encode(), state.status)
            state.posted.set()

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        state.base_url = f"http://127.0.0.1:{server.server_port}"
        state.url = state.base_url + "/api/alarm-auto/ingest"
        thread = threading.Thread(target=server.serve_forever, args=(0.03,), daemon=True)
        thread.start()
        try:
            yield state
        finally:
            server.shutdown()
            thread.join(2)


def test_real_http_exact_utf8_bytes_and_nonce(peer):
    client = InternalBridgeHttpClient(base_url=peer.base_url)
    payload, = client.alarm_snapshots(peer.key)
    path, headers, _ = peer.pulls[0]
    assert path == "/api/internal-bridge/alarm-snapshots"
    stamp, nonce = headers["X-Alarm-Time"], headers["X-Alarm-Nonce"]
    assert mac(peer.key, f"GET {path}\n{stamp}\n{nonce}".encode()) == headers["X-Alarm-Signature"]
    assert payload == peer.snapshots[0]
    for scope in ("A", "110"):
        assert send_snapshot(peer.url, peer.key, dict(payload, scope=scope))
    nonces = {nonce}
    for (path, headers, raw), scope in zip(peer.posts, ("A", "110"), strict=True):
        assert path == "/api/alarm-auto/ingest" and "application/json" in headers["Content-Type"]
        assert "告警".encode() in raw and json.loads(raw) == dict(payload, scope=scope)
        stamp, nonce = headers["X-Alarm-Time"], headers["X-Alarm-Nonce"]
        assert re.fullmatch("[0-9]{10}", stamp) and abs(int(time.time()) - int(stamp)) <= 3
        assert re.fullmatch("[0-9a-f]{32}", nonce) and nonce not in nonces
        nonces.add(nonce)
        assert headers["X-Alarm-Signature"] == mac(peer.key, stamp.encode() + b"\n" + nonce.encode() + b"\n" + raw)
        assert peer.key.hex() not in str(headers)
    peer.corrupt = True
    with pytest.raises(InternalBridgeHttpError):
        client.alarm_snapshots(peer.key)


@pytest.mark.parametrize("signed", [False, True])
def test_clock_hint_requires_signature_and_only_one_retry(monkeypatch, signed):
    key = secrets.token_bytes(32)
    client = InternalBridgeHttpClient(base_url="http://127.0.0.1")
    source_time = int(time.time()) + 180
    requests = []

    def request(url, path, headers, **kwargs):
        requests.append(headers)
        body = json.dumps({"ok": False, "clock_time": source_time}).encode()
        signature = mac(key, f"RESPONSE\n{headers['X-Alarm-Nonce']}\n".encode() + body)
        return body, signature if signed else "0" * 64

    monkeypatch.setattr(bridge_client, "alarm_request", request)
    with pytest.raises(alarm_transport.AlarmHttpError if signed else InternalBridgeHttpError):
        client.alarm_snapshots(key)
    assert len(requests) == (2 if signed else 1)
    assert not client.alarm_source_clock_verified
    if signed:
        assert requests[1]["X-Alarm-Time"] == str(source_time)
        assert requests[1]["X-Alarm-Nonce"] != requests[0]["X-Alarm-Nonce"]


def test_verified_source_clock_uses_delivery_time_without_changing_alarm_rows(peer):
    container = host(peer.base_url)
    relay = container.alarm_relay
    now = int(time.time())
    pending = {}
    first = snapshot("A", now + 120)
    second = snapshot("A", now - 120)
    with ThreadPoolExecutor(max_workers=1) as pool:
        for item in (first, first, second):
            relay._forward(container, "nantong", peer.url, peer.key, [item], pool, pending,
                           source_clock_verified=True)
            pending["A"].result(3)
    posts = [json.loads(raw) for _, _, raw in peer.posts]
    assert [item["rows"] for item in posts] == [first["rows"], second["rows"]]
    assert all(now <= item["sampled_at"] <= int(time.time()) for item in posts)
    assert first["sampled_at"] == now + 120 and second["sampled_at"] == now - 120


@pytest.mark.parametrize("status,receipt", [(200, {"ok": False, "data": {}}), (200, {"ok": 1, "data": {}}),
                                             (200, {"ok": True}), (202, {"ok": True, "data": {}}),
                                             (302, {"ok": True, "data": {}}), (503, {})])
def test_only_explicit_acceptance_and_no_retry_or_redirect(peer, status, receipt):
    peer.status, peer.receipt = status, receipt
    if status == 200:
        assert send_snapshot(peer.url, peer.key, snapshot()) is False
    else:
        with pytest.raises(ValueError):
            send_snapshot(peer.url, peer.key, snapshot())
    assert len(peer.posts) == 1 and not peer.pulls


@pytest.mark.parametrize("url", ["http://127.0.0.1/other", "http://user@127.0.0.1/api/alarm-auto/ingest",
                                 "/api/alarm-auto/ingest", "http://127.0.0.1/api/alarm-auto/ingest?q=x",
                                 "https://127.0.0.1/api/alarm-auto/ingest#link", "ftp://localhost/api/alarm-auto/ingest"])
def test_bad_target(url):
    with pytest.raises(ValueError):
        alarm_transport.target(url, alarm_transport.INGEST_PATH)


def test_public_host_is_rejected_before_connect(monkeypatch):
    connect = Mock(side_effect=AssertionError("unexpected connection"))
    monkeypatch.setattr(alarm_transport.http.client.HTTPConnection, "connect", connect)
    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **kw: [(0, 0, 0, 0, ("8.8.8.8", 80))])
    with pytest.raises(ValueError):
        send_snapshot("http://example.invalid/api/alarm-auto/ingest", secrets.token_bytes(32), snapshot())
    connect.assert_not_called()


def host(base_url):
    container = Mock(spec=AppContainer)
    container.config = {}
    container.runtime_config = {
        "deployment": {"role_mode": "external"},
        "internal_bridge_http": {"base_url": base_url, "enabled": True, "max_attempts": 5},
        "inspection_data_upload": {"enabled": False},
        "energy_report_upload": {"enabled": False},
        "system_screenshot_upload": {"demand_poll": {"enabled": False}},
    }
    container._configured_deployment_snapshot.return_value = container.runtime_config["deployment"]
    container.deployment_snapshot.return_value = container.runtime_config["deployment"]
    for name in dir(AppContainer):
        if name.endswith("_scheduler_status"):
            getattr(container, name).return_value = {"enabled": False}
    container.runtime_services_armed = True
    container.scheduler = container.updater_service = container.alert_log_uploader = None
    container.job_service = Mock()
    container.job_service.active_job_ids.return_value = []
    container.alarm_relay = AlarmRelay()
    return container


def test_reject_scope_staleness_order_and_schema_without_partial_posts(peer):
    container = host(peer.base_url)
    relay = container.alarm_relay
    now = int(time.time())
    pending = {}
    with ThreadPoolExecutor(max_workers=2) as pool:
        def forward(*items):
            relay._forward(container, "nantong", peer.url, peer.key, items, pool, pending)
            for future in pending.values():
                future.result(3)

        row = snapshot()["rows"][0]
        for change in ({"level": True}, {"masked": 1}, {"time": float("nan")}, {"is_recover": 3},
                       {"id": ""}, {"point": ""}, {"is_recover": False}):
            forward(dict(snapshot(), rows=[dict(row, **change)]))
        forward(dict(snapshot(), rows=[row, row]))
        forward(dict(snapshot(), rows=snapshot()["rows"][::-1]))
        forward(dict(snapshot(), rows=snapshot()["rows"] * 2))
        forward(dict(snapshot(), source="elsewhere"), snapshot("F"))
        forward(snapshot("A"), snapshot("A", now - 1))
        forward(snapshot("A", now - 60), snapshot("H", now + 60))
        assert not peer.posts
        forward(snapshot("A", now - 1))
        forward(snapshot("A", now - 1))
        forward(snapshot("A", now - 3))
        forward(snapshot("A", now))
        assert [json.loads(raw)["sampled_at"] for _, _, raw in peer.posts] == [now - 1, now]


def test_optional_recover_time_and_local_receipt_status(peer):
    container = host(peer.base_url)
    relay = container.alarm_relay
    now = int(time.time())
    pending = {}
    with ThreadPoolExecutor(max_workers=2) as pool:
        def forward(*items):
            relay._forward(container, "nantong", peer.url, peer.key, items, pool, pending)
            for future in pending.values():
                future.result(3)

        for invalid in (True, None, "123", 0, -1, float("inf"), float("nan"), now * 1000):
            bad = snapshot()
            bad["rows"][1]["recover_time"] = invalid
            forward(bad)
            assert relay.local_status()["A"] == {"last_success_at": None, "last_error": "invalid_snapshot"}
        assert not peer.posts
        good = snapshot("A", now - 3)
        good["rows"][1]["recover_time"] = now - 3.25
        forward(good)
        assert json.loads(peer.posts[0][2]) == good
        success = relay.local_status()["A"]["last_success_at"]
        assert success and not relay.local_status()["A"]["last_error"]
        forward()
        assert len(peer.posts) == 1
        assert relay.local_status()["A"] == {"last_success_at": success, "last_error": "snapshot_missing"}
        peer.receipt = {"ok": False, "error": "private-marker"}
        forward(snapshot("A", now - 2))
        assert relay.local_status()["A"] == {"last_success_at": success, "last_error": "invalid_receipt"}
        assert "private-marker" not in str(container.add_system_log.call_args_list)
        peer.status = 503
        forward(snapshot("A", now - 1))
        assert relay.local_status()["A"] == {"last_success_at": success, "last_error": "ingest_failed"}
        peer.status, peer.receipt = 200, {"ok": True, "data": {}}
        forward(snapshot("A", now))
        assert not relay.local_status()["A"]["last_error"]
        assert all("last_success_at" not in json.loads(post[2]) for post in peer.posts)


def test_no_parallel_posts_for_one_scope_or_queued_replay(monkeypatch):
    container = host("unused")
    gate, entered = threading.Event(), threading.Event()
    seen = []

    def deliver(url, key, item):
        seen.append((item["scope"], item["sampled_at"]))
        if item["scope"] == "A":
            entered.set()
            gate.wait(2)
        return False

    monkeypatch.setattr(alarm_relay, "send_snapshot", deliver)
    now = int(time.time())
    pending = {}
    with ThreadPoolExecutor(max_workers=2) as pool:
        def forward(*items):
            container.alarm_relay._forward(container, "nantong", "unused", b"", items, pool, pending)

        forward(snapshot("A", now - 3))
        assert entered.wait(1)
        forward(snapshot("A", now - 2), snapshot("H", now))
        pending["H"].result(1)
        gate.set()
        pending["A"].result(1)
        forward(snapshot("A", now - 2))
        forward(snapshot("A", now))
    assert seen == [("A", now - 3), ("H", now), ("A", now)]


def test_switch_and_key_fail_closed(monkeypatch):
    container = host("http://127.0.0.1")
    monkeypatch.setenv("LIGHTHOUSE_ALARM_BRIDGE_ENABLED", "1")
    monkeypatch.setenv("LIGHTHOUSE_ALARM_SOURCE", "nantong")
    monkeypatch.setenv("LIGHTHOUSE_ALARM_INGEST_URL", "http://127.0.0.1/api/alarm-auto/ingest")
    monkeypatch.setenv("LIGHTHOUSE_ALARM_BRIDGE_KEY", "a" * 63)
    container.alarm_relay.start(container)
    assert container.alarm_relay._thread is None
    monkeypatch.setenv("LIGHTHOUSE_ALARM_INGEST_URL", "")
    monkeypatch.setenv("LIGHTHOUSE_ALARM_BRIDGE_KEY", secrets.token_hex(32))
    container.alarm_relay.start(container)
    assert container.alarm_relay._thread is None
    for change in ({"deployment": {"role_mode": "internal"}}, {"internal_bridge_http": {"enabled": False}}):
        container = host("unused")
        container.runtime_config.update(change)
        assert not AlarmRelay._enabled(container)


def test_pairing_retry_discards_failed_handshake_and_does_not_pull_until_approved(monkeypatch,tmp_path):
    from app.modules.internal_bridge_http.service.alarm_device import Device, pairing_mac
    lamp = Device('lighthouse',tmp_path)
    relay = alarm_relay.PairedRelay(Device('relay',tmp_path),'http://127.0.0.1/api/alarm-auto/ingest')
    client = Mock()
    requests = []
    def request(url, path, headers):
        requests.append('X-Alarm-Device' in headers)
        if 'X-Alarm-Device' not in headers:
            return json.dumps({'data':{'public':lamp.public}}).encode(),''
        secret = lamp.derive(headers['X-Alarm-Device'],'push')
        proof = pairing_mac(secret,headers['X-Alarm-Nonce'],headers['X-Alarm-Time'],'pending')
        return b'{"data":{"ready":false}}', '' if len(requests)==2 else proof
    monkeypatch.setattr(alarm_relay,'alarm_request',request)
    with pytest.raises(ValueError):
        relay.read(client)
    assert relay.read(client) is None
    assert requests == [False,True,False,True]
    client.alarm_snapshots.assert_not_called()


def test_pairing_and_pause_do_not_require_internal_bridge(monkeypatch,tmp_path):
    from app.modules.internal_bridge_http.service.alarm_device import Device, pairing_mac

    lamp=Device('lighthouse',tmp_path)
    relay=alarm_relay.PairedRelay(Device('relay',tmp_path),'http://127.0.0.1/api/alarm-auto/ingest')
    state='pending'
    def request(url,path,headers):
        if 'X-Alarm-Device' not in headers:
            return json.dumps({'data':{'public':lamp.public}}).encode(),''
        assert headers['X-Alarm-Flow']=='1'
        secret=lamp.derive(headers['X-Alarm-Device'],'push')
        proof=pairing_mac(secret,headers['X-Alarm-Nonce'],headers['X-Alarm-Time'],state)
        data={'ready':state=='ready'}
        if state=='paused':
            data['paused']=True
        return json.dumps({'data':data}).encode(),proof

    monkeypatch.setattr(alarm_relay,'alarm_request',request)
    internal=Mock(return_value=None)
    assert relay.read(resolve_client=internal) is None
    assert relay.wait_reason=='pairing_pending'
    state='paused'
    assert relay.read(resolve_client=internal) is None
    assert relay.wait_reason=='paused'
    internal.assert_not_called()
    state='ready'
    assert relay.read(resolve_client=internal) is None
    assert relay.wait_reason=='internal_unavailable'
    internal.assert_called_once_with()


def test_managed_delivery_checks_response_signature_and_nonce(monkeypatch):
    key = secrets.token_bytes(32)
    body = b'{"ok":true,"data":{}}'
    def request(_url, _path, headers, _raw, **kwargs):
        stamp = headers["X-Alarm-Nonce"]
        return body, mac(key, b"INGEST\n" + stamp.encode("ascii") + b"\n" + body)
    monkeypatch.setattr(alarm_relay, "alarm_request", request)
    assert send_snapshot("local", key, snapshot(), verify_receipt=True)
    monkeypatch.setattr(alarm_relay, "alarm_request", lambda *a,**k:(body, mac(key,body)))
    assert not send_snapshot("local", key, snapshot(), verify_receipt=True)
    assert send_snapshot("local", key, snapshot())  # unchanged response contract for configured sites


def test_recheck_freshness_after_connect(monkeypatch):
    conn = Mock()
    conn.sock.getpeername.return_value = ("127.0.0.1", 80)
    monkeypatch.setattr(alarm_transport.http.client, "HTTPConnection", Mock(return_value=conn))
    with pytest.raises(ValueError, match="过期"):
        alarm_transport.alarm_request("http://127.0.0.1/api/alarm-auto/ingest", alarm_transport.INGEST_PATH,
                                      {"X-Alarm-Time": str(int(time.time()))}, b"{}", sampled_at=int(time.time()) - 30)
    conn.request.assert_not_called()


def test_role_scheduler_disconnect_and_latest_only_after_reconnect(peer, monkeypatch):
    container = host(peer.base_url)
    relay = container.alarm_relay
    monkeypatch.setenv("LIGHTHOUSE_ALARM_BRIDGE_ENABLED", "0")
    monkeypatch.setenv("LIGHTHOUSE_ALARM_SOURCE", "nantong")
    monkeypatch.setenv("LIGHTHOUSE_ALARM_BRIDGE_KEY", peer.key.hex())
    monkeypatch.setenv("LIGHTHOUSE_ALARM_INGEST_URL", peer.url)
    assert AppContainer.start_role_runtime_services(container)["armed"]
    assert relay._thread is None
    monkeypatch.setenv("LIGHTHOUSE_ALARM_BRIDGE_ENABLED", "1")
    peer.status = 503
    first = peer.snapshots[0]
    try:
        AppContainer.start_role_runtime_services(container)
        thread = relay._thread
        AppContainer.start_role_runtime_services(container)
        assert relay._thread is thread and INTERVAL == 10
        assert peer.posted.wait(4)
        peer.posted.clear()
        peer.broken = True
        deadline = time.monotonic() + 13
        while len(peer.pulls) < 2 and time.monotonic() < deadline:
            time.sleep(0.05)
        assert len(peer.pulls) == 2
        time.sleep(0.2)
        assert len(peer.posts) == 1
        assert relay.local_status()["A"] == {"last_success_at": None, "last_error": "pull_failed"}
        latest = snapshot()
        peer.snapshots, peer.status, peer.broken = [latest], 200, False
        assert peer.posted.wait(13)
    finally:
        AppContainer.stop_role_runtime_services(container)
    assert not relay._thread.is_alive()
    assert relay.local_status()["A"]["last_success_at"] and not relay.local_status()["A"]["last_error"]
    assert len(peer.pulls) == 3
    for a, b in zip(peer.pulls, peer.pulls[1:]):
        assert 9.5 <= b[2] - a[2] <= 13
    assert [json.loads(post[2]) for post in peer.posts] == [first, latest] and first != latest
    container.start_handover_scheduler.assert_not_called()
    container.start_alarm_event_upload_scheduler.assert_not_called()
    assert "告警联动" in str(container.add_system_log.call_args_list)
    assert peer.key.hex() not in str(container.add_system_log.call_args_list)

@pytest.mark.parametrize("status,detail,expected", [
    (403, "当前不接受设备配对", "collector_unready"),
    (403, "请为告警联动指定唯一的外网端地址", "relay_ip_missing"),
    (403, "当前客户端 IP 不允许调用内网桥接接口", "ip_denied"),
    (403, "外网设备绑定已变化", "relay_identity_changed"),
    (503, "内网端 HTTP 桥接未启用", "bridge_off"),
    (403, "other peer detail", "denied"),
    (403, [{"msg":"other peer detail"}], "denied"),
])
def test_internal_failure_codes_are_bounded_and_private(status, detail, expected):
    response = Mock(status=status)
    response.read.return_value = json.dumps({"detail":detail}).encode()
    error = alarm_transport.AlarmHttpError.from_response(alarm_transport.PULL_PATH+"/peer", response)
    response.read.assert_called_once_with(1024)
    assert alarm_relay._failure(error) == expected
    assert str(detail) not in str(error)
    assert not alarm_transport.AlarmHttpError.from_response("/api/alarm-auto/peer", response).reason
    response.read.assert_called_once_with(1024)
