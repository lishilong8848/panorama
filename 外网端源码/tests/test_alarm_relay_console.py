"""The real two pairing APIs over loopback with disposable state and no business actions."""
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
import socket
import threading
import time

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
import pytest
import uvicorn

from app.modules.internal_bridge_http.api.alarm_relay_routes import router
from app.modules.internal_bridge_http.service import alarm_relay
from app.modules.internal_bridge_http.service.alarm_relay import AlarmRelay

HEADERS = {"X-Alarm-Console":"1","Origin":"http://127.0.0.1:18765"}
ENDPOINT = "/api/alarm-link"


def eventually(predicate, seconds=8):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        found = predicate()
        if found:
            return found
        time.sleep(0.05)
    pytest.fail("告警联动状态未在限定时间内更新")


@contextmanager
def loopback(app):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1",0))
        base = f"http://127.0.0.1:{listener.getsockname()[1]}"
        server = uvicorn.Server(uvicorn.Config(app,lifespan="off",ws="none",log_config=None,access_log=False))
        thread = threading.Thread(target=server.run,kwargs={"sockets":[listener]},daemon=True)
        thread.start()
        try:
            assert eventually(lambda: server.started)
            yield base
        finally:
            server.should_exit = True
            thread.join(5)
            assert not thread.is_alive()


def test_external_save_pair_approve_and_toggle_without_env(tmp_path, monkeypatch):
    lighthouse = Path(__file__).resolve().parents[3] / "上传维保变更设备调整" / "bin"
    if not (lighthouse / "lan_bitable_template_portal").exists():
        pytest.skip("cross-project test requires sibling Lighthouse checkout")
    monkeypatch.syspath_prepend(str(lighthouse))
    from lan_bitable_template_portal import alarm_pairing
    from lan_bitable_template_portal.alarm_auto_routes import install_alarm_auto
    from lan_bitable_template_portal.state_store import LanPortalStateStore

    for key in ("LIGHTHOUSE_ALARM_BRIDGE_ENABLED","LIGHTHOUSE_ALARM_BRIDGE_KEY","LIGHTHOUSE_ALARM_INGEST_URL"):
        monkeypatch.delenv(key,raising=False)
    monkeypatch.setenv("LOCALAPPDATA",str(tmp_path))
    monkeypatch.setenv("HOME",str(tmp_path))
    alarm_pairing.identity.cache_clear()
    monkeypatch.setattr(alarm_relay,"INTERVAL",0.15)
    load_internal = Mock(return_value=None)
    monkeypatch.setattr(AlarmRelay,"_internal_client",staticmethod(load_internal))

    store = LanPortalStateStore(tmp_path / "lighthouse.sqlite")
    lamp = FastAPI()
    runtime = SimpleNamespace(state_store=store)
    auth = {"user":{"open_id":"isolated-admin"}}
    controller = SimpleNamespace(_require_admin_response=lambda req: (None,auth) if
        req.headers.get("x-fixture-admin")=="1" else (JSONResponse({},403),{}))
    install_alarm_auto(lamp,controller,runtime)

    settings_file = tmp_path / "relay-settings.json"
    relay = AlarmRelay(settings_file)
    outer = FastAPI()
    outer.state.container = SimpleNamespace(alarm_relay=relay,runtime_services_armed=True,
        runtime_config={"deployment":{"role_mode":"external"},"internal_bridge_http":{"enabled":False}},
        add_system_log=Mock())
    outer.include_router(router)
    try:
        with loopback(lamp) as base, TestClient(
            outer,base_url="http://127.0.0.1:18765",client=("127.0.0.1",23123)
        ) as console, TestClient(lamp) as admin:
            def state():
                return console.get(ENDPOINT,headers=HEADERS).json()

            before = state()
            assert before["enabled"] is False and len(before["fingerprint"]) == 16
            settings = {"revision":before["revision"],"address":base,"enabled":False}
            assert console.put(ENDPOINT,json=settings).status_code == 403
            assert console.get(ENDPOINT,headers={**HEADERS,"X-Forwarded-For":"127.0.0.1"}).status_code == 403
            assert console.put(ENDPOINT,json=settings,headers={**HEADERS,"Origin":"https://outside.example"}).status_code == 403
            assert console.put(ENDPOINT,json={**settings,"address":"https://8.8.8.8"},headers=HEADERS).status_code == 400
            saved = console.put(ENDPOINT,json=settings,headers=HEADERS).json()
            assert saved["address"] == base and not saved["enabled"]
            assert console.post(ENDPOINT+"/pair",json={"revision":before["revision"]},headers=HEADERS).status_code == 409

            result = console.post(ENDPOINT+"/pair",json={"revision":saved["revision"]},headers=HEADERS)
            assert result.status_code == 200 and result.json()["pair_state"] == "connecting"
            pending = eventually(lambda: alarm_pairing.pair_status(store)["pairing"].get("pending"))
            assert pending == [{"address":"127.0.0.1","fingerprint":saved["fingerprint"]}]
            payload = {"action":"approve","fingerprint":pending[0]["fingerprint"]}
            lheaders = {"Origin":"http://testserver","X-Fixture-Admin":"1"}
            assert admin.post("/api/alarm-auto/pair",json=payload,headers={"Origin":"http://testserver"}).status_code == 403
            decision = admin.post("/api/alarm-auto/pair",json=payload,headers=lheaders)
            assert decision.status_code == 200 and decision.json()["data"]["bridge_ready"]
            eventually(lambda: state()["pair_state"] == "paused")
            load_internal.assert_not_called()
            assert state()["enabled"] is False

            store.put_document("alarm_auto","settings",{"enabled":True})
            enabled = console.put(ENDPOINT,json={**settings,"enabled":True,"revision":saved["revision"]},headers=HEADERS).json()
            assert enabled["enabled"]
            eventually(lambda: state()["internal_state"] == "bridge_missing")
            assert state()["pair_state"] == "paired" and state()["last_verified_at"]
            load_internal.assert_not_called()
            outer.state.container.runtime_config["internal_bridge_http"]["enabled"] = True
            eventually(lambda: load_internal.call_count)
            # Real signed Lighthouse handshake, then failures from the other host.
            client = Mock(base_url=base)
            load_internal.return_value = client
            from app.modules.internal_bridge_http.service.alarm_device import Device
            from app.modules.internal_bridge_http.service.alarm_transport import AlarmHttpError
            internal = Device("internal", tmp_path)
            transport = alarm_relay.alarm_request
            def request(url, path, headers):
                if path.endswith("/alarm-snapshots/peer"):
                    return internal.public.encode(), ""
                return transport(url, path, headers)

            monkeypatch.setattr(alarm_relay, "alarm_request", request)
            for exc, label in ((TimeoutError(), "timeout"), (AlarmHttpError(403), "denied"),
                               (PermissionError(), "identity_changed")):
                client.alarm_snapshots.side_effect = exc
                eventually(lambda: state()["internal_state"] == label)
                assert state()["pair_state"] == "paired"
                assert state()["last_forwarded_at"] is None
            client.alarm_snapshots.side_effect = None
            client.alarm_snapshots.return_value = []
            eventually(lambda: state()["internal_state"] == "empty")
            assert state()["pair_state"] == "paired"

            # A bad Lighthouse proof must not inherit a previously trusted status or pull data.
            def invalid_proof(url, path, headers):
                data, sig = request(url,path,headers)
                return data, "invalid" if sig else sig
            monkeypatch.setattr(alarm_relay, "alarm_request", invalid_proof)
            eventually(lambda: state()["pair_state"] == "unverified")
            assert state()["internal_state"] == "waiting" and state()["last_verified_at"]
            pulls = client.alarm_snapshots.call_count
            time.sleep(1.2)
            assert client.alarm_snapshots.call_count == pulls
            monkeypatch.setattr(alarm_relay, "alarm_request", request)
            eventually(lambda: state()["pair_state"] == "paired" and state()["internal_state"] == "empty")
            disabled = console.put(ENDPOINT,json={**settings,"enabled":False,"revision":enabled["revision"]},headers=HEADERS).json()
            assert not disabled["enabled"] and disabled["internal_state"] == "off"
            calls_after_disable = load_internal.call_count
            time.sleep(1.25)
            assert load_internal.call_count == calls_after_disable
            assert AlarmRelay(settings_file).console_status(outer.state.container)["revision"] == disabled["revision"]
            assert state()["fingerprint"] == before["fingerprint"]
            assert store.get_document("alarm_auto","scope:A") is None
            changed = console.put(ENDPOINT,json={"revision":disabled["revision"],"address":"","enabled":False},headers=HEADERS).json()
            assert changed["pair_state"] == "not_requested" and changed["last_verified_at"] is None
    finally:
        relay.stop()
        store.shutdown_write_worker()
        alarm_pairing.identity.cache_clear()
