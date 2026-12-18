from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import secrets
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from types import SimpleNamespace
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock

import pymysql
import pytest
import uvicorn
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from app.bootstrap.app_factory import _install_alarm_collection_routes, _internal_config_for_disk
from app.bootstrap.container import AppContainer
from app.config.config_adapter import adapt_runtime_config, ensure_v3_config
from app.modules.alarm_export.repository.alarm_snapshot_repository import (
    AlarmSnapshotConfigurationError,
    AlarmSnapshotRepository,
    enabled_sites,
)
from app.modules.internal_bridge_http.api.routes import router
from app.modules.internal_bridge_http.service import alarm_database as database_settings
from app.modules.internal_bridge_http.service import alarm_snapshots as collector
from app.modules.internal_bridge_http.service.alarm_snapshots import AlarmSnapshots, INTERVAL
from app.shared.runtime_dependency_spec import normalized_runtime_dependency_specs


def config():
    return {
        "deployment": {"role_mode": "internal"},
        "internal_bridge_http": {"enabled": True, "allowed_client_ips": ["127.0.0.1"]},
        "internal_source_sites": [{"building": "A楼", "host": "a.invalid", "enabled": True},
                                  {"building": "B楼", "host": "b.invalid", "enabled": False}],
        "alarm_export": {"db": {"user": "fixture", "password": "fixture", "database": "fixture", "port": 3309},
                         "skip_levels": [5]},
    }


def test_runtime_config_and_deployment_dependencies():
    cfg = config()
    runtime = adapt_runtime_config({
        "version": 3,
        "common": {"deployment": cfg["deployment"], "internal_bridge_http": cfg["internal_bridge_http"],
                   "internal_source_sites": [dict(s, username="fake", password="fake")
                                             for s in cfg["internal_source_sites"]]},
        "features": {"alarm_export": cfg["alarm_export"]},
    })
    repo = AlarmSnapshotRepository(runtime)
    assert repo.db["port"] == 3309 and repo.db["user"] == "fixture"
    assert enabled_sites(runtime) == {"A": "a.invalid"}
    with pytest.raises(ValueError):
        AlarmSnapshotRepository({})
    specs = {v["import_name"] for v in normalized_runtime_dependency_specs()}
    lock = Path(__file__).resolve().parents[1] / "runtime_dependency_lock.json"
    packages = json.loads(lock.read_text(encoding="utf-8"))["packages"]
    assert {"pymysql", "cryptography"} <= specs & {v["import_name"] for v in packages if v["version"]}


@pytest.mark.parametrize("position", ["common", "handover", "legacy_export", "before_v3"])
def test_existing_alarm_db_is_reused_by_collection_and_kept_private(position):
    from app.bootstrap.app_factory import _internal_config_for_disk, _internal_config_payload, _merge_internal_config_payload

    db = config()["alarm_export"]["db"]
    raw = {"version": 3, "common": {"deployment": {"role_mode": "internal"}}, "features": {}}
    if position == "common":
        raw["common"]["alarm_db"] = db
    elif position == "handover":
        raw["features"]["handover_log"] = {"alarm_db": db}
    elif position == "before_v3":
        raw = {"alarm_bitable_export": {"db": db}}
    else:
        raw["alarm_bitable_export"] = {"db": db}
    saved = ensure_v3_config(raw)
    assert saved["features"]["alarm_export"]["db"] == db
    assert "alarm_db" not in saved["common"]
    assert "alarm_db" not in saved["features"]["handover_log"]
    public = _internal_config_payload(saved)
    assert "alarm_export" not in public["features"]
    reread = _internal_config_for_disk(_merge_internal_config_payload(saved, public))
    assert reread["features"]["alarm_export"]["db"] == db
    assert AlarmSnapshotRepository(adapt_runtime_config(reread)).db["port"] == db["port"]


def test_explicit_new_database_config_is_not_replaced_by_an_old_account():
    old_db = config()["alarm_export"]["db"]
    current_db = {"user": "new-private-account", "password": "new-private-password"}
    runtime = adapt_runtime_config({
        "version": 3,
        "common": {"alarm_db": old_db},
        "features": {"alarm_export": {"db": current_db}},
    })
    assert runtime["alarm_export"]["db"] == current_db
    with pytest.raises(AlarmSnapshotConfigurationError, match="缺少数据库名称$") as report:
        AlarmSnapshotRepository(runtime)
    assert "new-private" not in str(report.value)


def test_console_save_keeps_private_db_and_restrictions_without_returning_or_accepting_them():
    from app.bootstrap.app_factory import _internal_config_for_disk, _internal_config_payload, _merge_internal_config_payload

    cfg = config()
    cfg["internal_bridge_http"]["enabled"] = False
    saved = {"version": 3, "common": {"internal_bridge_http": cfg["internal_bridge_http"]},
             "features": {"alarm_export": cfg["alarm_export"]}}
    public = _internal_config_payload(saved)
    assert "alarm_export" not in public["features"] and "internal_bridge_http" not in public["common"]
    public["features"]["alarm_export"] = {"db": {"user": "ignored"}}
    public["common"]["internal_bridge_http"] = {"enabled": True, "allowed_client_ips": []}
    stored = _internal_config_for_disk(_merge_internal_config_payload(saved, public))
    assert stored["features"]["alarm_export"]["db"] == cfg["alarm_export"]["db"]
    assert stored["common"]["internal_bridge_http"] == cfg["internal_bridge_http"]


def test_enabled_sites_are_explicit_and_unambiguous():
    sites = [{"building": name, "url": "http://local.invalid:80", "enabled": True}
             for name in ["A", "A楼", "C楼", "H楼", "110kV变电站", "F楼", "G楼", "A2", "111"]]
    assert enabled_sites({"download": {"sites": sites}}) == dict.fromkeys(("C", "H", "110"), "local.invalid")


NOW = int(datetime(2027, 1, 1, 0, 5, tzinfo=timezone(timedelta(hours=8))).timestamp())
MONTHS = ("event_2027_01", "event_2026_12")


class MemoryDB:
    """只适配 SHOW COLUMNS 的方言，实际执行生成的两条 SELECT。"""
    def __init__(self):
        self.sql = []
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        for table, key in zip(MONTHS, ("guid", "id")):
            self.conn.execute(f"CREATE TABLE {table} ({key}, event_time, event_source, content, "
                              "event_level, is_recover, masked, trigger_value, is_accept)")

    @contextmanager
    def cursor(self):
        yield self

    def execute(self, sql):
        self.sql.append(sql)
        if sql.startswith("SHOW COLUMNS"):
            table = re.fullmatch(r"SHOW COLUMNS FROM .(event_[0-9_]+).", sql)[1]
            sql = f"SELECT name AS Field FROM pragma_table_info('{table}')"
        self.result = self.conn.execute(sql)

    def fetchall(self):
        return [dict(r) for r in self.result.fetchall()]

    def insert(self, table, number, stamp, masked=0):
        self.conn.execute(f"INSERT INTO {table} VALUES (?,?,?,?,?,?,?,?,?)",
                          (number, stamp, "厂区/楼层/设备/原始点", "中文\n告警", 5, number % 2, masked, 0, 1))

    def close(self):
        self.conn.close()


@pytest.fixture
def db(monkeypatch):
    memory = MemoryDB()

    def connect(**kwargs):
        assert kwargs["host"] == "a.invalid" and kwargs["port"] == 3309
        assert kwargs["database"] == "fixture" and kwargs["cursorclass"] is pymysql.cursors.DictCursor
        return memory

    monkeypatch.setattr(pymysql, "connect", connect)
    yield memory
    memory.close()


def test_real_selects_cross_year_order_limit_and_values(db):
    for i, table in enumerate(MONTHS):
        for number in range(1, 14):
            # 当月表第十条落在上月，仍须合并两表。
            stamp = NOW - 2 * number - i + 0.125 - (600 if i == 0 and number >= 10 else 0)
            db.insert(table, number, stamp if i else stamp * 1000)
        for number, mask in enumerate((1, None, 2, -1), 30):
            db.insert(table, number, (NOW + number) * (1 if i else 1000), mask)
    rows = AlarmSnapshotRepository(config()).latest("a.invalid", NOW)
    assert [r["table"] for r in rows] == list(MONTHS) * 5
    assert [r["time"] for r in rows] == [NOW - i + 0.125 for i in range(2, 12)]
    assert [r["id"] for r in rows] == [str(i // 2 + 1) for i in range(10)]
    assert all(r["level"] == 5 and r["point"] == "厂区/楼层/设备/原始点" and r["trigger_value"] == "0"
               for r in rows)
    assert {r["is_recover"] for r in rows} == {0, 1}
    selects = [sql for sql in db.sql if sql.startswith("SELECT")]
    assert len(selects) == 2
    for sql in selects:
        assert "WHERE `masked` = 0 ORDER BY" in sql
        assert sql.endswith(" DESC LIMIT 10") and "NOT IN" not in sql


def test_ten_valid_current_rows_never_touch_previous_even_at_year_boundary(db):
    db.conn.execute(f"DROP TABLE {MONTHS[1]}")
    for i in range(10):
        db.insert(MONTHS[0], i + 1, (NOW - 300 + i) * 1000)
    rows = AlarmSnapshotRepository(config()).latest("a.invalid", NOW)
    assert len(rows) == 10 and rows[-1]["time"] == NOW - 300  # 北京时间 1 月 1 日零点
    assert len(db.sql) == 2 and all(MONTHS[1] not in sql for sql in db.sql)


@pytest.mark.parametrize("count", [0, 1, 9])
def test_confirmed_missing_previous_keeps_only_current(db, monkeypatch, count):
    for i in range(count):
        db.insert(MONTHS[0], i + 1, NOW - i)
    db.insert(MONTHS[0], 99, NOW, masked=1)
    execute = db.execute

    def missing(sql):
        if MONTHS[1] in sql:
            raise pymysql.err.ProgrammingError(1146, "table missing")
        execute(sql)

    monkeypatch.setattr(db, "execute", missing)
    rows = AlarmSnapshotRepository(config()).latest("a.invalid", NOW)
    assert [r["id"] for r in rows] == [str(i + 1) for i in range(count)]


@pytest.mark.parametrize("code", [1045, 1142, 1205, 2013])
def test_previous_failure_is_not_table_absence(db, monkeypatch, code):
    db.insert(MONTHS[0], 1, NOW)
    execute = db.execute

    def denied(sql):
        if MONTHS[1] in sql:
            raise pymysql.err.OperationalError(code, "unavailable")
        execute(sql)

    monkeypatch.setattr(db, "execute", denied)
    with pytest.raises(pymysql.err.OperationalError):
        AlarmSnapshotRepository(config()).latest("a.invalid", NOW)


def test_nine_after_filtering_merge_latest_previous_row(db):
    for number in range(1, 11):
        db.insert(MONTHS[0], number, NOW - number, masked=int(number == 10))
    db.insert(MONTHS[1], 21, NOW - 302)
    db.insert(MONTHS[1], 22, NOW - 301)
    rows = AlarmSnapshotRepository(config()).latest("a.invalid", NOW)
    assert len(rows) == 10 and rows[-1]["id"] == "22" and rows[-1]["table"] == MONTHS[1]


def test_full_cross_month_batch_cannot_use_missing_table_exception(db, monkeypatch):
    for number in range(1, 11):
        db.insert(MONTHS[0], number, NOW - 30.1 * number)
    execute = db.execute

    def missing(sql):
        if MONTHS[1] in sql:
            raise pymysql.err.ProgrammingError(1146, "table missing")
        execute(sql)

    monkeypatch.setattr(db, "execute", missing)
    with pytest.raises(pymysql.err.ProgrammingError):
        AlarmSnapshotRepository(config()).latest("a.invalid", NOW)


def test_current_missing_never_falls_back(db, monkeypatch):
    repo = AlarmSnapshotRepository(config())
    read = Mock(side_effect=pymysql.err.ProgrammingError(1146, "table missing"))
    monkeypatch.setattr(repo, "_read_month", read)
    with pytest.raises(pymysql.err.ProgrammingError):
        repo.latest("a.invalid", NOW)
    assert read.call_count == 1 and read.call_args.args[1] == MONTHS[0]


@pytest.mark.parametrize("raw,expected", [
    (None, None), ("", None), (0, None), ("0.000", None), ("0000-00-00 00:00:00", None),
    (NOW - 0.125, NOW - 0.125), ((NOW - 0.125) * 1000, NOW - 0.125),
    ("2027-01-01 00:04:59.500000", NOW - 0.5),
])
def test_optional_recover_time_on_one_month_only(db, raw, expected):
    db.insert(MONTHS[0], 1, NOW - 10)
    db.insert(MONTHS[1], 3, NOW - 400)
    db.conn.execute(f"ALTER TABLE {MONTHS[1]} ADD COLUMN recover_time")
    db.conn.execute(f"UPDATE {MONTHS[1]} SET recover_time = ?", (raw,))
    current, previous = AlarmSnapshotRepository(config()).latest("a.invalid", NOW)
    assert current["is_recover"] == previous["is_recover"] == 1
    assert "recover_time" not in current
    if expected is None:
        assert "recover_time" not in previous
    else:
        assert previous["recover_time"] == expected


def test_optional_trigger_and_datetime(db):
    db.insert(MONTHS[0], 1, "2027-01-01 00:04:59.500000")
    db.conn.execute(f"ALTER TABLE {MONTHS[0]} DROP COLUMN trigger_value")
    row, = AlarmSnapshotRepository(config()).latest("a.invalid", NOW)
    assert "trigger_value" not in row and row["time"] == NOW - 0.5


@pytest.mark.parametrize("column", ["masked", "id", "is_recover", "event_level", "content", "event_source", "event_time"])
def test_invalid_previous_table_fails_whole_scope(db, column):
    db.insert(MONTHS[0], 1, NOW)
    db.conn.execute(f"ALTER TABLE {MONTHS[1]} DROP COLUMN {column}")
    with pytest.raises(ValueError):
        AlarmSnapshotRepository(config()).latest("a.invalid", NOW)


@pytest.mark.parametrize("expr", ["guid=NULL", "guid=''", "is_recover=NULL", "is_recover=2",
                                  "is_recover=0.5", "event_time=NULL", "event_level='x'", "event_source=''"])
def test_no_fabrication_or_substitution_from_older_rows(db, expr):
    db.insert(MONTHS[0], 1, NOW)
    db.conn.execute(f"UPDATE {MONTHS[0]} SET {expr}")
    db.insert(MONTHS[1], 2, NOW - 30)
    with pytest.raises(ValueError):
        AlarmSnapshotRepository(config()).latest("a.invalid", NOW)


def test_duplicate_identity(db):
    db.insert(MONTHS[0], 1, NOW)
    db.insert(MONTHS[0], 1, NOW - 1)
    with pytest.raises(ValueError):
        AlarmSnapshotRepository(config()).latest("a.invalid", NOW)


PATH = "/api/internal-bridge/alarm-snapshots"


def headers(key, offset=0):
    stamp, nonce = str(int(time.time()) + offset), secrets.token_hex(16)
    mac = hmac.new(key, f"GET {PATH}\n{stamp}\n{nonce}".encode("ascii"), hashlib.sha256).hexdigest()
    return {"X-Alarm-Time": stamp, "X-Alarm-Nonce": nonce, "X-Alarm-Signature": mac}


def host():
    container = Mock(spec=AppContainer)
    container.runtime_config = config()
    container._configured_deployment_snapshot.return_value = container.runtime_config["deployment"]
    container.deployment_snapshot.return_value = container.runtime_config["deployment"]
    container.runtime_config["alarm_rule_export"] = {"enabled": False}
    container._system_screenshot_capture_cfg.return_value = {"enabled": False}
    container.job_service = Mock()
    container.job_service.active_job_ids.return_value = []
    container.alarm_snapshots = AlarmSnapshots()
    container.runtime_services_armed = True
    return container


def test_managed_device_pin_requires_allowed_address_and_valid_proof(tmp_path, monkeypatch):
    from app.modules.internal_bridge_http.service.alarm_device import Device
    monkeypatch.delenv("LIGHTHOUSE_ALARM_RELAY_IP", raising=False)
    container = host()
    app = FastAPI()
    app.include_router(router)
    app.state.container = container
    bridge = container.runtime_config["internal_bridge_http"]
    bridge["allowed_client_ips"] = []
    service = container.alarm_snapshots
    service._device = Device("internal",tmp_path)
    sender = Device("relay",tmp_path)
    other = Device("relay",tmp_path / "other")
    def auth(device):
        secret = device.derive(service._device.public, "pull", client=True)
        return {**headers(secret), "X-Alarm-Device":device.public}
    peer = PATH + "/peer"
    with TestClient(app,client=("10.0.0.2",8200)) as client:
        assert client.get(peer).status_code == 403
        assert client.get(PATH,headers=auth(sender)).status_code == 403
        monkeypatch.setenv("LIGHTHOUSE_ALARM_RELAY_IP", "10.0.0.2")
        assert client.get(peer).text == service._device.public
        assert client.get(peer,headers={"Forwarded":"for=10.0.0.2"}).status_code == 403
        bridge["allowed_client_ips"] = ["10.0.0.3"]
        assert client.get(peer).status_code == 403
        bridge["allowed_client_ips"].append("10.0.0.2")
        monkeypatch.setenv("LIGHTHOUSE_ALARM_RELAY_IP", "10.0.0.3")
        assert client.get(peer).status_code == 403
        monkeypatch.delenv("LIGHTHOUSE_ALARM_RELAY_IP")
        assert client.get(peer).status_code == 403
        bridge["allowed_client_ips"] = ["10.0.0.2"]
        assert client.get(peer).text == service._device.public
        assert client.get(PATH,headers=headers(secrets.token_bytes(32))).status_code == 403
        wrong = {**auth(sender), "X-Alarm-Device":other.public}
        assert client.get(PATH,headers=wrong).status_code == 403
        assert client.get(PATH,headers=auth(sender)).status_code == 200
        service._device = Device("internal",tmp_path)
        assert client.get(PATH,headers=auth(other)).status_code == 403
        rejected = client.get(PATH, headers={**auth(other), "X-Alarm-Clock": "1"})
        assert rejected.status_code == 403 and rejected.json()["detail"] == "外网设备绑定已变化"
        assert client.get(PATH,headers=auth(Device("relay",tmp_path))).status_code == 200


def test_signed_clock_hint_never_returns_data_or_enrolls_peer(tmp_path):
    from app.modules.internal_bridge_http.service.alarm_device import Device

    container = host()
    service = container.alarm_snapshots
    service._device = Device("internal", tmp_path)
    sender = Device("relay", tmp_path)
    key = sender.derive(service._device.public, "pull", client=True)
    app = FastAPI()
    app.include_router(router)
    app.state.container = container
    with TestClient(app, client=("127.0.0.1", 12345)) as client:
        expired = {**headers(key, -120), "X-Alarm-Device": sender.public, "X-Alarm-Clock": "1"}
        assert client.get(PATH, headers={**expired, "X-Alarm-Signature": "0" * 64}).status_code == 403
        response = client.get(PATH, headers=expired)
        assert response.status_code == 200
        assert set(response.json()) == {"ok", "clock_time"} and response.json()["ok"] is False
        message = f"RESPONSE\n{expired['X-Alarm-Nonce']}\n".encode() + response.content
        assert response.headers["X-Alarm-Signature"] == hmac.digest(key, message, "sha256").hex()
        assert not (service._device.directory / "relay.pin").exists()
        assert client.get(PATH, headers=expired).status_code == 403
        fresh = {**headers(key), "X-Alarm-Device": sender.public, "X-Alarm-Clock": "1"}
        result = client.get(PATH, headers=fresh)
        assert result.status_code == 200 and result.json()["ok"] is True
        assert "server_time" in result.json()
        assert client.get(PATH, headers=fresh).status_code == 403


def test_private_route_signed_expiring_and_read_only():
    container = host()
    app = FastAPI()
    app.include_router(router)
    app.state.container = container
    client = TestClient(app, client=("127.0.0.1", 12345))
    key = secrets.token_bytes(32)
    auth = headers(key)
    assert client.get(PATH, headers=auth).status_code == 403
    service = container.alarm_snapshots
    service._key = key
    repo = Mock()
    repo.latest.return_value = []
    service._sample(container, repo, "nantong", "A", "a.invalid")
    assert client.get(PATH).status_code == 403
    assert client.get(PATH, headers=headers(secrets.token_bytes(32))).status_code == 403
    assert client.get(PATH, headers=headers(key, -60)).status_code == 403
    assert client.get(PATH, headers=headers(key, 60)).status_code == 403
    assert client.get(PATH + "?table=events", headers=auth).status_code == 403
    assert TestClient(app, client=("10.0.0.2", 80)).get(PATH, headers=auth).status_code == 403
    container.runtime_config["internal_bridge_http"]["allowed_client_ips"].append("203.0.113.9")
    assert TestClient(app, client=("203.0.113.9", 80)).get(PATH, headers=auth).status_code == 403
    response = client.get(PATH, headers=auth)
    assert response.status_code == 200 and response.headers["cache-control"] == "no-store"
    signed = f"RESPONSE\n{auth['X-Alarm-Nonce']}\n".encode("ascii") + response.content
    assert hmac.new(key, signed, hashlib.sha256).hexdigest() == response.headers["X-Alarm-Signature"]
    assert response.json()["snapshots"][0]["scope"] == "A"
    assert client.get(PATH, headers=auth).status_code == 403
    assert repo.latest.call_count == 1
    service._latest["A"][1]["sampled_at"] -= 60
    assert client.get(PATH, headers=headers(key)).json()["snapshots"] == []
    repo.latest.side_effect = RuntimeError("fake-failure-detail")
    service._sample(container, repo, "nantong", "A", "a.invalid")
    assert not service._latest
    assert "fake-failure-detail" not in str(container.add_system_log.call_args)
    container.runtime_config["internal_bridge_http"]["enabled"] = False
    assert client.get(PATH, headers=headers(key)).status_code == 503


def test_failed_scope_does_not_poison_others_or_survive_disable():
    container = host()
    service = container.alarm_snapshots
    key = service._key = secrets.token_bytes(32)
    container.runtime_config["internal_source_sites"][1]["enabled"] = True
    repo = Mock()
    repo.latest.return_value = []

    def current_scopes():
        auth = headers(key)
        body, _ = service.signed_response(container, auth["X-Alarm-Time"], auth["X-Alarm-Nonce"],
                                          auth["X-Alarm-Signature"])
        return [item["scope"] for item in json.loads(body)["snapshots"]]

    service._sample(container, repo, "nantong", "A", "a.invalid")
    service._sample(container, repo, "nantong", "B", "b.invalid")
    assert current_scopes() == ["A", "B"]
    repo.latest.side_effect = ConnectionError()
    service._sample(container, repo, "nantong", "B", "b.invalid")
    assert current_scopes() == ["A"]
    container.runtime_config["internal_source_sites"][0]["enabled"] = False
    assert not current_scopes()


def test_local_collection_status_is_redacted_and_never_exported():
    container = host()
    service = container.alarm_snapshots
    key = service._key = secrets.token_bytes(32)
    repo = Mock()

    def sample():
        service._sample(container, repo, "nantong", "A", "a.invalid")
        auth = headers(key)
        raw, _ = service.signed_response(container, auth["X-Alarm-Time"], auth["X-Alarm-Nonce"],
                                        auth["X-Alarm-Signature"])
        assert b"last_error" not in raw and b"last_success_at" not in raw
        return json.loads(raw)["snapshots"]

    repo.latest.return_value = None
    assert sample() == []
    assert service.local_status()["A"] == {"last_success_at": None, "last_error": "invalid_data"}
    repo.latest.return_value = []
    assert sample()[0]["rows"] == []
    success = service.local_status()["A"]["last_success_at"]
    assert success and not service.local_status()["A"]["last_error"]
    for exc, reason in [(TimeoutError, "timeout"), (ConnectionError, "db_error"), (ValueError, "invalid_data")]:
        repo.latest.side_effect = exc("private-marker")
        assert sample() == []
        assert service.local_status()["A"] == {"last_success_at": success, "last_error": reason}
        assert "private-marker" not in str(container.add_system_log.call_args_list)
    repo.latest.side_effect = None
    assert sample() and service.local_status()["A"]["last_error"] == ""


def test_real_role_start_stop_and_ten_second_ticks(monkeypatch):
    container = host()
    samples = []
    ready = threading.Event()

    def sample(self, addr, stamp):
        samples.append((addr, time.monotonic()))
        if len(samples) == 2:
            ready.set()
        return []

    monkeypatch.setattr(AlarmSnapshotRepository, "latest", sample)
    monkeypatch.setenv("LIGHTHOUSE_ALARM_BRIDGE_ENABLED", "0")
    monkeypatch.setenv("LIGHTHOUSE_ALARM_BRIDGE_KEY", secrets.token_hex(32))
    monkeypatch.setenv("LIGHTHOUSE_ALARM_SOURCE", "test")
    assert AppContainer.start_role_runtime_services(container)["armed"]
    service = container.alarm_snapshots
    assert service._thread is None
    monkeypatch.setenv("LIGHTHOUSE_ALARM_BRIDGE_ENABLED", "1")
    try:
        AppContainer.start_role_runtime_services(container)
        first_thread = service._thread
        AppContainer.start_role_runtime_services(container)
        assert service._thread is first_thread
        assert INTERVAL == 10 and ready.wait(14)
        assert [item[0] for item in samples] == ["a.invalid", "a.invalid"]
        assert 9.5 <= samples[1][1] - samples[0][1] < 13
    finally:
        AppContainer.stop_role_runtime_services(container)
    assert not service._thread.is_alive() and not service._latest
    container.start_handover_scheduler.assert_not_called()
    container.start_alarm_event_upload_scheduler.assert_not_called()


COLLECTION_PATH = "/api/console/alarm-collection"
CONSOLE_BASE = "http://127.0.0.1:18765"
CONSOLE_HEADERS = {"X-Alarm-Console": "1", "Origin": CONSOLE_BASE}


def collection_app(container):
    app = FastAPI()
    app.state.container = container
    app.include_router(router)
    _install_alarm_collection_routes(app)
    return app


def collection_settings(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path))
    monkeypatch.setenv("LIGHTHOUSE_ALARM_BRIDGE_ENABLED", "0")
    monkeypatch.delenv("LIGHTHOUSE_ALARM_BRIDGE_KEY", raising=False)
    monkeypatch.delenv("LIGHTHOUSE_ALARM_SOURCE", raising=False)
    monkeypatch.setattr(collector, "INTERVAL", 1.5)
    monkeypatch.setattr(AlarmSnapshotRepository, "latest", Mock(return_value=[]))
    container = host()
    container.runtime_config["paths"] = {"runtime_state_root": str(tmp_path)}
    return container, tmp_path / "alarm-collection.json"


@pytest.fixture
def fake_alarm_database_protection(monkeypatch):
    if os.name == "nt":
        return
    def test_protection(data, *, reading=False):
        if reading:
            if not data.startswith(b"fixture:"):
                raise ValueError("invalid test fixture")
            return bytes(byte ^ 0x51 for byte in data[8:])
        return b"fixture:" + bytes(byte ^ 0x51 for byte in data)
    monkeypatch.setattr(database_settings, "_local_protection", test_protection)


def wait_collection(predicate):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.02)
    pytest.fail("告警采集状态未按时更新")


def test_alarm_database_console_checks_access_and_preserves_password(tmp_path, monkeypatch, fake_alarm_database_protection):
    container, _ = collection_settings(tmp_path, monkeypatch)
    app = collection_app(container)
    path = container.alarm_snapshots._database_path(container)
    assert path.is_relative_to(tmp_path / "NantongOperations")
    endpoint = f"{COLLECTION_PATH}/database"
    password = "  mock-db-password-to-keep  "
    settings = {"user": "live-reader", "database": "alarm_fixture", "port": 3308, "charset": "utf8"}
    with TestClient(app, base_url=CONSOLE_BASE, client=("127.0.0.1", 44300)) as client:
        original = client.get(endpoint, headers=CONSOLE_HEADERS)
        assert original.json()["source"] == "existing" and original.json()["password_saved"]
        assert "password" not in original.json()
        assert client.get(endpoint).status_code == 403

        blocked = client.put(endpoint, json={**settings, "password": password},
                             headers={**CONSOLE_HEADERS, "Origin": "http://foreign.invalid"})
        assert blocked.status_code == 403
        assert not path.exists()
        invalid = client.put(endpoint, json={**settings, "password": [password]}, headers=CONSOLE_HEADERS)
        assert invalid.status_code == 400 and password.strip() not in invalid.text

        saved = client.put(endpoint, json={**settings, "password": password}, headers=CONSOLE_HEADERS)
        assert saved.status_code == 200
        assert saved.headers["cache-control"] == "private, no-store"
        assert saved.json() == {**settings, "source": "local", "password_saved": True, "scopes": ["A"]}
        assert password.strip() not in saved.text and password.strip().encode() not in path.read_bytes()
        edited = client.put(endpoint, json={**settings, "user": "rotated-reader", "password": ""},
                            headers=CONSOLE_HEADERS)
        assert edited.json()["user"] == "rotated-reader"
        assert database_settings.load_database_override(path)["password"] == password
        assert container.runtime_config["alarm_export"]["db"]["user"] == "fixture"
        disk_config = _internal_config_for_disk({"common": {"internal_bridge_http": container.runtime_config["internal_bridge_http"]}})
        assert disk_config["common"]["internal_bridge_http"] == container.runtime_config["internal_bridge_http"]
        assert "alarm_export" not in disk_config["features"]

    lan_base = "http://192.168.224.50:18765"
    with TestClient(app, base_url=lan_base, client=("192.168.224.51", 44300)) as client:
        headers = {**CONSOLE_HEADERS, "Origin": lan_base}
        assert client.get(COLLECTION_PATH, headers=headers).status_code == 200
        assert client.get(endpoint, headers=headers).status_code == 403
        assert client.put(endpoint, json=settings, headers=headers).status_code == 403


def test_alarm_database_replaces_unreadable_settings_and_refreshes_collector(tmp_path, monkeypatch, fake_alarm_database_protection):
    container, _ = collection_settings(tmp_path, monkeypatch)
    service = container.alarm_snapshots
    path = service._database_path(container)
    path.parent.mkdir(parents=True)
    path.write_bytes(b"invalid protected data")
    endpoint = f"{COLLECTION_PATH}/database"
    settings = {"user": "new-user", "password": "simulated-rotation",
                "database": "alarm_fixture", "port": 3310, "charset": "utf8"}
    connections = []
    monkeypatch.setattr(AlarmSnapshotRepository, "latest", lambda self, host, stamp: (
        connections.append((host, self.db["user"], self.db["password"], self.db["port"])) or []
    ))
    with TestClient(collection_app(container), base_url=CONSOLE_BASE, client=("127.0.0.1", 44300)) as client:
        assert client.get(endpoint, headers=CONSOLE_HEADERS).json()["source"] == "unreadable"
        assert not client.get(endpoint, headers=CONSOLE_HEADERS).json()["password_saved"]
        assert client.put(endpoint, json={**settings, "password": ""}, headers=CONSOLE_HEADERS).status_code == 400
        service.start(container)
        try:
            client.put(COLLECTION_PATH, headers=CONSOLE_HEADERS, json={"enabled": True}).raise_for_status()
            wait_collection(lambda: service.console_status(container)["state"] == "db_config_error")
            assert not connections
            device, generation = service._device, service._generation
            client.put(endpoint, headers=CONSOLE_HEADERS, json=settings).raise_for_status()
            wait_collection(lambda: service.console_status(container)["state"] == "ready")
            assert connections[0] == ("a.invalid", settings["user"], settings["password"], settings["port"])
            assert service._device is device and service._generation > generation
        finally:
            service.stop()


def test_console_toggles_immediately_and_restores_setting_on_restart(tmp_path, monkeypatch):
    container, path = collection_settings(tmp_path, monkeypatch)
    service = container.alarm_snapshots
    service.start(container)
    app = collection_app(container)
    try:
        with TestClient(app, base_url=CONSOLE_BASE, client=("127.0.0.1", 44300)) as client:
            def status():
                response = client.get(COLLECTION_PATH, headers=CONSOLE_HEADERS)
                assert response.status_code == 200 and "no-store" in response.headers["cache-control"]
                return response.json()

            assert status()["state"] == "disabled" and not path.exists()
            assert client.get(COLLECTION_PATH).status_code == 403
            assert client.put(COLLECTION_PATH, json={"enabled": True}, headers={"X-Alarm-Console":"1"}).status_code == 403
            foreign = {**CONSOLE_HEADERS, "Origin": "http://other.test"}
            assert client.put(COLLECTION_PATH, json={"enabled": True}, headers=foreign).status_code == 403
            forwarded = {**CONSOLE_HEADERS, "X-Forwarded-For": "127.0.0.1"}
            assert client.put(COLLECTION_PATH, json={"enabled": True}, headers=forwarded).status_code == 403
            assert client.put(COLLECTION_PATH, json={"enabled": "true"}, headers=CONSOLE_HEADERS).status_code == 422
            remote = TestClient(app, base_url=CONSOLE_BASE, client=("8.8.8.8", 44300))
            assert remote.get(COLLECTION_PATH, headers=CONSOLE_HEADERS).status_code == 403
            assert not path.exists() and service._thread is None

            def toggle(enabled):
                response = client.put(COLLECTION_PATH, json={"enabled": enabled}, headers=CONSOLE_HEADERS)
                assert response.status_code == 200, response.text
                assert response.json()["enabled"] == enabled
                assert json.loads(path.read_text(encoding="utf-8"))["enabled"] == enabled
                return response.json()

            assert toggle(True)["mode"] == "pairing"
            wait_collection(lambda: status()["scopes"] == ["A"])
            worker = service._thread
            public = client.get(PATH + "/peer").text
            assert re.fullmatch("[0-9a-f]{64}", public)
            calls = AlarmSnapshotRepository.latest.call_count
            assert toggle(True)["state"] == "ready" and service._thread is worker
            assert toggle(False)["state"] == "disabled"
            assert status()["last_sample_at"] is None and client.get(PATH + "/peer").status_code == 403
            time.sleep(1.65)
            assert AlarmSnapshotRepository.latest.call_count == calls

            toggle(True)
            assert service._thread is worker and client.get(PATH + "/peer").text == public
            wait_collection(lambda: status()["state"] == "ready")
            service.stop()
            container.alarm_snapshots = AlarmSnapshots()
            container.alarm_snapshots.start(container)
            assert wait_collection(lambda: status()["state"] == "ready")
            assert client.get(PATH + "/peer").text == public
            toggle(False)
            container.alarm_snapshots.stop()

            monkeypatch.setenv("LIGHTHOUSE_ALARM_BRIDGE_ENABLED", "1")
            container.alarm_snapshots = AlarmSnapshots()
            container.alarm_snapshots.start(container)
            assert status()["state"] == "disabled"
            assert container.alarm_snapshots._thread is None
    finally:
        service.stop()
        container.alarm_snapshots.stop()


def test_collection_logs_safe_missing_fields_before_any_db_connection(tmp_path, monkeypatch):
    container, _ = collection_settings(tmp_path, monkeypatch)
    container.runtime_config["alarm_export"]["db"] = {"user": "private-user", "password": "private-password"}
    connect = Mock(side_effect=AssertionError("Incomplete configuration must not connect"))
    monkeypatch.setattr(pymysql, "connect", connect)
    service = container.alarm_snapshots
    service.start(container)
    try:
        service.configure(container, True)
        wait_collection(lambda: container.add_system_log.called)
        assert service.local_status()["A"]["last_error"] == "configuration"
        assert "采集配置不可用，本轮跳过（告警数据库连接缺少数据库名称）" in str(container.add_system_log.call_args_list)
        assert "private-" not in str(container.add_system_log.call_args_list)
        connect.assert_not_called()
    finally:
        service.stop()


def test_rapid_off_on_discards_an_inflight_sample_and_keeps_one_worker(tmp_path, monkeypatch):
    container, _ = collection_settings(tmp_path, monkeypatch)
    service = container.alarm_snapshots
    old_started, release_old = threading.Event(), threading.Event()
    returned = []
    overlap = []

    def latest(_self, _host, _stamp):
        if not old_started.is_set():
            old_started.set()
            assert release_old.wait(5)
            returned.append("old")
            return [{"id": "discard"}]
        if not release_old.is_set():
            overlap.append(True)
        returned.append("new")
        return [{"id": "keep"}]

    monkeypatch.setattr(AlarmSnapshotRepository, "latest", latest)
    service.start(container)
    try:
        service.configure(container, True)
        assert old_started.wait(4)
        worker = service._thread
        service.configure(container, False)
        assert not service.public_identity() and not service._latest
        service.configure(container, True)
        assert service._thread is worker and not service._latest
        release_old.set()
        wait_collection(lambda: service.console_status(container)["state"] == "ready")
        assert returned[:2] == ["old", "new"] and not overlap
        assert service._latest["A"][1]["rows"] == [{"id": "keep"}]
    finally:
        release_old.set()
        service.stop()


def test_invalid_configuration_and_legacy_mode_can_be_recovered_from_console(tmp_path, monkeypatch):
    container, path = collection_settings(tmp_path, monkeypatch)
    path.write_text("broken JSON", encoding="utf-8")
    monkeypatch.setenv("LIGHTHOUSE_ALARM_BRIDGE_KEY", "")
    service = container.alarm_snapshots
    service.start(container)
    try:
        with TestClient(collection_app(container), base_url=CONSOLE_BASE, client=("127.0.0.1", 44300)) as client:
            assert service.console_status(container)["state"] == "config_error"
            with monkeypatch.context() as blocked:
                blocked.setattr(collector, "atomic_write_text", Mock(side_effect=PermissionError("fixture")))
                rejected = client.put(COLLECTION_PATH, json={"enabled":True}, headers=CONSOLE_HEADERS)
            assert rejected.status_code == 503 and service._thread is None
            assert path.read_text(encoding="utf-8") == "broken JSON"
            result = client.put(COLLECTION_PATH, json={"enabled":True}, headers=CONSOLE_HEADERS)
            assert result.json()["mode"] == "legacy_invalid" and result.json()["state"] == "identity_error"
            result = client.put(COLLECTION_PATH, json={"enabled":True,"device_pairing":True}, headers=CONSOLE_HEADERS)
            assert result.json()["mode"] == "pairing" and os.getenv("LIGHTHOUSE_ALARM_BRIDGE_KEY") == ""
            wait_collection(lambda: service.console_status(container)["state"] == "ready")
    finally:
        service.stop()


@pytest.mark.parametrize("offset", [0, -120, 120])
def test_two_source_trees_over_loopback(db, monkeypatch, offset):
    # 两端都有顶层 app 包，外网客户端使用独立的 Python 进程。
    external = Path(__file__).resolve().parents[2] / "外网端源码"
    if not external.is_dir():
        pytest.skip("跨端验证需要同级外网端源码")
    db.insert(MONTHS[0], 1, NOW - 1)
    db.insert(MONTHS[1], 2, NOW - 2)
    db.insert(MONTHS[0], 3, NOW, masked=1)
    db.conn.execute(f"ALTER TABLE {MONTHS[0]} ADD COLUMN recover_time")
    db.conn.execute(f"UPDATE {MONTHS[0]} SET recover_time = ?", ((NOW - 0.25) * 1000,))
    rows = AlarmSnapshotRepository(config()).latest("a.invalid", NOW)
    container = host()
    key = secrets.token_bytes(32)
    container.alarm_snapshots._key = key
    repo = Mock()
    repo.latest.return_value = rows
    monkeypatch.setattr(collector, "time", SimpleNamespace(time=lambda: time.time() + offset))
    container.alarm_snapshots._sample(container, repo, "nantong", "A", "a.invalid")
    app = FastAPI()
    app.state.container = container
    app.include_router(router)
    received = []

    @app.post("/api/alarm-auto/ingest")
    async def fake_ingest(request: Request):
        body = await request.body()
        prefix = f"{request.headers['X-Alarm-Time']}\n{request.headers['X-Alarm-Nonce']}\n".encode("ascii")
        assert hmac.new(key, prefix + body, hashlib.sha256).hexdigest() == request.headers["X-Alarm-Signature"]
        received.append(json.loads(body))
        return {"ok": True, "data": {}}

    # 仅挂载受测接口，不启动正式应用的 lifespan 或任何其他调度。
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{sock.getsockname()[1]}"
        server = uvicorn.Server(uvicorn.Config(app, lifespan="off", ws="none", log_config=None, access_log=False))
        thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 5
            while not server.started and time.monotonic() < deadline:
                time.sleep(0.01)
            assert server.started
            subprocess.run([sys.executable, "-B", "-c", """
import sys, time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from app.modules.internal_bridge_http.service.client import InternalBridgeHttpClient
from app.modules.internal_bridge_http.service.alarm_relay import AlarmRelay
url, key = sys.argv[1], sys.stdin.buffer.read()
client = InternalBridgeHttpClient(base_url=url)
snapshots = client.alarm_snapshots(key)
assert client.alarm_source_clock_verified and len(snapshots) == 1
relay = AlarmRelay()
container = SimpleNamespace(runtime_services_armed=True, runtime_config={
    'deployment': {'role_mode': 'external'}, 'internal_bridge_http': {'enabled': True}})
pending = {}
with ThreadPoolExecutor(max_workers=1) as pool:
    relay._forward(container, 'nantong', url + '/api/alarm-auto/ingest', key, snapshots, pool, pending,
                   source_clock_verified=client.alarm_source_clock_verified)
    pending['A'].result(4)
    relay._forward(container, 'nantong', url + '/api/alarm-auto/ingest', key, snapshots, pool, pending,
                   source_clock_verified=client.alarm_source_clock_verified)
assert relay.local_status()['A']['last_success_at']
""", url], input=key, cwd=external, timeout=10, check=True)
        finally:
            server.should_exit = True
            thread.join(4)
    assert not thread.is_alive()
    assert len(received) == 1 and received[0]["rows"] == rows
    assert abs(received[0]["sampled_at"] - int(time.time())) < 10
    assert [r["id"] for r in rows] == ["1", "2"]
    assert [r["is_recover"] for r in rows] == [1, 0]
    assert received[0]["rows"][0]["recover_time"] == NOW - 0.25
    assert "recover_time" not in received[0]["rows"][1]
