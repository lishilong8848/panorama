from copy import deepcopy
from unittest.mock import Mock

import pytest
from app.modules.inspection_data.service import point_settings as ps
from app.modules.inspection_data.service import inspection_data_upload_service as upload

V, A, F = ps.E144_VOLTAGE, ps.E144_CURRENT, ps.ELECTRICAL_FAMILY
DEVICE = "E-144-AH-202_2#市电进线_电量仪"


def settings():
    return {"E楼": {F: {"baseline": {A: {}}, "points": {A: "电流"}}},
            "D楼": {F: {"baseline": {"7_0_164_1_614_0": {}}}}}


def test_old_install_and_explicit_overrides(monkeypatch):
    saved = settings()
    before = deepcopy(saved)
    rules = ps.query_rules(saved)
    assert rules["E楼"][F]["add"] == [V] and rules["D楼"][F]["add"] == []
    bridge = Mock()
    bridge.put_inspection_point_rules.return_value = dict(ok=True, revision=101, point_overrides=rules)
    monkeypatch.setattr(ps, "_settings_snapshot", lambda _: (saved, 100))
    ps.sync_point_settings({}, saved, bridge=bridge)
    bridge.put_inspection_point_rules.assert_called_once_with(rules, revision=101)
    assert saved == before
    for override in ({"remove": [V]}, {"explicitly_disabled": [V]}, {"targets": {V: {"cell": "X5"}}},
                     {"targets": {A: {"sheet": "电气系统西区", "round_cells": {"night_1": "L7"}}}}):
        assert ps.e144_voltage_target({"E楼": {F: {**saved["E楼"][F], **override}}}) is None


@pytest.mark.parametrize("device,metric,value,valid", [
    (DEVICE, "线电压_kV", "10.11", True), (DEVICE, "电压(kV)", "0", True),
    ("", "BC_线电压_kV", "10.11", True), (DEVICE, "线电压_AB_kV", "10.11", True),
    (DEVICE, "Uca_线电压_kV", "10.11", True), (DEVICE, "A相电压_kV", "6.0", False),
    (DEVICE, "电压_V", "10110", False), (DEVICE, "电压(kV)", "NaN", False),
    (DEVICE, "电压(kV)", None, False), (DEVICE.replace("202", "102"), "电压(kV)", "10", False),
])
def test_verified_voltage_only(device, metric, value, valid):
    config = settings()
    entry = dict(building="E楼", report_name="电气巡检表", value_time="2026-12-16 12:00:00",
                 point_ids=[A, V], rows=[["西区", DEVICE, "平均_电流_A", "15.22"],
                                        ["西区", device, metric, value or "0"]],
                 zero_filled_point_ids=[] if value else [V])
    doc, group = upload._e144_voltage_input(entry, config["E楼"][F], config, print)
    details = upload.InspectionDataUploadService._point_detail_rows(
        doc, "电气", group["points"], group.get("targets"), for_upload=True)
    assert details[0]["测点ID"] == A and details[0]["测点值"] == "15.22"
    if valid:
        assert details[1]["测点名称"] == metric
        assert [details[1][upload.INSPECTION_ROUND_FIELDS[k]] for k in
                ("day_1", "day_2", "night_1", "night_2")] == ["L5", "L6", "L7", "L8"]
    else:
        assert len(details) == 1
