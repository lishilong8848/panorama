import pytest
from app.modules.inspection_data.service import point_settings as ps
from app.modules.inspection_data.service import inspection_data_upload_service as upload


def test_d_original_battery_samples_without_fan_batch():
    service = upload.InspectionDataUploadService
    rows, ids = [], []
    for (device, label), pid in ps.D_BATTERY_READINGS.items():
        if device == "D-118-CRAC-02":
            continue
        ids.append(pid)
        rows.append(["电池室", device, label, "25" if label.endswith("温度") else "50"])
    doc = dict(building="D楼", report_name="暖通巡检表", value_time="2026-12-16 12:00:00",
               point_ids=ids, rows=rows)
    result = service.parse_samples(rows, point_ids=ids, building="D楼", value_time=doc["value_time"])
    assert result["valid_points"] == 30
    assert sum(row.get("回风温度(℃)") == 25 and row.get("回风湿度(%)") == 50
               and not row.get("启停状态") for row in result["rows"]) == 15
    details = service._point_detail_rows(doc, "暖通", {}, for_upload=True)
    assert [r["测点名称"] for r in details] == [r[2] for r in rows]
    with pytest.raises(ValueError, match="没有可识别"):
        service.parse_samples(rows[:1], point_ids=ids[1:2], building="D楼", value_time=doc["value_time"])
    other = [["电池室", "D-999-CRAC-01", "1#回风温度", "25"]]
    with pytest.raises(ValueError, match="没有可识别"):
        service.parse_samples(other, building="D楼", value_time=doc["value_time"])


@pytest.mark.parametrize("building,count", [("D楼", 16), ("E楼", 28)])
def test_battery_room_inventory(building, count):
    g = {"baseline": {}}
    for room, pair in ps.BATTERY_ROOMS[building].items():
        for num, resource in enumerate(pair, 1):
            if resource == 775:
                continue
            device = f"{building[0]}-{room}-CRAC-{num:02}"
            base, signals = (70, (600, 602)) if building == "D楼" else (55, (602, 603))
            for signal, label in zip(signals, ("回风温度", "回风湿度")):
                g["baseline"][f"{base}_0_{resource}_1_{signal}_0"] = {"name": label, "path": f"{device} / {label}"}
    added = ps.battery_additions(building, g)
    configured = next(iter(added))
    g["points"] = {configured: "已配置的备注"}
    assert configured not in ps.battery_additions(building, g)
    if building == "D楼":
        assert set(ps.D118_READINGS) <= set(added)
        assert not any("_611_" in key for key in added)
        assert added["70_0_1220_1_610_0"] == "D-246-CRAC-01"
        assert added["70_0_775_1_606_0"] == "D-118-CRAC-02"
    else:
        assert added["55_0_1242_1_614_0"] == "E-118-CRAC-01"
        assert "55_0_655_1_614_0" not in added
    doc = dict(building=building, report_name="暖通巡检表", value_time="2026-12-16 12:00:00",
               point_ids=list(added), rows=[["电池室", device, ps.D118_READINGS.get(pid, "风机转速"),
                                           "20" if device.endswith("01") else "80"] for pid, device in added.items()])
    doc, params, fans = upload._battery_input(doc, g, print)
    assert params["points"][configured] == "已配置的备注"
    service = upload.InspectionDataUploadService
    details = service._point_detail_rows(doc, "暖通", params["points"], for_upload=True)
    states = upload._fan_control_states(details, doc["point_ids"], {}, fans)
    assert len(states) == count
    result = service.parse_samples(doc["rows"], building=building, value_time=doc["value_time"], fan_states=states)
    actual = {row["设备编号"]: row.get("启停状态") for row in result["rows"]}
    for pid in fans:
        assert actual[added[pid][2:]] == ("关闭" if added[pid].endswith("01") else "开启")


def group():
    baseline = {}
    for pid, device in ps.E141_FANS.items():
        for signal, name in (("602", "回风温度"), ("603", "回风湿度")):
            baseline[pid.replace("_614_", f"_{signal}_")] = {"name": name, "path": f"电池室 E-141 / {device} / {name}"}
    return {"baseline": baseline, "points": {}}


def test_add_only_matching_pairs():
    g = group()
    family = upload.HVAC_FAMILY
    rules = ps.query_rules({"E楼": {family: g}, "D楼": {family: g}})
    first, second = ps.E141_FANS
    assert rules["E楼"][family]["add"] == [first, second]
    assert not rules["D楼"][family]["add"]
    g["remove"] = [second]
    assert set(ps.battery_additions("E楼", g)) == {first}
    g["baseline"]["55_0_653_1_602_0"]["path"] = "E-141-CRAC-02 / 回风温度"
    assert not ps.battery_additions("E楼", g)


@pytest.mark.parametrize("label,raw,ok", [
    ("风机转速", "80", True), ("风机转速(%)", "20", True),
    ("风机转速", "80%", True), ("风机转速rpm", "80", False), ("电流", "30%", False),
])
def test_other_battery_room_requires_percent_evidence(label, raw, ok):
    device = "E-118-CRAC-01"
    pid = "55_0_1242_1_614_0"
    g = {"baseline": {f"55_0_1242_1_{suffix}_0": {"name": name, "path": f"{device} / {name}"}
                      for suffix, name in (("602", "回风温度"), ("603", "回风湿度"))}}
    assert ps.battery_additions("E楼", g) == {pid: device}
    entry = {"building": "E楼", "point_ids": [pid], "rows": [["电池室", device, label, raw]]}
    doc, _, _ = upload._battery_input(entry, g, print)
    assert bool(doc["rows"]) == ok
    entry["rows"][0][1] = "E-118-CRAC-02"
    assert not upload._battery_input(entry, g, print)[0]["rows"]


@pytest.mark.parametrize("raw,missing,expected", [
    ("0.00", False, "关闭"), ("20.00", False, "关闭"), ("20.001", False, "开启"),
    ("0", True, None), ("--", False, None), ("101", False, None),
])
def test_e141_fan_readings(raw, missing, expected):
    first, second = ps.E141_FANS
    entry = dict(building="E楼", report_name="暖通巡检表", value_time="2026-12-16 12:00:00",
                 point_ids=[first, second], zero_filled_sample_point_ids=[first] if missing else [],
                 rows=[["电池室 E-141", ps.E141_FANS[first], "风机转速", raw],
                       ["电池室 E-141", ps.E141_FANS[second], "风机转速", "80.00"]])
    doc, g, fans = upload._battery_input(entry, group(), print)
    service = upload.InspectionDataUploadService
    details = service._point_detail_rows(doc, "暖通", g["points"], for_upload=True)
    states = upload._fan_control_states(details, doc["point_ids"], {}, fans)
    result = service.parse_samples(doc["rows"], building="E楼", value_time=doc["value_time"], fan_states=states)
    devices = {row["设备编号"]: row for row in result["rows"]}
    assert devices["141-CRAC-01"].get("启停状态") == expected
    assert devices["141-CRAC-02"]["启停状态"] == "开启"
    assert details[-1]["测点原始值"] == "80.00"
    assert details[-1]["设备编号"] == "E-141-CRAC-02"
    assert len(details) == (2 if expected else 1)
