from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from concurrent.futures import ThreadPoolExecutor

import pytest

from handover_log_module.service import handover_delivery_workflow_service as workflow_module
from handover_log_module.service.handover_attachment_store import HandoverAttachmentStore
from handover_log_module.service.handover_delivery_state_service import HandoverDeliveryStateService
from handover_log_module.service.handover_attachment_delivery_service import HandoverAttachmentDeliveryService
from handover_log_module.service.handover_daily_report_bitable_export_service import (
    HandoverDailyReportBitableExportService,
)
from handover_log_module.service import review_followup_trigger_service as followup_module
from app.modules.feishu.service.bitable_client_runtime import FeishuBitableRateLimited


BATCH = "2026-11-09|day"
DATE, SHIFT = BATCH.split("|")
FIELD = HandoverAttachmentStore.FIELD
BUILDING_FIELD = "楼栋"


def test_missing_cell_notice_sends_one_summary_per_enabled_recipient(monkeypatch, tmp_path):
    workflow = workflow_module.HandoverDeliveryWorkflowService({"_global_paths": {"runtime_state_root": tmp_path}})
    session = {"building": "E楼", "session_id": f"E楼|{BATCH}", "batch_key": BATCH, "revision": 2}
    workflow.state.begin(session, "current")
    current = workflow.state.update(session["session_id"], "current", artifacts_ready=True,
        missing_cells={"交接班日志": {"H6": "供油可用时长"}, "容量报表": {"G12": "8小时平均功率", "U15": "供油可用时长"}})
    send = Mock()
    client = SimpleNamespace(timeout=30, request_retry_count=3, send_text_message=send)
    delivery = SimpleNamespace(_recipients_for_building=lambda name: [
        {"open_id": "ou_building", "note": "E"}, {"open_id": "ou_person", "note": "李世龙E"},
    ] if name == "E楼" else [{"open_id": "ou_other", "note": "其它楼"}], _build_feishu_client=lambda: client)
    monkeypatch.setattr(workflow_module, "ReviewLinkDeliveryService", lambda *_, **__: delivery)
    workflow.notify_missing_cells(current, lambda _: None)
    workflow.notify_missing_cells(current, lambda _: None)
    assert {call.kwargs["receive_id"] for call in send.call_args_list} == {"ou_building", "ou_person"}
    assert send.call_count == 2
    for call in send.call_args_list:
        assert all(token in call.kwargs["text"] for token in ("E楼", "H6", "G12", "U15"))
    assert "missing_notice_recipients" not in workflow.state.public(workflow.state.get(session["session_id"]))


def _building_label(building):
    return HandoverDailyReportBitableExportService._building_text(building)


def _record_for(records, building=""):
    """按「楼栋」单选文本取对应记录；building="" 取无楼栋的记录（兼容旧单记录调用）。"""
    label = _building_label(building)
    for record in records:
        if str(record["fields"].get(BUILDING_FIELD, "") or "") == label:
            return record
    raise AssertionError(f"没有楼栋={building!r}(label={label!r})的记录，现有={[r['fields'].get(BUILDING_FIELD) for r in records]}")


@pytest.fixture
def bitable():
    client = Mock()
    client.list_fields.return_value = [
        {"field_name": FIELD, "type": 17}, {"field_name": BUILDING_FIELD, "type": 3},
    ]
    records: list[dict] = []
    known = {}
    seq = {"n": 0}

    def create(*, fields_list, **_):
        responses = []
        for fields in fields_list:
            seq["n"] += 1
            record = {"record_id": f"rec{seq['n']}", "fields": deepcopy(fields)}
            records.append(record)
            responses.append({"data": {"records": [deepcopy(record)]}})
        return responses

    def upload(*, file_name, content, **_):
        token = f"token:{file_name}:{content.hex()}"
        known[token] = {"name": file_name, "file_token": token}
        return token

    def update(*, record_id, fields, **_):
        target = next(record for record in records if record["record_id"] == record_id)
        fields = deepcopy(fields)
        if FIELD in fields:
            fields[FIELD] = [known[item["file_token"]] for item in fields[FIELD]]
        target["fields"].update(fields)

    def get_by_id(*, record_id, **_):
        return deepcopy(next(record for record in records if record["record_id"] == record_id))

    client.batch_create_records.side_effect = create
    client.list_records.side_effect = lambda **_: deepcopy(records)
    client.get_record_by_id.side_effect = get_by_id
    client.upload_attachment_bytes.side_effect = upload
    client.update_record.side_effect = update
    client.batch_delete_records.side_effect = AssertionError("must not delete records")
    store = HandoverAttachmentStore({"daily_report_bitable_export": {"target": {
        "app_token": "test-base", "table_id": "test-table",
    }}}, client=client)
    return store, client, records


def test_attachment_update_replaces_only_same_deliverable_and_reuses_record(bitable, tmp_path):
    store, client, records = bitable
    local = tmp_path / "data.xlsx"
    local.write_bytes(b"original")
    created = store.ensure_record(DATE, SHIFT)
    record = _record_for(records, "")
    store.upload_files(DATE, SHIFT, {"A楼_handover.xlsx": local, "H_handover.xlsx": local})
    local.write_bytes(b"revised")
    store.upload_files(DATE, SHIFT, {"A楼_handover.xlsx": local})
    assert store.ensure_record(DATE, SHIFT)["record_id"] == created["record_id"]
    assert record["fields"]["交接班日报"]["link"] == created["record_url"]
    assert {item["name"]: item["file_token"].split(":")[-1] for item in record["fields"][FIELD]} == {
        "H_handover.xlsx": b"original".hex(), "A楼_handover.xlsx": b"revised".hex(),
    }
    client.batch_create_records.assert_called_once()
    client.batch_delete_records.assert_not_called()


def test_failed_transfer_or_stale_generation_never_updates_attachment_field(bitable, tmp_path):
    store, client, records = bitable
    local = tmp_path / "data.xlsx"
    local.write_bytes(b"content")
    store.upload_files(DATE, SHIFT, {"A楼_handover.xlsx": local})
    record = _record_for(records, "")
    original = deepcopy(record)
    client.update_record.reset_mock()
    with pytest.raises(RuntimeError, match="旧版本"):
        store.upload_files(DATE, SHIFT, {"A楼_handover.xlsx": local}, is_current=lambda: False)
    client.upload_attachment_bytes.side_effect = RuntimeError("simulated upload failure")
    with pytest.raises(RuntimeError, match="simulated upload failure"):
        store.upload_files(DATE, SHIFT, {"A楼_handover.xlsx": local})
    assert record == original
    client.update_record.assert_not_called()


def test_attachment_does_not_replace_record_moved_to_another_shift(bitable, tmp_path):
    store, client, records = bitable
    local = tmp_path / "data.xlsx"
    local.write_bytes(b"content")
    existing = store.ensure_record(DATE, SHIFT)
    record = _record_for(records, "")
    record["fields"]["班次"] = "夜班"
    client.update_record.reset_mock()
    with pytest.raises(RuntimeError, match="已变化"):
        store.upload_files(DATE, SHIFT, {"H_handover.xlsx": local}, expected_record_id=existing["record_id"])
    client.update_record.assert_not_called()


def test_duplicate_record_requires_a_verified_previous_link(bitable):
    store, client, records = bitable
    first = store.ensure_record(DATE, SHIFT, "A楼")
    other = deepcopy(records[0])
    other["record_id"] = "rec-duplicate"
    records.append(other)
    client.update_record.reset_mock()
    with pytest.raises(RuntimeError, match="多条匹配记录"):
        store.ensure_record(DATE, SHIFT, "A楼")
    client.update_record.assert_not_called()
    selected = store.ensure_record(DATE, SHIFT, "A楼", preferred_record_url=first["record_url"])
    assert selected["record_id"] == first["record_id"]
    client.batch_create_records.assert_called_once()


def test_attachment_rechecks_business_key_after_write(bitable, tmp_path):
    store, client, records = bitable
    local = tmp_path / "data.xlsx"
    local.write_bytes(b"data")
    store.ensure_record(DATE, SHIFT, "A楼")
    original_update = client.update_record.side_effect

    def update(**kwargs):
        original_update(**kwargs)
        if FIELD in kwargs["fields"]:
            records[0]["fields"].pop(BUILDING_FIELD)

    client.update_record.side_effect = update
    with pytest.raises(RuntimeError, match="楼栋已变化"):
        store.upload_files(DATE, SHIFT, {"A楼_handover.xlsx": local}, building="A楼")


def test_cooldown_is_shared_by_stores_for_the_same_table(bitable, tmp_path):
    store, client, _ = bitable
    config = {"daily_report_bitable_export": {"target": {"app_token": str(tmp_path), "table_id": "test-table"}}}
    first = HandoverAttachmentStore(config, client=client)
    second = HandoverAttachmentStore(config, client=client)
    client.list_fields.side_effect = FeishuBitableRateLimited("rate limited", retry_after=30)
    with pytest.raises(FeishuBitableRateLimited, match="rate limited"):
        first.ensure_record(DATE, SHIFT)
    with pytest.raises(FeishuBitableRateLimited, match="冷却"):
        second.ensure_record(DATE, SHIFT)
    client.list_fields.assert_called_once()


def test_each_floor_publishes_independently_and_only_reuploads_changed_pair(tmp_path, monkeypatch, bitable):
    store, client, records = bitable
    workflow = object.__new__(workflow_module.HandoverDeliveryWorkflowService)
    workflow.config = {}
    workflow.state = HandoverDeliveryStateService({"paths": {"runtime_state_root": tmp_path}})
    sessions = [{"building": building, "session_id": f"{building}|{BATCH}", "batch_key": BATCH,
                 "revision": 1, "confirmed": True} for building in workflow.BUILDINGS]
    workflow.review = SimpleNamespace(
        list_batch_sessions=lambda _: sessions,
        get_session_by_id=lambda target: next(s for s in sessions if s["session_id"] == target),
        get_cloud_batch_fast=lambda _: {},
        register_cloud_batch=Mock(), update_cloud_sheet_sync=Mock(),
    )
    monkeypatch.setattr(workflow_module, "HandoverAttachmentStore", lambda _: store)
    artifacts = {}
    for key in ("log", "capacity", "image", "text"):
        path = tmp_path / key
        path.write_bytes(key.encode())
        artifacts[key] = str(path)

    def ready(session, generation):
        workflow.state.begin(session, generation)
        workflow.state.update(session["session_id"], generation, status="ready",
                              artifacts_ready=True, revision=session["revision"], paths=artifacts)

    assert workflow.publish_ready_batch(BATCH, lambda _: None, building="A楼")["status"] == "pending"
    ready(sessions[0], "first")
    first = workflow.publish_ready_batch(BATCH, lambda _: None, building="A楼")
    assert first["uploaded_buildings"] == ["A楼"]
    assert first["missing_buildings"] == list(workflow.BUILDINGS[1:])
    assert not first["all_buildings_uploaded"]
    # 每楼各自记录：A楼记录只含 A楼 的 2 个文件（handover+capacity）
    assert len(_record_for(records, "A楼")["fields"][FIELD]) == 2

    for row in sessions[1:]:
        ready(row, "first")
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(
            lambda b: workflow.publish_ready_batch(BATCH, lambda _: None, building=b), workflow.BUILDINGS[1:],
        ))
    assert sum(result["all_buildings_uploaded"] for result in results) == 1
    # 5 楼各自一条记录，每条只含本楼 2 个文件（不再全塞一条）
    assert len(records) == 5
    assert all(len(_record_for(records, b)["fields"][FIELD]) == 2 for b in workflow.BUILDINGS)
    assert all(workflow.state.for_session(row)["status"] == "uploaded" for row in sessions)

    c = sessions[2]
    c["revision"] = 2
    client.upload_attachment_bytes.reset_mock()
    pending = workflow.publish_ready_batch(BATCH, lambda _: None)
    assert pending["status"] == "pending" and pending["missing_buildings"] == ["C楼"]
    client.upload_attachment_bytes.assert_not_called()
    ready(c, "second")
    recovered = workflow.publish_ready_batch(BATCH, lambda _: None)
    assert recovered["all_buildings_uploaded"] and recovered["uploaded_buildings"] == ["C楼"]
    assert [call.kwargs["file_name"] for call in client.upload_attachment_bytes.call_args_list] == [
        "C楼_handover.xlsx", "C楼_capacity.xlsx",
    ]

    sessions[0]["revision"] = 2
    assert workflow.state.for_session(sessions[0])["status"] == "stale"
    assert workflow.publish_ready_batch(BATCH, lambda _: None, building="A楼")["status"] == "pending"
    ready(sessions[0], "second")
    client.upload_attachment_bytes.reset_mock()
    assert workflow.publish_ready_batch(BATCH, lambda _: None)["uploaded_buildings"] == ["A楼"]
    assert client.upload_attachment_bytes.call_count == 2
    assert len(_record_for(records, "A楼")["fields"][FIELD]) == 2
    # 5 楼各建一条记录，A楼改版复用原记录不新建
    assert client.batch_create_records.call_count == 5

    original = deepcopy(_record_for(records, "A楼")["fields"][FIELD])
    sessions[0]["revision"] = 3
    ready(sessions[0], "third")
    client.upload_attachment_bytes.side_effect = OSError("mock upload failure")
    failed = workflow.publish_ready_batch(BATCH, lambda _: None, building="A楼")
    assert failed["status"] == "partial_failed"
    assert failed["failed_buildings"][0]["building"] == "A楼"
    assert _record_for(records, "A楼")["fields"][FIELD] == original
    assert workflow.state.for_session(sessions[0])["upload_error"] == "mock upload failure"
    assert all(workflow.state.for_session(row)["status"] == "uploaded" for row in sessions[1:])


@pytest.mark.parametrize("drift", ["date_and_shift", "cleared_building"])
def test_published_floor_is_repaired_without_overwriting_moved_record(tmp_path, monkeypatch, bitable, drift):
    store, client, records = bitable
    workflow = object.__new__(workflow_module.HandoverDeliveryWorkflowService)
    workflow.config = {}
    workflow.state = HandoverDeliveryStateService({"paths": {"runtime_state_root": tmp_path}})
    session = {"building": "A楼", "session_id": f"A楼|{BATCH}", "batch_key": BATCH,
               "revision": 1, "confirmed": True}
    workflow.review = SimpleNamespace(
        list_batch_sessions=lambda _: [session], get_cloud_batch_fast=lambda _: {},
        register_cloud_batch=Mock(), update_cloud_sheet_sync=Mock(return_value=True),
    )
    monkeypatch.setattr(workflow_module, "HandoverAttachmentStore", lambda _: store)
    artifacts = {}
    for key in ("log", "capacity", "image", "text"):
        path = tmp_path / key
        path.write_bytes(key.encode())
        artifacts[key] = str(path)
    workflow.state.begin(session, "first")
    workflow.state.update(session["session_id"], "first", status="ready", artifacts_ready=True, paths=artifacts)
    assert workflow.publish_ready_batch(BATCH, lambda _: None, building="A楼")["status"] == "ok"
    old = records[0]
    if drift == "date_and_shift":
        old["fields"]["日期"] += 86_400_000
        old["fields"]["班次"] = "夜班"
    else:
        old["fields"].pop(BUILDING_FIELD)
    original = deepcopy(old)
    repaired = workflow.publish_ready_batch(BATCH, lambda _: None)
    assert repaired["uploaded_buildings"] == ["A楼"]
    assert repaired["status"] == "pending" and repaired["missing_buildings"] == list(workflow.BUILDINGS[1:])
    assert len(records) == 2 and records[0] == original
    assert records[1]["fields"][BUILDING_FIELD] == "A楼"
    assert records[1]["fields"]["班次"] == "白班"
    assert {file["name"] for file in records[1]["fields"][FIELD]} == {"A楼_handover.xlsx", "A楼_capacity.xlsx"}

    replay = workflow.publish_ready_batch(BATCH, lambda _: None, building="A楼")
    assert replay["status"] == "ok" and not replay["uploaded_buildings"]
    assert client.batch_create_records.call_count == 2
    assert client.upload_attachment_bytes.call_count == 4
    client.batch_delete_records.assert_not_called()


@pytest.mark.parametrize("complete", [False, True])
def test_batch_supplements_only_run_when_all_five_uploaded(complete, tmp_path, monkeypatch):
    service = object.__new__(followup_module.ReviewFollowupTriggerService)
    service.config = {"paths": {"runtime_state_root": tmp_path}}
    service._daily_report_state_service = SimpleNamespace(update_export_state=Mock())
    service._review_service = SimpleNamespace(list_batch_sessions=lambda _: [])
    service._managed_building_cloud_sync_gaps = lambda _: []
    service._maybe_mark_first_full_cloud_sync_completed = Mock()
    service._attach_extra_cloud_sheet_sync_results = Mock(side_effect=lambda **kw: kw["cloud_result"])
    service._run_cabinet_shift_record_export = Mock(return_value={})
    publish = Mock(return_value={"status": "ok", "all_buildings_uploaded": complete, "record_id": "recTest",
                                 "record_url": "https://example.test/base?record=recTest"})
    monkeypatch.setattr(followup_module, "HandoverDeliveryWorkflowService", lambda _: SimpleNamespace(publish_ready_batch=publish))
    service.publish_attachment_delivery(batch_key=BATCH, building="A楼")
    assert publish.call_args.kwargs["building"] == "A楼"
    assert service._attach_extra_cloud_sheet_sync_results.called is complete
    saved = service._daily_report_state_service.update_export_state.call_args.kwargs["daily_report_record_export"]
    assert saved["status"] == ("success" if complete else "pending")


@pytest.mark.parametrize("shift", ["day", "night"])
def test_scheduled_confirmation_prepares_unconfirmed_buildings_before_publishing(monkeypatch, tmp_path, shift):
    service = object.__new__(followup_module.ReviewFollowupTriggerService)
    service.config = {}
    service._cloud_sheet_sync_service = HandoverAttachmentDeliveryService({})
    batch_key = f"{DATE}|{shift}"
    log_file, capacity = tmp_path / "log.xlsx", tmp_path / "capacity.xlsx"
    log_file.write_bytes(b"log")
    capacity.write_bytes(b"capacity")
    rows = [{"building": building, "confirmed": False, "session_id": f"{building}|{batch_key}",
             "output_file": str(log_file), "capacity_output_file": str(capacity), "capacity_status": "success"}
            for building in workflow_module.HandoverDeliveryWorkflowService.BUILDINGS]
    service._review_service = SimpleNamespace(
        list_batch_sessions=lambda key: rows if key == batch_key else [],
        build_batch_key=lambda duty_date, duty_shift: f"{duty_date}|{duty_shift}",
        mark_confirmed=Mock(side_effect=AssertionError("cannot confirm before artifact preparation")),
    )
    calls = []

    def prepare(sessions, emit, *, confirm_unconfirmed):
        assert sessions == rows and confirm_unconfirmed is True
        calls.append("prepare")
        return []

    def publish(*, batch_key, emit_log):
        assert batch_key == f"{DATE}|{shift}"
        calls.append("publish")
        return {"status": "ok", "record_url": "https://example.test/base?record=recTest"}

    monkeypatch.setattr(followup_module, "HandoverDeliveryWorkflowService",
                        lambda _: SimpleNamespace(prepare_sessions=prepare))
    service.publish_attachment_delivery = publish
    result = service.upload_pending_cloud_sheets_for_duty(duty_date=DATE, duty_shift=shift, emit_log=lambda _: None)
    assert calls == ["prepare", "publish"]
    assert result["cloud_sheet_sync"]["status"] == "ok"
    service._review_service.mark_confirmed.assert_not_called()


def test_scheduled_batch_without_sessions_remains_pending(monkeypatch):
    service = object.__new__(followup_module.ReviewFollowupTriggerService)
    service.config = {}
    service._cloud_sheet_sync_service = HandoverAttachmentDeliveryService({})
    service._review_service = SimpleNamespace(list_batch_sessions=lambda _: [])
    prepare = Mock(return_value=[])
    monkeypatch.setattr(followup_module, "HandoverDeliveryWorkflowService",
                        lambda _: SimpleNamespace(prepare_sessions=prepare))
    service.publish_attachment_delivery = Mock(return_value={
        "status": "pending", "missing_buildings": list(workflow_module.HandoverDeliveryWorkflowService.BUILDINGS),
    })
    result = service.upload_pending_cloud_sheets_for_batch(batch_key=BATCH, emit_log=lambda _: None)
    assert result["cloud_sheet_sync"]["status"] == "pending"
    assert result["cloud_sheet_sync"]["missing_buildings"] == ["A楼", "B楼", "C楼", "D楼", "E楼"]


def test_historical_update_repairs_only_selected_floor_without_supplements(monkeypatch):
    service = object.__new__(followup_module.ReviewFollowupTriggerService)
    service.config = {}
    service._cloud_sheet_sync_service = HandoverAttachmentDeliveryService({})
    session = {"building": "A楼", "session_id": f"A楼|{BATCH}", "batch_key": BATCH, "confirmed": True}
    service._review_service = SimpleNamespace(
        get_session_by_id=lambda _: session, get_batch_status=lambda _: {},
    )
    prepare = Mock(return_value=[])
    monkeypatch.setattr(followup_module, "HandoverDeliveryWorkflowService",
                        lambda _: SimpleNamespace(prepare_sessions=prepare))
    service.publish_attachment_delivery = Mock(return_value={"status": "ok", "uploaded_buildings": ["A楼"]})
    log = Mock()
    result = service.force_update_cloud_sheet_for_session(session["session_id"], log)
    assert result["status"] == "ok" and result["uploaded_buildings"] == ["A楼"]
    prepare.assert_called_once_with([session], log)
    service.publish_attachment_delivery.assert_called_once_with(
        batch_key=BATCH, emit_log=log, building="A楼", include_supplements=False,
    )


def test_history_repair_action_is_only_enabled_for_confirmed_history_with_both_files():
    from app.modules.handover_review.api.routes import _build_review_display_state

    def action(*, confirmed=True, latest="new", capacity="capacity.xlsx"):
        return _build_review_display_state(
            building="A楼", latest_session_id=latest, batch_status={}, concurrency={},
            session={"session_id": "old", "confirmed": confirmed,
                     "output_file": "log.xlsx", "capacity_output_file": capacity},
        )["actions"]["update_history_cloud_sync"]

    assert action()["visible"] and action()["allowed"]
    assert not action(confirmed=False)["allowed"]
    assert not action(capacity="")["allowed"]
    assert not action(latest="old")["visible"]


def test_prepared_download_requires_current_generation(monkeypatch, tmp_path):
    from fastapi import HTTPException
    from openpyxl import Workbook
    from app.modules.handover_review.api import routes

    config = {"paths": {"runtime_state_root": tmp_path}}
    session = {"building": "A楼", "session_id": f"A楼|{BATCH}", "batch_key": BATCH,
               "revision": 2, "confirmed": True, "output_file": "审核日志.xlsx"}
    state = HandoverDeliveryStateService(config)
    state.begin(session, "new")
    service = SimpleNamespace(config=config)
    monkeypatch.setattr(routes, "_build_review_session_service", lambda _: service)
    monkeypatch.setattr(routes, "_resolve_building_or_404", lambda *_: "A楼")
    monkeypatch.setattr(routes, "_load_target_session_or_404", lambda *_, **__: session)
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(container=object())))

    with pytest.raises(HTTPException) as pending:
        routes.handover_review_delivery_download("a", request, session["session_id"], "new")
    assert pending.value.status_code == 409
    artifacts = {}
    for name in ("log", "capacity", "image", "text"):
        if name == "log":
            path = tmp_path / "log.xlsx"
            workbook = Workbook()
            workbook.active.title = routes.HANDOVER_LOG_SHEET
            workbook.active["A1"] = "日志"
            routes.apply_handover_log_print_profile(workbook.active, fill_width=True)
            workbook.save(path)
            workbook.close()
        else:
            path = tmp_path / name
            path.write_bytes(b"prepared")
        artifacts[name] = str(path)
    state.update(session["session_id"], "new", status="ready", artifacts_ready=True, revision=2, paths=artifacts)
    with pytest.raises(HTTPException) as stale:
        routes.handover_review_delivery_download("a", request, session["session_id"], "old")
    assert stale.value.status_code == 409
    response = routes.handover_review_delivery_download("a", request, session["session_id"], "new")
    assert Path(response.path) == Path(artifacts["log"])


def test_batch_retry_migrates_legacy_success_instead_of_skipping(monkeypatch, tmp_path):
    service = object.__new__(followup_module.ReviewFollowupTriggerService)
    service.config = {"paths": {"runtime_state_root": tmp_path}}
    service._cloud_sheet_sync_service = HandoverAttachmentDeliveryService(service.config)
    rows = [{"building": "A楼", "session_id": f"A楼|{BATCH}", "confirmed": True, "revision": 3,
             "cloud_sheet_sync": {"status": "success", "synced_revision": 3, "spreadsheet_token": "old_sheet"}}]
    service._review_service = SimpleNamespace(
        list_batch_sessions=lambda _: rows, get_batch_status=lambda _: {},
        get_cloud_batch=lambda _: {"spreadsheet_token": "old_sheet", "spreadsheet_url": "https://example.test/sheets/old"},
    )
    prepare = Mock(return_value=[])
    monkeypatch.setattr(followup_module, "HandoverDeliveryWorkflowService", lambda _: SimpleNamespace(prepare_sessions=prepare))
    service.publish_attachment_delivery = Mock(return_value={"status": "pending", "missing_buildings": ["B楼"]})
    emit = lambda _: None

    summary = service._summarize_cloud_sheet_sync(batch_key=BATCH, sessions=rows)
    assert summary["uploaded_buildings"] == [] and summary["spreadsheet_url"] == ""
    result = service.retry_failed_cloud_sheet_in_batch(BATCH, emit)
    prepare.assert_called_once_with(rows, emit)
    assert result["status"] == "pending"


def test_supplement_reuploads_after_building_generation_changes():
    check = followup_module.ReviewFollowupTriggerService._station_h_sync_complete
    state = {"status": "success", "spreadsheet_token": "bitable:rec", "source_signature": "old"}
    assert check(state, "bitable:rec", "old")
    assert not check(state, "bitable:rec", "new")


def test_h_attachment_creates_batch_and_replaces_only_h_files(bitable, tmp_path):
    from PIL import Image

    store, client, records = bitable
    source = tmp_path / "local.xlsx"
    source.write_bytes(b"mock prepared Excel")
    service = HandoverAttachmentDeliveryService(
        {"cloud_sheet_sync": {"enabled": False}, "daily_report_bitable_export": {"enabled": True}},
        store=store, output_root=tmp_path / "supplement",
    )
    image = tmp_path / "focus.png"
    Image.new("RGB", (200, 300), "white").save(image)
    meta = {"batch_key": BATCH}

    sent = service.sync_station_h_sheet(
        batch_meta=meta, cell_values={"B2": DATE, "F2": "白班"}, duty_focus_image_path=image,
    )

    assert sent["status"] == "success" and sent["duty_focus_image_synced"]
    # H楼附件进「楼栋=H楼」的独立记录，只含 H 的两个文件
    h_record = _record_for(records, "H楼")
    assert h_record["fields"][BUILDING_FIELD] == "H楼"
    assert {item["name"] for item in h_record["fields"][FIELD]} == {"H_handover.xlsx", "H_duty_focus.png"}
    client.batch_create_records.assert_called_once()
    # A楼/110 走各自（无楼栋）记录，与 H楼记录相互独立
    store.upload_files(DATE, SHIFT, {"A楼_handover.xlsx": source, "110_original.xlsx": source})
    other_record = _record_for(records, "")
    other_first = {item["name"]: item["file_token"] for item in other_record["fields"][FIELD]}
    first = {item["name"]: item["file_token"] for item in h_record["fields"][FIELD]}
    second = service.sync_station_h_sheet(
        batch_meta=meta, cell_values={"B2": DATE, "F2": "白班", "C3": "新值班人员"},
        duty_focus_image_path=image,
    )
    assert second["record_id"] == sent["record_id"]  # 复用 H楼记录，不新建
    latest = {item["name"]: item["file_token"] for item in h_record["fields"][FIELD]}
    assert set(latest) == set(first) == {"H_handover.xlsx", "H_duty_focus.png"}
    assert latest["H_handover.xlsx"] != first["H_handover.xlsx"]  # 仅替换 H 正文
    # H 重传不影响其它楼栋记录
    assert {item["name"]: item["file_token"] for item in other_record["fields"][FIELD]} == other_first
    assert client.batch_create_records.call_count == 2  # H楼 + 无楼栋各一条
    client.update_record.reset_mock()
    stale = service.sync_station_h_sheet(
        batch_meta=meta, cell_values={"B2": DATE, "F2": "白班"}, duty_focus_image_path=image, is_current=lambda: False,
    )
    assert stale["status"] == "failed" and "版本已更新" in stale["error"]
    client.update_record.assert_not_called()
    client.update_record.reset_mock()
    rejected = service.sync_station_h_sheet(batch_meta={**meta, "spreadsheet_token": "old_sheet"}, cell_values={"B2": DATE})
    assert rejected["status"] == "failed"
    client.update_record.assert_not_called()


def test_manual_h_upload_uses_saved_content_without_other_building_sessions(bitable, tmp_path, monkeypatch):
    from PIL import Image
    from openpyxl import load_workbook

    store, client, records = bitable
    service = object.__new__(followup_module.ReviewFollowupTriggerService)
    service.config = {}
    service._review_service = SimpleNamespace(
        parse_batch_key=lambda batch: tuple(batch.split("|")),
        list_batch_sessions=Mock(return_value=[]),
        get_cloud_batch=Mock(return_value=None),
        get_outdoor_temperature_state=Mock(return_value={}),
        register_cloud_batch=Mock(),
    )
    selection = {
        "current_people": ["值班甲", "值班乙"], "next_people": ["接班甲", "接班乙"],
        "long_day_people": ["长白甲", "长白乙"], "resolved_source": "current",
        "training_rows": [
            {"cells": {"B": "本班已保存培训"}},
            {"cells": {"B": "第二条培训", "F": "讲师甲"}},
            {"cells": {"B": "第三条培训", "F": "讲师乙"}},
        ],
        "sections": {"新事件处理": [{"cells": {"D": "第一条"}}, {"cells": {"D": "第二条", "H": "值班乙"}}]},
    }
    service._station_h_review_selection_service = SimpleNamespace(
        get_selection=Mock(return_value=selection), resolve_selection=Mock(return_value=selection),
        resolve_operating_readings=Mock(return_value={"B6": 13.17, "G6": 8.62, "B7": 0, "H8": "/", "H9": 82.1}),
    )
    service._cloud_sheet_sync_service = HandoverAttachmentDeliveryService(
        {}, store=store, output_root=tmp_path / "supplement",
    )
    image = tmp_path / "focus.png"
    Image.new("RGB", (200, 300), "white").save(image)
    service._station_h_duty_focus_service = SimpleNamespace(
        build_status=Mock(return_value={"checks": {"H19": "20℃/18℃"}}),
        build_image_document=Mock(return_value={"path": image}),
    )
    training = Mock(side_effect=AssertionError("manual upload must not refresh training"))
    monkeypatch.setattr(followup_module, "TrainingManagementPayloadBuilder", training)

    result = service.publish_station_h_attachment(batch_key=BATCH, historical=True, emit_log=Mock())

    assert result["status"] == "success", result
    assert "机柜汇总已留空" in result["warning"]
    service._station_h_duty_focus_service.build_image_document.assert_called_once()
    assert service._station_h_duty_focus_service.build_image_document.call_args.kwargs["force"] is True
    assert service._station_h_duty_focus_service.build_status.call_args.kwargs["historical"] is True
    service._review_service.register_cloud_batch.assert_called_once()
    assert service._review_service.register_cloud_batch.call_args.kwargs["update_latest"] is False
    assert {item["name"] for item in _record_for(records, "H楼")["fields"][FIELD]} == {"H_handover.xlsx", "H_duty_focus.png"}
    training.assert_not_called()
    workbook = load_workbook(result["source_file"])
    try:
        sheet = workbook["H楼"]
        assert sheet["C3"].value == "值班甲"
        assert sheet["D3"].value == "值班乙"
        assert sheet["B12"].value is None
        assert (sheet["B6"].value, sheet["G6"].value, sheet["B7"].value, sheet["H9"].value) == (13.17, 8.62, 0, 82.1)
        assert (sheet["G7"].value, sheet["H7"].value, sheet["G8"].value) == ("配电室CRAC-01", "电池室CRAC-01", 25.6)
        assert sheet["H8"].value == "/"
        # 值班关注点图片不再嵌入日志表，只作为独立附件（上面已断言记录含 H_duty_focus.png）
        assert len(sheet._images) == 0
        # 新事件处理 2 条记录 → 主表逐行（19、20），不再进「分类续表」
        assert sheet["D19"].value == "第一条"
        assert sheet["D20"].value == "第二条"
        assert sheet["H20"].value == "值班乙"
        # 培训管理 3 条记录 → 主表逐行；因上方新事件插了 1 行，整体顺延到 32/33/34
        assert sheet["B32"].value == "本班已保存培训"
        assert (sheet["B33"].value, sheet["F33"].value) == ("第二条培训", "讲师甲")
        assert (sheet["B34"].value, sheet["F34"].value) == ("第三条培训", "讲师乙")
        # 彻底去掉「分类续表」第二张工作表
        assert "分类续表" not in workbook.sheetnames
    finally:
        workbook.close()


def test_station_h_upload_submits_selected_historical_shift_only(monkeypatch):
    from app.modules.handover_review.api import routes

    start = Mock(return_value={"job_id": "job-h"})
    selected = {"current_people": ["值班甲"]}
    selection_service = SimpleNamespace(get_selection=Mock(return_value=selected),
                                        resolve_operating_readings=Mock(return_value={}))
    monkeypatch.setattr(routes, "_handover_cfg", lambda _: {})
    monkeypatch.setattr(routes, "_start_handover_background_job", start)
    monkeypatch.setattr(routes, "_build_station_h_review_selection_service", lambda _: selection_service)
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(container=object())))

    payload = {"duty_date": "2026-11-08", "duty_shift": "night"}
    result = routes.handover_review_station_h_upload(request, payload)

    assert result["job"]["job_id"] == "job-h"
    assert start.call_args.kwargs["worker_payload"] == {
        "batch_key": "2026-11-08|night", "manual_upload": True, "historical": True,
    }
    dedupe_key = start.call_args.kwargs["dedupe_key"]
    assert dedupe_key.startswith("handover:station-h-upload:2026-11-08|night:")
    routes.handover_review_station_h_upload(request, payload)
    assert start.call_args.kwargs["dedupe_key"] == dedupe_key
    selected["current_people"] = ["值班乙"]
    routes.handover_review_station_h_upload(request, payload)
    assert start.call_args.kwargs["dedupe_key"] != dedupe_key
    updated_key = start.call_args.kwargs["dedupe_key"]
    selection_service.resolve_operating_readings.return_value = {"B7": 15}
    routes.handover_review_station_h_upload(request, payload)
    assert start.call_args.kwargs["dedupe_key"] != updated_key
    assert start.call_args.kwargs["resource_keys"] == ["handover_station_h:2026-11-08|night"]
    with pytest.raises(routes.HTTPException) as error:
        routes.handover_review_station_h_upload(request, {"duty_date": "2026-11-31", "duty_shift": "night"})
    assert error.value.status_code == 400
    assert start.call_count == 4


def test_ae_upload_supplements_no_longer_trigger_h_attachment():
    service = object.__new__(followup_module.ReviewFollowupTriggerService)
    service._cloud_sheet_sync_service = object.__new__(HandoverAttachmentDeliveryService)
    service._attach_station_h_sync_result_after_final_building_upload = Mock()
    passthrough = lambda **kwargs: kwargs["cloud_result"]
    service._attach_abcdeh_work_content_sync_result_after_final_building_upload = Mock(side_effect=passthrough)
    service._attach_station_110_transformer_bitable_result = Mock(side_effect=passthrough)
    service._attach_station_110_sync_result = Mock(side_effect=passthrough)

    service._attach_extra_cloud_sheet_sync_results_locked(
        batch_key=BATCH, sessions=[], cloud_result={"status": "ok"}, emit_log=Mock(),
    )
    service._attach_station_h_sync_result_after_final_building_upload.assert_not_called()
    service._attach_abcdeh_work_content_sync_result_after_final_building_upload.assert_called_once()
    service._attach_station_110_transformer_bitable_result.assert_called_once()
    service._attach_station_110_sync_result.assert_called_once()


def test_building_text_maps_station_labels():
    text = HandoverDailyReportBitableExportService._building_text
    assert text("A楼") == "A楼" and text("H楼") == "H楼"
    assert text("110") == "110站" and text("110站") == "110站" and text("110KV") == "110站"
    assert text("") == "" and text(None) == ""


def test_each_building_uploads_into_its_own_record_with_building_field(bitable, tmp_path):
    """按楼栋拆分：每楼 ensure_record/upload_files 各自建一条带「楼栋」单选值的记录，互不混淆。"""
    store, client, records = bitable
    local = tmp_path / "data.xlsx"
    local.write_bytes(b"payload")

    created = {}
    for building in ("A楼", "H楼", "110站"):
        created[building] = store.ensure_record(DATE, SHIFT, building)
        store.upload_files(DATE, SHIFT, {f"{building}_handover.xlsx": local}, building=building)

    # 三条记录各不相同，且各带正确「楼栋」单选文本
    ids = {created[b]["record_id"] for b in created}
    assert len(ids) == 3
    for building in ("A楼", "H楼", "110站"):
        record = _record_for(records, building)
        assert record["fields"][BUILDING_FIELD] == building
        assert record["record_id"] == created[building]["record_id"]
        # 各楼记录只含本楼文件
        assert {item["name"] for item in record["fields"][FIELD]} == {f"{building}_handover.xlsx"}
        # 各楼日报链接指向自己的记录
        assert record["fields"]["交接班日报"]["link"] == created[building]["record_url"]

    # 110 内部标识 "110" 规范到 "110站" 记录（同一条，不新建）
    assert store.ensure_record(DATE, SHIFT, "110")["record_id"] == created["110站"]["record_id"]
    # 无楼栋（building=""）为另一条独立记录，不与任何楼栋记录混淆
    none_record = store.ensure_record(DATE, SHIFT, "")
    assert none_record["record_id"] not in ids
    assert str(_record_for(records, "")["fields"].get(BUILDING_FIELD, "") or "") == ""


def test_upload_files_rejects_record_whose_building_changed(bitable, tmp_path):
    """目标记录的「楼栋」在上传期间被改动时拒绝覆盖，避免写错楼记录。"""
    store, client, records = bitable
    local = tmp_path / "data.xlsx"
    local.write_bytes(b"payload")
    existing = store.ensure_record(DATE, SHIFT, "A楼")
    _record_for(records, "A楼")["fields"][BUILDING_FIELD] = "B楼"  # 记录被改成别的楼栋
    client.update_record.reset_mock()
    with pytest.raises(RuntimeError, match="楼栋已变化"):
        store.upload_files(DATE, SHIFT, {"A楼_handover.xlsx": local}, building="A楼",
                           expected_record_id=existing["record_id"])
    client.update_record.assert_not_called()
