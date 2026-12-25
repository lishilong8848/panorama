from __future__ import annotations

from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from fastapi import HTTPException
from openpyxl import Workbook, load_workbook

from app.modules.handover_review.api import routes
from handover_log_module.service.capacity_report_image_delivery_service import CapacityReportImageDeliveryService
from handover_log_module.service.handover_capacity_report_service import HandoverCapacityReportService


def test_capacity_download_snapshot_requires_current_inputs_and_file(tmp_path, monkeypatch):
    path = tmp_path / "capacity.xlsx"
    path.write_bytes(b"first")
    service = HandoverCapacityReportService({})
    live = {"inputs": "same"}
    monkeypatch.setattr(service, "download_inputs_signature", lambda **_: live["inputs"])
    monkeypatch.setattr(
        "handover_log_module.service.handover_capacity_report_service.time",
        type("Clock", (), {"time": staticmethod(lambda: 110)})(),
    )
    snapshot = {"revision": 7, "inputs": "same", "file": service._capacity_file_fingerprint(str(path)), "verified_at": 100}
    matches = service.download_snapshot_matches
    assert matches(snapshot, revision=7, output_file=str(path))
    assert not matches(snapshot, revision=8, output_file=str(path))
    assert not matches({**snapshot, "verified_at": 1}, revision=7, output_file=str(path))
    live["inputs"] = "changed"
    assert not matches(snapshot, revision=7, output_file=str(path))
    live["inputs"] = "same"
    path.write_bytes(b"new file")
    assert not matches(snapshot, revision=7, output_file=str(path))
from handover_log_module.service.handover_delivery_state_service import HandoverDeliveryStateService
from handover_log_module.service.handover_xlsx_write_queue_service import HandoverXlsxWriteQueueService


def test_incomplete_overlay_does_not_modify_existing_report(tmp_path) -> None:
    path = tmp_path / "capacity.xlsx"
    workbook = Workbook()
    workbook.active["A1"] = "original"
    workbook.save(path)
    workbook.close()

    result = HandoverCapacityReportService({}).sync_overlay_for_existing_report_from_cells(
        building="A楼",
        duty_date="2026-08-13",
        duty_shift="day",
        handover_cells={},
        capacity_output_file=str(path),
        emit_log=lambda _text: None,
    )

    assert result["status"] == "pending_input"
    checked = load_workbook(path)
    try:
        assert checked.active["A1"].value == "original"
    finally:
        checked.close()


def test_overlay_does_not_save_unchanged_workbook(tmp_path, monkeypatch):
    path = tmp_path / "capacity.xlsx"
    service = HandoverCapacityReportService({})
    workbook = Workbook()
    workbook.active.merge_cells("B1:C1")
    workbook.save(path)
    workbook.close()

    overlay = {"C1": "measured", "D1": ""}
    monkeypatch.setattr(service, "_validate_capacity_overlay_inputs", lambda *_: (True, ""))
    monkeypatch.setattr(service, "_build_capacity_overlay_values", lambda **_: dict(overlay))
    monkeypatch.setattr(service, "_build_load_rate_values_for_sheet", lambda *_, **__: ({}, "", {}))
    monkeypatch.setattr(service, "_inject_capacity_water_reserve_value", lambda *_, **__: None)

    def sync():
        return service.sync_overlay_for_existing_report_from_cells(
            building="A楼", duty_date="2026-08-13", duty_shift="day",
            handover_cells={}, capacity_output_file=str(path), shared_110kv={}, emit_log=lambda _: None,
        )

    assert sync()["status"] == "ready"
    before = (path.read_bytes(), path.stat().st_mtime_ns)
    assert sync()["status"] == "ready"
    assert (path.read_bytes(), path.stat().st_mtime_ns) == before
    overlay["C1"] = "updated"
    assert sync()["status"] == "ready"
    checked = load_workbook(path)
    try:
        assert checked.active["B1"].value == "updated"
    finally:
        checked.close()


@pytest.mark.parametrize("building,power", [("B楼", None), ("E楼", None), ("E楼", 2500), ("B楼", 0), ("E楼", "=A12+A13")])
def test_optional_average_power_does_not_block_valid_overlay(tmp_path, monkeypatch, building, power):
    path = tmp_path / "capacity.xlsx"
    workbook = Workbook()
    workbook.active["G12"] = power
    workbook.active["J13"] = 0.9
    workbook.active["M13"] = 0.3
    workbook.save(path)
    workbook.close()
    service = HandoverCapacityReportService({})
    monkeypatch.setattr(service, "_build_capacity_overlay_values", lambda **_: {"U15": "18"})
    monkeypatch.setattr(service, "_load_previous_capacity_load_rates", lambda **_: ({12: 0.2}, ""))
    result = service.sync_overlay_for_existing_report_from_cells(
        building=building, duty_date="2026-12-24", duty_shift="night", capacity_output_file=str(path),
        handover_cells={"H6": 18, "F8": "西区20/东区22", "B6": 1.2, "D6": 123, "F6": 100, "B13": 20, "D13": 10},
        shared_110kv={}, emit_log=lambda _: None,
    )
    assert result["status"] == "ready"
    checked = load_workbook(path)
    try:
        sheet = checked.active
        assert sheet["G12"].value == power and sheet["U15"].value == "18"
        assert sheet["J13"].value == sheet["M13"].value == "/"
        if isinstance(power, int):
            assert sheet["J12"].value == pytest.approx(power / 10000)
            assert sheet["M12"].value == pytest.approx(power / 10000 - 0.2)
        else:
            assert sheet["J12"].value == sheet["M12"].value == "/"
            assert set(result["capacity_load_rates"]) == {"updated_at"}
    finally:
        checked.close()


def test_partial_review_inputs_keep_good_values_and_surface_exact_missing_cells(tmp_path, monkeypatch):
    path = tmp_path / "capacity.xlsx"
    workbook = Workbook()
    workbook.active["U15"] = 99  # An old value must not be silently retained after the current input goes missing.
    workbook.save(path)
    workbook.close()
    service = HandoverCapacityReportService({})
    monkeypatch.setattr(service, "_a_building_outdoor_cells_for_capacity", lambda **_: {})
    monkeypatch.setattr(service, "_query_capacity_water_summary", lambda **_: {})
    monkeypatch.setattr(service, "query_total_electricity_summary", lambda **_: {})
    monkeypatch.setattr(service, "_fetch_weather_payload_for_duty_date", lambda **_: {})
    inputs = dict(building="E楼", duty_date="2026-12-24", duty_shift="night", capacity_output_file=str(path),
                  handover_cells={"B13": 20, "D13": 7, "F8": "西区20/东区/", "C3": "当班", "G3": "接班"},
                  shared_110kv={}, emit_log=lambda _: None)
    assert service.sync_overlay_for_existing_report_from_cells(**inputs)["status"] == "ready"
    signature = service.build_capacity_overlay_signature(**inputs)
    assert signature["valid"]
    assert {"H6", "F8", "B6", "D6", "F6"} <= signature["missing_cells"]["交接班日志"].keys()
    missing = signature["missing_cells"]["容量报表"]
    assert {"U15", "AD23", "V62", "O62", "S62", "G12", "J12", "M12"} <= missing.keys()
    assert "AD22" not in missing and "AC58" not in missing
    image_service = SimpleNamespace(_configured_sheet_name=lambda: "Sheet")
    CapacityReportImageDeliveryService._validate_capacity_workbook_ready_for_image(
        image_service, source_path=path, signature_info=signature, emit_log=lambda _: None,
    )
    checked = load_workbook(path)
    try:
        assert checked.active["U15"].value == checked.active["AD23"].value == "/"
        assert checked.active["AD22"].value == "20"
        assert int(checked.active["AC58"].value) == 7
    finally:
        checked.close()


def test_delivery_overlay_keeps_its_inputs_when_an_autosave_overlay_is_queued(tmp_path, monkeypatch):
    queue = HandoverXlsxWriteQueueService({"_global_paths": {"runtime_state_root": str(tmp_path)}})
    monkeypatch.setattr(queue, "_start_worker", lambda _building: None)
    session = {"building": "A楼", "session_id": "A楼|2026-11-09|night", "capacity_output_file": "capacity.xlsx"}
    delivery = queue.enqueue_capacity_overlay_sync(
        session, tracked_cells={"H6": "12"}, use_saved_shared_110kv=True, expected_document_revision=3,
    )
    autosave = queue.enqueue_capacity_overlay_sync(session, tracked_cells={"H6": "13"})
    assert delivery["job_id"] != autosave["job_id"]
    saved = queue._store("A楼").get_xlsx_write_job(delivery["job_id"])
    assert saved["payload"]["tracked_cells"]["H6"] == "12"
    assert saved["payload"]["expected_document_revision"] == 3


def test_delivery_pending_inputs_report_missing_cells_without_modifying_capacity(tmp_path):
    path = tmp_path / "capacity.xlsx"
    path.write_bytes(b"unmodified workbook")
    session = {"building": "A楼", "session_id": "A楼|2026-11-09|night", "revision": 3,
               "capacity_output_file": str(path)}
    review = SimpleNamespace(get_saved_substation_110kv_block=lambda **_: {}, update_capacity_sync=Mock())
    document_state = SimpleNamespace(load_document=lambda _, **_kwargs: ({}, session))
    queue = HandoverXlsxWriteQueueService({}, review_service=review, document_state=document_state)

    with pytest.raises(RuntimeError, match="缺少H6.*补齐并保存"):
        queue._execute_capacity_overlay(session=session, payload={
            "use_saved_shared_110kv": True, "expected_document_revision": 3,
        })
    assert review.update_capacity_sync.call_args.kwargs["capacity_sync"]["status"] == "pending_input"
    assert path.read_bytes() == b"unmodified workbook"

    review.update_capacity_sync.reset_mock()
    with pytest.raises(RuntimeError, match="审核文档已变更"):
        queue._execute_capacity_overlay(session=session, payload={"expected_document_revision": 2})
    review.update_capacity_sync.assert_not_called()


def test_prepare_admission_reports_missing_fields_without_starting_job(monkeypatch):
    service = Mock()
    state = Mock()
    state.for_session.return_value = {"status": "idle", "artifacts_ready": False}
    state.ACTIVE = set()
    target = {"building": "E楼", "session_id": "E楼|2026-12-24|night", "revision": 7}
    jobs = Mock()
    jobs.find_active_job_by_dedupe_key.return_value = None
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(container=SimpleNamespace(job_service=jobs))))
    monkeypatch.setattr(routes, "_build_review_session_service", Mock(return_value=service))
    monkeypatch.setattr(routes, "_resolve_building_or_404", Mock(return_value="E楼"))
    monkeypatch.setattr(routes, "_ensure_latest_session_actionable_or_400", Mock())
    monkeypatch.setattr(routes, "_ensure_session_lock_held_or_409", Mock())
    monkeypatch.setattr(routes, "_load_target_session_or_404", Mock(return_value=target))
    monkeypatch.setattr(routes, "_review_document_revision_from_store", Mock(return_value=7))
    monkeypatch.setattr(routes, "_handover_cfg", Mock(return_value={}))
    monkeypatch.setattr(routes, "HandoverDeliveryStateService", Mock(return_value=state))
    monkeypatch.setattr(routes, "attachment_record_lock", lambda *_, **__: nullcontext())
    saved_document = Mock()
    saved_document.get_document.return_value = {"revision": 7, "document": {}}
    monkeypatch.setattr(routes, "ReviewBuildingDocumentStore", Mock(return_value=saved_document))
    submit = Mock()
    monkeypatch.setattr(routes, "_start_handover_background_job", submit)
    with pytest.raises(HTTPException) as exc:
        routes.handover_review_prepare_delivery("e", request, {"session_id": target["session_id"], "base_revision": 7})
    assert exc.value.status_code == 409 and "H6（供油可用时长）" in exc.value.detail
    submit.assert_not_called()


def test_prepare_failure_does_not_display_as_attachment_upload_failure():
    prepare_error = {"status": "failed", "error": "capacity input missing", "artifacts_ready": False}
    assert HandoverDeliveryStateService.sync_view(prepare_error, {})["status"] == "idle"
    upload_error = {"status": "ready", "upload_error": "remote upload failed", "artifacts_ready": True}
    assert HandoverDeliveryStateService.sync_view(upload_error, {})["error"] == "remote upload failed"
