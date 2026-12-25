from datetime import datetime, timedelta
from unittest.mock import Mock

import pytest

from app.modules.shared_bridge.service import shared_bridge_runtime_service as bridge


NOW = datetime(2026, 12, 25, 8, 20)


@pytest.fixture
def runtime(monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls):
            return NOW

    monkeypatch.setattr(bridge, "datetime", Clock)
    monkeypatch.setattr(bridge, "time", Mock(monotonic=Mock(return_value=100)))
    service = bridge.SharedBridgeRuntimeService.__new__(bridge.SharedBridgeRuntimeService)
    service._job_service = Mock()
    service._waiting_job_cache_probe_log_markers = {}
    service._emit_system_log = Mock()
    service.create_http_bridge_task = Mock(return_value={"task_id": "new-task"})
    service._try_resume_branch_power_waiting_job_from_cache = Mock(return_value=False)
    return service


def _job():
    return {"job_id": "waiting", "bridge_task_id": "old-task", "created_at": str(NOW - timedelta(minutes=20)),
            "submitted_by": "scheduler", "wait_reason": "waiting:shared_bridge"}


def _task(feature, **request):
    return {"task_id": "old-task", "feature": feature, "request": request, "status": "failed",
            "updated_at": str(NOW - timedelta(minutes=2)), "error": "动环接口请求失败: ConnectionError",
            "stages": [{"role_target": "internal", "status": "failed"}, {"role_target": "external", "started_at": ""}]}


@pytest.mark.parametrize("feature,source_request,expected", [
    ("handover_cache_fill", {"continuation_kind": "handover", "duty_date": "2026-12-24", "duty_shift": "night", "buildings": ["E楼"]},
     {"duty_date": "2026-12-24", "duty_shift": "night", "buildings": ["E楼"]}),
    ("alarm_event_upload", {"target_bucket_key": "2026-12-25 08", "required_query_end": "2026-12-25 08:00:00"},
     {"target_bucket_key": "2026-12-25 08", "required_query_end": "2026-12-25 08:00:00"}),
    ("wet_bulb_collection", {"target_bucket_key": "2026-12-25 08", "buildings": ["A楼"]},
     {"target_bucket_key": "2026-12-25 08", "buildings": ["A楼"]}),
    ("branch_power_upload", {"target_business_date": "2026-12-24", "download_buildings": ["B楼"], "upload_buildings": ["A楼", "B楼"]},
     {"target_business_date": "2026-12-24", "download_buildings": ["B楼"], "upload_buildings": ["A楼", "B楼"]}),
])
def test_failed_capture_keeps_same_job_and_window(runtime, feature, source_request, expected):
    job = {**_job(), "feature": feature}
    task = _task(feature, **source_request)
    runtime._job_service.list_jobs.return_value = [job]
    runtime._job_service.load_job_stage_payload.return_value = {}
    runtime.get_task = Mock(return_value=task)
    runtime._reconcile_waiting_jobs()
    runtime.create_http_bridge_task.assert_not_called()
    bridge.time.monotonic.return_value = 161
    runtime._reconcile_waiting_jobs()
    runtime._reconcile_waiting_jobs()
    runtime.create_http_bridge_task.assert_called_once()
    kwargs = runtime.create_http_bridge_task.call_args.kwargs["bridge_kwargs"]
    assert {key: kwargs[key] for key in expected} == expected
    assert kwargs["resume_job_id"] == "waiting"
    runtime._job_service.bind_bridge_task.assert_called_once_with("waiting", "new-task")
    runtime._job_service.fail_waiting_job.assert_not_called()


def test_no_retry_for_permanent_stale_or_postwrite_failure(runtime):
    job = _job()
    task = _task("alarm_event_upload")
    assert not runtime._retry_temporary_collection_failure(job, {**task, "error": "动环接口认证失败 HTTP 403"}, "failed")
    assert not runtime._retry_temporary_collection_failure(job, {**task, "stages": [task["stages"][0],
        {"role_target": "external", "started_at": str(NOW)}]}, "failed")
    assert not runtime._retry_temporary_collection_failure({**job, "created_at": str(NOW - timedelta(hours=2))}, task, "failed")
    assert runtime._retry_temporary_collection_failure(job, {**task, "updated_at": str(NOW)}, "failed")
    runtime.create_http_bridge_task.assert_not_called()


@pytest.mark.parametrize("status", ["failed", "success"])
def test_scheduled_wet_bulb_never_uploads_after_hour_changes(runtime, status):
    runtime._job_service.list_jobs.return_value = [{**_job(), "feature": "wet_bulb_collection_run"}]
    runtime.get_task = Mock(return_value={**_task("wet_bulb_collection", target_bucket_key="2026-12-25 07"), "status": status})
    runtime._reconcile_waiting_jobs()
    runtime._job_service.cancel_job.assert_called_once_with("waiting")
    runtime._job_service.resume_waiting_worker_job.assert_not_called()
    runtime.create_http_bridge_task.assert_not_called()
