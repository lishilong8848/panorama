import asyncio
from types import SimpleNamespace

import pytest

from app.core.app_state import AppStateRepository
from app.modules.handover_review.api import routes as review_routes
from handover_log_module.repository.shift_roster_repository import ShiftRosterRepository
from handover_log_module.service.station_h_review_selection_service import (
    STATION_H_REVIEW_NAMESPACE,
    StationHReviewSelectionService,
    station_h_build_batch_key,
)


def _service(tmp_path):
    repository = AppStateRepository(app_dir=tmp_path)
    repository.ensure_ready()
    return StationHReviewSelectionService({}, app_state_repository=repository), repository


@pytest.mark.parametrize("bad_json", ["{", "", "[]"])
def test_invalid_saved_review_is_not_an_absent_shift(tmp_path, bad_json):
    service, repo = _service(tmp_path)
    key = "2026-11-11|day"
    assert service.get_selection("2026-11-11", "day") is None
    with repo.connect() as conn:
        conn.execute("INSERT INTO runtime_kv(namespace,key,payload_json,updated_at) VALUES (?,?,?,?)",
                     (STATION_H_REVIEW_NAMESPACE, key, bad_json, "now"))
    for shift in ("day", "night"):  # 当班读取和从上一班继承均不能吞掉读取错误。
        with pytest.raises(RuntimeError, match="H楼审核数据读取失败"):
            service.resolve_selection(duty_date="2026-11-11", duty_shift=shift)
    assert repo.get_runtime_kv(STATION_H_REVIEW_NAMESPACE, key) == ({} if not bad_json else None)


def test_operating_readings_persist_and_carry_only_equipment(tmp_path):
    service, _ = _service(tmp_path)
    service.save_selection(duty_date="2026-11-11", duty_shift="day",
                           current_people="张宇航", next_people="张岳军", long_day_people=[])
    assert service.resolve_operating_readings("2026-11-10", "night") == {}
    service.save_operating_readings("2026-11-11", "day", {"B6": "13.17", "G6": "8.62", "B7": 0, "G8": 25.6})
    service.save_operating_readings("2026-11-11", "day", {"H9": 81.6})
    service.save_operating_readings("2026-11-11", "night", {"B7": 9, "H9": None})
    restarted = StationHReviewSelectionService({}, app_state_repository=AppStateRepository(app_dir=tmp_path))
    assert restarted.resolve_operating_readings("2026-11-11", "day") == {
        "B6": 13.17, "G6": 8.62, "B7": 0, "G8": 25.6, "H9": 81.6,
    }
    assert restarted.resolve_operating_readings("2026-11-12", "day") == {"B7": 9, "G8": 25.6, "H9": None}
    assert restarted.get_selection("2026-11-11", "day")["current_people"] == ["张宇航"]
    values = restarted.save_operating_readings("2026-11-11", "day", {"B6": None})
    assert "B6" not in values and values["G6"] == 8.62


def test_crac_numbers_and_slashes_carry_across_shifts_and_restart(tmp_path):
    service, _ = _service(tmp_path)
    saved_day = {"G8": 25.6, "G9": "/", "H8": "/", "H9": 0}
    assert service.save_operating_readings("2026-11-11", "day", {**saved_day, "H8": " / "}) == saved_day
    assert service.resolve_operating_readings("2026-11-11", "night") == saved_day
    saved_night = {"G8": "/", "G9": "/", "H8": 25.4, "H9": "/"}
    assert service.save_operating_readings("2026-11-11", "night", {"G8": "/", "H8": "25.4", "H9": "/"}) == saved_night
    restarted = StationHReviewSelectionService({}, app_state_repository=AppStateRepository(app_dir=tmp_path))
    assert restarted.resolve_operating_readings("2026-11-12", "day") == saved_night
    assert restarted.resolve_operating_readings("2026-11-11", "day") == saved_day


@pytest.mark.parametrize("changes", [
    {"B7": 101}, {"B9": -1}, {"G8": float("nan")}, {"B6": True}, {"B10": 0},
    {"B6": "/"}, {"B7": "/"}, {"H9": 101}, {"G8": "//"},
])
def test_operating_readings_reject_invalid_patch_without_partial_save(tmp_path, changes):
    service, _ = _service(tmp_path)
    with pytest.raises(ValueError):
        service.save_operating_readings("2026-11-11", "day", {"H8": 25.4, **changes})
    assert service.resolve_operating_readings("2026-11-11", "day") == {}


def test_h_readings_save_returns_same_shift_shared_fallback(tmp_path, monkeypatch):
    service, _ = _service(tmp_path)
    container = object()
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(container=container)))
    shared = {"B7": "13.17", "D7": "8.62"}
    monkeypatch.setattr(review_routes, "_handover_cfg", lambda _: {})
    monkeypatch.setattr(review_routes, "_build_station_h_review_selection_service", lambda _: service)
    monkeypatch.setattr(review_routes, "_build_review_session_service", lambda _: SimpleNamespace(
        get_outdoor_temperature_state=lambda **_: {"shared_blocks": {"outdoor_temperature": {"cells": shared}}},
    ))
    data = {"duty_date": "2026-11-11", "duty_shift": "day"}
    save = review_routes.handover_review_station_h_save_operating_readings
    payload = asyncio.run(save(request, {**data, "changes": {"G6": "9.3", "B7": 0, "H8": "/"}}))
    assert payload["temperature_overrides"] == ["G6"]
    assert payload["values"]["B6"] == "13.17"
    assert payload["values"]["G6"] == 9.3
    assert payload["values"]["B7"] == 0
    assert payload["values"]["G8"] == 25.6
    assert payload["values"]["H8"] == "/"
    assert asyncio.run(save(request, {**data, "changes": {"G6": None}}))["values"]["G6"] == "8.62"
    assert shared == {"B7": "13.17", "D7": "8.62"}


def test_save_selection_filters_long_day_people_from_duty_fields(tmp_path):
    service, _repository = _service(tmp_path)

    saved = service.save_selection(
        duty_date="2026-06-09",
        duty_shift="day",
        current_people="张宇航 梅冰冰",
        next_people="马进宇 张岳军",
        long_day_people="梅冰冰 马进宇 李苏琪",
    )

    assert saved["current_people"] == ["张宇航"]
    assert saved["next_people"] == ["张岳军"]
    assert saved["long_day_people"] == ["梅冰冰", "马进宇", "李苏琪"]
    assert saved["current_people_text"] == "张宇航"
    assert saved["next_people_text"] == "张岳军"


def test_training_survives_new_service_and_people_only_save(tmp_path):
    service, repository = _service(tmp_path)
    rows = [{"row_id": "training:test", "cells": {"B": "培训", "D": "17：30-18：00", "E": "理论", "F": "讲师", "G": "甲、乙"}}]
    service.save_selection(duty_date="2026-10-27", duty_shift="day", current_people="甲", next_people="乙", long_day_people=[], training_rows=rows)
    restarted = StationHReviewSelectionService({}, app_state_repository=repository)
    assert restarted.get_selection("2026-10-27", "day")["training_rows"] == rows
    saved = restarted.save_selection(duty_date="2026-10-27", duty_shift="day", current_people="甲", next_people="丙", long_day_people=[])
    assert saved["training_rows"] == rows


def test_auto_training_append_preserves_saved_people_and_manual_edits(tmp_path):
    service, _repository = _service(tmp_path)
    original = [{"row_id": "training:1", "cells": {"B": "手工改名", "G": "手工人员"}}]
    service.save_selection(duty_date="2026-10-27", duty_shift="day", current_people="已保存甲", next_people="已保存乙", long_day_people=[], training_rows=original)
    result = service.save_selection(duty_date="2026-10-27", duty_shift="day", current_people="旧甲", next_people="旧乙", long_day_people=[],
                                    training_rows=[{"row_id": "training:1", "cells": {"B": "接口名称"}}, {"row_id": "training:2", "cells": {"B": "新增"}}], append_training_only=True)
    assert result["current_people"] == ["已保存甲"]
    assert result["next_people"] == ["已保存乙"]
    assert result["training_rows"][0]["cells"]["B"] == "手工改名"
    assert len(result["training_rows"]) == 2


def test_get_selection_sanitizes_legacy_dirty_payload(tmp_path):
    service, repository = _service(tmp_path)
    key = station_h_build_batch_key("2026-06-09", "night")
    repository.put_runtime_kv(
        STATION_H_REVIEW_NAMESPACE,
        key,
        {
            "duty_date": "2026-06-09",
            "duty_shift": "night",
            "batch_key": key,
            "current_people": ["祁金鹰", "高荣"],
            "next_people_text": "李苏琪 张宇航",
            "long_day_people_text": "高荣 李苏琪",
            "source": "manual",
        },
    )

    selection = service.get_selection("2026-06-09", "night")

    assert selection["current_people"] == ["祁金鹰"]
    assert selection["next_people"] == ["张宇航"]
    assert selection["long_day_people"] == ["高荣", "李苏琪"]
    assert selection["current_people_text"] == "祁金鹰"
    assert selection["next_people_text"] == "张宇航"


def test_duty_focus_is_persisted_and_preserved_when_only_people_are_saved(tmp_path):
    service, _repository = _service(tmp_path)
    focus = {
        "date_text": "2026-08-12",
        "shift": "day",
        "rows": [{"building": "A楼", "modes": {"1": "制冷"}, "change_note": "2#→1#"}],
        "checks": {"11": "√", "19": "27.7℃/25.8℃"},
        "signatures": {"handover": {"selection_id": "table:record"}},
    }

    service.save_selection(
        duty_date="2026-08-12",
        duty_shift="day",
        current_people="张宇航",
        next_people="张岳军",
        long_day_people="李苏琪",
        duty_focus=focus,
    )
    service.save_selection(
        duty_date="2026-08-12",
        duty_shift="day",
        current_people="祁金鹰",
        next_people="张岳军",
        long_day_people="李苏琪",
    )

    loaded = service.get_selection("2026-08-12", "day")
    assert loaded["current_people"] == ["祁金鹰"]
    assert loaded["duty_focus"] == focus


def test_shift_roster_cache_only_does_not_call_feishu(tmp_path, monkeypatch):
    repository = ShiftRosterRepository(
        {"_global_paths": {"runtime_state_root": str(tmp_path)}}
    )

    def _unexpected_remote_call(_cfg):
        raise AssertionError("cache-only status lookup must not create a Feishu client")

    monkeypatch.setattr(repository, "_new_client", _unexpected_remote_call)

    assignment = repository.query_assignment(
        building="H楼",
        duty_date="2026-08-12",
        duty_shift="day",
        emit_log=lambda _message: None,
        allow_remote=False,
    )

    assert assignment.source_records == 0
    assert assignment.current_people == ""
    assert assignment.next_people == ""


def test_station_h_status_returns_pending_without_remote_lookup(monkeypatch):
    monkeypatch.setattr(review_routes, "_is_current_handover_duty_context", lambda **_kw: True)
    class _SelectionService:
        @staticmethod
        def get_selection(_duty_date, _duty_shift):
            return None

        @staticmethod
        def resolve_selection(*, duty_date, duty_shift):
            return {
                "duty_date": duty_date,
                "duty_shift": duty_shift,
                "current_people": [],
                "next_people": [],
                "long_day_people": [],
                "source": "",
            }

    observed = {}
    monkeypatch.setattr(review_routes, "_handover_cfg", lambda _container: {})
    monkeypatch.setattr(
        review_routes,
        "_build_station_h_review_selection_service",
        lambda _container: _SelectionService(),
    )

    def _cache_only_candidates(
        _container,
        *,
        handover_cfg,
        duty_date,
        duty_shift,
        allow_remote,
    ):
        observed["allow_remote"] = allow_remote
        return [], [], [], "", 0

    monkeypatch.setattr(
        review_routes,
        "_station_h_roster_candidate_people",
        _cache_only_candidates,
    )
    monkeypatch.setattr(
        review_routes,
        "_schedule_station_h_roster_refresh",
        lambda *_args, **_kwargs: True,
    )

    payload = review_routes._station_h_status_payload(
        object(),
        duty_date="2026-08-12",
        duty_shift="day",
    )

    assert observed["allow_remote"] is False
    assert payload["ok"] is True
    assert payload["candidate_source"]["refresh_pending"] is True
    assert payload["candidate_source"]["refreshing"] is True
    assert payload["candidate_source"]["retry_after_ms"] == 4000


def test_station_h_roster_background_refresh_is_deduplicated(monkeypatch):
    submitted = []

    class _Executor:
        @staticmethod
        def submit(callback):
            submitted.append(callback)
            return object()

    monkeypatch.setattr(review_routes, "_STATION_H_ROSTER_REFRESH_EXECUTOR", _Executor())
    with review_routes._STATION_H_ROSTER_REFRESH_LOCK:
        review_routes._STATION_H_ROSTER_REFRESH_INFLIGHT.clear()
        review_routes._STATION_H_ROSTER_REFRESH_LAST_STARTED.clear()
        review_routes._STATION_H_ROSTER_REFRESH_ERRORS.clear()

    first = review_routes._schedule_station_h_roster_refresh(
        object(),
        handover_cfg={},
        duty_date="2026-08-12",
        duty_shift="day",
    )
    second = review_routes._schedule_station_h_roster_refresh(
        object(),
        handover_cfg={},
        duty_date="2026-08-12",
        duty_shift="day",
    )

    assert first is True
    assert second is True
    assert len(submitted) == 1

    with review_routes._STATION_H_ROSTER_REFRESH_LOCK:
        review_routes._STATION_H_ROSTER_REFRESH_INFLIGHT.clear()
        review_routes._STATION_H_ROSTER_REFRESH_LAST_STARTED.clear()
        review_routes._STATION_H_ROSTER_REFRESH_ERRORS.clear()


def test_station_h_image_regenerate_reuses_status_focus(monkeypatch):
    resolved_focus = {
        "print_ready": True,
        "signatures": {
            "handover": {"selection_id": "table:handover"},
            "takeover": {"selection_id": "table:takeover"},
        },
    }
    observed = {}

    class _DutyFocusService:
        @staticmethod
        def build_image_document(**kwargs):
            observed.update(kwargs)
            return {
                "status": "current",
                "available": True,
                "current": True,
                "generated": True,
            }

    container = object()
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(container=container)))
    monkeypatch.setattr(review_routes, "_handover_cfg", lambda _container: {})
    monkeypatch.setattr(
        review_routes,
        "_station_h_status_payload",
        lambda _container, **_kwargs: {"duty_focus": resolved_focus},
    )
    monkeypatch.setattr(
        review_routes,
        "_build_station_h_duty_focus_service",
        lambda _container: _DutyFocusService(),
    )

    result = review_routes.handover_review_station_h_regenerate_duty_focus_image.__wrapped__(
        request,
        {"duty_date": "2026-08-15", "duty_shift": "day", "force": True},
    )

    assert observed["focus"] is resolved_focus
    assert result["status"] == "current"
