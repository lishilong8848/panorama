from __future__ import annotations

import re
import json
import ast
import math
from copy import deepcopy
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, Iterable, List, Sequence

from app.core.app_state import AppStateRepository
from handover_log_module.core.station_h_operating_cells import (
    STATION_H_CARRY_READING_CELLS, STATION_H_CRAC_READING_CELLS,
    STATION_H_PERCENT_CELLS, STATION_H_TEMPERATURE_CELLS,
)
from pipeline_utils import get_app_dir
from handover_log_module.service.training_management_payload_builder import normalize_training_rows, append_training_rows
from handover_log_module.service.station_h_section_schema import (
    STATION_H_ATTENTION_SECTION, normalize_station_h_sections,
)


STATION_H_REVIEW_NAMESPACE = "station_h_review"
_STATION_H_READINGS_NAMESPACE = "station_h_operating_readings"

STATION_H_LONG_DAY_ROLE_BY_NAME = {
    "梅冰冰": "设施运维经理",
    "马进宇": "设施运维副经理",
    "曹李培": "综合管理",
    "王庆华": "暖通主管",
    "周海祥": "电气主管",
    "曹毅": "弱电主管",
    "明志勇": "安全&消防工程师",
    "高荣": "消防主管",
    "李苏琪": "FOC",
    "曾娜娜": "FOC",
    "刘小杏": "FOC",
}

def _now_text() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def station_h_build_batch_key(duty_date: str, duty_shift: str) -> str:
    return f"{str(duty_date or '').strip()}|{str(duty_shift or '').strip().lower()}"


def _parse_duty_date(duty_date: str) -> datetime | None:
    try:
        return datetime.strptime(str(duty_date or "").strip(), "%Y-%m-%d")
    except Exception:
        return None


def _normalize_duty_shift(duty_shift: str) -> str:
    text = str(duty_shift or "").strip().lower()
    return text if text in {"day", "night"} else ""


def split_station_h_people(value: Any) -> List[str]:
    if isinstance(value, (list, tuple, set)):
        parts: list[str] = []
        for item in value:
            parts.extend(split_station_h_people(item))
    else:
        raw = str(value or "").strip()
        separator = "：" if "：" in raw else (":" if ":" in raw else "")
        if separator:
            before, after = [item.strip() for item in raw.split(separator, 1)]
            before_key = re.sub(r"\s+", "", before)
            after_key = re.sub(r"\s+", "", after)
            known_before = any(re.sub(r"\s+", "", name) in before_key for name in STATION_H_LONG_DAY_ROLE_BY_NAME)
            known_after = any(re.sub(r"\s+", "", name) in after_key for name in STATION_H_LONG_DAY_ROLE_BY_NAME)
            label_before = bool(re.search(r"(人员|长白岗|常白岗|值班|接班|交班|跟进人|负责人|FOC)", before))
            if known_before and not known_after:
                raw = before
            elif known_after and not known_before:
                raw = after
            elif label_before and after:
                raw = after
            elif after:
                raw = after
        parsed = None
        if raw.startswith("[") and raw.endswith("]"):
            try:
                parsed = json.loads(raw)
            except (ValueError, TypeError):
                # Only comma-delimited Python lists: adjacent quoted strings
                # would otherwise be silently concatenated by literal_eval.
                if "," in raw:
                    try:
                        parsed = ast.literal_eval(raw)
                    except (ValueError, SyntaxError):
                        pass
        if isinstance(parsed, list) and all(isinstance(item, str) for item in parsed):
            parts = split_station_h_people(parsed)
        else:
            parts = [item.strip().strip("[]'\"") for item in re.split(r"[、,/，；;\s]+", raw) if item.strip()]
    seen: set[str] = set()
    output: list[str] = []
    for name in parts:
        key = re.sub(r"\s+", "", str(name or "").strip())
        if not key or key in seen:
            continue
        seen.add(key)
        output.append(str(name or "").strip())
    return output


def join_station_h_people(names: Sequence[Any]) -> str:
    return "、".join(split_station_h_people(list(names)))


def _station_h_name_key(value: Any) -> str:
    return re.sub(r"\s+", "", str(value or "").strip())


def _matches_station_h_name(candidate: Any, expected_name: str) -> bool:
    candidate_key = _station_h_name_key(candidate)
    expected_key = _station_h_name_key(expected_name)
    return bool(candidate_key and expected_key and (candidate_key == expected_key or expected_key in candidate_key))


def station_h_long_day_text(names: Sequence[Any] | Any) -> str:
    selected = split_station_h_people(names)
    return f"常白岗：{'、'.join(selected) if selected else '/'}"


def station_h_is_long_day_person(name: Any) -> bool:
    for item in STATION_H_LONG_DAY_ROLE_BY_NAME:
        if _matches_station_h_name(name, item):
            return True
    return False


def station_h_filter_duty_people(names: Any) -> List[str]:
    return [name for name in split_station_h_people(names) if not station_h_is_long_day_person(name)]


def station_h_default_long_day_people_from_roster(names: Any) -> List[str]:
    return split_station_h_people(names)


def station_h_normalize_duty_people(names: Any) -> List[str]:
    """H楼值班/接班人员不得混入长白岗人员。"""
    return station_h_filter_duty_people(names)


def _runtime_config_from_handover_config(config: Dict[str, Any]) -> Dict[str, Any]:
    payload = config if isinstance(config, dict) else {}
    paths = payload.get("paths", {}) if isinstance(payload.get("paths", {}), dict) else {}
    runtime_state_root = str(paths.get("runtime_state_root", "") or "").strip()
    global_paths = payload.get("_global_paths", {}) if isinstance(payload.get("_global_paths", {}), dict) else {}
    if not runtime_state_root:
        runtime_state_root = str(global_paths.get("runtime_state_root", "") or "").strip()
    return {"paths": {"runtime_state_root": runtime_state_root}} if runtime_state_root else {}


class StationHSectionsConflictError(RuntimeError):
    pass


class StationHReviewSelectionService:
    """Persist H-building manual review selections in the local app state DB."""

    def __init__(
        self,
        config: Dict[str, Any] | None = None,
        *,
        app_state_repository: AppStateRepository | None = None,
        app_dir: Path | None = None,
    ) -> None:
        self.config = config if isinstance(config, dict) else {}
        self._repository = app_state_repository or self._build_repository(app_dir=app_dir)

    def _build_repository(self, *, app_dir: Path | None = None) -> AppStateRepository | None:
        try:
            repository = AppStateRepository(
                runtime_config=_runtime_config_from_handover_config(self.config),
                app_dir=app_dir or get_app_dir(),
            )
            return repository
        except Exception:
            return None

    def _get(self, duty_date: str, duty_shift: str) -> Dict[str, Any] | None:
        repository = self._repository
        if repository is None:
            raise RuntimeError("H楼审核状态库不可用")
        key = station_h_build_batch_key(duty_date, duty_shift)
        if "|" not in key or key.endswith("|"):
            return None
        try:
            return repository.get_runtime_kv(STATION_H_REVIEW_NAMESPACE, key, strict_json=True)
        except Exception as exc:
            raise RuntimeError(f"H楼审核数据读取失败（{key}）: {exc}") from exc

    def get_selection(self, duty_date: str, duty_shift: str) -> Dict[str, Any] | None:
        payload = self._get(duty_date, duty_shift)
        return self._normalize_payload(payload) if isinstance(payload, dict) else None

    @staticmethod
    def _readings_key(duty_date: str, duty_shift: str) -> str:
        parsed = _parse_duty_date(duty_date)
        if parsed is None or parsed.date().isoformat() != duty_date or duty_shift not in {"day", "night"}:
            raise ValueError("请选择有效的日期和白班/夜班")
        return station_h_build_batch_key(duty_date, duty_shift)

    def resolve_operating_readings(self, duty_date: str, duty_shift: str) -> dict[str, Any]:
        key = self._readings_key(duty_date, duty_shift)
        repository = self._repository
        if repository is None:
            raise RuntimeError("H楼运行数据状态库不可用")
        repository.ensure_ready()
        values: dict[str, Any] = {}
        with repository.connect(read_only=True) as conn:
            # ISO dates and day/night keys sort in duty-shift order.
            rows = conn.execute(
                "SELECT key, payload_json FROM runtime_kv WHERE namespace=? AND key<=? ORDER BY key DESC",
                (_STATION_H_READINGS_NAMESPACE, key),
            )
            remaining = set(STATION_H_CARRY_READING_CELLS)
            for row in rows:
                readings = json.loads(row["payload_json"])
                if row["key"] == key:
                    values.update({cell: readings[cell] for cell in STATION_H_TEMPERATURE_CELLS
                                   if readings.get(cell) is not None})
                for cell in remaining.intersection(readings):
                    values[cell] = readings[cell]
                    remaining.remove(cell)
                if not remaining:
                    break
        return values

    def save_operating_readings(self, duty_date: str, duty_shift: str, changes: Any) -> dict[str, Any]:
        key = self._readings_key(duty_date, duty_shift)
        if not isinstance(changes, dict) or not changes:
            raise ValueError("没有要保存的H楼运行数据")
        patch: dict[str, Any] = {}
        for cell, raw in changes.items():
            if cell not in STATION_H_TEMPERATURE_CELLS + STATION_H_CARRY_READING_CELLS:
                raise ValueError("存在不可编辑的H楼运行数据单元格")
            if raw is None or (isinstance(raw, str) and not raw.strip()):
                patch[cell] = None
                continue
            if cell in STATION_H_CRAC_READING_CELLS and isinstance(raw, str) and raw.strip() == "/":
                patch[cell] = "/"
                continue
            try:
                if not isinstance(raw, (int, float, str)) or isinstance(raw, bool):
                    raise ValueError
                value = float(raw)
                if not math.isfinite(value):
                    raise ValueError
            except (ValueError, OverflowError) as exc:
                raise ValueError(f"{cell}请输入有效数字") from exc
            if cell in STATION_H_PERCENT_CELLS and not 0 <= value <= 100:
                raise ValueError(f"{cell}百分比应在0至100之间")
            if cell == "B9" and value < 0:
                raise ValueError("UPS后备时间不能小于0")
            patch[cell] = value
        repository = self._repository
        if repository is None:
            raise RuntimeError("H楼运行数据状态库不可用")
        repository.ensure_ready()
        with repository.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT payload_json FROM runtime_kv WHERE namespace=? AND key=?", (_STATION_H_READINGS_NAMESPACE, key),
            ).fetchone()
            existing = json.loads(row["payload_json"]) if row else {}
            conn.execute(
                """INSERT INTO runtime_kv(namespace, key, payload_json, updated_at) VALUES (?, ?, ?, ?)
                   ON CONFLICT(namespace, key) DO UPDATE SET payload_json=excluded.payload_json, updated_at=excluded.updated_at""",
                (_STATION_H_READINGS_NAMESPACE, key, json.dumps({**existing, **patch}), _now_text()),
            )
        return self.resolve_operating_readings(duty_date, duty_shift)

    def save_selection(
        self,
        *,
        duty_date: str,
        duty_shift: str,
        current_people: Any,
        next_people: Any,
        long_day_people: Any,
        duty_focus: Any = None,
        training_rows: Any = None,
        sections: Any = None,
        base_sections_revision: int | None = None,
        deleted_training_row_ids: list[str] | None = None,
        unedited_training_row_ids: list[str] | None = None,
        append_training_only: bool = False,
        source: str = "manual",
    ) -> Dict[str, Any]:
        duty_date_text = str(duty_date or "").strip()
        duty_shift_text = _normalize_duty_shift(duty_shift)
        if not _parse_duty_date(duty_date_text) or not duty_shift_text:
            raise ValueError("H楼审核页日期或班次无效")
        existing = self.get_selection(duty_date_text, duty_shift_text) or {}
        if duty_focus is None:
            normalized_duty_focus = deepcopy(existing.get("duty_focus", {}))
        elif isinstance(duty_focus, dict):
            normalized_duty_focus = deepcopy(duty_focus)
        else:
            raise ValueError("H楼值班关注点数据格式无效")
        payload = {
            "duty_date": duty_date_text,
            "duty_shift": duty_shift_text,
            "batch_key": station_h_build_batch_key(duty_date_text, duty_shift_text),
            "current_people": station_h_normalize_duty_people(current_people),
            "next_people": station_h_normalize_duty_people(next_people),
            "long_day_people": self._normalize_long_day_people(long_day_people),
            "duty_focus": normalized_duty_focus,
            "training_rows": (normalize_training_rows(training_rows) if training_rows is not None
                              else deepcopy(existing.get("training_rows", []))),
            "sections": (normalize_station_h_sections(sections) if sections is not None
                         else normalize_station_h_sections(existing.get("sections", {}))),
            "source": str(source or "manual").strip() or "manual",
            "updated_at": _now_text(),
        }
        payload["current_people_text"] = join_station_h_people(payload["current_people"])
        payload["next_people_text"] = join_station_h_people(payload["next_people"])
        payload["long_day_people_text"] = join_station_h_people(payload["long_day_people"])
        repository = self._repository
        if repository is None:
            raise RuntimeError("H楼审核页本地状态库不可用")
        # Merge under the DB transaction so cloud generation cannot replace a concurrent manual save.
        with repository.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT payload_json FROM runtime_kv WHERE namespace=? AND key=?",
                               (STATION_H_REVIEW_NAMESPACE, payload["batch_key"])).fetchone()
            latest = self._normalize_payload(json.loads(row["payload_json"])) if row else {}
            latest_training = latest.get("training_rows", [])
            if append_training_only:
                incoming = payload["training_rows"]
                payload = {**(latest or payload), "updated_at": _now_text()}
                payload["training_rows"] = append_training_rows(latest_training, incoming)
            elif training_rows is None:
                payload["training_rows"] = deepcopy(latest_training)
            else:
                unedited_ids = set(unedited_training_row_ids or [])
                latest_by_id = {item["row_id"]: item for item in latest_training}
                incoming = [
                    latest_by_id.get(item["row_id"], item) if item["row_id"] in unedited_ids else item
                    for item in payload["training_rows"]
                ]
                payload["training_rows"] = append_training_rows(incoming, latest_training)
            deleted = set(latest.get("deleted_training_row_ids", []))
            if not append_training_only:
                deleted.update(deleted_training_row_ids or [])
            payload["deleted_training_row_ids"] = sorted(deleted)
            payload["training_rows"] = [item for item in payload["training_rows"] if item["row_id"] not in deleted]
            if duty_focus is None and latest:
                payload["duty_focus"] = deepcopy(latest.get("duty_focus", {}))
            latest_sections = latest.get("sections") if latest else normalize_station_h_sections({})
            latest_sections_revision = latest.get("sections_revision", 0)
            if sections is None or append_training_only:
                payload["sections"] = latest_sections
            elif base_sections_revision is not None and base_sections_revision != latest_sections_revision:
                raise StationHSectionsConflictError("H楼分类已被更新，请保留未保存的修改，刷新后再编辑")
            payload["attention_handover_saved"] = bool(
                latest.get("attention_handover_saved")
                or (not append_training_only and isinstance(sections, dict)
                    and STATION_H_ATTENTION_SECTION in sections
                    and payload["sections"].get(STATION_H_ATTENTION_SECTION) != latest_sections.get(STATION_H_ATTENTION_SECTION))
            )
            payload["sections_revision"] = latest_sections_revision + int(payload["sections"] != latest_sections)
            payload["training_rows"] = normalize_training_rows(payload["training_rows"])
            conn.execute("""INSERT INTO runtime_kv(namespace, key, payload_json, updated_at) VALUES (?, ?, ?, ?)
                         ON CONFLICT(namespace, key) DO UPDATE SET payload_json=excluded.payload_json, updated_at=excluded.updated_at""",
                         (STATION_H_REVIEW_NAMESPACE, payload["batch_key"], json.dumps(payload, ensure_ascii=False), payload["updated_at"]))
        return dict(payload)

    def resolve_selection(
        self,
        *,
        duty_date: str,
        duty_shift: str,
    ) -> Dict[str, Any]:
        duty_date_text = str(duty_date or "").strip()
        duty_shift_text = _normalize_duty_shift(duty_shift)
        exact = self.get_selection(duty_date_text, duty_shift_text)
        if exact is not None:
            exact["resolved_source"] = "current"
        selection = exact if exact is not None else self._normalize_payload(
            {
                "duty_date": duty_date_text,
                "duty_shift": duty_shift_text,
                "batch_key": station_h_build_batch_key(duty_date_text, duty_shift_text),
                "current_people": [],
                "next_people": [],
                "long_day_people": [],
                "source": "fallback",
                "resolved_source": "fallback",
                "people_source": "roster_default",
                "long_day_source": "roster_default",
                "updated_at": "",
            }
        )
        if self._has_saved_attention(selection):
            selection["attention_handover_saved"] = True
        else:
            for previous in self._previous_shift_candidates(duty_date_text, duty_shift_text):
                prior = self.get_selection(previous["duty_date"], previous["duty_shift"])
                if prior and self._has_saved_attention(prior):
                    selection["sections"][STATION_H_ATTENTION_SECTION] = deepcopy(prior["sections"][STATION_H_ATTENTION_SECTION])
                    selection["attention_handover_saved"] = True
                    break
        return selection

    @staticmethod
    def _has_saved_attention(selection: Dict[str, Any]) -> bool:
        rows = selection.get("sections", {}).get(STATION_H_ATTENTION_SECTION)
        return isinstance(rows, list) and (
            bool(selection.get("attention_handover_saved")) or not rows
            or any(value.strip() for row in rows for value in row["cells"].values())
        )

    def _normalize_payload(self, payload: Dict[str, Any] | None) -> Dict[str, Any]:
        raw = payload if isinstance(payload, dict) else {}
        duty_date = str(raw.get("duty_date", "") or "").strip()
        duty_shift = _normalize_duty_shift(str(raw.get("duty_shift", "") or "").strip())
        current_people = station_h_normalize_duty_people(raw.get("current_people", raw.get("current_people_text", "")))
        next_people = station_h_normalize_duty_people(raw.get("next_people", raw.get("next_people_text", "")))
        long_day_people = self._normalize_long_day_people(raw.get("long_day_people", raw.get("long_day_people_text", "")))
        deleted_training = raw.get("deleted_training_row_ids")
        return {
            **raw,
            "duty_date": duty_date,
            "duty_shift": duty_shift,
            "batch_key": str(raw.get("batch_key", "") or "").strip() or station_h_build_batch_key(duty_date, duty_shift),
            "current_people": current_people,
            "next_people": next_people,
            "long_day_people": long_day_people,
            "current_people_text": join_station_h_people(current_people),
            "next_people_text": join_station_h_people(next_people),
            "long_day_people_text": join_station_h_people(long_day_people),
            "duty_focus": deepcopy(raw.get("duty_focus", {})) if isinstance(raw.get("duty_focus", {}), dict) else {},
            "sections": normalize_station_h_sections(raw.get("sections", {})),
            "sections_revision": int(raw.get("sections_revision", 0) or 0),
            "deleted_training_row_ids": [item for item in deleted_training if isinstance(item, str)] if isinstance(deleted_training, list) else [],
            "updated_at": str(raw.get("updated_at", "") or "").strip(),
            "source": str(raw.get("source", "") or "").strip(),
            "resolved_source": str(raw.get("resolved_source", "") or "").strip(),
            "people_source": str(raw.get("people_source", "") or "").strip(),
            "long_day_source": str(raw.get("long_day_source", "") or "").strip(),
        }

    @staticmethod
    def _normalize_long_day_people(value: Any) -> List[str]:
        return split_station_h_people(value)

    @staticmethod
    def _context(duty_day: datetime, duty_shift: str) -> Dict[str, str]:
        return {"duty_date": duty_day.strftime("%Y-%m-%d"), "duty_shift": duty_shift}

    def _same_team_candidates(self, duty_date: str, duty_shift: str, *, cycles: int = 4) -> Iterable[Dict[str, str]]:
        duty_day = _parse_duty_date(duty_date)
        shift = _normalize_duty_shift(duty_shift)
        if duty_day is None or not shift:
            return []
        candidates: list[dict[str, str]] = []
        for offset in range(0, max(1, int(cycles or 1))):
            base = offset * 4
            if shift == "day":
                candidates.append(self._context(duty_day - timedelta(days=3 + base), "night"))
                candidates.append(self._context(duty_day - timedelta(days=4 + base), "day"))
            else:
                candidates.append(self._context(duty_day - timedelta(days=1 + base), "day"))
                candidates.append(self._context(duty_day - timedelta(days=4 + base), "night"))
        return candidates

    def _previous_shift_candidates(self, duty_date: str, duty_shift: str, *, limit: int = 8) -> Iterable[Dict[str, str]]:
        duty_day = _parse_duty_date(duty_date)
        shift = _normalize_duty_shift(duty_shift)
        if duty_day is None or not shift:
            return []
        candidates: list[dict[str, str]] = []
        cursor_day = duty_day
        cursor_shift = shift
        for _idx in range(max(1, int(limit or 1))):
            if cursor_shift == "night":
                cursor_shift = "day"
            else:
                cursor_day = cursor_day - timedelta(days=1)
                cursor_shift = "night"
            candidates.append(self._context(cursor_day, cursor_shift))
        return candidates
