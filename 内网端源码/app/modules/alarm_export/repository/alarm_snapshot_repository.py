"""只读联动快照。交接班和定期导出使用各自原有的过滤与时间窗口。"""
from __future__ import annotations

import math
import re
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from uuid import UUID

from app.modules.alarm_export.repository.alarm_event_repository import (
    AlarmEventRepository,
    _format_table_name,
    _is_table_missing_error,
    _normalize_host,
)

_SITE_TIME = timezone(timedelta(hours=8))
_REQUIRED = {"masked", "event_time", "event_source", "content", "event_level", "is_recover"}


def enabled_sites(runtime: dict) -> dict[str, str]:
    sites = runtime.get("internal_source_sites", runtime.get("download", {}).get("sites", []))
    hosts = {}
    for site in sites:
        if not isinstance(site, dict) or site.get("enabled") is not True:
            continue
        name = str(site.get("building", "")).strip().upper()
        match = re.fullmatch(r"([ABCDEH])楼?|(110)(?:KV|千伏)?(?:变电站|站|楼)?", name)
        if not match:
            continue
        scope = match[1] or match[2]
        host = _normalize_host(site.get("host")) or _normalize_host(site.get("url"))
        # 同一楼栋配置有歧义时，不能任选一台服务器。
        hosts[scope] = host if scope not in hosts else ""
    return {scope: host for scope, host in hosts.items() if host}


def _epoch(value, mode: str) -> float:
    if isinstance(value, str) and not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", value):
        value = datetime.fromisoformat(value.replace("/", "-"))
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=_SITE_TIME)
        seconds = value.timestamp()
    elif isinstance(value, (int, float, Decimal, str)) and not isinstance(value, bool):
        seconds = float(value)
        if mode == "unix_millis" or (mode == "auto" and seconds >= 10**12):
            seconds /= 1000
    else:
        raise ValueError("告警时间缺失")
    if not math.isfinite(seconds) or not 0 < seconds < 10**11:
        raise ValueError("告警时间无效")
    return seconds


def _integer(value) -> int:
    if value in (b"\x00", b"\x01"):
        return value[0]
    if not re.fullmatch(r"-?[0-9]+", str(value)):
        raise ValueError("告警整数无效")
    return int(value)


def _row(record: dict, table: str, key: str, mode: str) -> dict:
    identifier = record[key]
    if key == "guid" and isinstance(identifier, bytes) and len(identifier) == 16:
        identifier = str(UUID(bytes=identifier))
    if type(identifier) not in (str, int) or not str(identifier).strip():
        raise ValueError("告警标识缺失")
    recover = _integer(record["is_recover"])
    if _integer(record["masked"]) != 0 or recover not in (0, 1):
        raise ValueError("告警状态无效")
    if any(not isinstance(record[k], str) or not record[k].strip() for k in ("event_source", "content")):
        raise ValueError("告警来源或内容缺失")
    row = {
        "id": str(identifier).strip(),
        "time": _epoch(record["event_time"], mode),
        "point": record["event_source"],
        "content": record["content"],
        "level": _integer(record["event_level"]),
        "is_recover": recover,
        "table": table,
    }
    recovered_at = record.get("recover_time")
    if recovered_at is not None:
        text = str(recovered_at).strip()
        if text and not re.fullmatch(r"0+(?:\.0+)?|0000-00-00(?: 00:00:00(?:\.0+)?)?", text):
            row["recover_time"] = _epoch(recovered_at, "auto")
    if record.get("trigger_value") is not None:
        row["trigger_value"] = str(record["trigger_value"])
    return row


class AlarmSnapshotConfigurationError(ValueError):
    """Configuration failure safe to display in the local console."""


def snapshot_export_config(runtime: dict) -> dict:
    export = runtime.get("alarm_export")
    if not isinstance(export, dict) or "db" not in export:
        export = runtime.get("alarm_bitable_export")
    export = export if isinstance(export, dict) else {}
    db = export.get("db")
    return {**export, "db": db if isinstance(db, dict) else {}}


class AlarmSnapshotRepository(AlarmEventRepository):
    def __init__(self, runtime: dict, *, db_override: dict | None = None):
        export = snapshot_export_config(runtime)
        db = {**export["db"], **(db_override or {})}
        missing = [
            label for name, label in (("user", "数据库账号"), ("password", "数据库密码"), ("database", "数据库名称"))
            if not isinstance(db.get(name), str) or not db[name].strip()
        ]
        if missing:
            raise AlarmSnapshotConfigurationError("告警数据库连接缺少" + "、".join(missing))
        super().__init__(runtime, {**export, "db": db})
        self.db = self._normalize_db_cfg()

    def _connect(self, host: str):
        import pymysql

        db = self.db
        return pymysql.connect(
            host=host, port=db["port"], user=db["user"], password=db["password"],
            database=db["database"], charset=db["charset"], cursorclass=pymysql.cursors.DictCursor,
            connect_timeout=min(2, db["connect_timeout_sec"]),
            read_timeout=min(2, db["read_timeout_sec"]),
            write_timeout=min(2, db["write_timeout_sec"]),
        )

    def _read_month(self, conn, table: str) -> list[dict]:
        columns = self._load_table_columns(conn, table)
        key = "guid" if "guid" in columns else "id"
        fields = _REQUIRED | {key}
        if not fields <= columns:
            raise ValueError("告警表缺少必要字段")
        fields.update(columns & {"trigger_value", "recover_time"})
        selected = ", ".join(f"`{field}`" for field in sorted(fields))
        # 两个月都在数据库内严格筛选，不能复用导出的跳级、状态兜底或时间探测。
        sql = (f"SELECT {selected} FROM `{table}` WHERE `masked` = 0 "
               f"ORDER BY `event_time` DESC, `{key}` DESC LIMIT 10")
        with conn.cursor() as cur:
            cur.execute(sql)
            rows = [_row(record, table, key, self.db["time_field_mode"]) for record in cur.fetchall()]
        if len({r["id"] for r in rows}) != len(rows):
            raise ValueError("告警标识重复")
        return rows

    def _table(self, month: datetime) -> str:
        table = _format_table_name(self.db["table_pattern"], month.year, month.month)
        if table != month.strftime("event_%Y_%m"):
            raise ValueError("联动只允许告警月表")
        return table

    def latest(self, host: str, sampled_at: int) -> list[dict]:
        from pymysql.err import MySQLError

        current = datetime.fromtimestamp(sampled_at, _SITE_TIME)
        first = current.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        start = first.timestamp()
        end = (first + timedelta(days=32)).replace(day=1).timestamp()
        with closing(self._connect(host)) as conn:
            rows = self._read_month(conn, self._table(current))
            # 先完成整批校验，且每条时间确属本月，才可完全绕过上月表。
            if len(rows) < 10 or not all(start <= row["time"] < end for row in rows):
                previous = self._table(first - timedelta(days=1))
                try:
                    older = self._read_month(conn, previous)
                except MySQLError as exc:
                    if len(rows) >= 10 or not _is_table_missing_error(exc):
                        raise
                else:
                    rows.extend(older)
        # 稳定排序保留同秒内的数据库次序（数值 id 不能按字符串重排）。
        return sorted(rows, key=lambda row: row["time"], reverse=True)[:10]
