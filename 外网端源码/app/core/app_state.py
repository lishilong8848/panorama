from __future__ import annotations

import json
import sqlite3
import threading
import time
from contextlib import contextmanager, nullcontext
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, Iterator

from app.shared.utils.runtime_temp_workspace import resolve_runtime_state_root
from pipeline_utils import get_app_dir


def _now_text() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _json_dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str)


_BRIDGE_SOURCE_KEY_SEPARATOR = "\x1f"


class AppStateRepository:
    """Local SQLite foundation for runtime state that must not live on UNC paths."""

    DB_FILE = "app_state.sqlite3"
    SNAPSHOT_CACHE_TTL_SEC = 30.0
    SNAPSHOT_APPROXIMATE_TABLES = frozenset({"task_events", "power_alert_daily_stats"})

    def __init__(self, *, runtime_config: Dict[str, Any] | None = None, app_dir: Path | None = None) -> None:
        self.app_dir = Path(app_dir or get_app_dir()).resolve()
        self.runtime_root = resolve_runtime_state_root(
            runtime_config=runtime_config if isinstance(runtime_config, dict) else {},
            app_dir=self.app_dir,
        )
        self.runtime_root.mkdir(parents=True, exist_ok=True)
        self.db_path = self.runtime_root / self.DB_FILE
        self._lock = threading.RLock()
        self._ready = False
        self._snapshot_cache_lock = threading.Lock()
        self._snapshot_cache: Dict[str, Any] | None = None
        self._snapshot_cached_at = 0.0

    @contextmanager
    def connect(self, *, read_only: bool = False) -> Iterator[sqlite3.Connection]:
        lock_context = nullcontext() if read_only else self._lock
        with lock_context:
            conn = sqlite3.connect(str(self.db_path), timeout=30.0, check_same_thread=False)
            conn.row_factory = sqlite3.Row
            try:
                conn.execute("PRAGMA busy_timeout=30000")
                conn.execute("PRAGMA foreign_keys=ON")
                if read_only:
                    conn.execute("PRAGMA query_only=ON")
                else:
                    conn.execute("PRAGMA journal_mode=WAL")
                    conn.execute("PRAGMA synchronous=NORMAL")
                yield conn
                if not read_only and conn.in_transaction:
                    conn.commit()
            except Exception:
                if conn.in_transaction:
                    conn.rollback()
                raise
            finally:
                conn.close()

    def ensure_ready(self) -> None:
        if self._ready:
            return
        with self._lock:
            if self._ready:
                return
            with self.connect() as conn:
                self._create_schema(conn)
                self._record_schema_version(conn)
            self._ready = True

    def _create_schema(self, conn: sqlite3.Connection) -> None:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS app_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS config_snapshots (
                snapshot_id TEXT PRIMARY KEY,
                source TEXT NOT NULL DEFAULT '',
                config_path TEXT NOT NULL DEFAULT '',
                payload_json TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_config_snapshots_created_at
                ON config_snapshots(created_at DESC);

            CREATE TABLE IF NOT EXISTS runtime_kv (
                namespace TEXT NOT NULL,
                key TEXT NOT NULL,
                payload_json TEXT NOT NULL DEFAULT '{}',
                updated_at TEXT NOT NULL,
                PRIMARY KEY(namespace, key)
            );
            CREATE INDEX IF NOT EXISTS idx_runtime_kv_updated
                ON runtime_kv(namespace, updated_at DESC);

            CREATE TABLE IF NOT EXISTS config_write_queue (
                queue_id TEXT PRIMARY KEY,
                patch_json TEXT NOT NULL DEFAULT '{}',
                source TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'queued',
                error TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                finished_at TEXT NOT NULL DEFAULT ''
            );
            CREATE INDEX IF NOT EXISTS idx_config_write_queue_status
                ON config_write_queue(status, created_at DESC);

            CREATE TABLE IF NOT EXISTS scheduler_jobs (
                scheduler_key TEXT PRIMARY KEY,
                feature TEXT NOT NULL DEFAULT '',
                enabled INTEGER NOT NULL DEFAULT 0,
                running INTEGER NOT NULL DEFAULT 0,
                next_run_at TEXT NOT NULL DEFAULT '',
                last_run_at TEXT NOT NULL DEFAULT '',
                last_status TEXT NOT NULL DEFAULT '',
                last_error TEXT NOT NULL DEFAULT '',
                payload_json TEXT NOT NULL DEFAULT '{}',
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS task_jobs (
                job_id TEXT PRIMARY KEY,
                feature TEXT NOT NULL DEFAULT '',
                dedupe_key TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT '',
                submitted_by TEXT NOT NULL DEFAULT '',
                priority TEXT NOT NULL DEFAULT '',
                resource_keys_json TEXT NOT NULL DEFAULT '[]',
                bridge_task_id TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL DEFAULT '',
                started_at TEXT NOT NULL DEFAULT '',
                finished_at TEXT NOT NULL DEFAULT '',
                summary TEXT NOT NULL DEFAULT '',
                error TEXT NOT NULL DEFAULT '',
                payload_json TEXT NOT NULL DEFAULT '{}',
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_task_jobs_status_feature
                ON task_jobs(status, feature, updated_at DESC);
            CREATE INDEX IF NOT EXISTS idx_task_jobs_dedupe
                ON task_jobs(dedupe_key, status, updated_at DESC);

            CREATE TABLE IF NOT EXISTS task_events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                job_id TEXT NOT NULL,
                stage_id TEXT NOT NULL DEFAULT '',
                event_type TEXT NOT NULL DEFAULT '',
                level TEXT NOT NULL DEFAULT 'info',
                message TEXT NOT NULL DEFAULT '',
                payload_json TEXT NOT NULL DEFAULT '{}',
                created_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_task_events_job
                ON task_events(job_id, event_id);

            CREATE TABLE IF NOT EXISTS generated_files (
                file_id TEXT PRIMARY KEY,
                feature TEXT NOT NULL DEFAULT '',
                building TEXT NOT NULL DEFAULT '',
                duty_date TEXT NOT NULL DEFAULT '',
                duty_shift TEXT NOT NULL DEFAULT '',
                file_kind TEXT NOT NULL DEFAULT '',
                file_path TEXT NOT NULL DEFAULT '',
                session_id TEXT NOT NULL DEFAULT '',
                batch_key TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_generated_files_lookup
                ON generated_files(building, duty_date DESC, duty_shift, file_kind);

            CREATE TABLE IF NOT EXISTS bridge_tasks (
                task_id TEXT PRIMARY KEY,
                feature TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT '',
                dedupe_key TEXT NOT NULL DEFAULT '',
                request_json TEXT NOT NULL DEFAULT '{}',
                result_json TEXT NOT NULL DEFAULT '{}',
                error TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_bridge_tasks_status_feature
                ON bridge_tasks(status, feature, updated_at DESC);

            CREATE TABLE IF NOT EXISTS bridge_source_index (
                source_family TEXT NOT NULL,
                bucket_key TEXT NOT NULL,
                building TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT '',
                file_path TEXT NOT NULL DEFAULT '',
                metadata_json TEXT NOT NULL DEFAULT '{}',
                updated_at TEXT NOT NULL,
                PRIMARY KEY(source_family, bucket_key, building)
            );
            CREATE INDEX IF NOT EXISTS idx_bridge_source_index_updated
                ON bridge_source_index(source_family, updated_at DESC);

            CREATE TABLE IF NOT EXISTS power_alert_daily_stats (
                table_key TEXT NOT NULL,
                business_date TEXT NOT NULL,
                object_key TEXT NOT NULL,
                threshold REAL NOT NULL DEFAULT 0,
                over_mask INTEGER NOT NULL DEFAULT 0,
                duration_hours INTEGER NOT NULL DEFAULT 0,
                run_count INTEGER NOT NULL DEFAULT 0,
                max_hour INTEGER NOT NULL DEFAULT 0,
                max_value REAL NOT NULL DEFAULT 0,
                end_over INTEGER NOT NULL DEFAULT 0,
                source_hash TEXT NOT NULL DEFAULT '',
                source_file TEXT NOT NULL DEFAULT '',
                payload_json TEXT NOT NULL DEFAULT '{}',
                updated_at TEXT NOT NULL,
                PRIMARY KEY(table_key, business_date, object_key)
            );
            CREATE INDEX IF NOT EXISTS idx_power_alert_daily_stats_date
                ON power_alert_daily_stats(table_key, business_date);
            CREATE INDEX IF NOT EXISTS idx_power_alert_daily_stats_object
                ON power_alert_daily_stats(table_key, object_key, business_date DESC);
            """
        )

    def _record_schema_version(self, conn: sqlite3.Connection) -> None:
        now = _now_text()
        conn.execute(
            """
            INSERT OR REPLACE INTO app_meta(key, value, updated_at)
            VALUES('schema_version', '2', ?)
            """,
            (now,),
        )

    def record_config_snapshot(self, *, snapshot_id: str, source: str, config_path: str, payload: Dict[str, Any]) -> None:
        self.ensure_ready()
        now = _now_text()
        with self.connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO config_snapshots(
                    snapshot_id, source, config_path, payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (snapshot_id, source, config_path, _json_dumps(payload), now),
            )

    def put_runtime_kv(self, namespace: str, key: str, payload: Dict[str, Any]) -> None:
        self.ensure_ready()
        namespace_text = str(namespace or "").strip()
        key_text = str(key or "").strip()
        if not namespace_text or not key_text:
            return
        now = _now_text()
        with self.connect() as conn:
            conn.execute(
                """
                INSERT INTO runtime_kv(namespace, key, payload_json, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(namespace, key) DO UPDATE SET
                    payload_json=excluded.payload_json,
                    updated_at=excluded.updated_at
                """,
                (namespace_text, key_text, _json_dumps(payload if isinstance(payload, dict) else {}), now),
            )

    def get_runtime_kv(self, namespace: str, key: str, *, strict_json: bool = False) -> Dict[str, Any] | None:
        self.ensure_ready()
        namespace_text = str(namespace or "").strip()
        key_text = str(key or "").strip()
        if not namespace_text or not key_text:
            return None
        with self.connect(read_only=True) as conn:
            row = conn.execute(
                """
                SELECT payload_json
                FROM runtime_kv
                WHERE namespace=? AND key=?
                """,
                (namespace_text, key_text),
            ).fetchone()
        if not row:
            return None
        try:
            payload = json.loads(row["payload_json"] if strict_json else str(row["payload_json"] or "{}"))
        except Exception:
            if strict_json:
                raise
            return None
        if strict_json and not isinstance(payload, dict):
            raise ValueError("状态记录不是 JSON 对象")
        return payload if isinstance(payload, dict) else None

    def upsert_bridge_source_index_entries(self, entries: list[Dict[str, Any]]) -> None:
        self.ensure_ready()
        rows: list[tuple[str, str, str, str, str, str, str]] = []
        now = _now_text()
        for entry in entries if isinstance(entries, list) else []:
            if not isinstance(entry, dict):
                continue
            source_family = str(entry.get("source_family", "") or "").strip()
            building = str(entry.get("building", "") or "").strip()
            bucket_key = str(entry.get("bucket_key", "") or entry.get("duty_date", "") or "").strip()
            if not source_family or not building or not bucket_key:
                continue
            payload = dict(entry)
            payload.setdefault("mirrored_at", now)
            bucket_kind = str(entry.get("bucket_kind", "") or "").strip().lower()
            duty_shift = str(entry.get("duty_shift", "") or "").strip().lower()
            storage_bucket_key = (
                _BRIDGE_SOURCE_KEY_SEPARATOR.join((bucket_key, bucket_kind, duty_shift))
                if bucket_kind or duty_shift
                else bucket_key
            )
            rows.append(
                (
                    source_family,
                    storage_bucket_key,
                    building,
                    str(entry.get("status", "") or "").strip(),
                    str(entry.get("file_path", "") or "").strip(),
                    _json_dumps(payload),
                    str(entry.get("updated_at", "") or "").strip() or now,
                )
            )
        if not rows:
            return
        with self.connect() as conn:
            conn.executemany(
                """
                INSERT INTO bridge_source_index(
                    source_family, bucket_key, building, status, file_path, metadata_json, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source_family, bucket_key, building) DO UPDATE SET
                    status=excluded.status,
                    file_path=excluded.file_path,
                    metadata_json=excluded.metadata_json,
                    updated_at=excluded.updated_at
                """,
                rows,
            )

    def list_bridge_source_index_entries(
        self,
        *,
        source_family: str,
        buildings: list[str] | None = None,
        bucket_keys: list[str] | None = None,
        status: str = "",
        limit: int = 500,
    ) -> list[Dict[str, Any]]:
        self.ensure_ready()
        family = str(source_family or "").strip()
        if not family:
            return []
        building_values = [str(item or "").strip() for item in (buildings or []) if str(item or "").strip()]
        bucket_values = [str(item or "").strip() for item in (bucket_keys or []) if str(item or "").strip()]
        status_text = str(status or "").strip().lower()
        clauses = ["source_family=?"]
        params: list[Any] = [family]
        if building_values:
            clauses.append("building IN (" + ",".join("?" for _ in building_values) + ")")
            params.extend(building_values)
        if bucket_values:
            clauses.append(
                "("
                + " OR ".join("(bucket_key=? OR bucket_key LIKE ?)" for _ in bucket_values)
                + ")"
            )
            for bucket_value in bucket_values:
                params.extend((bucket_value, f"{bucket_value}{_BRIDGE_SOURCE_KEY_SEPARATOR}%"))
        if status_text and status_text not in {"all", "*"}:
            clauses.append("LOWER(status)=?")
            params.append(status_text)
        safe_limit = max(1, int(limit or 500))
        params.append(safe_limit)
        sql = f"""
            SELECT source_family, bucket_key, building, status, file_path, metadata_json, updated_at
            FROM bridge_source_index
            WHERE {' AND '.join(clauses)}
            ORDER BY updated_at DESC
            LIMIT ?
        """
        with self.connect(read_only=True) as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        output: list[Dict[str, Any]] = []
        for row in rows:
            try:
                payload = json.loads(str(row["metadata_json"] or "{}"))
            except Exception:
                payload = {}
            item = payload if isinstance(payload, dict) else {}
            item.setdefault("source_family", str(row["source_family"] or ""))
            item.setdefault("bucket_key", str(row["bucket_key"] or ""))
            item.setdefault("building", str(row["building"] or ""))
            item.setdefault("status", str(row["status"] or ""))
            item.setdefault("file_path", str(row["file_path"] or ""))
            item.setdefault("updated_at", str(row["updated_at"] or ""))
            item["mirror_source"] = "external_app_state"
            output.append(item)
        return output

    def enqueue_config_write(self, *, queue_id: str, patch: Dict[str, Any], source: str) -> None:
        self.ensure_ready()
        queue_id_text = str(queue_id or "").strip()
        if not queue_id_text:
            return
        now = _now_text()
        with self.connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO config_write_queue(
                    queue_id, patch_json, source, status, error, created_at, finished_at
                ) VALUES (?, ?, ?, 'queued', '', ?, '')
                """,
                (
                    queue_id_text,
                    _json_dumps(patch if isinstance(patch, dict) else {}),
                    str(source or "").strip(),
                    now,
                ),
            )

    def finish_config_write(self, *, queue_id: str, status: str, error: str = "") -> None:
        self.ensure_ready()
        queue_id_text = str(queue_id or "").strip()
        if not queue_id_text:
            return
        normalized_status = str(status or "").strip().lower() or "finished"
        now = _now_text()
        with self.connect() as conn:
            conn.execute(
                """
                UPDATE config_write_queue
                SET status=?, error=?, finished_at=?
                WHERE queue_id=?
                """,
                (normalized_status, str(error or "").strip(), now, queue_id_text),
            )

    def upsert_scheduler_job(self, scheduler_key: str, payload: Dict[str, Any]) -> None:
        self.ensure_ready()
        now = _now_text()
        with self.connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO scheduler_jobs(
                    scheduler_key, feature, enabled, running, next_run_at, last_run_at,
                    last_status, last_error, payload_json, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    scheduler_key,
                    str(payload.get("feature", "") or ""),
                    1 if bool(payload.get("enabled", False)) else 0,
                    1 if bool(payload.get("running", False)) else 0,
                    str(payload.get("next_run_at", "") or ""),
                    str(payload.get("last_run_at", "") or ""),
                    str(payload.get("last_status", "") or ""),
                    str(payload.get("last_error", "") or ""),
                    _json_dumps(payload),
                    now,
                ),
            )

    def upsert_task_job(self, payload: Dict[str, Any]) -> None:
        self.ensure_ready()
        if not isinstance(payload, dict):
            return
        job_id = str(payload.get("job_id", "") or "").strip()
        if not job_id:
            return
        now = _now_text()
        with self.connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO task_jobs(
                    job_id, feature, dedupe_key, status, submitted_by, priority,
                    resource_keys_json, bridge_task_id, created_at, started_at,
                    finished_at, summary, error, payload_json, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    job_id,
                    str(payload.get("feature", "") or ""),
                    str(payload.get("dedupe_key", "") or ""),
                    str(payload.get("status", "") or ""),
                    str(payload.get("submitted_by", "") or ""),
                    str(payload.get("priority", "") or ""),
                    _json_dumps(payload.get("resource_keys", [])),
                    str(payload.get("bridge_task_id", "") or ""),
                    str(payload.get("created_at", "") or ""),
                    str(payload.get("started_at", "") or ""),
                    str(payload.get("finished_at", "") or ""),
                    str(payload.get("summary", "") or ""),
                    str(payload.get("error", "") or ""),
                    _json_dumps(payload),
                    now,
                ),
            )

    def append_task_event(
        self,
        *,
        job_id: str,
        stage_id: str = "",
        event_type: str = "",
        level: str = "info",
        message: str = "",
        payload: Dict[str, Any] | None = None,
    ) -> int:
        self.ensure_ready()
        normalized_job_id = str(job_id or "").strip()
        if not normalized_job_id:
            return 0
        created_at = _now_text()
        with self.connect() as conn:
            cursor = conn.execute(
                """
                INSERT INTO task_events(
                    job_id, stage_id, event_type, level, message, payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    normalized_job_id,
                    str(stage_id or "").strip(),
                    str(event_type or "").strip(),
                    str(level or "info").strip() or "info",
                    str(message or "").strip(),
                    _json_dumps(payload or {}),
                    created_at,
                ),
            )
            return int(cursor.lastrowid or 0)

    def upsert_generated_file(self, payload: Dict[str, Any]) -> None:
        self.ensure_ready()
        if not isinstance(payload, dict):
            return
        file_id = str(payload.get("file_id", "") or "").strip()
        file_path = str(payload.get("file_path", "") or "").strip()
        if not file_id or not file_path:
            return
        now = _now_text()
        created_at = str(payload.get("created_at", "") or "").strip() or now
        with self.connect() as conn:
            conn.execute(
                """
                INSERT INTO generated_files(
                    file_id, feature, building, duty_date, duty_shift, file_kind,
                    file_path, session_id, batch_key, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(file_id) DO UPDATE SET
                    feature=excluded.feature,
                    building=excluded.building,
                    duty_date=excluded.duty_date,
                    duty_shift=excluded.duty_shift,
                    file_kind=excluded.file_kind,
                    file_path=excluded.file_path,
                    session_id=excluded.session_id,
                    batch_key=excluded.batch_key,
                    updated_at=excluded.updated_at
                """,
                (
                    file_id,
                    str(payload.get("feature", "") or ""),
                    str(payload.get("building", "") or ""),
                    str(payload.get("duty_date", "") or ""),
                    str(payload.get("duty_shift", "") or ""),
                    str(payload.get("file_kind", "") or ""),
                    file_path,
                    str(payload.get("session_id", "") or ""),
                    str(payload.get("batch_key", "") or ""),
                    created_at,
                    now,
                ),
            )

    def list_handover_generated_file_sessions(
        self,
        *,
        building: str,
        duty_date: str = "",
        days: int = 3,
        limit: int = 6,
    ) -> list[Dict[str, Any]]:
        self.ensure_ready()
        building_name = str(building or "").strip()
        if not building_name:
            return []
        safe_limit = max(1, int(limit or 6))
        duty_date_text = str(duty_date or "").strip()
        with self.connect(read_only=True) as conn:
            if duty_date_text:
                rows = conn.execute(
                    """
                    SELECT *
                    FROM generated_files
                    WHERE feature='handover_log'
                      AND building=?
                      AND duty_date=?
                    ORDER BY CASE duty_shift WHEN 'night' THEN 2 ELSE 1 END DESC,
                        updated_at DESC
                    """,
                    (building_name, duty_date_text),
                ).fetchall()
            else:
                safe_days = max(1, int(days or 3))
                cutoff = (datetime.now() - timedelta(days=safe_days - 1)).strftime("%Y-%m-%d")
                rows = conn.execute(
                    """
                    SELECT *
                    FROM generated_files
                    WHERE feature='handover_log'
                      AND building=?
                      AND duty_date>=?
                    ORDER BY duty_date DESC,
                        CASE duty_shift WHEN 'night' THEN 2 ELSE 1 END DESC,
                        updated_at DESC
                    """,
                    (building_name, cutoff),
                ).fetchall()
        grouped: Dict[str, Dict[str, Any]] = {}
        order: list[str] = []
        for row in rows:
            session_id = str(row["session_id"] or "").strip()
            if not session_id:
                session_id = f"{row['building']}|{row['duty_date']}|{row['duty_shift']}"
            if session_id not in grouped:
                grouped[session_id] = {
                    "session_id": session_id,
                    "building": str(row["building"] or "").strip(),
                    "duty_date": str(row["duty_date"] or "").strip(),
                    "duty_shift": str(row["duty_shift"] or "").strip(),
                    "batch_key": str(row["batch_key"] or "").strip(),
                    "updated_at": str(row["updated_at"] or row["created_at"] or "").strip(),
                    "output_file": "",
                    "capacity_output_file": "",
                    "confirmed": False,
                    "revision": 0,
                }
                order.append(session_id)
            item = grouped[session_id]
            file_kind = str(row["file_kind"] or "").strip()
            file_path = str(row["file_path"] or "").strip()
            if file_kind == "handover_log":
                item["output_file"] = file_path
            elif file_kind == "capacity_report":
                item["capacity_output_file"] = file_path
            if str(row["updated_at"] or "").strip() > str(item.get("updated_at", "") or ""):
                item["updated_at"] = str(row["updated_at"] or "").strip()
        return [grouped[key] for key in order[:safe_limit]]

    def snapshot(self) -> Dict[str, Any]:
        now = time.monotonic()
        with self._snapshot_cache_lock:
            cached = self._snapshot_cache
            if cached is not None and now - self._snapshot_cached_at < self.SNAPSHOT_CACHE_TTL_SEC:
                return {
                    **cached,
                    "table_counts": dict(cached.get("table_counts", {})),
                    "table_counts_approximate": list(cached.get("table_counts_approximate", [])),
                    "checked_at": _now_text(),
                    "cached": True,
                }

        self.ensure_ready()
        with self.connect(read_only=True) as conn:
            table_counts: Dict[str, int] = {}
            for table_name in (
                "config_snapshots",
                "runtime_kv",
                "config_write_queue",
                "scheduler_jobs",
                "task_jobs",
                "task_events",
                "generated_files",
                "bridge_tasks",
                "bridge_source_index",
                "power_alert_daily_stats",
            ):
                if table_name in self.SNAPSHOT_APPROXIMATE_TABLES:
                    row = conn.execute(f"SELECT COALESCE(MAX(rowid), 0) AS cnt FROM {table_name}").fetchone()
                else:
                    row = conn.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}").fetchone()
                table_counts[table_name] = int(row["cnt"] if row else 0)
            schema_row = conn.execute("SELECT value, updated_at FROM app_meta WHERE key='schema_version'").fetchone()
        snapshot = {
            "db_path": str(self.db_path),
            "runtime_root": str(self.runtime_root),
            "ready": True,
            "checked_at": _now_text(),
            "schema_version": str(schema_row["value"] if schema_row else "2"),
            "schema_updated_at": str(schema_row["updated_at"] if schema_row else ""),
            "table_counts": table_counts,
            "table_counts_approximate": sorted(self.SNAPSHOT_APPROXIMATE_TABLES),
            "cached": False,
        }
        with self._snapshot_cache_lock:
            self._snapshot_cache = {
                **snapshot,
                "table_counts": dict(table_counts),
                "table_counts_approximate": list(snapshot["table_counts_approximate"]),
            }
            self._snapshot_cached_at = time.monotonic()
        return snapshot
