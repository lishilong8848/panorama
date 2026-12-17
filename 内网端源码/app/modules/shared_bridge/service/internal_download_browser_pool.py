from __future__ import annotations

import asyncio
import concurrent.futures
import copy
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Any, Awaitable, Callable, Dict

from playwright.async_api import APIRequestContext, Browser, BrowserContext, Page, Playwright, async_playwright

from pipeline_utils import chromium_launch_options, configure_playwright_environment
from app.shared.utils.playwright_page_reuse import (
    DEFAULT_REPORT_DEVICE_SCALE_FACTOR,
    apply_report_page_view,
    prepare_reusable_page,
)
from app.shared.runtime.building_browser_locks import (
    acquire_building_browser_lock,
    building_browser_lock_snapshot,
    release_building_browser_lock,
)


def _now_text() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S")


def _future_text(seconds: int) -> str:
    return (datetime.now() + timedelta(seconds=max(1, int(seconds or 1)))).strftime("%Y-%m-%d %H:%M:%S")


def _parse_text_datetime(value: Any) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return datetime.strptime(text, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return None


class BuildingPausedError(RuntimeError):
    def __init__(self, building: str, reason: str, *, failure_kind: str = "browser_issue") -> None:
        self.building = str(building or "").strip()
        self.reason = str(reason or "").strip()
        self.failure_kind = str(failure_kind or "browser_issue").strip() or "browser_issue"
        super().__init__(self.reason)


class BuildingBrowserBusyError(RuntimeError):
    pass


class InternalDownloadBrowserPool:
    BUILDINGS = ("A楼", "B楼", "C楼", "D楼", "E楼")
    MAX_RECOVERY_ATTEMPTS = 3
    MAX_JOB_ATTEMPTS = 3
    SUBMIT_READY_TIMEOUT_SEC = 120.0
    RECOVERY_PROBE_INTERVAL_SEC = 60
    HEALTH_PROBE_INTERVAL_SEC = 90
    HEALTH_PROBE_FAILURE_THRESHOLD = 2
    RECYCLE_AFTER_AGE_SEC = 12 * 60 * 60
    RECYCLE_AFTER_JOB_COUNT = 100
    BUILDING_RESOURCE_LOCK_TIMEOUT_SEC = 300.0
    SCREENSHOT_RESOURCE_LOCK_TIMEOUT_SEC = 60.0
    BROWSER_CREATE_TIMEOUT_SEC = 60.0

    def __init__(
        self,
        runtime_config: Dict[str, Any],
        *,
        emit_log: Callable[[str], None] | None = None,
        request_runtime_status_refresh: Callable[[str], None] | None = None,
    ) -> None:
        self.runtime_config = copy.deepcopy(runtime_config if isinstance(runtime_config, dict) else {})
        self.emit_log = emit_log
        self._request_runtime_status_refresh = request_runtime_status_refresh
        self._thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._ready_event = threading.Event()
        self._initial_prelogin_done_event = threading.Event()
        self._startup_error = ""
        self._playwright: Playwright | None = None
        self._browser_slots: Dict[str, Dict[str, Any]] = {}
        self._locks: Dict[str, asyncio.Lock] = {}
        self._recovery_probe_task: asyncio.Task[Any] | None = None
        self._health_probe_task: asyncio.Task[Any] | None = None
        self._prelogin_tasks: set[asyncio.Task[Any]] = set()
        self._job_tasks: set[asyncio.Task[Any]] = set()
        self._source_job_waiters: Dict[str, int] = {}
        self._health_probe_failures: Dict[str, int] = {}
        self._state_lock = threading.Lock()
        self._stopping = False
        self._last_error = ""
        self._slot_state: Dict[str, Dict[str, Any]] = {
            building: {
                "building": building,
                "browser_ready": False,
                "page_ready": False,
                "login_state": "waiting",
                "last_login_at": "",
                "login_error": "",
                "in_use": False,
                "current_task": "",
                "last_used_at": "",
                "last_result": "",
                "last_error": "",
                "suspended": False,
                "suspend_reason": "",
                "failure_kind": "",
                "recovery_attempts": 0,
                "last_failure_at": "",
                "next_probe_at": "",
                "pending_issue_summary": "",
                "slot_created_at": "",
                "last_recycled_at": "",
                "jobs_since_recycle": 0,
                "pending_recycle": False,
            }
            for building in self.BUILDINGS
        }

    def _log(self, text: str) -> None:
        if not self.emit_log:
            return
        try:
            self.emit_log(text)
        except Exception:
            pass

    def _resolve_browser_options(self) -> Dict[str, Any]:
        handover_cfg = self.runtime_config.get("handover_log", {})
        handover_download = handover_cfg.get("download", {}) if isinstance(handover_cfg, dict) else {}
        monthly_download = self.runtime_config.get("download", {})
        if not isinstance(monthly_download, dict):
            monthly_download = {}
        browser_channel = str(
            handover_download.get("browser_channel", monthly_download.get("browser_channel", ""))
        ).strip()
        launch_kwargs: Dict[str, Any] = {
            "headless": False,
            "args": [
                "--no-sandbox",
                "--disable-gpu",
                f"--force-device-scale-factor={DEFAULT_REPORT_DEVICE_SCALE_FACTOR}",
                "--high-dpi-support=1",
                "--window-size=1600,1000",
                "--disable-background-timer-throttling",
                "--disable-backgrounding-occluded-windows",
                "--disable-renderer-backgrounding",
            ],
        }
        if browser_channel:
            launch_kwargs["channel"] = browser_channel
        return launch_kwargs

    def _update_slot(self, building: str, **changes: Any) -> None:
        watched_keys = {
            "browser_ready",
            "page_ready",
            "login_state",
            "last_login_at",
            "login_error",
            "in_use",
            "last_used_at",
            "last_result",
            "last_error",
            "suspended",
            "suspend_reason",
            "failure_kind",
            "recovery_attempts",
            "next_probe_at",
            "pending_issue_summary",
            "current_task",
        }
        changed = False
        with self._state_lock:
            slot = self._slot_state.setdefault(building, {"building": building})
            before = {key: slot.get(key) for key in watched_keys}
            slot.update(changes)
            after = {key: slot.get(key) for key in watched_keys}
            changed = before != after
        if changed and callable(self._request_runtime_status_refresh):
            try:
                self._request_runtime_status_refresh(f"internal_download_pool_slot:{building}")
            except Exception:
                pass

    def _slot_login_state(self, building: str) -> str:
        with self._state_lock:
            slot = self._slot_state.get(building, {})
            return str(slot.get("login_state", "") or "").strip().lower()

    def _slot_snapshot(self, building: str) -> dict[str, Any]:
        with self._state_lock:
            slot = self._slot_state.get(building, {})
            return copy.deepcopy(slot)

    def get_building_pause_info(self, building: str) -> dict[str, Any]:
        slot = self._slot_snapshot(building)
        return {
            "building": str(slot.get("building", building) or building).strip(),
            "suspended": bool(slot.get("suspended", False)),
            "suspend_reason": str(slot.get("suspend_reason", "") or "").strip(),
            "failure_kind": str(slot.get("failure_kind", "") or "").strip(),
            "recovery_attempts": int(slot.get("recovery_attempts", 0) or 0),
            "last_failure_at": str(slot.get("last_failure_at", "") or "").strip(),
            "next_probe_at": str(slot.get("next_probe_at", "") or "").strip(),
            "pending_issue_summary": str(slot.get("pending_issue_summary", "") or "").strip(),
            "login_state": str(slot.get("login_state", "") or "").strip(),
        }

    def _slot_age_sec(self, building: str) -> int:
        slot = self._slot_snapshot(building)
        created_at = _parse_text_datetime(slot.get("slot_created_at"))
        if created_at is None:
            return 0
        return max(0, int((datetime.now() - created_at).total_seconds()))

    def _mark_slot_recycle_pending_if_needed(self, building: str) -> None:
        slot = self._slot_snapshot(building)
        jobs_since_recycle = int(slot.get("jobs_since_recycle", 0) or 0)
        slot_age_sec = self._slot_age_sec(building)
        should_recycle = (
            slot_age_sec > self.RECYCLE_AFTER_AGE_SEC
            or jobs_since_recycle >= self.RECYCLE_AFTER_JOB_COUNT
        )
        if should_recycle:
            self._update_slot(building, pending_recycle=True)

    async def _recycle_slot_if_needed(self, building: str) -> None:
        slot = self._slot_snapshot(building)
        if not bool(slot.get("pending_recycle", False)) or bool(slot.get("in_use", False)):
            return
        await self._create_or_replace_slot(building)
        self._log(f"[共享桥接] 楼栋浏览器已滚动回收: {building}")

    @staticmethod
    def _is_stale_page_error(raw: Any) -> bool:
        normalized = str(raw or "").strip().lower()
        return any(
            token in normalized
            for token in (
                "not attached to an active page",
                "target page, context or browser has been closed",
                "target closed",
                "page closed",
                "context closed",
                "execution context was destroyed",
            )
        )

    async def _probe_page_usable(self, page: Page | None) -> bool:
        if page is None:
            return False
        try:
            if page.is_closed():
                return False
        except Exception:
            return False
        try:
            await asyncio.wait_for(page.evaluate("() => 1"), timeout=1.5)
            return True
        except Exception:
            return False

    @staticmethod
    def _classify_failure_kind(error_text: Any, *, login_state: str = "") -> str:
        normalized = str(error_text or "").strip().lower()
        state = str(login_state or "").strip().lower()
        if state == "expired" or "login_required" in normalized or "登录态" in str(error_text or ""):
            return "login_expired"
        if "告警页面" in str(error_text or "") or "告警查询" in str(error_text or "") or "告警 api" in normalized:
            return "alarm_query_failed"
        if "err_empty_response" in normalized or "page.goto:" in normalized:
            return "page_unreachable"
        if "err_connection_refused" in normalized:
            return "page_connection_refused"
        if (
            "err_connection_timed_out" in normalized
            or "err_timed_out" in normalized
            or "etimedout" in normalized
            or "connect timeout" in normalized
        ):
            return "page_timeout"
        if "err_name_not_resolved" in normalized:
            return "page_address_invalid"
        if "err_internet_disconnected" in normalized:
            return "network_disconnected"
        if "not attached to an active page" in normalized or "target closed" in normalized:
            return "page_closed"
        if "target page, context or browser has been closed" in normalized or "browser has been closed" in normalized:
            return "browser_closed"
        if "page closed" in normalized or "context closed" in normalized or "execution context was destroyed" in normalized:
            return "page_closed"
        if "登录失败" in str(error_text or ""):
            return "login_failed"
        return "unknown"

    @classmethod
    def _failure_kind_label(cls, failure_kind: str) -> str:
        normalized = str(failure_kind or "").strip().lower()
        mapping = {
            "login_failed": "登录失败",
            "login_expired": "登录失效",
            "alarm_query_failed": "告警查询失败",
            "page_unreachable": "页面无响应",
            "page_connection_refused": "页面拒绝连接",
            "page_timeout": "页面访问超时",
            "page_address_invalid": "页面地址异常",
            "network_disconnected": "网络未连接",
            "browser_closed": "浏览器已关闭",
            "page_closed": "页面已关闭",
            "browser_issue": "浏览器异常",
        }
        return mapping.get(normalized, "页面异常")

    @staticmethod
    def _runner_result_failed(result: Any) -> bool:
        return isinstance(result, dict) and result.get("success") is False

    @staticmethod
    def _runner_result_error_text(result: Any) -> str:
        if not isinstance(result, dict):
            return ""
        return str(result.get("error") or result.get("message") or "下载任务返回失败").strip() or "下载任务返回失败"

    async def _rebuild_slot_after_job_failure(self, building: str, error_text: str, *, final: bool) -> None:
        reason = str(error_text or "").strip() or "下载任务失败"
        phase = "最终失败后" if final else "失败重试前"
        try:
            self._log(f"[共享桥接] 楼栋浏览器{phase}重建开始: {building}, reason={reason}")
            page = await self._create_or_replace_slot(building)
            try:
                await self._ensure_logged_in(building, page)
            except Exception as login_exc:  # noqa: BLE001
                login_error = self._format_login_error(login_exc)
                self._last_error = str(login_exc)
                self._update_slot(
                    building,
                    in_use=False,
                    login_state="failed",
                    login_error=login_error,
                    last_error=str(login_exc),
                    last_result="failed",
                    pending_issue_summary=f"下载失败后重建完成，但重新登录失败: {login_error}",
                )
                self._log(
                    f"[共享桥接] 楼栋浏览器{phase}重建后登录失败: "
                    f"{building}, error={login_error}"
                )
                return
            self._clear_issue_state(building)
            self._update_slot(
                building,
                in_use=False,
                login_state="ready",
                login_error="",
                last_error="",
                last_result="ready",
                last_login_at=_now_text(),
                pending_issue_summary="",
            )
            self._log(f"[共享桥接] 楼栋浏览器{phase}重建完成: {building}")
        except Exception as rebuild_exc:  # noqa: BLE001
            rebuild_error = str(rebuild_exc)
            self._last_error = rebuild_error
            self._update_slot(
                building,
                in_use=False,
                last_error=rebuild_error,
                last_result="failed",
                pending_issue_summary=f"下载失败后重建浏览器失败: {self._format_login_error(rebuild_error)}",
            )
            self._log(
                f"[共享桥接] 楼栋浏览器{phase}重建失败: "
                f"{building}, error={rebuild_error}"
            )

    def _clear_issue_state(self, building: str) -> None:
        self._update_slot(
            building,
            suspended=False,
            suspend_reason="",
            failure_kind="",
            recovery_attempts=0,
            last_failure_at="",
            next_probe_at="",
            pending_issue_summary="",
        )

    def _suspend_building(self, building: str, *, failure_kind: str, reason: str, recovery_attempts: int) -> str:
        summary = f"{building} {self._failure_kind_label(failure_kind)}: {reason}"
        self._update_slot(
            building,
            suspended=True,
            suspend_reason=summary,
            failure_kind=failure_kind,
            recovery_attempts=max(self.MAX_RECOVERY_ATTEMPTS, int(recovery_attempts or 0)),
            last_failure_at=_now_text(),
            next_probe_at=_future_text(self.RECOVERY_PROBE_INTERVAL_SEC),
            pending_issue_summary=summary,
            last_error=summary,
        )
        self._last_error = summary
        return summary

    async def _raise_if_suspended(self, building: str, page: Page | None = None) -> None:
        slot = self._slot_snapshot(building)
        if not bool(slot.get("suspended", False)):
            return
        if page is not None:
            probe_state = await self._probe_existing_login_state(page)
            if probe_state == "ready":
                self._clear_issue_state(building)
                self._update_slot(
                    building,
                    login_state="ready",
                    login_error="",
                    last_error="",
                    last_login_at=_now_text(),
                    last_result="ready",
                )
                self._log(f"[共享桥接] 楼栋浏览器状态恢复: {building}")
                return
        reason = str(slot.get("suspend_reason", "") or slot.get("pending_issue_summary", "") or slot.get("login_error", "") or "").strip()
        raise BuildingPausedError(
            building,
            reason or f"{building} 已暂停等待恢复",
            failure_kind=str(slot.get("failure_kind", "") or "browser_issue").strip() or "browser_issue",
        )

    @staticmethod
    def _format_login_error(raw: Any) -> str:
        text = str(raw or "").strip()
        if not text:
            return "登录失败，请检查楼栋页面和账号状态"
        normalized = text.lower()
        if "not attached to an active page" in normalized:
            return "浏览器页面句柄失效，正在重新绑定页面"
        if "net::err_empty_response" in normalized:
            return "页面无响应，请检查楼栋页面服务或网络"
        if "net::err_connection_refused" in normalized:
            return "页面拒绝连接，请检查楼栋页面服务是否启动"
        if "net::err_connection_timed_out" in normalized or "net::err_timed_out" in normalized:
            return "页面访问超时，请检查楼栋网络或站点状态"
        if "net::err_name_not_resolved" in normalized:
            return "页面地址无法解析，请检查楼栋地址配置"
        if "net::err_internet_disconnected" in normalized:
            return "网络未连接，请检查当前网络"
        if "login_required" in normalized:
            return "登录态已失效，请重新登录"
        if "page.goto:" in normalized:
            return "页面访问失败，请检查楼栋页面是否可达"
        return text

    @staticmethod
    def _build_login_failure_message(building: str, login_state: str, reason: str) -> str:
        state = str(login_state or "").strip().lower()
        if state == "expired":
            return f"{building} 登录态未就绪: {reason}"
        return f"{building} 登录失败: {reason}"

    async def _probe_existing_login_state(self, page: Page) -> str:
        try:
            await page.wait_for_selector("a.p-main__header__menu-item", state="visible", timeout=1500)
            return "ready"
        except Exception:
            pass
        try:
            await page.wait_for_selector("#username", state="visible", timeout=800)
            return "login_required"
        except Exception:
            pass
        return "unknown"

    async def _fail_if_login_not_ready(self, building: str, page: Page) -> None:
        await self._raise_if_suspended(building, page)
        slot = self._slot_snapshot(building)
        login_state = str(slot.get("login_state", "") or "").strip().lower()
        if login_state not in {"failed", "expired"}:
            return
        probe_state = await self._probe_existing_login_state(page)
        if probe_state == "ready":
            self._update_slot(
                building,
                login_state="ready",
                login_error="",
                last_error="",
                last_login_at=_now_text(),
                last_result="ready",
            )
            return
        reason = self._format_login_error(slot.get("login_error") or slot.get("last_error"))
        message = self._build_login_failure_message(building, login_state, reason)
        self._last_error = message
        self._update_slot(
            building,
            login_state="expired" if probe_state == "login_required" else login_state,
            login_error=reason,
            in_use=False,
            last_used_at=_now_text(),
            last_result="failed",
            last_error=message,
        )
        raise BuildingPausedError(
            building,
            message,
            failure_kind=self._classify_failure_kind(reason, login_state=login_state) or "browser_issue",
        )

    def _resolve_login_timeout_ms(self) -> int:
        handover_cfg = self.runtime_config.get("handover_log", {})
        handover_download = handover_cfg.get("download", {}) if isinstance(handover_cfg, dict) else {}
        monthly_perf = self.runtime_config.get("download", {}).get("performance", {})
        if not isinstance(monthly_perf, dict):
            monthly_perf = {}
        value = handover_download.get("login_fill_timeout_ms", monthly_perf.get("login_fill_timeout_ms", 5000))
        try:
            return max(1000, int(value))
        except Exception:
            return 5000

    def _resolve_refresh_timeout_ms(self) -> int:
        handover_cfg = self.runtime_config.get("handover_log", {})
        handover_download = handover_cfg.get("download", {}) if isinstance(handover_cfg, dict) else {}
        monthly_perf = self.runtime_config.get("download", {}).get("performance", {})
        if not isinstance(monthly_perf, dict):
            monthly_perf = {}
        value = handover_download.get("query_result_timeout_ms", monthly_perf.get("query_result_timeout_ms", 20000))
        try:
            return max(5000, int(value))
        except Exception:
            return 20000

    def _clean_sites(self, raw_sites: Any) -> list[dict[str, Any]]:
        output: list[dict[str, Any]] = []
        if not isinstance(raw_sites, list):
            return output
        for item in raw_sites:
            if not isinstance(item, dict):
                continue
            output.append(
                {
                    "building": str(item.get("building", "") or "").strip(),
                    "enabled": bool(item.get("enabled", False)),
                    "host": str(item.get("host", "") or item.get("url", "") or "").strip(),
                    "username": str(item.get("username", "") or "").strip(),
                    "password": str(item.get("password", "") or ""),
                }
            )
        return output

    def _find_site(self, building: str) -> dict[str, Any] | None:
        candidates = self._clean_sites(self.runtime_config.get("internal_source_sites", []))
        if not candidates:
            download_cfg = self.runtime_config.get("download", {})
            if isinstance(download_cfg, dict):
                candidates = self._clean_sites(download_cfg.get("sites", []))
        if not candidates:
            handover_cfg = self.runtime_config.get("handover_log", {})
            if isinstance(handover_cfg, dict):
                candidates = self._clean_sites(handover_cfg.get("sites", []))
                if not candidates:
                    download_cfg = handover_cfg.get("download", {})
                    if isinstance(download_cfg, dict):
                        candidates = self._clean_sites(download_cfg.get("sites", []))
        building_text = str(building or "").strip()
        for site in candidates:
            if str(site.get("building", "")).strip() != building_text:
                continue
            if not bool(site.get("enabled", False)):
                continue
            host = str(site.get("host", "") or "").strip()
            username = str(site.get("username", "") or "").strip()
            password = str(site.get("password", "") or "")
            if not host or not username or not password:
                continue
            return site
        return None

    @staticmethod
    def _resolve_site_url(site: dict[str, Any]) -> str:
        host = str(site.get("host", "") or "").strip()
        if not host:
            return ""
        host = host.replace("http://", "").replace("https://", "").strip().strip("/")
        if not host:
            return ""
        return f"http://{host}/page/main/main.html"

    @classmethod
    def _resolve_api_base_url(cls, site: dict[str, Any]) -> str:
        host = str(site.get("host", "") or "").strip()
        if not host:
            return ""
        host = host.replace("http://", "").replace("https://", "").strip().strip("/")
        if not host:
            return ""
        return f"http://{host}"

    async def _login_if_needed(self, building: str, page: Page, site: dict[str, Any]) -> None:
        login_timeout_ms = self._resolve_login_timeout_ms()
        username = str(site.get("username", "") or "").strip()
        password = str(site.get("password", "") or "")
        refresh_timeout_ms = self._resolve_refresh_timeout_ms()
        target_url = self._resolve_site_url(site)
        if not target_url:
            return

        await prepare_reusable_page(page, target_url=target_url, refresh_timeout_ms=refresh_timeout_ms)
        login_visible = False
        try:
            await page.wait_for_selector("#username", state="visible", timeout=login_timeout_ms)
            login_visible = True
        except Exception:
            login_visible = False

        if login_visible:
            self._update_slot(building, login_state="logging_in", login_error="")
            self._log(f"[共享桥接] 楼栋预登录开始: {building}")
            try:
                await page.fill("#username", username)
                await page.fill("#password", password)
                await page.click("text=登录")
            except Exception as exc:
                reason = self._format_login_error(exc)
                self._update_slot(building, login_state="failed", login_error=reason, last_error=reason)
                raise RuntimeError(self._build_login_failure_message(building, "failed", reason)) from exc

        try:
            await page.wait_for_selector("a.p-main__header__menu-item", state="visible", timeout=20000)
        except Exception as exc:
            reason = self._format_login_error(exc)
            if login_visible:
                self._update_slot(building, login_state="failed", login_error=reason, last_error=reason)
            else:
                self._update_slot(building, login_state="expired", login_error=reason, last_error=reason)
            raise RuntimeError(self._build_login_failure_message(building, "failed" if login_visible else "expired", reason)) from exc

        self._update_slot(
            building,
            browser_ready=True,
            page_ready=True,
            login_state="ready",
            login_error="",
            last_error="",
            last_login_at=_now_text(),
            last_result="ready",
        )
        self._clear_issue_state(building)
        if login_visible:
            self._log(f"[共享桥接] 楼栋预登录成功: {building}")

    async def _ensure_logged_in(self, building: str, page: Page) -> None:
        site = self._find_site(building)
        if site is None:
            self._clear_issue_state(building)
            self._update_slot(building, login_state="waiting", login_error="", last_error="")
            return
        try:
            await self._login_if_needed(building, page, site)
        except Exception as exc:
            error_text = str(exc)
            reason = self._format_login_error(error_text)
            self._last_error = error_text
            if self._slot_login_state(building) not in {"failed", "expired"}:
                self._update_slot(building, login_state="failed", login_error=reason, last_error=error_text)
            raise

    async def _try_recovery_refresh(self, building: str) -> tuple[bool, str]:
        try:
            page = await self._ensure_page(building)
            await page.reload(wait_until="domcontentloaded", timeout=self._resolve_refresh_timeout_ms())
            await self._ensure_logged_in(building, page)
            return True, ""
        except Exception as exc:  # noqa: BLE001
            return False, self._format_login_error(exc)

    async def _try_recovery_reopen(self, building: str) -> tuple[bool, str]:
        site = self._find_site(building)
        target_url = self._resolve_site_url(site or {}) if site else ""
        if not target_url:
            return False, "页面地址未配置，请检查楼栋配置"
        try:
            page = await self._ensure_page(building)
            await page.goto(target_url, wait_until="domcontentloaded", timeout=self._resolve_refresh_timeout_ms())
            await self._ensure_logged_in(building, page)
            return True, ""
        except Exception as exc:  # noqa: BLE001
            return False, self._format_login_error(exc)

    async def _try_recovery_rebuild(self, building: str) -> tuple[bool, str]:
        try:
            page = await self._create_or_replace_slot(building)
            await self._ensure_logged_in(building, page)
            return True, ""
        except Exception as exc:  # noqa: BLE001
            return False, self._format_login_error(exc)

    async def _attempt_building_recovery(
        self,
        building: str,
        *,
        base_reason: str,
        failure_kind: str,
        from_probe: bool = False,
    ) -> bool:
        latest_reason = self._format_login_error(base_reason)
        recovery_attempts = 0
        attempts: list[tuple[str, Callable[[], Awaitable[tuple[bool, str]]]]] = []
        try:
            await self._ensure_page(building)
            attempts.append(("刷新页面", lambda: self._try_recovery_refresh(building)))
            attempts.append(("重新进入页面", lambda: self._try_recovery_reopen(building)))
        except Exception as exc:  # noqa: BLE001
            latest_reason = self._format_login_error(exc)
        attempts.append(("重建浏览器", lambda: self._try_recovery_rebuild(building)))
        for _label, step in attempts[: self.MAX_RECOVERY_ATTEMPTS]:
            recovery_attempts += 1
            self._update_slot(building, recovery_attempts=recovery_attempts)
            self._log(
                f"[共享桥接] 楼栋浏览器自动恢复尝试: {building}, step={_label}, "
                f"attempt={recovery_attempts}/{self.MAX_RECOVERY_ATTEMPTS}"
            )
            ok, reason = await step()
            if ok:
                self._clear_issue_state(building)
                self._update_slot(
                    building,
                    login_state="ready",
                    login_error="",
                    last_error="",
                    last_login_at=_now_text(),
                    last_result="ready",
                )
                self._log(f"[共享桥接] 楼栋浏览器状态恢复: {building}")
                return True
            latest_reason = self._format_login_error(reason or latest_reason)
            self._log(
                f"[共享桥接] 楼栋浏览器自动恢复失败: {building}, step={_label}, "
                f"attempt={recovery_attempts}/{self.MAX_RECOVERY_ATTEMPTS}, reason={latest_reason}"
            )
        summary = self._suspend_building(
            building,
            failure_kind=failure_kind or "browser_issue",
            reason=latest_reason,
            recovery_attempts=recovery_attempts,
        )
        self._update_slot(
            building,
            login_state="expired" if failure_kind == "login_expired" else "failed",
            login_error=latest_reason,
            last_result="failed",
        )
        if not from_probe:
            self._log(f"[共享桥接] 楼栋浏览器已暂停等待恢复: {summary}")
        return False

    async def _async_recovery_probe_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(1)
                for building in self.BUILDINGS:
                    slot = self._slot_snapshot(building)
                    suspended = bool(slot.get("suspended", False))
                    login_state = str(slot.get("login_state", "") or "").strip().lower()
                    if not suspended and login_state not in {"failed", "expired"}:
                        continue
                    next_probe_at = _parse_text_datetime(slot.get("next_probe_at"))
                    if suspended and next_probe_at and datetime.now() < next_probe_at:
                        continue
                    lock = self._locks.get(building)
                    if lock is None or lock.locked():
                        continue
                    async with lock:
                        current = self._slot_snapshot(building)
                        current_suspended = bool(current.get("suspended", False))
                        current_login_state = str(current.get("login_state", "") or "").strip().lower()
                        if not current_suspended and current_login_state not in {"failed", "expired"}:
                            continue
                        try:
                            page = await self._ensure_page(building)
                            probe_state = await self._probe_existing_login_state(page)
                            if probe_state == "ready":
                                self._clear_issue_state(building)
                                self._update_slot(
                                    building,
                                    login_state="ready",
                                    login_error="",
                                    last_error="",
                                    last_login_at=_now_text(),
                                    last_result="ready",
                                )
                                continue
                            if not current_suspended:
                                continue
                            await self._raise_if_suspended(building, page)
                            if not bool(self._slot_snapshot(building).get("suspended", False)):
                                continue
                        except BuildingPausedError:
                            pass
                        await self._attempt_building_recovery(
                            building,
                            base_reason=str(current.get("suspend_reason", "") or current.get("pending_issue_summary", "") or current.get("login_error", "") or ""),
                            failure_kind=str(current.get("failure_kind", "") or "browser_issue").strip() or "browser_issue",
                            from_probe=True,
                        )
        except asyncio.CancelledError:
            return

    async def _async_health_probe_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(self.HEALTH_PROBE_INTERVAL_SEC)
                if self._stopping:
                    return
                for building in self.BUILDINGS:
                    if self._stopping:
                        return
                    slot = self._slot_snapshot(building)
                    if bool(slot.get("in_use", False)) or bool(slot.get("suspended", False)):
                        continue
                    login_state = str(slot.get("login_state", "") or "").strip().lower()
                    if login_state in {"failed", "expired"}:
                        continue
                    lock = self._locks.get(building)
                    if lock is None or lock.locked():
                        continue
                    async with lock:
                        current = self._slot_snapshot(building)
                        if bool(current.get("in_use", False)) or bool(current.get("suspended", False)):
                            continue
                        slot = self._browser_slots.get(building) or {}
                        page = slot.get("page")
                        usable = await self._probe_page_usable(page)
                        if usable:
                            self._health_probe_failures[building] = 0
                            continue
                        failure_count = int(self._health_probe_failures.get(building, 0) or 0) + 1
                        self._health_probe_failures[building] = failure_count
                        self._update_slot(
                            building,
                            page_ready=False,
                            last_error=f"health_probe_failed:{failure_count}",
                            pending_issue_summary="浏览器页面健康巡检失败，等待自动重建",
                        )
                        if failure_count < self.HEALTH_PROBE_FAILURE_THRESHOLD:
                            self._log(
                                f"[共享桥接] 楼栋浏览器健康巡检失败: {building}, "
                                f"failure={failure_count}/{self.HEALTH_PROBE_FAILURE_THRESHOLD}"
                            )
                            continue
                        try:
                            self._log(f"[共享桥接] 楼栋浏览器健康巡检连续失败，开始重建: {building}")
                            await self._create_or_replace_slot(building)
                            self._health_probe_failures[building] = 0
                            self._log(f"[共享桥接] 楼栋浏览器健康巡检已重建: {building}")
                        except Exception as exc:  # noqa: BLE001
                            self._last_error = str(exc)
                            self._update_slot(
                                building,
                                last_error=str(exc),
                                pending_issue_summary=f"浏览器健康巡检重建失败: {self._format_login_error(exc)}",
                            )
                            self._log(f"[共享桥接] 楼栋浏览器健康巡检重建失败: {building}, error={exc}")
        except asyncio.CancelledError:
            return

    async def _async_prelogin_building(self, building: str) -> None:
        if self._stopping:
            return
        lock = self._locks.get(building)
        if lock is None:
            return
        try:
            async with lock:
                if self._stopping:
                    return
                page = await self._ensure_page(building)
                try:
                    await self._ensure_logged_in(building, page)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    if self._stopping:
                        return
                    failure_kind = self._classify_failure_kind(exc, login_state=self._slot_login_state(building))
                    if failure_kind != "unknown":
                        await self._attempt_building_recovery(
                            building,
                            base_reason=str(exc),
                            failure_kind=failure_kind or "browser_issue",
                            from_probe=False,
                        )
                    return
        except asyncio.CancelledError:
            return

    async def _async_initial_prelogin_all(self) -> None:
        tasks = [
            asyncio.create_task(self._async_prelogin_building(building))
            for building in self.BUILDINGS
        ]
        try:
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
        except asyncio.CancelledError:
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            raise
        finally:
            self._initial_prelogin_done_event.set()

    def _track_async_task(self, task: asyncio.Task[Any]) -> asyncio.Task[Any]:
        self._prelogin_tasks.add(task)

        def _discard(done_task: asyncio.Task[Any]) -> None:
            self._prelogin_tasks.discard(done_task)

        task.add_done_callback(_discard)
        return task

    async def _close_slot(self, building: str) -> None:
        slot = self._browser_slots.pop(building, None)
        if not slot:
            self._update_slot(
                building,
                browser_ready=False,
                page_ready=False,
                login_state="waiting",
                last_login_at="",
                login_error="",
                in_use=False,
            )
            return
        page = slot.get("page")
        context = slot.get("context")
        browser = slot.get("browser")
        try:
            if page is not None and not page.is_closed():
                await page.close()
        except Exception:
            pass
        try:
            if context is not None:
                await context.close()
        except Exception:
            pass
        try:
            if browser is not None:
                await browser.close()
        except Exception:
            pass
        self._update_slot(
            building,
            browser_ready=False,
            page_ready=False,
            login_state="waiting",
            last_login_at="",
            login_error="",
            in_use=False,
            current_task="",
            suspended=False,
            suspend_reason="",
            failure_kind="",
            recovery_attempts=0,
            last_failure_at="",
            next_probe_at="",
            pending_issue_summary="",
            slot_created_at="",
            last_recycled_at="",
            jobs_since_recycle=0,
            pending_recycle=False,
        )

    async def _create_or_replace_slot(self, building: str) -> Page:
        if self._playwright is None:
            raise RuntimeError("内网下载浏览器池未初始化")
        await self._close_slot(building)
        recycled_at = _now_text()
        launch_kwargs = self._resolve_browser_options()
        browser: Browser | None = None
        context: BrowserContext | None = None
        try:
            browser = await asyncio.wait_for(
                self._playwright.chromium.launch(**chromium_launch_options(launch_kwargs, self._playwright.chromium.executable_path)),
                timeout=self.BROWSER_CREATE_TIMEOUT_SEC,
            )
        except Exception as exc:
            if "channel" in launch_kwargs:
                launch_kwargs.pop("channel", None)
                try:
                    browser = await asyncio.wait_for(
                        self._playwright.chromium.launch(**chromium_launch_options(launch_kwargs, self._playwright.chromium.executable_path)),
                        timeout=self.BROWSER_CREATE_TIMEOUT_SEC,
                    )
                except Exception as fallback_exc:
                    raise RuntimeError(
                        f"{building} 浏览器启动超时或失败: primary={exc}; fallback={fallback_exc}"
                    ) from fallback_exc
            else:
                raise RuntimeError(f"{building} 浏览器启动超时或失败: {exc}") from exc
        try:
            context = await asyncio.wait_for(
                browser.new_context(
                    accept_downloads=True,
                    viewport={"width": 1600, "height": 1000},
                    device_scale_factor=DEFAULT_REPORT_DEVICE_SCALE_FACTOR,
                ),
                timeout=self.BROWSER_CREATE_TIMEOUT_SEC,
            )
            page = await asyncio.wait_for(
                context.new_page(),
                timeout=self.BROWSER_CREATE_TIMEOUT_SEC,
            )
            await apply_report_page_view(page)
        except BaseException:
            if context is not None:
                try:
                    await context.close()
                except BaseException:
                    pass
            if browser is not None:
                try:
                    await browser.close()
                except BaseException:
                    pass
            raise
        self._browser_slots[building] = {
            "browser": browser,
            "context": context,
            "page": page,
        }
        self._update_slot(
            building,
            browser_ready=True,
            page_ready=True,
            login_state="waiting",
            last_login_at="",
            login_error="",
            in_use=False,
            last_result="ready",
            last_error="",
            suspended=False,
            suspend_reason="",
            failure_kind="",
            recovery_attempts=0,
            last_failure_at="",
            next_probe_at="",
            pending_issue_summary="",
            slot_created_at=recycled_at,
            last_recycled_at=recycled_at,
            jobs_since_recycle=0,
            pending_recycle=False,
        )
        return page

    async def _ensure_page(self, building: str) -> Page:
        slot = self._browser_slots.get(building)
        if not slot:
            return await self._create_or_replace_slot(building)
        page = slot.get("page")
        context = slot.get("context")
        browser = slot.get("browser")
        try:
            browser_connected = bool(browser and browser.is_connected())
        except Exception:
            browser_connected = False
        try:
            page_closed = True if page is None else page.is_closed()
        except Exception:
            page_closed = True
        if not browser_connected or context is None or page_closed:
            return await self._create_or_replace_slot(building)
        if await self._probe_page_usable(page):
            return page
        if isinstance(context, BrowserContext):
            for candidate in list(context.pages):
                if candidate is page:
                    continue
                if await self._probe_page_usable(candidate):
                    slot["page"] = candidate
                    await apply_report_page_view(candidate)
                    self._update_slot(
                        building,
                        page_ready=True,
                        login_error="",
                        last_error="",
                    )
                    self._log(f"[共享桥接] 楼栋浏览器页面句柄已重新绑定: {building}")
                    return candidate
            try:
                new_page = await context.new_page()
                await apply_report_page_view(new_page)
                slot["page"] = new_page
                self._update_slot(
                    building,
                    page_ready=True,
                    login_state="waiting",
                    login_error="",
                    last_error="",
                )
                self._log(f"[共享桥接] 楼栋浏览器页面句柄失效，已新建页面: {building}")
                return new_page
            except Exception as exc:  # noqa: BLE001
                self._log(f"[共享桥接] 楼栋浏览器新建页面失败，将重建槽位: {building}, error={exc}")
        return await self._create_or_replace_slot(building)

    async def _create_alarm_api_request_context(self, building: str) -> tuple[APIRequestContext, str]:
        slot = self._browser_slots.get(building)
        if not isinstance(slot, dict):
            raise RuntimeError(f"{building} 浏览器上下文未初始化")
        context = slot.get("context")
        if not isinstance(context, BrowserContext):
            raise RuntimeError(f"{building} 浏览器上下文未初始化")
        site = self._find_site(building)
        base_url = self._resolve_api_base_url(site or {})
        if not base_url:
            raise RuntimeError(f"{building} 告警 API 地址未配置")
        if self._playwright is None:
            raise RuntimeError("内网下载浏览器池未初始化")
        storage_state = await context.storage_state()
        request_context = await self._playwright.request.new_context(
            base_url=base_url,
            storage_state=storage_state,
        )
        return request_context, base_url

    async def _async_start(self) -> None:
        if self._stopping:
            return
        configure_playwright_environment(self.runtime_config)
        self._playwright = await async_playwright().start()
        self._locks = {building: asyncio.Lock() for building in self.BUILDINGS}
        for building in self.BUILDINGS:
            await self._create_or_replace_slot(building)
        self._recovery_probe_task = asyncio.create_task(self._async_recovery_probe_loop())
        self._health_probe_task = asyncio.create_task(self._async_health_probe_loop())

    async def _async_stop(self) -> None:
        self._stopping = True
        jobs = list(self._job_tasks)
        for task in jobs:
            task.cancel()
        if jobs:
            await asyncio.gather(*jobs, return_exceptions=True)
        if self._health_probe_task is not None:
            self._health_probe_task.cancel()
            try:
                await self._health_probe_task
            except (asyncio.CancelledError, Exception):
                pass
            self._health_probe_task = None
        if self._recovery_probe_task is not None:
            self._recovery_probe_task.cancel()
            try:
                await self._recovery_probe_task
            except (asyncio.CancelledError, Exception):
                pass
            self._recovery_probe_task = None
        self._health_probe_failures.clear()
        pending_prelogin_tasks = list(self._prelogin_tasks)
        for task in pending_prelogin_tasks:
            task.cancel()
        if pending_prelogin_tasks:
            try:
                await asyncio.gather(*pending_prelogin_tasks, return_exceptions=True)
            except Exception:
                pass
        self._prelogin_tasks.clear()
        for building in list(self.BUILDINGS):
            await self._close_slot(building)
        self._browser_slots.clear()
        if self._playwright is not None:
            try:
                await self._playwright.stop()
            except Exception:
                pass
            self._playwright = None

    def _thread_main(self) -> None:
        loop = asyncio.new_event_loop()
        self._loop = loop
        asyncio.set_event_loop(loop)
        startup_task = loop.create_task(self._async_start())
        try:
            loop.run_until_complete(startup_task)
            self._log("[共享桥接] 内网下载浏览器池已启动：5 个楼栋浏览器实例已就绪")
        except Exception as exc:
            self._startup_error = str(exc)
            self._last_error = self._startup_error
            self._ready_event.set()
            self._initial_prelogin_done_event.set()
            try:
                if not startup_task.done():
                    startup_task.cancel()
                    loop.run_until_complete(asyncio.gather(startup_task, return_exceptions=True))
                loop.run_until_complete(self._async_stop())
            except Exception:
                pass
            loop.close()
            self._loop = None
            return
        self._ready_event.set()
        if not self._stopping:
            self._track_async_task(loop.create_task(self._async_initial_prelogin_all()))
        try:
            if not self._stopping:
                loop.run_forever()
        finally:
            try:
                loop.run_until_complete(self._async_stop())
            except Exception:
                pass
            loop.close()
            self._loop = None

    def start(self, *, wait_ready: bool = True, ready_timeout_sec: float = 30.0) -> Dict[str, Any]:
        if self._thread and self._thread.is_alive():
            return {"started": False, "running": True, "reason": "stopping" if self._stopping else "already_running"}
        self._stopping = False
        self._startup_error = ""
        self._ready_event.clear()
        self._initial_prelogin_done_event.clear()
        self._thread = threading.Thread(
            target=self._thread_main,
            name="internal-download-browser-pool",
            daemon=True,
        )
        self._thread.start()
        if not wait_ready:
            return {"started": True, "running": True, "reason": "starting"}
        self._ready_event.wait(timeout=max(0.0, float(ready_timeout_sec or 0.0)))
        if self._startup_error:
            return {
                "started": False,
                "running": False,
                "reason": "startup_failed",
                "error": self._startup_error,
            }
        return {"started": True, "running": True, "reason": "started"}

    def wait_until_ready(self, *, timeout_sec: float = 120.0, require_prelogin: bool = True) -> Dict[str, Any]:
        wait_seconds = max(0.0, float(timeout_sec or 0.0))
        started = time.monotonic()
        self._ready_event.wait(timeout=wait_seconds)
        if self._stopping:
            return {"ready": False, "running": self.is_running(), "reason": "stopping"}
        if self._startup_error:
            return {
                "ready": False,
                "running": False,
                "reason": "startup_failed",
                "error": self._startup_error,
            }
        if not self._ready_event.is_set():
            return {
                "ready": False,
                "running": self.is_running(),
                "reason": "timeout",
                "error": "内网下载浏览器池启动仍在进行",
            }
        if not bool(require_prelogin):
            return {"ready": True, "running": self.is_running(), "reason": "startup_ready"}
        remaining = max(0.0, wait_seconds - (time.monotonic() - started))
        self._initial_prelogin_done_event.wait(timeout=remaining)
        if not self._initial_prelogin_done_event.is_set():
            return {
                "ready": False,
                "running": self.is_running(),
                "reason": "prelogin_timeout",
                "error": "内网下载浏览器池首轮预登录仍在进行",
            }
        return {"ready": True, "running": self.is_running(), "reason": "ready"}

    def stop(self) -> Dict[str, Any]:
        loop = self._loop
        thread = self._thread
        if thread is None or not thread.is_alive():
            if thread is not None and not thread.is_alive():
                self._thread = None
            return {"stopped": False, "running": False, "reason": "not_running"}
        with self._state_lock:
            request_stop = not self._stopping
            self._stopping = True
        self._ready_event.set()
        self._initial_prelogin_done_event.set()
        try:
            if request_stop and loop is not None:
                loop.call_soon_threadsafe(loop.stop)
        except RuntimeError:
            pass
        thread.join(timeout=30)
        if thread.is_alive():
            return {"stopped": False, "running": True, "reason": "cleanup_timeout"}
        self._thread = None
        self._loop = None
        return {"stopped": True, "running": False, "reason": "stopped"}

    def is_running(self) -> bool:
        thread = self._thread
        return bool(thread and thread.is_alive() and self._loop is not None and not self._startup_error)

    @staticmethod
    def _future_with_error(error_text: str) -> concurrent.futures.Future[Any]:
        future: concurrent.futures.Future[Any] = concurrent.futures.Future()
        future.set_exception(RuntimeError(str(error_text or "").strip() or "内网下载浏览器池未就绪"))
        return future

    def _ensure_ready_for_submit(self, *, timeout_sec: float | None = None) -> str:
        if self._stopping:
            return "内网下载浏览器池正在关闭"
        if self._thread is None and self._loop is None:
            return "内网下载浏览器池未启动"
        if self._ready_event.is_set():
            return ""
        ready_result = self.wait_until_ready(
            timeout_sec=self.SUBMIT_READY_TIMEOUT_SEC if timeout_sec is None else timeout_sec,
            require_prelogin=False,
        )
        if bool(ready_result.get("ready", False)):
            return ""
        return str(
            ready_result.get("error")
            or ready_result.get("reason")
            or "内网下载浏览器池启动仍在进行"
        ).strip()

    @asynccontextmanager
    async def _building_job_lock(self, building: str, owner: str):
        page_lock = self._locks.get(building)
        if page_lock is None:
            raise RuntimeError(f"楼栋浏览器锁未初始化: {building}")
        task = asyncio.current_task()
        self._job_tasks.add(task)
        is_screenshot = owner == "system_screenshot_capture"
        if not is_screenshot:
            self._source_job_waiters[building] = self._source_job_waiters.get(building, 0) + 1
        acquired = False
        page_lock_acquired = False
        try:
            timeout = self.SCREENSHOT_RESOURCE_LOCK_TIMEOUT_SEC if is_screenshot else self.BUILDING_RESOURCE_LOCK_TIMEOUT_SEC
            deadline = time.monotonic() + timeout
            while not acquired:
                if self._stopping:
                    raise asyncio.CancelledError()
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    owner_info = building_browser_lock_snapshot().get("owners", {}).get(building, {})
                    owner_label = str(owner_info.get("owner", "") or "无已登记持有者")
                    slot = self._slot_snapshot(building)
                    raise BuildingBrowserBusyError(
                        f"{building} 浏览器资源等待超时: 全局持有者={owner_label}, "
                        f"页面任务={slot.get('current_task') or '-'}, "
                        f"页面锁={'占用' if page_lock.locked() else '空闲'}, "
                        f"源文件等待数={self._source_job_waiters.get(building, 0)}"
                    )
                # Do not hold the global lock while waiting for login or page recovery.
                if not is_screenshot or not self._source_job_waiters.get(building, 0):
                    try:
                        await asyncio.wait_for(page_lock.acquire(), timeout=min(0.2, remaining))
                        page_lock_acquired = True
                    except asyncio.TimeoutError:
                        continue
                    if not is_screenshot or not self._source_job_waiters.get(building, 0):
                        acquired = acquire_building_browser_lock(building, owner=owner, timeout_sec=0)
                    if not acquired:
                        page_lock.release()
                        page_lock_acquired = False
                if not acquired:
                    await asyncio.sleep(0.1)
            yield
        finally:
            if acquired:
                release_building_browser_lock(building)
            if page_lock_acquired:
                page_lock.release()
            if not is_screenshot:
                count = self._source_job_waiters.get(building, 1) - 1
                if count:
                    self._source_job_waiters[building] = count
                else:
                    self._source_job_waiters.pop(building, None)
            self._job_tasks.discard(task)

    async def _run_building_job(
        self,
        building: str,
        runner: Callable[[Page], Awaitable[Any]],
        *,
        owner: str = "source_file_download",
    ) -> Any:
        if building not in self.BUILDINGS:
            raise ValueError(f"不支持的内网下载楼栋: {building}")
        lock = self._locks.get(building)
        if lock is None:
            raise RuntimeError(f"楼栋浏览器锁未初始化: {building}")
        async with self._building_job_lock(building, owner):
            try:
                self._mark_slot_recycle_pending_if_needed(building)
                await self._recycle_slot_if_needed(building)
                last_exc: Exception | None = None
                max_attempts = 1 if owner == "system_screenshot_capture" else self.MAX_JOB_ATTEMPTS
                for attempt in range(max_attempts):
                    page = await self._ensure_page(building)
                    await self._fail_if_login_not_ready(building, page)
                    try:
                        if owner != "inspection_data_source" or self._slot_login_state(building) != "ready":
                            await self._ensure_logged_in(building, page)
                    except Exception as exc:  # noqa: BLE001
                        failure_kind = self._classify_failure_kind(exc, login_state=self._slot_login_state(building))
                        if failure_kind == "unknown":
                            raise
                        recovered = await self._attempt_building_recovery(
                            building,
                            base_reason=str(exc),
                            failure_kind=failure_kind or "browser_issue",
                            from_probe=False,
                        )
                        if not recovered:
                            pause_info = self.get_building_pause_info(building)
                            raise BuildingPausedError(
                                building,
                                str(pause_info.get("suspend_reason", "") or str(exc)).strip(),
                                failure_kind=str(pause_info.get("failure_kind", "") or failure_kind).strip() or "browser_issue",
                            ) from exc
                        last_exc = exc if isinstance(exc, Exception) else RuntimeError(str(exc))
                        continue
                    self._update_slot(
                        building,
                        in_use=True,
                        current_task=owner,
                        last_used_at=_now_text(),
                        last_result="running",
                        last_error="",
                    )
                    try:
                        result = await runner(page)
                        if self._runner_result_failed(result):
                            error_text = self._runner_result_error_text(result)
                            # A missing inspection report must not recycle the shared building browser.
                            if owner == "inspection_data_source" and self._classify_failure_kind(error_text) == "unknown":
                                self._update_slot(building, last_result="failed", last_error=error_text)
                                return result
                            self._last_error = error_text
                            self._update_slot(
                                building,
                                in_use=False,
                                last_used_at=_now_text(),
                                last_result="failed",
                                last_error=error_text,
                                current_task="",
                                pending_issue_summary="下载失败，已准备重建该楼浏览器后重试",
                            )
                            if attempt < self.MAX_JOB_ATTEMPTS - 1:
                                self._log(
                                    f"[共享桥接] 楼栋源文件下载失败，重建浏览器后重试: "
                                    f"{building}, attempt={attempt + 1}/{self.MAX_JOB_ATTEMPTS}, error={error_text}"
                                )
                                await self._rebuild_slot_after_job_failure(building, error_text, final=False)
                                last_exc = RuntimeError(error_text)
                                continue
                            self._log(f"[共享桥接] 楼栋源文件下载失败，已停止重试: {building}, error={error_text}")
                            await self._rebuild_slot_after_job_failure(building, error_text, final=True)
                            return result
                        refreshed_page = await self._ensure_page(building)
                        if refreshed_page is not page:
                            self._log(f"[共享桥接] 楼栋浏览器异常，已重建: {building}")
                            await self._ensure_logged_in(building, refreshed_page)
                        self._update_slot(
                            building,
                            in_use=False,
                            current_task="",
                            login_state="ready",
                            login_error="",
                            last_used_at=_now_text(),
                            last_login_at=_now_text(),
                            last_result="success",
                            last_error="",
                            jobs_since_recycle=int(self._slot_snapshot(building).get("jobs_since_recycle", 0) or 0) + 1,
                        )
                        self._mark_slot_recycle_pending_if_needed(building)
                        await self._recycle_slot_if_needed(building)
                        self._log(f"[共享桥接] 楼栋浏览器复用成功: {building}")
                        return result
                    except Exception as exc:  # noqa: BLE001
                        error_text = str(exc)
                        self._last_error = error_text
                        failure_kind = self._classify_failure_kind(error_text)
                        if owner in {"system_screenshot_capture", "inspection_data_source"} and failure_kind == "unknown":
                            self._update_slot(building, last_result="failed", last_error=error_text)
                            raise
                        if failure_kind == "unknown" and attempt < self.MAX_JOB_ATTEMPTS - 1:
                            self._update_slot(
                                building,
                                in_use=False,
                                current_task="",
                                last_used_at=_now_text(),
                                last_result="failed",
                                last_error=error_text,
                                pending_issue_summary="下载异常，已准备重建该楼浏览器后重试",
                            )
                            self._log(
                                f"[共享桥接] 楼栋源文件下载异常，重建浏览器后重试: "
                                f"{building}, attempt={attempt + 1}/{self.MAX_JOB_ATTEMPTS}, error={error_text}"
                            )
                            await self._rebuild_slot_after_job_failure(building, error_text, final=False)
                            last_exc = exc if isinstance(exc, Exception) else RuntimeError(error_text)
                            continue
                        if failure_kind != "unknown":
                            recovered = await self._attempt_building_recovery(
                                building,
                                base_reason=error_text,
                                failure_kind=failure_kind or "browser_issue",
                                from_probe=False,
                            )
                            if recovered and attempt < self.MAX_JOB_ATTEMPTS - 1:
                                last_exc = exc if isinstance(exc, Exception) else RuntimeError(error_text)
                                continue
                            if not recovered:
                                pause_info = self.get_building_pause_info(building)
                                self._update_slot(
                                    building,
                                    in_use=False,
                                    current_task="",
                                    last_used_at=_now_text(),
                                    last_result="failed",
                                    last_error=str(pause_info.get("suspend_reason", "") or error_text).strip(),
                                )
                                raise BuildingPausedError(
                                    building,
                                    str(pause_info.get("suspend_reason", "") or error_text).strip(),
                                    failure_kind=str(pause_info.get("failure_kind", "") or failure_kind).strip() or "browser_issue",
                                ) from exc
                        self._update_slot(
                            building,
                            in_use=False,
                            current_task="",
                            last_used_at=_now_text(),
                            last_result="failed",
                            last_error=error_text,
                        )
                        await self._rebuild_slot_after_job_failure(building, error_text, final=True)
                        raise
                if last_exc is not None:
                    raise last_exc
                raise RuntimeError(f"{building} 下载未能开始")
            finally:
                self._update_slot(building, in_use=False, current_task="")

    async def _run_building_alarm_job(
        self,
        building: str,
        runner: Callable[[APIRequestContext, str], Awaitable[Any]],
    ) -> Any:
        if building not in self.BUILDINGS:
            raise ValueError(f"不支持的内网下载楼栋: {building}")
        lock = self._locks.get(building)
        if lock is None:
            raise RuntimeError(f"楼栋浏览器锁未初始化: {building}")
        async with self._building_job_lock(building, "alarm_event_export"):
            try:
                self._mark_slot_recycle_pending_if_needed(building)
                await self._recycle_slot_if_needed(building)
                last_exc: Exception | None = None
                for attempt in range(self.MAX_JOB_ATTEMPTS):
                    page = await self._ensure_page(building)
                    await self._fail_if_login_not_ready(building, page)
                    try:
                        await self._ensure_logged_in(building, page)
                    except Exception as exc:  # noqa: BLE001
                        failure_kind = self._classify_failure_kind(exc, login_state=self._slot_login_state(building))
                        if failure_kind == "unknown":
                            raise
                        recovered = await self._attempt_building_recovery(
                            building,
                            base_reason=str(exc),
                            failure_kind=failure_kind or "browser_issue",
                            from_probe=False,
                        )
                        if not recovered:
                            pause_info = self.get_building_pause_info(building)
                            raise BuildingPausedError(
                                building,
                                str(pause_info.get("suspend_reason", "") or str(exc)).strip(),
                                failure_kind=str(pause_info.get("failure_kind", "") or failure_kind).strip() or "browser_issue",
                            ) from exc
                        last_exc = exc if isinstance(exc, Exception) else RuntimeError(str(exc))
                        continue
                    self._update_slot(
                        building,
                        in_use=True,
                        current_task="alarm_event_export",
                        last_used_at=_now_text(),
                        last_result="running",
                        last_error="",
                    )
                    request_context: APIRequestContext | None = None
                    try:
                        request_context, base_url = await self._create_alarm_api_request_context(building)
                        result = await runner(request_context, base_url)
                        refreshed_page = await self._ensure_page(building)
                        if refreshed_page is not page:
                            self._log(f"[共享桥接] 楼栋浏览器异常，已重建: {building}")
                            await self._ensure_logged_in(building, refreshed_page)
                        self._update_slot(
                            building,
                            in_use=False,
                            current_task="",
                            login_state="ready",
                            login_error="",
                            last_used_at=_now_text(),
                            last_login_at=_now_text(),
                            last_result="success",
                            last_error="",
                            jobs_since_recycle=int(self._slot_snapshot(building).get("jobs_since_recycle", 0) or 0) + 1,
                        )
                        self._mark_slot_recycle_pending_if_needed(building)
                        await self._recycle_slot_if_needed(building)
                        return result
                    except Exception as exc:  # noqa: BLE001
                        error_text = str(exc)
                        self._last_error = error_text
                        failure_kind = self._classify_failure_kind(error_text)
                        if failure_kind == "unknown":
                            failure_kind = "alarm_query_failed"
                        recovered = await self._attempt_building_recovery(
                            building,
                            base_reason=error_text,
                            failure_kind=failure_kind or "browser_issue",
                            from_probe=False,
                        )
                        if recovered and attempt < self.MAX_JOB_ATTEMPTS - 1:
                            last_exc = exc if isinstance(exc, Exception) else RuntimeError(error_text)
                            continue
                        if not recovered:
                            pause_info = self.get_building_pause_info(building)
                            self._update_slot(
                                building,
                                in_use=False,
                                current_task="",
                                last_used_at=_now_text(),
                                last_result="failed",
                                last_error=str(pause_info.get("suspend_reason", "") or error_text).strip(),
                            )
                            raise BuildingPausedError(
                                building,
                                str(pause_info.get("suspend_reason", "") or error_text).strip(),
                                failure_kind=str(pause_info.get("failure_kind", "") or failure_kind).strip() or "browser_issue",
                            ) from exc
                        self._update_slot(
                            building,
                            in_use=False,
                            current_task="",
                            last_used_at=_now_text(),
                            last_result="failed",
                            last_error=error_text,
                        )
                        raise
                    finally:
                        if request_context is not None:
                            try:
                                await request_context.dispose()
                            except Exception:
                                pass
                if last_exc is not None:
                    raise last_exc
                raise RuntimeError(f"{building} 告警信息导出未能开始")
            finally:
                self._update_slot(building, in_use=False, current_task="")

    def submit_building_job(
        self,
        building: str,
        runner: Callable[[Page], Awaitable[Any]],
        *,
        owner: str = "source_file_download",
    ) -> concurrent.futures.Future[Any]:
        not_ready_reason = self._ensure_ready_for_submit(
            timeout_sec=0 if owner == "system_screenshot_capture" else None
        )
        if not_ready_reason:
            if owner == "system_screenshot_capture":
                return self._future_with_error(f"楼栋浏览器仍在初始化，截图延后: {not_ready_reason}")
            return self._future_with_error(f"内网下载浏览器池未就绪: {not_ready_reason}")
        loop = self._loop
        if not self.is_running() or loop is None:
            return self._future_with_error("内网下载浏览器池未启动")
        if self._locks.get(building) is None:
            return self._future_with_error(f"楼栋浏览器锁未初始化: {building}")
        return asyncio.run_coroutine_threadsafe(
            self._run_building_job(building, runner, owner=owner),
            loop,
        )

    def submit_building_alarm_job(
        self,
        building: str,
        runner: Callable[[APIRequestContext, str], Awaitable[Any]],
    ) -> concurrent.futures.Future[Any]:
        not_ready_reason = self._ensure_ready_for_submit()
        if not_ready_reason:
            return self._future_with_error(f"内网下载浏览器池未就绪: {not_ready_reason}")
        loop = self._loop
        if not self.is_running() or loop is None:
            return self._future_with_error("内网下载浏览器池未启动")
        if self._locks.get(building) is None:
            return self._future_with_error(f"楼栋浏览器锁未初始化: {building}")
        return asyncio.run_coroutine_threadsafe(
            self._run_building_alarm_job(building, runner),
            loop,
        )

    def get_health_snapshot(self) -> Dict[str, Any]:
        with self._state_lock:
            page_slots = [copy.deepcopy(self._slot_state[building]) for building in self.BUILDINGS]
        for slot in page_slots:
            created_at = _parse_text_datetime(slot.get("slot_created_at"))
            slot["slot_age_sec"] = (
                max(0, int((datetime.now() - created_at).total_seconds()))
                if created_at is not None
                else 0
            )
            slot["jobs_since_recycle"] = int(slot.get("jobs_since_recycle", 0) or 0)
            slot["pending_recycle"] = bool(slot.get("pending_recycle", False))
        active_buildings = [slot["building"] for slot in page_slots if bool(slot.get("in_use", False))]
        startup_ready = self._ready_event.is_set() and self.is_running()
        initial_prelogin_done = self._initial_prelogin_done_event.is_set()
        return {
            "enabled": True,
            "browser_ready": startup_ready and initial_prelogin_done,
            "startup_ready": startup_ready,
            "initial_prelogin_done": initial_prelogin_done,
            "health_probe": {
                "enabled": True,
                "interval_sec": self.HEALTH_PROBE_INTERVAL_SEC,
                "failure_threshold": self.HEALTH_PROBE_FAILURE_THRESHOLD,
                "failure_counts": dict(self._health_probe_failures),
            },
            "page_slots": page_slots,
            "active_buildings": active_buildings,
            "browser_resource_locks": building_browser_lock_snapshot(),
            "last_error": self._last_error,
        }
