from __future__ import annotations

import asyncio
import errno
import shutil
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

from playwright.async_api import BrowserContext, Page, async_playwright

from app.config.inspection_data_config import INSPECTION_REPORT_TEMPLATES
from app.config.energy_report_download_config import ENERGY_REPORT_TEMPLATES, PUE_CONFIRMATION_TEMPLATES

from pipeline_utils import chromium_launch_options, configure_playwright_environment

from app.shared.runtime.internal_download_browser_pool_runtime import (
    get_internal_download_browser_pool,
)
from app.shared.utils.playwright_page_reuse import (
    DEFAULT_REPORT_DEVICE_SCALE_FACTOR,
    DEFAULT_REPORT_PAGE_ZOOM,
    apply_report_page_view,
    prepare_reusable_page,
)


_RUNTIME_CONFIG: Optional[Dict[str, Any]] = None


def set_runtime_config(config: Dict[str, Any]) -> None:
    global _RUNTIME_CONFIG
    _RUNTIME_CONFIG = config


def _extract_site_host(raw_value: Any) -> str:
    raw = str(raw_value or "").strip()
    if not raw:
        return ""
    if raw.startswith("http://") or raw.startswith("https://"):
        parsed = urlparse(raw)
        return str(parsed.hostname or "").strip()
    parsed = urlparse(f"http://{raw}")
    return str(parsed.hostname or "").strip()


def _resolve_site_url(site: Dict[str, Any]) -> str:
    host = _extract_site_host(site.get("host", "")) or _extract_site_host(
        site.get("url", "")
    )
    if not host:
        return ""
    return f"http://{host}/page/main/main.html"


async def _await_ready_browser_pool(*, browser_pool: Any | None, config: Dict[str, Any]) -> Any | None:
    download_cfg = config.get("download", {}) if isinstance(config.get("download", {}), dict) else {}
    deployment_cfg = config.get("deployment", {}) if isinstance(config.get("deployment", {}), dict) else {}
    role_mode = str(deployment_cfg.get("role_mode", "") or "").strip().lower()
    internal_mode = role_mode == "internal"
    wait_timeout_sec = 0.0
    try:
        configured_timeout = float(download_cfg.get("browser_pool_wait_timeout_sec", 0) or 0)
    except Exception:  # noqa: BLE001
        configured_timeout = 0.0
    if configured_timeout > 0:
        wait_timeout_sec = configured_timeout
    elif internal_mode:
        wait_timeout_sec = 120.0
    if wait_timeout_sec <= 0:
        return browser_pool or get_internal_download_browser_pool()

    loop = asyncio.get_running_loop()
    deadline = loop.time() + wait_timeout_sec
    candidate = browser_pool
    last_ready_result: Dict[str, Any] = {}
    while loop.time() < deadline:
        candidate = candidate or get_internal_download_browser_pool()
        if candidate is None:
            await asyncio.sleep(0.25)
            continue
        wait_until_ready = getattr(candidate, "wait_until_ready", None)
        if callable(wait_until_ready):
            remaining = max(0.1, deadline - loop.time())
            try:
                ready_result = await asyncio.to_thread(wait_until_ready, timeout_sec=remaining)
            except TypeError:
                ready_result = await asyncio.to_thread(wait_until_ready, remaining)
            except Exception:  # noqa: BLE001
                ready_result = {}
            last_ready_result = ready_result if isinstance(ready_result, dict) else {}
            if bool(ready_result.get("ready", False)):
                return candidate
            if internal_mode:
                break
        is_running = getattr(candidate, "is_running", None)
        if callable(is_running) and not internal_mode:
            try:
                if bool(is_running()):
                    return candidate
            except Exception:  # noqa: BLE001
                pass
        await asyncio.sleep(0.25)
    if internal_mode:
        reason = ""
        if isinstance(last_ready_result, dict):
            reason = str(
                last_ready_result.get("error")
                or last_ready_result.get("reason")
                or ""
            ).strip()
        raise RuntimeError(reason or "内网下载浏览器池未就绪")
    return candidate


def _normalize_text(value: Any, default: str = "-") -> str:
    text = str(value or "").strip()
    return text if text else default


def _as_int(value: Any, default: int) -> int:
    try:
        return int(value)
    except Exception:  # noqa: BLE001
        return int(default)


def _is_timeout_error(text: str) -> bool:
    return "timeout" in str(text).lower()


def _xpath_literal(value: Any) -> str:
    text = str(value or "")
    if "'" not in text:
        return f"'{text}'"
    if '"' not in text:
        return f'"{text}"'
    return "concat(" + ', "\'", '.join(f"'{part}'" for part in text.split("'")) + ")"


@dataclass
class StepError(Exception):
    step: str
    detail: str

    def __str__(self) -> str:
        return self.detail


def _template_name_candidates(template_name: str) -> List[str]:
    base = str(template_name or "").strip()
    candidates: List[str] = []
    if base:
        candidates.append(base)

    if "列头柜支路电流" in base or "支路功率" in base:
        for alias in ("列头柜支路电流", "支路功率"):
            if alias not in candidates:
                candidates.append(alias)
        return candidates

    if base and "交接班日志" not in base:
        return candidates

    aliases = [
        "交接班日志（李世龙）",
        "交接班日志(李世龙）",
        "交接班日志（李世龙)",
        "交接班日志(李世龙)",
    ]
    for alias in aliases:
        if alias not in candidates:
            candidates.append(alias)
    return candidates


class DownloadGateway:
    def __init__(self, full_config: Dict[str, Any]) -> None:
        self.full_config = full_config
        self.download_cfg = (
            full_config.get("download", {}) if isinstance(full_config, dict) else {}
        )
        self.handover_cfg = (
            full_config.get("handover_log", {}) if isinstance(full_config, dict) else {}
        )

    @staticmethod
    def _report_template_selectors(name: str) -> List[str]:
        name_literal = _xpath_literal(name)
        if name in ENERGY_REPORT_TEMPLATES or name in INSPECTION_REPORT_TEMPLATES.values() or name == "全景平台月报":
            return [
                "xpath=//div[contains(concat(' ', normalize-space(@class), ' '), "
                f"' showTemplate ') and normalize-space(@title)={name_literal}]",
                "xpath=//div[contains(concat(' ', normalize-space(@class), ' '), "
                "' showTemplate ') and (.//span[normalize-space(.)="
                f"{name_literal}] or normalize-space(.)={name_literal})]",
            ]
        return [
            (
                "xpath=//div[contains(concat(' ', normalize-space(@class), ' '), "
                "' showTemplate ') and normalize-space(@title)="
                f"{name_literal}]"
            ),
            (
                "xpath=//div[contains(concat(' ', normalize-space(@class), ' '), "
                "' showTemplate ') and contains(normalize-space(@title),"
                f"{name_literal})]"
            ),
            (
                "xpath=//div[contains(concat(' ', normalize-space(@class), ' '), "
                "' showTemplate ') and (.//span[normalize-space(.)="
                f"{name_literal}] or normalize-space(.)={name_literal})]"
            ),
            (
                "xpath=//span[normalize-space(.)="
                f"{name_literal}]/ancestor::div[contains(concat(' ', normalize-space(@class), ' '), "
                "' showTemplate ')][1]"
            ),
            (
                "xpath=//td[.//div[contains(concat(' ', normalize-space(@class), ' '), "
                "' showTemplate ') and (normalize-space(@title)="
                f"{name_literal} or contains(normalize-space(@title), {name_literal}))]]"
            ),
            f'tr:has-text("{name}")',
            f'div.showTemplate:has-text("{name}")',
        ]

    @staticmethod
    def _is_branch_source_download(*, template_name: str, sheet_name: str) -> bool:
        text = f"{template_name or ''} {sheet_name or ''}"
        return any(
            token in text
            for token in (
                "支路功率",
                "支路电流",
                "支路开关",
                "列头柜支路电流",
                "列头柜支路开关",
                "制冷单元模式切换参数",
            )
        )

    @staticmethod
    def _is_building_full_cabinet_power_download(*, template_name: str, sheet_name: str) -> bool:
        text = f"{template_name or ''} {sheet_name or ''}"
        return "楼栋全机柜功率" in text

    @staticmethod
    def _is_air_conditioner_temperature_humidity_download(*, template_name: str, sheet_name: str) -> bool:
        text = f"{template_name or ''} {sheet_name or ''}"
        return "空调温湿度报表" in text

    @staticmethod
    def _is_top5_monthly_report_download(*, template_name: str, sheet_name: str) -> bool:
        text = f"{template_name or ''} {sheet_name or ''}"
        return any(
            token in text
            for token in (
                "阿里南通容量报表",
                "C楼容量报表",
                "D楼容量报表",
                "E楼容量报表",
            )
        )

    @staticmethod
    async def _template_page_signature(frame1) -> str:
        try:
            return await frame1.evaluate(
                """() => {
                    const nodes = Array.from(document.querySelectorAll(
                        'tbody tr, tr[data-index], div.showTemplate, .showTemplate, li.page-number, .page-number, li.page-next, .page-next, [title="下一页"]'
                    ));
                    return nodes.map((node) => {
                        const cls = node.getAttribute('class') || '';
                        const title = node.getAttribute('title') || '';
                        const text = (node.innerText || node.textContent || '').trim();
                        return `${cls}|${title}|${text}`;
                    }).join('\\n').slice(0, 6000);
                }"""
            )
        except Exception:  # noqa: BLE001
            return ""

    async def _wait_template_page_settled(
        self,
        frame1,
        *,
        previous_signature: str = "",
        timeout_ms: int = 3500,
    ) -> None:
        deadline = time.monotonic() + max(0.8, int(timeout_ms or 3500) / 1000)
        last_signature = ""
        stable_since = 0.0
        changed_once = False
        while time.monotonic() < deadline:
            signature = await self._template_page_signature(frame1)
            now = time.monotonic()
            if previous_signature and signature and signature != previous_signature:
                changed_once = True
            if signature and signature == last_signature:
                if stable_since <= 0:
                    stable_since = now
                if now - stable_since >= (0.8 if changed_once else 1.2):
                    return
            else:
                stable_since = now if signature else 0.0
                last_signature = signature
            await asyncio.sleep(0.2)

    async def _wait_active_template_page_number(
        self,
        frame1,
        *,
        expected_page_number: int,
        timeout_ms: int = 3500,
    ) -> bool:
        if expected_page_number <= 0:
            return True
        deadline = time.monotonic() + max(0.8, int(timeout_ms or 3500) / 1000)
        selectors = [
            "li.page-number.active",
            ".page-number.active",
            ".pagination li.active",
        ]
        while time.monotonic() < deadline:
            for selector in selectors:
                try:
                    locator = frame1.locator(selector).first
                    if await locator.count() == 0:
                        continue
                    text = str(await locator.inner_text(timeout=300) or "").strip()
                    if text == str(expected_page_number):
                        return True
                except Exception:  # noqa: BLE001
                    continue
            await asyncio.sleep(0.2)
        return False

    async def _click_active_template_page_number(
        self,
        frame1,
        *,
        debug_step_log: bool = False,
        building: str = "",
        template_name: str = "",
        page_number: int = 0,
    ) -> bool:
        selectors = [
            'li.page-number.active a',
            'li.page-number.active',
            '.pagination li.active a',
            '.pagination li.active',
            '.page-number.active a',
            '.page-number.active',
        ]
        for selector in selectors:
            try:
                locator = frame1.locator(selector).first
                if await locator.count() == 0:
                    continue
                await locator.wait_for(state="visible", timeout=500)
                page_text = ""
                try:
                    page_text = str(await locator.inner_text(timeout=300) or "").strip()
                except Exception:  # noqa: BLE001
                    page_text = ""
                await locator.scroll_into_view_if_needed()
                before_signature = await self._template_page_signature(frame1)
                await locator.click(force=True)
                if page_number > 0:
                    await self._wait_active_template_page_number(
                        frame1,
                        expected_page_number=page_number,
                        timeout_ms=2500,
                    )
                await self._wait_template_page_settled(
                    frame1,
                    previous_signature=before_signature,
                    timeout_ms=3500,
                )
                self._debug_log(
                    debug_step_log,
                    building,
                    f"已点击当前页码触发模板列表加载 page={page_text or page_number or '-'}, template={template_name}",
                )
                return True
            except Exception:  # noqa: BLE001
                continue
        return False

    async def _click_template_next_page(
        self,
        frame1,
        *,
        debug_step_log: bool = False,
        building: str = "",
        template_name: str = "",
        page_number: int = 0,
    ) -> bool:
        selectors = [
            'li.page-next:not(.disabled):not(.ui-state-disabled) a',
            'li.page-next:not(.disabled):not(.ui-state-disabled)',
            'li.page-next a',
            'li.page-next',
            '.page-next:not(.disabled):not(.ui-state-disabled) a',
            '.page-next a',
            '.page-next',
            'xpath=//li[contains(concat(" ", normalize-space(@class), " "), " page-next ")]//a[normalize-space(.)="›" or normalize-space(.)=">" or contains(normalize-space(.),"›")]',
            'xpath=//*[contains(concat(" ", normalize-space(@class), " "), " page-next ") and not(contains(@class,"disabled"))]',
            'button[title="下一页"]:not([disabled])',
            'a[title="下一页"]',
            '.x-tbar-page-next:not(.x-item-disabled)',
            '.x-paging-next:not(.x-item-disabled)',
            'xpath=//*[contains(@class,"x-tbar-page-next") and not(contains(@class,"x-item-disabled"))]',
            'xpath=//*[normalize-space(.)="下一页" and not(@disabled)]',
        ]
        for selector in selectors:
            try:
                locator = frame1.locator(selector).first
                if await locator.count() == 0:
                    continue
                await locator.wait_for(state="visible", timeout=300)
                await locator.scroll_into_view_if_needed()
                before_signature = await self._template_page_signature(frame1)
                click_errors: List[str] = []
                for strategy in ("force", "js", "dispatch"):
                    try:
                        if strategy == "force":
                            await locator.click(force=True, timeout=1000)
                        elif strategy == "js":
                            await locator.evaluate("(el) => el.click()")
                        else:
                            await locator.dispatch_event("click")
                        break
                    except Exception as click_exc:  # noqa: BLE001
                        click_errors.append(f"{strategy}: {click_exc}")
                else:
                    raise RuntimeError("; ".join(click_errors))
                active_ok = await self._wait_active_template_page_number(
                    frame1,
                    expected_page_number=page_number + 1,
                    timeout_ms=3500,
                )
                await self._wait_template_page_settled(
                    frame1,
                    previous_signature=before_signature,
                    timeout_ms=6000,
                )
                after_signature = await self._template_page_signature(frame1)
                if before_signature and after_signature == before_signature and not active_ok:
                    self._debug_log(
                        debug_step_log,
                        building,
                        f"下一页点击后列表未变化，继续尝试其他翻页按钮 selector={selector}, template={template_name}",
                    )
                    continue
                self._debug_log(
                    debug_step_log,
                    building,
                    f"报表模板未在第{page_number}页命中，已点击下一页继续查找 template={template_name}",
                )
                return True
            except Exception:  # noqa: BLE001
                continue
        self._debug_log(
            debug_step_log,
            building,
            f"报表模板未在第{page_number}页命中，且未找到可用下一页按钮 template={template_name}",
        )
        return False

    async def _find_report_template_locator(
        self,
        frame1,
        *,
        template_name: str,
        timeout_ms: int,
        debug_step_log: bool = False,
        building: str = "",
    ):
        names = _template_name_candidates(template_name)
        report_locator = None
        attempts = max(1, min(20, int(timeout_ms / 500)))
        for page_number in range(1, attempts + 1):
            await self._wait_template_page_settled(frame1, timeout_ms=1800)
            await self._click_active_template_page_number(
                frame1,
                debug_step_log=debug_step_log,
                building=building,
                template_name=template_name,
                page_number=page_number,
            )
            page_deadline = time.monotonic() + 3.5
            for name in names:
                for selector in self._report_template_selectors(name):
                    candidate = frame1.locator(selector).first
                    try:
                        remaining_ms = max(250, int((page_deadline - time.monotonic()) * 1000))
                        await candidate.wait_for(state="visible", timeout=min(1800, remaining_ms))
                        self._debug_log(
                            debug_step_log,
                            building,
                            f"报表模板已找到 page={page_number}, template={template_name}",
                        )
                        return candidate
                    except Exception:  # noqa: BLE001
                        continue
            moved = await self._click_template_next_page(
                frame1,
                debug_step_log=debug_step_log,
                building=building,
                template_name=template_name,
                page_number=page_number,
            )
            if not moved:
                break
        return report_locator

    async def _report_template_visible(
        self,
        page: Page,
        *,
        template_name: str,
        timeout_ms: int,
        debug_step_log: bool = False,
        building: str = "",
    ) -> bool:
        names = _template_name_candidates(template_name)
        if not names:
            return True

        deadline = time.monotonic() + max(0.5, int(timeout_ms) / 1000)
        while time.monotonic() < deadline:
            remaining_ms = max(50, int((deadline - time.monotonic()) * 1000))
            frame1 = None
            try:
                level1 = await page.wait_for_selector(
                    "iframe#right-content",
                    state="attached",
                    timeout=min(500, remaining_ms),
                )
                frame1 = await level1.content_frame()
            except Exception:  # noqa: BLE001
                frame1 = None

            if frame1 is not None:
                try:
                    locator = await self._find_report_template_locator(
                        frame1,
                        template_name=template_name,
                        timeout_ms=min(5000, remaining_ms),
                        debug_step_log=debug_step_log,
                        building=building,
                    )
                    if locator is not None:
                        return True
                except Exception:  # noqa: BLE001
                    pass

            sleep_seconds = min(0.25, max(0.05, deadline - time.monotonic()))
            await asyncio.sleep(sleep_seconds)

        return False

    def _find_site(self, building: str) -> Dict[str, Any]:
        sites = self.handover_cfg.get("sites")
        if not isinstance(sites, list) or not sites:
            sites = self.download_cfg.get("sites", [])
        if not isinstance(sites, list):
            sites = []
        building_text = str(building).strip()
        for site in sites:
            if not isinstance(site, dict):
                continue
            if str(site.get("building", "")).strip() != building_text:
                continue
            if not bool(site.get("enabled", False)):
                continue
            return site
        raise ValueError(f"未找到已启用站点配置: {building_text}")

    @staticmethod
    def _debug_log(enabled: bool, building: str, message: str) -> None:
        if not enabled:
            return
        if getattr(sys, "is_finalizing", lambda: False)():
            return
        try:
            print(f"[交接班调试][{_normalize_text(building)}] {_normalize_text(message)}", flush=True)
        except (BrokenPipeError, OSError, ValueError):
            return

    async def _login_if_needed(
        self, page: Page, username: str, password: str, login_fill_timeout_ms: int
    ) -> None:
        login_visible = False
        try:
            await page.wait_for_selector(
                "#username", state="visible", timeout=login_fill_timeout_ms
            )
            login_visible = True
        except Exception:  # noqa: BLE001
            login_visible = False

        if login_visible:
            try:
                await page.fill("#username", username)
                await page.fill("#password", password)
                await page.click("text=登录")
            except Exception as exc:  # noqa: BLE001
                raise StepError("登录", str(exc)) from exc

        try:
            await page.wait_for_selector(
                "a.p-main__header__menu-item", state="visible", timeout=20000
            )
        except Exception as exc:  # noqa: BLE001
            raise StepError("登录", f"登录后未进入主页: {exc}") from exc

    async def _open_report_query_page(
        self,
        page: Page,
        menu_path: List[str],
        *,
        template_name: str,
        menu_visible_timeout_ms: int,
        debug_step_log: bool = False,
        building: str = "",
    ) -> None:
        items = [str(x).strip() for x in menu_path if str(x).strip()]
        if len(items) < 3:
            items = ["报表报告", "数据查询", "即时报表"]
        top_menu, level1_menu, level2_menu = items[0], items[1], items[2]
        try:
            await page.locator(
                f'a.p-main__header__menu-item:has-text("{top_menu}")'
            ).first.wait_for(
                state="visible",
                timeout=menu_visible_timeout_ms,
            )
            await page.locator(
                f'a.p-main__header__menu-item:has-text("{top_menu}")'
            ).first.click()
            await asyncio.sleep(0.3)
            await page.locator(
                f'span.c-leftMenu__level-1__item-title:has-text("{level1_menu}")'
            ).first.wait_for(
                state="visible",
                timeout=menu_visible_timeout_ms,
            )
            await page.locator(
                f'span.c-leftMenu__level-1__item-title:has-text("{level1_menu}")'
            ).first.click()
            await asyncio.sleep(0.2)
            level2_locator = page.locator(
                f'li.c-leftMenu__level-2__item:has-text("{level2_menu}")'
            ).first
            await level2_locator.wait_for(
                state="visible",
                timeout=menu_visible_timeout_ms,
            )
            template_visible_timeout_ms = 8000 if self._is_top5_monthly_report_download(
                template_name=template_name,
                sheet_name="",
            ) else 3000
            for attempt in range(1, 11):
                await level2_locator.click()
                if await self._report_template_visible(
                    page,
                    template_name=template_name,
                    timeout_ms=template_visible_timeout_ms,
                    debug_step_log=debug_step_log,
                    building=building,
                ):
                    if attempt > 1:
                        self._debug_log(
                            debug_step_log,
                            building,
                            f"重复点击{level2_menu}后模板已显示 click={attempt}/10 template={template_name}",
                        )
                    return
                if attempt < 10:
                    self._debug_log(
                        debug_step_log,
                        building,
                        f"{level2_menu}点击后{int(template_visible_timeout_ms / 1000)}秒未显示模板，准备重试 click={attempt}/10 template={template_name}",
                    )
                    await level2_locator.wait_for(
                        state="visible",
                        timeout=menu_visible_timeout_ms,
                    )
            raise StepError(
                "菜单",
                f"点击{level2_menu} 10次后仍未显示报表模板: {template_name}",
            )
        except Exception as exc:  # noqa: BLE001
            if isinstance(exc, StepError):
                raise exc
            raise StepError("菜单", str(exc)) from exc

    async def _resolve_report_frames(
        self,
        page: Page,
        *,
        template_name: str,
        force_iframe_reopen_each_task: bool,
        iframe_timeout_ms: int,
        debug_step_log: bool = False,
        building: str = "",
    ):
        frame_timeout = max(1000, int(iframe_timeout_ms))
        slow_report = (
            self._is_branch_source_download(template_name=template_name, sheet_name="")
            or self._is_building_full_cabinet_power_download(template_name=template_name, sheet_name="")
            or self._is_air_conditioner_temperature_humidity_download(template_name=template_name, sheet_name="")
            or self._is_top5_monthly_report_download(template_name=template_name, sheet_name="")
            or template_name in INSPECTION_REPORT_TEMPLATES.values()
        )
        if slow_report:
            frame_timeout = max(frame_timeout, 45000)
        _ = force_iframe_reopen_each_task
        names = _template_name_candidates(template_name)
        try:
            level1 = await page.wait_for_selector(
                "iframe#right-content", state="attached", timeout=frame_timeout
            )
            frame1 = await level1.content_frame()
            if frame1 is None:
                raise StepError("iframe", "未获取到right-content iframe")

            report_locator = await self._find_report_template_locator(
                frame1,
                template_name=template_name,
                timeout_ms=frame_timeout,
                debug_step_log=debug_step_log,
                building=building,
            )
            if report_locator is None:
                raise StepError("iframe", f"未找到报表模板: {template_name}")

            last_open_error = ""
            open_attempts = 2 if slow_report else 1
            for open_attempt in range(1, open_attempts + 1):
                if open_attempt > 1:
                    level1 = await page.wait_for_selector(
                        "iframe#right-content", state="attached", timeout=frame_timeout
                    )
                    frame1 = await level1.content_frame()
                    if frame1 is None:
                        raise StepError("iframe", "重试模板点击前未获取到 right-content iframe")
                    report_locator = await self._find_report_template_locator(
                        frame1,
                        template_name=template_name,
                        timeout_ms=min(frame_timeout, 20000),
                        debug_step_log=debug_step_log,
                        building=building,
                    )
                    if report_locator is None:
                        raise StepError("iframe", f"重试模板点击时未找到报表模板: {template_name}")

                await report_locator.scroll_into_view_if_needed()
                click_errors: List[str] = []
                for strategy in ("force", "js", "dispatch"):
                    try:
                        if strategy == "force":
                            await report_locator.click(force=True, timeout=5000)
                        elif strategy == "js":
                            await report_locator.evaluate(
                                """(el) => {
                                    el.scrollIntoView({block: 'center', inline: 'center'});
                                    el.click();
                                }"""
                            )
                        else:
                            await report_locator.dispatch_event("click")
                        break
                    except Exception as click_exc:  # noqa: BLE001
                        click_errors.append(f"{strategy}: {click_exc}")
                else:
                    raise StepError("iframe", "模板点击失败: " + "; ".join(click_errors))
                await asyncio.sleep(0.5 if slow_report else 0.2)

                try:
                    level1 = await page.wait_for_selector(
                        "iframe#right-content", state="attached", timeout=frame_timeout
                    )
                    frame1 = await level1.content_frame()
                    if frame1 is None:
                        raise StepError("iframe", "模板点击后未获取到 right-content iframe")
                    level2 = await frame1.wait_for_selector(
                        "iframe#laminationFrame", state="attached", timeout=frame_timeout
                    )
                    frame2 = await level2.content_frame()
                    if frame2 is None:
                        raise StepError("iframe", "未获取到laminationFrame iframe")
                    return frame2
                except Exception as open_exc:  # noqa: BLE001
                    last_open_error = str(open_exc)
                    self._debug_log(
                        debug_step_log,
                        building,
                        f"模板点击后等待报表iframe失败 attempt={open_attempt}/{open_attempts}, "
                        f"template={template_name}, error={open_exc}",
                    )
                    if open_attempt < open_attempts:
                        await asyncio.sleep(1.0)
                        continue
                    raise
            raise StepError("iframe", f"模板点击后未获取到laminationFrame iframe: {last_open_error}")
        except Exception as exc:  # noqa: BLE001
            if isinstance(exc, StepError):
                raise exc
            raise StepError("iframe", str(exc)) from exc

    async def _fill_text_input_by_widget_or_label(
        self,
        frame2,
        *,
        label_text: str,
        value: str,
        timeout_ms: int,
    ) -> None:
        text = str(value or "").strip()
        if not text:
            return
        label = str(label_text or "").strip()
        label_literal = _xpath_literal(label)
        selectors = [
            f'div.fr-trigger-editor[widgetname="{label}"] >> input.fr-trigger-texteditor',
            (
                "xpath=//div[contains(@class,'fr-trigger-editor') and contains(@widgetname,"
                f"{label_literal})]//input[contains(@class,'fr-trigger-texteditor')]"
            ),
            (
                "xpath=//*[contains(concat(' ', normalize-space(@class), ' '), ' fr-label ') "
                f"and contains(normalize-space(.), {label_literal})]"
                "/following::input[contains(@class,'fr-trigger-texteditor')][1]"
            ),
            (
                "xpath=//*[self::pre or self::span or self::label]"
                f"[contains(normalize-space(.), {label_literal})]"
                "/following::input[contains(@class,'fr-trigger-texteditor')][1]"
            ),
        ]
        errors: Dict[str, str] = {}
        timeout_seconds = max(1.0, int(timeout_ms) / 1000)
        deadline = time.monotonic() + timeout_seconds
        while time.monotonic() < deadline:
            remaining_ms = max(100, int((deadline - time.monotonic()) * 1000))
            for selector in selectors:
                try:
                    input_locator = frame2.locator(selector)
                    if await input_locator.count() == 0:
                        continue
                    target = input_locator.first
                    await target.wait_for(
                        state="visible",
                        timeout=min(1000, remaining_ms),
                    )
                    await target.scroll_into_view_if_needed()
                    for _ in range(2):
                        await target.click()
                        await target.fill(text)
                        await target.press("Tab")
                        try:
                            actual = await target.input_value(timeout=500)
                        except Exception:  # noqa: BLE001
                            actual = await target.evaluate(
                                "(el) => el.value || el.getAttribute('value') || ''"
                            )
                        if str(actual or "").strip() == text:
                            return
                        await asyncio.sleep(0.1)
                    raise RuntimeError(
                        f"写入后值不一致: expected={text}, actual={actual}"
                    )
                except Exception as exc:  # noqa: BLE001
                    errors[selector] = str(exc)
            await asyncio.sleep(0.2)
        detail = "; ".join(
            f"{selector}: {error}" for selector, error in errors.items()
        )
        raise StepError(label, detail if detail else "未找到输入框")

    async def _fill_optional_sheet_name(
        self,
        frame2,
        *,
        sheet_name: str,
        timeout_ms: int,
    ) -> None:
        await self._fill_text_input_by_widget_or_label(
            frame2,
            label_text="配置文件sheet名",
            value=sheet_name,
            timeout_ms=timeout_ms,
        )

    async def _select_combo_by_widget_or_label(
        self,
        frame2,
        *,
        label_text: str,
        option_text: str,
        timeout_ms: int,
    ) -> None:
        label = str(label_text or "").strip()
        option = str(option_text or "").strip()
        if not label or not option:
            return
        label_literal = _xpath_literal(label)
        option_literal = _xpath_literal(option)
        trigger_selectors = [
            f'div.fr-trigger-editor[widgetname="{label}"] >> div.fr-trigger-btn-up',
            (
                "xpath=//div[contains(@class,'fr-trigger-editor') and contains(@widgetname,"
                f"{label_literal})]//div[contains(@class,'fr-trigger-btn-up')]"
            ),
            (
                "xpath=//*[contains(concat(' ', normalize-space(@class), ' '), ' fr-label ') "
                f"and contains(normalize-space(.), {label_literal})]"
                "/following::div[contains(@class,'fr-trigger-btn-up')][1]"
            ),
            (
                "xpath=//*[self::pre or self::span or self::label]"
                f"[contains(normalize-space(.), {label_literal})]"
                "/following::div[contains(@class,'fr-trigger-btn-up')][1]"
            ),
        ]
        errors: List[str] = []
        for selector in trigger_selectors:
            try:
                trigger = frame2.locator(selector)
                if await trigger.count() == 0:
                    continue
                target = trigger.first
                await target.wait_for(state="visible", timeout=max(1000, int(timeout_ms)))
                await target.scroll_into_view_if_needed()
                await target.click()
                await frame2.wait_for_selector(
                    "div.fr-combo-list", state="visible", timeout=5000
                )
                option_locator = frame2.locator(
                    "xpath=//div[contains(@class,'fr-combo-list-item') "
                    f"and (@title={option_literal} or normalize-space(.)={option_literal})]"
                )
                if await option_locator.count() == 0:
                    option_locator = frame2.locator(
                        "xpath=//div[contains(@class,'fr-combo-list-item') "
                        f"and contains(@title,{option_literal})]"
                    )
                await option_locator.first.click()
                return
            except Exception as exc:  # noqa: BLE001
                errors.append(f"{selector}: {exc}")
                continue
        try:
            await self._fill_text_input_by_widget_or_label(
                frame2,
                label_text=label,
                value=option,
                timeout_ms=timeout_ms,
            )
            return
        except Exception as exc:  # noqa: BLE001
            errors.append(f"input-fallback: {exc}")
        raise StepError(label, "; ".join(errors) if errors else "未找到下拉控件")

    async def _fill_chiller_mode_switch_scale_input(
        self,
        frame2,
        *,
        value: str,
        timeout_ms: int,
    ) -> None:
        scale_value = str(value or "").strip()
        if not scale_value:
            return
        errors: List[str] = []
        editor_selectors = [
            'div.fr-trigger-editor[widgetname="查询刻度"]',
            "xpath=//div[contains(concat(' ', normalize-space(@class), ' '), ' fr-trigger-editor ') and @widgetname='查询刻度']",
        ]
        for selector in editor_selectors:
            try:
                editor = frame2.locator(selector).first
                await editor.wait_for(state="visible", timeout=max(1000, int(timeout_ms)))
                input_locator = editor.locator("div.fr-trigger-text > input.fr-trigger-texteditor").first
                await input_locator.wait_for(state="visible", timeout=max(1000, int(timeout_ms)))
                box = await input_locator.bounding_box()
                width = float(box.get("width", 0) or 0) if isinstance(box, dict) else 0.0
                if width > 120:
                    raise RuntimeError(f"查询刻度输入框宽度异常，疑似点到测点列表: width={width}")
                await input_locator.evaluate(
                    """(el, nextValue) => {
                        const value = String(nextValue || '');
                        const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value')?.set;
                        if (setter) {
                            setter.call(el, value);
                        } else {
                            el.value = value;
                        }
                        el.setAttribute('value', value);
                        el.setAttribute('title', value);
                        for (const eventName of ['focus', 'input', 'change', 'keyup', 'blur']) {
                            el.dispatchEvent(new Event(eventName, { bubbles: true }));
                        }
                    }""",
                    scale_value,
                )
                actual = str(await input_locator.evaluate("(el) => el.value || ''") or "").strip()
                if actual == scale_value:
                    return
                raise RuntimeError(f"查询刻度输入框写入后仍为 {actual!r}")
            except Exception as exc:  # noqa: BLE001
                errors.append(f"{selector}: {exc}")
        raise StepError("查询刻度", "; ".join(errors) if errors else "未找到制冷单元模式切换参数查询刻度输入框")

    async def _fill_query_conditions(
        self,
        frame2,
        *,
        start_time: str,
        end_time: str,
        scale_label: str,
        template_name: str = "",
        sheet_name: str = "",
        start_end_visible_timeout_ms: int,
    ) -> None:
        try:
            report_text = f"{template_name or ''} {sheet_name or ''}"
            is_chiller_mode_switch = "制冷单元模式切换参数" in report_text
            month_only = template_name in PUE_CONFIRMATION_TEMPLATES.values()
            is_building_full_cabinet_power = self._is_building_full_cabinet_power_download(
                template_name=template_name,
                sheet_name=sheet_name,
            )
            is_air_conditioner_temperature_humidity = self._is_air_conditioner_temperature_humidity_download(
                template_name=template_name,
                sheet_name=sheet_name,
            )
            needs_sheet_name = not (
                is_chiller_mode_switch
                or is_building_full_cabinet_power
                or is_air_conditioner_temperature_humidity
                or template_name in INSPECTION_REPORT_TEMPLATES.values()
                or template_name in ENERGY_REPORT_TEMPLATES
            )
            await self._fill_text_input_by_widget_or_label(
                frame2,
                label_text="开始时间",
                value=start_time,
                timeout_ms=start_end_visible_timeout_ms,
            )

            if not month_only:
                await self._fill_text_input_by_widget_or_label(
                    frame2,
                    label_text="结束时间",
                    value=end_time,
                    timeout_ms=start_end_visible_timeout_ms,
                )

            if needs_sheet_name:
                await self._fill_optional_sheet_name(
                    frame2,
                    sheet_name=sheet_name,
                    timeout_ms=start_end_visible_timeout_ms,
                )

            if is_chiller_mode_switch:
                await self._fill_chiller_mode_switch_scale_input(
                    frame2,
                    value=scale_label,
                    timeout_ms=start_end_visible_timeout_ms,
                )
            elif not month_only:
                await self._select_combo_by_widget_or_label(
                    frame2,
                    label_text="查询刻度",
                    option_text=scale_label,
                    timeout_ms=start_end_visible_timeout_ms,
                )

            query_btn = frame2.locator('button.fr-btn-text:has-text("查询"):visible')
            await query_btn.wait_for(state="visible", timeout=8000)
            await query_btn.click(delay=100)
            await self._wait_query_loading_started(frame2, timeout_ms=1000)
        except StepError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise StepError("查询", str(exc)) from exc

    @staticmethod
    async def _query_page_state(frame2, *, min_rows: int, min_cells: int) -> Dict[str, Any]:
        return await frame2.evaluate(
            """(cfg) => {
                const visible = (el) => {
                    if (!el) return false;
                    const style = window.getComputedStyle(el);
                    if (!style || style.display === 'none' || style.visibility === 'hidden' || Number(style.opacity || 1) === 0) {
                        return false;
                    }
                    return Boolean(el.offsetWidth || el.offsetHeight || el.getClientRects().length);
                };
                const loading = Array.from(document.querySelectorAll('.text-indicator')).some((el) => {
                    return visible(el) && String(el.textContent || '').includes('正在加载');
                });
                const maskLoading = Array.from(document.querySelectorAll('.x-mask-msg, .x-mask-loading, .fr-loading')).some(visible);
                const container = document.getElementById('content-container');
                const minRows = Number(cfg?.minRows || 8);
                const minCells = Number(cfg?.minCells || 40);
                let rowCount = 0;
                let cellCount = 0;
                if (container) {
                    for (const table of Array.from(container.querySelectorAll('table'))) {
                        if (!visible(table)) continue;
                        rowCount = Math.max(rowCount, table.querySelectorAll('tr').length);
                        cellCount = Math.max(cellCount, table.querySelectorAll('td').length);
                    }
                    const visibleCells = Array.from(container.querySelectorAll('td')).filter(visible);
                    cellCount = Math.max(cellCount, visibleCells.length);
                }
                const dataReady = Boolean(container) && (rowCount >= minRows || cellCount >= minCells);
                return { loading: Boolean(loading || maskLoading), dataReady, rowCount, cellCount };
            }""",
            {"minRows": min_rows, "minCells": min_cells},
        )

    async def _wait_query_loading_started(self, frame2, *, timeout_ms: int = 1000) -> None:
        deadline = time.perf_counter() + max(0.1, int(timeout_ms or 1000) / 1000.0)
        last_state: Dict[str, Any] = {}
        while time.perf_counter() < deadline:
            try:
                last_state = await self._query_page_state(frame2, min_rows=1, min_cells=1)
                if bool(last_state.get("loading", False)):
                    return
            except Exception:  # noqa: BLE001
                pass
            await asyncio.sleep(0.05)
        raise StepError(
            "查询",
            "点击查询后1秒内未出现“正在加载”状态"
            f" state={last_state if isinstance(last_state, dict) else {}}",
        )

    async def _wait_query_ready(
        self, frame2, timeout_ms: int, *, allow_initial_blank_ms: int = 0, require_loading_finished: bool = False,
    ) -> None:
        min_rows = max(1, _as_int(self.handover_cfg.get("query_ready_min_rows", 8), 8))
        min_cells = max(1, _as_int(self.handover_cfg.get("query_ready_min_cells", 40), 40))
        effective_timeout_ms = 180000
        blank_grace_ms = max(0, int(allow_initial_blank_ms or 0))
        started = time.perf_counter()
        deadline = time.perf_counter() + max(1.0, effective_timeout_ms / 1000.0)
        last_state: Dict[str, Any] = {}
        while time.perf_counter() < deadline:
            try:
                if blank_grace_ms:
                    try:
                        await frame2.evaluate(
                            """(nextZoom) => {
                                const root = document.documentElement;
                                if (root) root.style.zoom = `${Math.round(Number(nextZoom || 1) * 100)}%`;
                                try { window.dispatchEvent(new Event('resize')); } catch (_) {}
                                const container = document.getElementById('content-container') || document.body;
                                if (container) {
                                    try { container.scrollTop = 0; container.scrollLeft = 0; } catch (_) {}
                                }
                            }""",
                            DEFAULT_REPORT_PAGE_ZOOM,
                        )
                    except Exception:  # noqa: BLE001
                        pass
                last_state = await self._query_page_state(
                    frame2,
                    min_rows=min_rows,
                    min_cells=min_cells,
                )
            except Exception as exc:  # noqa: BLE001
                raise StepError("查询", f"读取查询状态失败: {exc}") from exc
            if bool(last_state.get("dataReady", False)) and (
                not require_loading_finished or not bool(last_state.get("loading", False))
            ):
                return
            if bool(last_state.get("loading", False)):
                await asyncio.sleep(0.2)
                continue
            if not bool(last_state.get("loading", False)):
                elapsed_ms = (time.perf_counter() - started) * 1000
                if elapsed_ms < blank_grace_ms:
                    await asyncio.sleep(0.5)
                    continue
                raise StepError(
                    "查询",
                    "查询加载已结束但未检测到有效数据 "
                    f"rows={last_state.get('rowCount', 0)}, cells={last_state.get('cellCount', 0)}",
                )
        raise StepError(
            "查询",
            "查询一直处于正在加载状态，未检测到有效数据 "
            f"timeout_ms={effective_timeout_ms}, rows={last_state.get('rowCount', 0)}, cells={last_state.get('cellCount', 0)}",
        )

    async def _export_with_download(
        self,
        page: Page,
        frame2,
        *,
        building: str,
        debug_step_log: bool,
        export_button_text: str,
        save_path: str,
        download_event_timeout_ms: int,
    ) -> None:
        export_btn = frame2.locator(
            f'button.fr-btn-text.x-emb-excel:has-text("{export_button_text}")'
        )
        await export_btn.wait_for(state="visible", timeout=download_event_timeout_ms)

        grace_timeout_ms = max(15000, min(120000, int(download_event_timeout_ms * 0.5)))
        click_strategies = [
            ("normal", int(download_event_timeout_ms)),
            ("force", int(grace_timeout_ms)),
            ("js", int(grace_timeout_ms)),
        ]
        errors: List[str] = []

        for strategy, timeout_ms in click_strategies:
            try:
                async with page.expect_download(timeout=timeout_ms) as download_info:
                    await export_btn.scroll_into_view_if_needed()
                    if strategy == "normal":
                        await export_btn.click(delay=120)
                    elif strategy == "force":
                        await export_btn.click(force=True, delay=120)
                    else:
                        await export_btn.evaluate("(el) => el.click()")
                download = await download_info.value
                await self._save_download_with_fallback(
                    download,
                    save_path=save_path,
                    building=building,
                    debug_step_log=debug_step_log,
                )
                self._debug_log(
                    debug_step_log,
                    building,
                    f"导出下载成功 strategy={strategy}",
                )
                return
            except Exception as exc:  # noqa: BLE001
                err = f"{type(exc).__name__}: {exc}; save_path={save_path}"
                errors.append(f"{strategy}:{err}")
                self._debug_log(
                    debug_step_log,
                    building,
                    f"导出下载未捕获 strategy={strategy} timeout={timeout_ms}ms error={err}",
                )
                continue

        raise StepError("导出", "; ".join(errors) if errors else "导出下载失败")

    async def _save_download_with_fallback(
        self,
        download,
        *,
        save_path: str,
        building: str,
        debug_step_log: bool,
    ) -> None:
        target_path = Path(save_path)
        target_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            await download.save_as(str(target_path))
            return
        except OSError as exc:
            if getattr(exc, "errno", None) != errno.EINVAL:
                raise
            temp_path = ""
            try:
                temp_path = str(await download.path() or "").strip()
            except Exception as path_exc:  # noqa: BLE001
                self._debug_log(
                    debug_step_log,
                    building,
                    f"导出下载save_as触发EINVAL，读取Playwright临时文件失败 error={path_exc}",
                )
            if temp_path:
                shutil.copyfile(temp_path, target_path)
                self._debug_log(
                    debug_step_log,
                    building,
                    f"导出下载save_as触发EINVAL，已从临时文件复制完成 temp={temp_path}",
                )
                return
            raise

    async def _download_file_once(
        self,
        page: Page,
        *,
        building: str,
        site: Dict[str, Any],
        start_time: str,
        end_time: str,
        scale_label: str,
        template_name: str,
        save_dir: str,
        sheet_name: str,
        query_result_timeout_ms: int,
        download_event_timeout_ms: int,
        login_fill_timeout_ms: int,
        menu_visible_timeout_ms: int,
        iframe_timeout_ms: int,
        start_end_visible_timeout_ms: int,
        force_iframe_reopen_each_task: bool,
        export_button_text: str,
        menu_path: List[str],
        debug_step_log: bool,
        attempt_index: int,
        total_attempts: int,
    ) -> Dict[str, Any]:
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        save_path = str(Path(save_dir) / f"{building}_{timestamp}.xlsx")
        url = _resolve_site_url(site)

        if not url:
            return {
                "success": False,
                "building": building,
                "file_path": "",
                "used_url": "",
                "error": "站点url为空",
                "failed_step": "初始化",
            }

        try:
            async def _run_step(step_name: str, coro_factory):
                started = time.perf_counter()
                try:
                    result = await coro_factory()
                    elapsed_ms = (time.perf_counter() - started) * 1000
                    self._debug_log(
                        debug_step_log,
                        building,
                        f"refresh={attempt_index}/{total_attempts} step={step_name} 成功 elapsed={elapsed_ms:.0f}ms",
                    )
                    return result
                except Exception as exc:  # noqa: BLE001
                    elapsed_ms = (time.perf_counter() - started) * 1000
                    self._debug_log(
                        debug_step_log,
                        building,
                        f"refresh={attempt_index}/{total_attempts} step={step_name} 失败 elapsed={elapsed_ms:.0f}ms error={exc}",
                    )
                    if isinstance(exc, StepError):
                        raise
                    raise StepError(step_name, str(exc)) from exc

            await _run_step(
                "刷新并进入目标页",
                lambda: prepare_reusable_page(
                    page,
                    target_url=url,
                    refresh_timeout_ms=max(int(query_result_timeout_ms), 20000),
                ),
            )
            await _run_step(
                "登录态识别",
                lambda: self._login_if_needed(
                    page,
                    username=str(site.get("username", "")).strip(),
                    password=str(site.get("password", "")).strip(),
                    login_fill_timeout_ms=int(login_fill_timeout_ms),
                ),
            )
            is_branch_source = self._is_branch_source_download(
                template_name=template_name,
                sheet_name=sheet_name,
            )
            is_building_full_cabinet_power = self._is_building_full_cabinet_power_download(
                template_name=template_name,
                sheet_name=sheet_name,
            )
            is_air_conditioner_temperature_humidity = self._is_air_conditioner_temperature_humidity_download(
                template_name=template_name,
                sheet_name=sheet_name,
            )
            is_top5_monthly_report = self._is_top5_monthly_report_download(
                template_name=template_name,
                sheet_name=sheet_name,
            )
            query_session_attempts = (
                3
                if (
                    is_branch_source
                    or is_building_full_cabinet_power
                    or is_air_conditioner_temperature_humidity
                    or is_top5_monthly_report
                )
                else 1
            )
            query_wait_timeout_ms = (
                int(query_result_timeout_ms)
                if (
                    is_building_full_cabinet_power
                    or is_air_conditioner_temperature_humidity
                    or is_top5_monthly_report
                )
                else (15000 if is_branch_source else int(query_result_timeout_ms))
            )
            frame2 = None
            for query_attempt in range(1, query_session_attempts + 1):
                step_suffix = (
                    f" query={query_attempt}/{query_session_attempts}"
                    if query_session_attempts > 1
                    else ""
                )
                if is_branch_source and query_attempt > 1:
                    self._debug_log(
                        debug_step_log,
                        building,
                        "支路源文件查询15秒内未加载出数据，重新进入即时报表并重新填参查询 "
                        f"query={query_attempt}/{query_session_attempts}, "
                        f"template={template_name}, sheet={sheet_name}",
                    )
                try:
                    await _run_step(
                        f"菜单进入{step_suffix}",
                        lambda: self._open_report_query_page(
                            page,
                            menu_path,
                            template_name=template_name,
                            menu_visible_timeout_ms=int(menu_visible_timeout_ms),
                            debug_step_log=debug_step_log,
                            building=building,
                        ),
                    )
                    frame2 = await _run_step(
                        f"iframe定位{step_suffix}",
                        lambda: self._resolve_report_frames(
                            page,
                            template_name=template_name,
                            force_iframe_reopen_each_task=force_iframe_reopen_each_task,
                            iframe_timeout_ms=int(iframe_timeout_ms),
                            debug_step_log=debug_step_log,
                            building=building,
                        ),
                    )
                    await apply_report_page_view(page)
                    if is_top5_monthly_report:
                        self._debug_log(
                            debug_step_log,
                            building,
                            f"{template_name}跳过填参，直接等待报表加载 query={query_attempt}/{query_session_attempts}",
                        )
                    else:
                        await _run_step(
                            f"填参查询{step_suffix}",
                            lambda: self._fill_query_conditions(
                                frame2,
                                start_time=start_time,
                                end_time=end_time,
                                scale_label=scale_label,
                                template_name=template_name,
                                sheet_name=sheet_name,
                                start_end_visible_timeout_ms=start_end_visible_timeout_ms,
                            ),
                        )
                    await _run_step(
                        f"查询等待{step_suffix}",
                        lambda: self._wait_query_ready(
                            frame2,
                            timeout_ms=query_wait_timeout_ms,
                            require_loading_finished=template_name in ENERGY_REPORT_TEMPLATES,
                            allow_initial_blank_ms=(
                                query_wait_timeout_ms if (
                                    template_name in INSPECTION_REPORT_TEMPLATES.values() or template_name in ENERGY_REPORT_TEMPLATES
                                )
                                else (60000 if is_top5_monthly_report else 0)
                            ),
                        ),
                    )
                    break
                except Exception as exc:  # noqa: BLE001
                    if query_attempt >= query_session_attempts:
                        raise
                    self._debug_log(
                        debug_step_log,
                        building,
                        "支路源文件参数区未就绪或查询等待超时，准备重新进入即时报表 "
                        f"query={query_attempt}/{query_session_attempts}, error={exc}",
                    )
                    await asyncio.sleep(0.5)
            if frame2 is None:
                raise StepError("iframe", "未获取到查询报表iframe")
            await _run_step(
                "导出下载",
                lambda: self._export_with_download(
                    page,
                    frame2,
                    building=building,
                    debug_step_log=debug_step_log,
                    export_button_text=export_button_text,
                    save_path=save_path,
                    download_event_timeout_ms=int(download_event_timeout_ms),
                ),
            )
            return {
                "success": True,
                "building": building,
                "file_path": save_path,
                "used_url": url,
                "error": "",
                "failed_step": "",
            }
        except Exception as exc:  # noqa: BLE001
            step = exc.step if isinstance(exc, StepError) else "未分类"
            detail = str(exc)
            context_detail = (
                f"building={_normalize_text(building)}; "
                f"url={_normalize_text(url)}; "
                f"template={_normalize_text(template_name)}; "
                f"sheet={_normalize_text(sheet_name)}; "
                f"start={_normalize_text(start_time)}; "
                f"end={_normalize_text(end_time)}; "
                f"scale={_normalize_text(scale_label)}; "
                f"step={_normalize_text(step)}"
            )
            return {
                "success": False,
                "building": building,
                "file_path": "",
                "used_url": url,
                "error": f"{detail}; {context_detail}",
                "failed_step": step,
            }

    async def _download_single_building_with_retry(
        self,
        page: Page,
        *,
        building: str,
        site: Dict[str, Any],
        start_time: str,
        end_time: str,
        scale_label: str,
        template_name: str,
        save_dir: str,
        sheet_name: str,
        query_result_timeout_ms: int,
        download_event_timeout_ms: int,
        login_fill_timeout_ms: int,
        menu_visible_timeout_ms: int,
        iframe_timeout_ms: int,
        start_end_visible_timeout_ms: int,
        page_refresh_retry_count: int,
        max_retries: int,
        retry_wait_sec: int,
        force_iframe_reopen_each_task: bool,
        export_button_text: str,
        menu_path: List[str],
        debug_step_log: bool,
    ) -> Dict[str, Any]:
        configured_attempts = max(1, int(max_retries))
        fresh_page_attempts = max(1, int(page_refresh_retry_count) + 1)
        retries = max(configured_attempts, fresh_page_attempts)
        wait_sec = max(0, int(retry_wait_sec))
        last_result: Dict[str, Any] = {
            "success": False,
            "building": building,
            "file_path": "",
            "used_url": _resolve_site_url(site),
            "error": "未知错误",
            "failed_step": "初始化",
        }
        for attempt in range(1, retries + 1):
            self._debug_log(
                debug_step_log,
                building,
                f"楼栋下载尝试 attempt={attempt}/{retries}",
            )
            result = await self._download_file_once(
                page=page,
                building=building,
                site=site,
                start_time=start_time,
                end_time=end_time,
                scale_label=scale_label,
                template_name=template_name,
                save_dir=save_dir,
                sheet_name=sheet_name,
                query_result_timeout_ms=query_result_timeout_ms,
                download_event_timeout_ms=download_event_timeout_ms,
                login_fill_timeout_ms=login_fill_timeout_ms,
                menu_visible_timeout_ms=menu_visible_timeout_ms,
                iframe_timeout_ms=iframe_timeout_ms,
                start_end_visible_timeout_ms=start_end_visible_timeout_ms,
                force_iframe_reopen_each_task=force_iframe_reopen_each_task,
                export_button_text=export_button_text,
                menu_path=menu_path,
                debug_step_log=debug_step_log,
                attempt_index=attempt,
                total_attempts=retries,
            )
            if result.get("success"):
                return result
            result["error"] = f"attempt={attempt}/{retries}; {result.get('error', '')}"
            last_result = result
            if attempt < retries:
                self._debug_log(
                    debug_step_log,
                    building,
                    f"触发页面刷新重试 attempt={attempt}/{retries}, step={result.get('failed_step', '-')}, error={result.get('error', '-')}",
                )
                await asyncio.sleep(wait_sec)
        return last_result

    async def _download_handover_xlsx_batch_async(
        self,
        *,
        buildings: List[str],
        start_time: str,
        end_time: str,
        scale_label: str,
        template_name: str,
        save_dir: str,
        sheet_name: str,
        query_result_timeout_ms: int,
        download_event_timeout_ms: int,
        login_fill_timeout_ms: int,
        menu_visible_timeout_ms: int,
        iframe_timeout_ms: int,
        start_end_visible_timeout_ms: int,
        page_refresh_retry_count: int,
        max_retries: int,
        retry_wait_sec: int,
        force_iframe_reopen_each_task: bool,
        export_button_text: str,
        menu_path: List[str],
        parallel_by_building: bool,
        site_start_delay_sec: int,
        debug_step_log: bool,
        browser_pool: Any | None = None,
    ) -> List[Dict[str, Any]]:
        targets = [str(x).strip() for x in buildings if str(x).strip()]
        if not targets:
            return []

        Path(save_dir).mkdir(parents=True, exist_ok=True)
        configure_playwright_environment(self.full_config)

        browser_channel = str(self.download_cfg.get("browser_channel", "")).strip()
        browser_headless = bool(self.download_cfg.get("browser_headless", True))
        launch_kwargs: Dict[str, Any] = {
            "headless": browser_headless,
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

        site_entries: List[tuple[int, str, Dict[str, Any]]] = []
        result_by_index: Dict[int, Dict[str, Any]] = {}
        for idx, building in enumerate(targets):
            try:
                site = self._find_site(building)
            except Exception as exc:  # noqa: BLE001
                result_by_index[idx] = {
                    "success": False,
                    "building": building,
                    "file_path": "",
                    "used_url": "",
                    "error": str(exc),
                    "failed_step": "初始化",
                }
                continue
            site_entries.append((idx, building, site))

        if not site_entries:
            return [result_by_index[idx] for idx in sorted(result_by_index.keys())]

        browser_pool = await _await_ready_browser_pool(browser_pool=browser_pool, config=self.full_config)

        if browser_pool is not None:
            async def _run_entry_with_pool(
                idx: int, building: str, site: Dict[str, Any], worker_index: int
            ) -> tuple[int, Dict[str, Any]]:
                if parallel_by_building and site_start_delay_sec > 0 and worker_index > 0:
                    await asyncio.sleep(worker_index * site_start_delay_sec)

                async def _runner(page: Page) -> Dict[str, Any]:
                    return await self._download_single_building_with_retry(
                        page=page,
                        building=building,
                        site=site,
                        start_time=start_time,
                        end_time=end_time,
                        scale_label=scale_label,
                        template_name=template_name,
                        save_dir=save_dir,
                        sheet_name=sheet_name,
                        query_result_timeout_ms=query_result_timeout_ms,
                        download_event_timeout_ms=download_event_timeout_ms,
                        login_fill_timeout_ms=login_fill_timeout_ms,
                        menu_visible_timeout_ms=menu_visible_timeout_ms,
                        iframe_timeout_ms=iframe_timeout_ms,
                        start_end_visible_timeout_ms=start_end_visible_timeout_ms,
                        page_refresh_retry_count=page_refresh_retry_count,
                        max_retries=max_retries,
                        retry_wait_sec=retry_wait_sec,
                        force_iframe_reopen_each_task=force_iframe_reopen_each_task,
                        export_button_text=export_button_text,
                        menu_path=menu_path,
                        debug_step_log=debug_step_log,
                    )

                job_options = {}
                if template_name in INSPECTION_REPORT_TEMPLATES.values():
                    job_options["owner"] = "inspection_data_source"
                result = await asyncio.wrap_future(
                    browser_pool.submit_building_job(building, _runner, **job_options)
                )
                return idx, result

            if parallel_by_building:
                tasks = [
                    asyncio.create_task(
                        _run_entry_with_pool(idx, building, site, worker_index)
                    )
                    for worker_index, (idx, building, site) in enumerate(site_entries)
                ]
                gathered = await asyncio.gather(*tasks, return_exceptions=True)
                for task_result, (idx, building, site) in zip(gathered, site_entries):
                    if isinstance(task_result, Exception):
                        result_by_index[idx] = {
                            "success": False,
                            "building": building,
                            "file_path": "",
                            "used_url": _resolve_site_url(site),
                            "error": f"并发下载异常: {task_result}",
                            "failed_step": "并发调度",
                        }
                        self._debug_log(
                            debug_step_log,
                            building,
                            f"并发调度异常导致该楼下载失败, error={task_result}",
                        )
                        continue
                    out_idx, result = task_result
                    result_by_index[out_idx] = result
            else:
                for worker_index, (idx, building, site) in enumerate(site_entries):
                    out_idx, result = await _run_entry_with_pool(
                        idx, building, site, worker_index
                    )
                    result_by_index[out_idx] = result
            return [result_by_index[idx] for idx in sorted(result_by_index.keys())]

        async with async_playwright() as p:
            try:
                browser = await p.chromium.launch(**chromium_launch_options(launch_kwargs, p.chromium.executable_path))
            except Exception:
                if "channel" in launch_kwargs:
                    launch_kwargs.pop("channel", None)
                    browser = await p.chromium.launch(**chromium_launch_options(launch_kwargs, p.chromium.executable_path))
                else:
                    raise

            try:
                context = await browser.new_context(
                    accept_downloads=True,
                    viewport={"width": 1600, "height": 1000},
                    device_scale_factor=DEFAULT_REPORT_DEVICE_SCALE_FACTOR,
                )

                async def _run_entry(
                    idx: int, building: str, site: Dict[str, Any], worker_index: int
                ) -> tuple[int, Dict[str, Any]]:
                    if (
                        parallel_by_building
                        and site_start_delay_sec > 0
                        and worker_index > 0
                    ):
                        await asyncio.sleep(worker_index * site_start_delay_sec)
                    page = await context.new_page()
                    await apply_report_page_view(page)
                    try:
                        result = await self._download_single_building_with_retry(
                            page=page,
                            building=building,
                            site=site,
                            start_time=start_time,
                            end_time=end_time,
                            scale_label=scale_label,
                            template_name=template_name,
                            save_dir=save_dir,
                            sheet_name=sheet_name,
                            query_result_timeout_ms=query_result_timeout_ms,
                            download_event_timeout_ms=download_event_timeout_ms,
                            login_fill_timeout_ms=login_fill_timeout_ms,
                            menu_visible_timeout_ms=menu_visible_timeout_ms,
                            iframe_timeout_ms=iframe_timeout_ms,
                            start_end_visible_timeout_ms=start_end_visible_timeout_ms,
                            page_refresh_retry_count=page_refresh_retry_count,
                            max_retries=max_retries,
                            retry_wait_sec=retry_wait_sec,
                            force_iframe_reopen_each_task=force_iframe_reopen_each_task,
                            export_button_text=export_button_text,
                            menu_path=menu_path,
                            debug_step_log=debug_step_log,
                        )
                        return idx, result
                    finally:
                        try:
                            if not page.is_closed():
                                await page.close()
                        except Exception:  # noqa: BLE001
                            pass

                if parallel_by_building:
                    tasks = [
                        asyncio.create_task(
                            _run_entry(idx, building, site, worker_index)
                        )
                        for worker_index, (idx, building, site) in enumerate(
                            site_entries
                        )
                    ]
                    gathered = await asyncio.gather(*tasks, return_exceptions=True)
                    for task_result, (idx, building, site) in zip(gathered, site_entries):
                        if isinstance(task_result, Exception):
                            result_by_index[idx] = {
                                "success": False,
                                "building": building,
                                "file_path": "",
                                "used_url": _resolve_site_url(site),
                                "error": f"并发下载异常: {task_result}",
                                "failed_step": "并发调度",
                            }
                            self._debug_log(
                                debug_step_log,
                                building,
                                f"并发调度异常导致该楼下载失败, error={task_result}",
                            )
                            continue
                        out_idx, result = task_result
                        result_by_index[out_idx] = result
                else:
                    shared_page = await context.new_page()
                    try:
                        for worker_index, (idx, building, site) in enumerate(
                            site_entries
                        ):
                            if site_start_delay_sec > 0 and worker_index > 0:
                                await asyncio.sleep(worker_index * site_start_delay_sec)
                            result = await self._download_single_building_with_retry(
                                page=shared_page,
                                building=building,
                                site=site,
                                start_time=start_time,
                                end_time=end_time,
                            scale_label=scale_label,
                            template_name=template_name,
                            save_dir=save_dir,
                            sheet_name=sheet_name,
                            query_result_timeout_ms=query_result_timeout_ms,
                                download_event_timeout_ms=download_event_timeout_ms,
                                login_fill_timeout_ms=login_fill_timeout_ms,
                                menu_visible_timeout_ms=menu_visible_timeout_ms,
                                iframe_timeout_ms=iframe_timeout_ms,
                                start_end_visible_timeout_ms=start_end_visible_timeout_ms,
                                page_refresh_retry_count=page_refresh_retry_count,
                                max_retries=max_retries,
                                retry_wait_sec=retry_wait_sec,
                                force_iframe_reopen_each_task=force_iframe_reopen_each_task,
                                export_button_text=export_button_text,
                                menu_path=menu_path,
                                debug_step_log=debug_step_log,
                            )
                            result_by_index[idx] = result
                    finally:
                        try:
                            if not shared_page.is_closed():
                                await shared_page.close()
                        except Exception:  # noqa: BLE001
                            pass
            finally:
                await browser.close()

        return [result_by_index[idx] for idx in sorted(result_by_index.keys())]

    async def _download_handover_xlsx_async(
        self,
        *,
        building: str,
        start_time: str,
        end_time: str,
        scale_label: str,
        template_name: str,
        save_dir: str,
        sheet_name: str,
        query_result_timeout_ms: int,
        download_event_timeout_ms: int,
        login_fill_timeout_ms: int,
        menu_visible_timeout_ms: int,
        iframe_timeout_ms: int,
        start_end_visible_timeout_ms: int,
        page_refresh_retry_count: int,
        max_retries: int,
        retry_wait_sec: int,
        force_iframe_reopen_each_task: bool,
        export_button_text: str,
        menu_path: List[str],
        debug_step_log: bool = True,
    ) -> Dict[str, Any]:
        rows = await self._download_handover_xlsx_batch_async(
            buildings=[building],
            start_time=start_time,
            end_time=end_time,
            scale_label=scale_label,
            template_name=template_name,
            save_dir=save_dir,
            sheet_name=sheet_name,
            query_result_timeout_ms=query_result_timeout_ms,
            download_event_timeout_ms=download_event_timeout_ms,
            login_fill_timeout_ms=login_fill_timeout_ms,
            menu_visible_timeout_ms=menu_visible_timeout_ms,
            iframe_timeout_ms=iframe_timeout_ms,
            start_end_visible_timeout_ms=start_end_visible_timeout_ms,
            page_refresh_retry_count=page_refresh_retry_count,
            max_retries=max_retries,
            retry_wait_sec=retry_wait_sec,
            force_iframe_reopen_each_task=force_iframe_reopen_each_task,
            export_button_text=export_button_text,
            menu_path=menu_path,
            parallel_by_building=False,
            site_start_delay_sec=0,
            debug_step_log=debug_step_log,
        )
        if not rows:
            return {
                "success": False,
                "building": building,
                "file_path": "",
                "used_url": "",
                "error": "未产生下载结果",
                "failed_step": "初始化",
            }
        return rows[0]

    def download_handover_xlsx(
        self,
        *,
        building: str,
        start_time: str,
        end_time: str,
        scale_label: str,
        template_name: str,
        save_dir: str,
        sheet_name: str = "",
        query_result_timeout_ms: int = 20000,
        download_event_timeout_ms: int = 120000,
        login_fill_timeout_ms: int = 5000,
        menu_visible_timeout_ms: int = 20000,
        iframe_timeout_ms: int = 15000,
        start_end_visible_timeout_ms: int = 5000,
        page_refresh_retry_count: int = 1,
        max_retries: int = 2,
        retry_wait_sec: int = 2,
        force_iframe_reopen_each_task: bool = True,
        export_button_text: str = "原样导出",
        menu_path: List[str] | None = None,
        debug_step_log: bool = True,
    ) -> Dict[str, Any]:
        return asyncio.run(
            self._download_handover_xlsx_async(
                building=building,
                start_time=start_time,
                end_time=end_time,
                scale_label=scale_label,
                template_name=template_name,
                save_dir=save_dir,
                sheet_name=sheet_name,
                query_result_timeout_ms=int(query_result_timeout_ms),
                download_event_timeout_ms=int(download_event_timeout_ms),
                login_fill_timeout_ms=int(login_fill_timeout_ms),
                menu_visible_timeout_ms=int(menu_visible_timeout_ms),
                iframe_timeout_ms=int(iframe_timeout_ms),
                start_end_visible_timeout_ms=int(start_end_visible_timeout_ms),
                page_refresh_retry_count=int(page_refresh_retry_count),
                max_retries=int(max_retries),
                retry_wait_sec=int(retry_wait_sec),
                force_iframe_reopen_each_task=bool(force_iframe_reopen_each_task),
                export_button_text=str(export_button_text or "原样导出").strip()
                or "原样导出",
                menu_path=menu_path
                if isinstance(menu_path, list)
                else ["报表报告", "数据查询", "即时报表"],
                debug_step_log=bool(debug_step_log),
            )
        )

    def download_handover_xlsx_batch(
        self,
        *,
        buildings: List[str],
        start_time: str,
        end_time: str,
        scale_label: str,
        template_name: str,
        save_dir: str,
        sheet_name: str = "",
        query_result_timeout_ms: int = 20000,
        download_event_timeout_ms: int = 120000,
        login_fill_timeout_ms: int = 5000,
        menu_visible_timeout_ms: int = 20000,
        iframe_timeout_ms: int = 15000,
        start_end_visible_timeout_ms: int = 5000,
        page_refresh_retry_count: int = 1,
        max_retries: int = 2,
        retry_wait_sec: int = 2,
        force_iframe_reopen_each_task: bool = True,
        export_button_text: str = "原样导出",
        menu_path: List[str] | None = None,
        parallel_by_building: bool = False,
        site_start_delay_sec: int = 1,
        debug_step_log: bool = True,
        browser_pool: Any | None = None,
    ) -> List[Dict[str, Any]]:
        return asyncio.run(
            self._download_handover_xlsx_batch_async(
                buildings=buildings,
                start_time=start_time,
                end_time=end_time,
                scale_label=scale_label,
                template_name=template_name,
                save_dir=save_dir,
                sheet_name=sheet_name,
                query_result_timeout_ms=int(query_result_timeout_ms),
                download_event_timeout_ms=int(download_event_timeout_ms),
                login_fill_timeout_ms=int(login_fill_timeout_ms),
                menu_visible_timeout_ms=int(menu_visible_timeout_ms),
                iframe_timeout_ms=int(iframe_timeout_ms),
                start_end_visible_timeout_ms=int(start_end_visible_timeout_ms),
                page_refresh_retry_count=int(page_refresh_retry_count),
                max_retries=int(max_retries),
                retry_wait_sec=int(retry_wait_sec),
                force_iframe_reopen_each_task=bool(force_iframe_reopen_each_task),
                export_button_text=str(export_button_text or "原样导出").strip()
                or "原样导出",
                menu_path=menu_path
                if isinstance(menu_path, list)
                else ["报表报告", "数据查询", "即时报表"],
                parallel_by_building=bool(parallel_by_building),
                site_start_delay_sec=max(0, int(site_start_delay_sec)),
                debug_step_log=bool(debug_step_log),
                browser_pool=browser_pool,
            )
        )


def download_handover_xlsx(
    building: str,
    start_time: str,
    end_time: str,
    scale_label: str,
    template_name: str,
    save_dir: str,
    sheet_name: str = "",
    query_result_timeout_ms: int = 20000,
    download_event_timeout_ms: int = 120000,
    login_fill_timeout_ms: int = 5000,
    menu_visible_timeout_ms: int = 20000,
    iframe_timeout_ms: int = 15000,
    start_end_visible_timeout_ms: int = 5000,
    page_refresh_retry_count: int = 1,
    max_retries: int = 2,
    retry_wait_sec: int = 2,
    force_iframe_reopen_each_task: bool = True,
    export_button_text: str = "原样导出",
    menu_path: List[str] | None = None,
    debug_step_log: bool = True,
) -> Dict[str, Any]:
    if not isinstance(_RUNTIME_CONFIG, dict):
        raise RuntimeError("请先调用 set_runtime_config(config)")
    gateway = DownloadGateway(_RUNTIME_CONFIG)
    return gateway.download_handover_xlsx(
        building=building,
        start_time=start_time,
        end_time=end_time,
        scale_label=scale_label,
        template_name=template_name,
        save_dir=save_dir,
        sheet_name=sheet_name,
        query_result_timeout_ms=query_result_timeout_ms,
        download_event_timeout_ms=download_event_timeout_ms,
        login_fill_timeout_ms=login_fill_timeout_ms,
        menu_visible_timeout_ms=menu_visible_timeout_ms,
        iframe_timeout_ms=iframe_timeout_ms,
        start_end_visible_timeout_ms=start_end_visible_timeout_ms,
        page_refresh_retry_count=page_refresh_retry_count,
        max_retries=max_retries,
        retry_wait_sec=retry_wait_sec,
        force_iframe_reopen_each_task=force_iframe_reopen_each_task,
        export_button_text=export_button_text,
        menu_path=menu_path,
        debug_step_log=debug_step_log,
    )


def download_handover_xlsx_batch(
    buildings: List[str],
    start_time: str,
    end_time: str,
    scale_label: str,
    template_name: str,
    save_dir: str,
    sheet_name: str = "",
    query_result_timeout_ms: int = 20000,
    download_event_timeout_ms: int = 120000,
    login_fill_timeout_ms: int = 5000,
    menu_visible_timeout_ms: int = 20000,
    iframe_timeout_ms: int = 15000,
    start_end_visible_timeout_ms: int = 5000,
    page_refresh_retry_count: int = 1,
    max_retries: int = 2,
    retry_wait_sec: int = 2,
    force_iframe_reopen_each_task: bool = True,
    export_button_text: str = "原样导出",
    menu_path: List[str] | None = None,
    parallel_by_building: bool = False,
    site_start_delay_sec: int = 1,
    debug_step_log: bool = True,
    browser_pool: Any | None = None,
) -> List[Dict[str, Any]]:
    if not isinstance(_RUNTIME_CONFIG, dict):
        raise RuntimeError("请先调用 set_runtime_config(config)")
    gateway = DownloadGateway(_RUNTIME_CONFIG)
    return gateway.download_handover_xlsx_batch(
        buildings=buildings,
        start_time=start_time,
        end_time=end_time,
        scale_label=scale_label,
        template_name=template_name,
        save_dir=save_dir,
        sheet_name=sheet_name,
        query_result_timeout_ms=query_result_timeout_ms,
        download_event_timeout_ms=download_event_timeout_ms,
        login_fill_timeout_ms=login_fill_timeout_ms,
        menu_visible_timeout_ms=menu_visible_timeout_ms,
        iframe_timeout_ms=iframe_timeout_ms,
        start_end_visible_timeout_ms=start_end_visible_timeout_ms,
        page_refresh_retry_count=page_refresh_retry_count,
        max_retries=max_retries,
        retry_wait_sec=retry_wait_sec,
        force_iframe_reopen_each_task=force_iframe_reopen_each_task,
        export_button_text=export_button_text,
        menu_path=menu_path,
        parallel_by_building=parallel_by_building,
        site_start_delay_sec=site_start_delay_sec,
        debug_step_log=debug_step_log,
        browser_pool=browser_pool,
    )
