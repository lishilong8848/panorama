from __future__ import annotations

import errno
import ssl
import threading
import time
from dataclasses import dataclass
from typing import Any, Dict

import requests
from urllib3.exceptions import MaxRetryError, SSLError as Urllib3SSLError

from app.modules.feishu.service.feishu_auth_resolver import current_feishu_auth_settings

AUTH_URL = "https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal"
TOKEN_TTL_SEC = 7200
TOKEN_REFRESH_MARGIN_SEC = 600


class FeishuTokenTimeout(RuntimeError):
    """The token endpoint timed out after its short retry."""


class FeishuTokenConnectTimeout(FeishuTokenTimeout):
    """The token endpoint could not be reached after its short retry."""


def _is_connection_reset(exc: BaseException) -> bool:
    pending = [exc]
    seen = set()
    while pending:
        error = pending.pop()
        if id(error) in seen or isinstance(error, (ssl.SSLError, requests.exceptions.SSLError, requests.exceptions.ProxyError)):
            continue
        seen.add(id(error))
        if isinstance(error, ConnectionResetError) or (
            isinstance(error, OSError)
            and (error.errno in {errno.ECONNRESET, 10054} or getattr(error, "winerror", None) == 10054)
        ):
            return True
        pending.extend(
            nested for nested in (*error.args, error.__cause__, error.__context__, getattr(error, "reason", None))
            if isinstance(nested, BaseException)
        )
    return False


def _is_unexpected_tls_eof(exc: BaseException) -> bool:
    # requests.SSLError -> MaxRetryError.reason -> urllib3.SSLError -> ssl.SSLEOFError.
    # Follow the wrapped failure, not an unrelated exception in the implicit context.
    seen = set()
    while isinstance(exc, BaseException) and id(exc) not in seen:
        seen.add(id(exc))
        if isinstance(exc, ssl.SSLError):
            return isinstance(exc, ssl.SSLEOFError) or getattr(exc, "reason", None) == "UNEXPECTED_EOF_WHILE_READING"
        if isinstance(exc, MaxRetryError):
            exc = exc.reason
        elif isinstance(exc, (requests.exceptions.SSLError, Urllib3SSLError)):
            exc = next((arg for arg in exc.args if isinstance(arg, BaseException)), exc.__cause__)
        else:
            return False
    return False


def is_feishu_connection_interruption(exc: BaseException) -> bool:
    """Recognize transport failures, not credential, permission or certificate errors."""
    seen = set()
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc))
        if isinstance(exc, (FeishuTokenTimeout, requests.exceptions.Timeout)):
            return True
        if isinstance(exc, requests.exceptions.ProxyError):
            return False
        if isinstance(exc, (requests.exceptions.SSLError, ssl.SSLError, Urllib3SSLError)):
            return _is_unexpected_tls_eof(exc)
        if isinstance(exc, (requests.exceptions.ConnectionError, ConnectionResetError)):
            return True
        # The token manager may wrap the original transport error in RuntimeError.
        exc = exc.__cause__
    return False


@dataclass
class _TokenEntry:
    token: str = ""
    expires_at_monotonic: float = 0.0


class FeishuTokenManager:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._entries: Dict[str, _TokenEntry] = {}
        self._refresh_locks: Dict[str, threading.Lock] = {}

    @staticmethod
    def _cache_key(app_id: str, app_secret: str) -> str:
        return f"{str(app_id or '').strip()}::{str(app_secret or '').strip()}"

    @staticmethod
    def _is_entry_valid(entry: _TokenEntry) -> bool:
        return bool(entry.token) and time.monotonic() < entry.expires_at_monotonic - TOKEN_REFRESH_MARGIN_SEC

    def invalidate(self, *, app_id: str, app_secret: str) -> None:
        configured = current_feishu_auth_settings()
        if configured is not None:
            app_id, app_secret = configured["app_id"], configured["app_secret"]
        key = self._cache_key(app_id, app_secret)
        with self._lock:
            self._entries.pop(key, None)

    def get_token(
        self,
        *,
        app_id: str,
        app_secret: str,
        timeout: int,
        force_refresh: bool = False,
    ) -> str:
        auth = current_feishu_auth_settings()
        if auth is None:
            auth = {"app_id": app_id, "app_secret": app_secret}
        app_id_text = str(auth["app_id"] or "").strip()
        app_secret_text = str(auth["app_secret"] or "").strip()
        if not app_id_text or not app_secret_text:
            raise ValueError("飞书配置缺失: common.feishu_auth.app_id/app_secret")
        key = self._cache_key(app_id_text, app_secret_text)
        if not force_refresh:
            with self._lock:
                entry = self._entries.get(key)
                if entry is not None and self._is_entry_valid(entry):
                    return entry.token
        with self._lock:
            refresh_lock = self._refresh_locks.get(key)
            if refresh_lock is None:
                refresh_lock = threading.Lock()
                self._refresh_locks[key] = refresh_lock
        with refresh_lock:
            if not force_refresh:
                with self._lock:
                    entry = self._entries.get(key)
                    if entry is not None and self._is_entry_valid(entry):
                        return entry.token
            token = self._fetch_token(app_id=app_id_text, app_secret=app_secret_text, timeout=timeout)
            with self._lock:
                self._entries[key] = _TokenEntry(
                    token=token,
                    expires_at_monotonic=time.monotonic() + TOKEN_TTL_SEC,
                )
            return token

    @staticmethod
    def _fetch_token(*, app_id: str, app_secret: str, timeout: int) -> str:
        request_timeout = max(1, int(timeout or 30))
        try:
            for attempt in range(3):
                try:
                    response = requests.post(
                        AUTH_URL,
                        json={"app_id": app_id, "app_secret": app_secret},
                        headers={"Content-Type": "application/json; charset=utf-8", "Connection": "close"},
                        timeout=request_timeout if attempt == 0 else min(request_timeout, 5),
                    )
                    break
                except (requests.exceptions.ConnectTimeout, requests.exceptions.ReadTimeout):
                    if attempt:
                        raise
                    time.sleep(1)
                except OSError as exc:
                    if attempt == 2 or not (_is_connection_reset(exc) or _is_unexpected_tls_eof(exc)):
                        raise
                    time.sleep(attempt + 1)
            response.raise_for_status()
            payload: Dict[str, Any] = response.json()
        except requests.exceptions.ConnectTimeout as exc:
            raise FeishuTokenConnectTimeout(f"飞书获取 token 失败: {exc}") from exc
        except requests.exceptions.ReadTimeout as exc:
            raise FeishuTokenTimeout(f"飞书获取 token 失败: {exc}") from exc
        except Exception as exc:  # noqa: BLE001
            raise RuntimeError(f"飞书获取 token 失败: {exc}") from exc
        if payload.get("code") != 0:
            raise RuntimeError(f"飞书获取 token 失败: {payload}")
        token = str(payload.get("tenant_access_token", "") or "").strip()
        if not token:
            raise RuntimeError("飞书获取 token 失败: tenant_access_token 为空")
        return token


feishu_token_manager = FeishuTokenManager()
