from __future__ import annotations

import re


def is_temporary_acquisition_error(error: object) -> bool:
    text = str(error or "").lower()
    if any(marker in text for marker in ("登录失败", "认证失败", "账号或密码", "未配置", "不支持", "尚未开始")):
        return False
    return (any(marker in text for marker in (
        "connectionerror", "connecttimeout", "readtimeout", "timed out", "connection reset", "connection refused",
        "页面无响应", "页面访问失败", "浏览器资源等待超时", "浏览器资源正在被其他任务占用", "net::err_",
    )) or bool(re.search(r"动环接口返回 http (?:429|502|503|504)\b", text)))
