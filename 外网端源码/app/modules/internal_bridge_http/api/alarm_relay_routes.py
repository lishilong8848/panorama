"""Direct LAN console only, independent of the Lighthouse device endpoints."""
from urllib.parse import urlsplit

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, StrictBool, StrictInt, StrictStr

from app.modules.internal_bridge_http.service.alarm_relay_settings import RelaySettingsChanged
from app.modules.internal_bridge_http.service.alarm_transport import _lan

router = APIRouter(prefix="/api/alarm-link", tags=["external-alarm-link"])


class VersionBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    revision: StrictInt


class SettingsBody(VersionBody):
    address: StrictStr
    enabled: StrictBool


def _local(host):
    try:
        return host == "localhost" or _lan(host)
    except ValueError:
        return False


def _relay_container(request: Request):
    headers = request.headers
    if (request.client is None or not _local(request.client.host)
            or not _local(request.url.hostname or "")
            or headers.get("x-alarm-console") != "1"
            or any(name in headers for name in (
                "forwarded", "x-forwarded-for", "x-forwarded-host", "x-real-ip",
            ))):
        raise HTTPException(403,"请从外网端局域网控制台操作。")

    if request.method != "GET":
        try:
            origin = urlsplit(headers.get("origin",""))
            base = request.url
            default = 443 if base.scheme == "https" else 80
            matches = (
                origin.scheme == base.scheme and origin.hostname == base.hostname
                and (origin.port or default) == (base.port or default)
                and not (origin.path or origin.query or origin.fragment or origin.username)
            )
        except ValueError:
            matches = False
        if not matches:
            raise HTTPException(403,"请从外网端控制台同源提交。")
    container = request.app.state.container
    if container.runtime_config.get("deployment",{}).get("role_mode") != "external":
        raise HTTPException(409,"请在外网端配置告警联动。")
    return container


def _response(state):
    return JSONResponse(state, headers={"Cache-Control":"private, no-store"})


@router.get("")
def status(request: Request):
    container = _relay_container(request)
    return _response(container.alarm_relay.console_status(container))


@router.put("")
def update(payload: SettingsBody, request: Request):
    container = _relay_container(request)
    try:
        return _response(container.alarm_relay.configure(container, payload.address, payload.enabled, payload.revision))
    except RelaySettingsChanged as exc:
        raise HTTPException(409,str(exc)) from None
    except ValueError as exc:
        raise HTTPException(400,str(exc)) from None
    except OSError:
        raise HTTPException(503,"告警联动设置保存未确认，请重新读取。") from None


@router.post("/pair")
def pair(payload: VersionBody, request: Request):
    container = _relay_container(request)
    try:
        return _response(container.alarm_relay.request_pair(container, payload.revision))
    except RelaySettingsChanged as exc:
        raise HTTPException(409,str(exc)) from None
    except ValueError as exc:
        raise HTTPException(400,str(exc)) from None
