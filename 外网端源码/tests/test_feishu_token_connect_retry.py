import ssl
from datetime import datetime
from unittest.mock import Mock

import pytest
import requests
from urllib3.exceptions import MaxRetryError, ProtocolError, SSLError as Urllib3SSLError

from app.modules.feishu.service import feishu_token_manager as module
from app.modules.feishu.service.bitable_target_resolver import BitableTargetResolver
from app.modules.report_pipeline.service import energy_report_upload_service as energy
from app.modules.report_pipeline.service.job_panel_presenter import _format_job_wait_reason
from app.worker.task_handlers import handle_energy_report_upload


@pytest.mark.parametrize("timeout_type", [requests.ConnectTimeout, requests.ReadTimeout])
def test_token_retries_timeout_once_and_caches_success(monkeypatch, timeout_type):
    response = Mock()
    response.json.return_value = {"code": 0, "tenant_access_token": "fake-token"}
    post = Mock(side_effect=[timeout_type("test timeout"), response])
    sleep = Mock()
    monkeypatch.setattr(module.requests, "post", post)
    monkeypatch.setattr(module.time, "sleep", sleep)
    manager = module.FeishuTokenManager()
    auth = {"app_id": "test-app", "app_secret": "test-secret", "timeout": 30}
    assert manager.get_token(**auth) == manager.get_token(**auth) == "fake-token"
    assert [call.kwargs["timeout"] for call in post.call_args_list] == [30, 5]
    sleep.assert_called_once_with(1)


def _wrapped_reset():
    return requests.ConnectionError(ProtocolError("Connection aborted.", ConnectionResetError(10054, "test reset")))


def _wrapped_ssl(error):
    return requests.exceptions.SSLError(MaxRetryError(None, "/token", reason=Urllib3SSLError(error)))


def _tls_eof():
    return _wrapped_ssl(ssl.SSLEOFError(ssl.SSL_ERROR_EOF, "EOF occurred in violation of protocol"))


@pytest.mark.parametrize("recovers", [True, False])
def test_inspection_token_eof_retries_only_authentication(monkeypatch, recovers):
    from app.modules.feishu.service import bitable_client_runtime
    from app.modules.inspection_data.service import inspection_data_upload_service as inspection

    auth = {"app_id": "test-app", "app_secret": "test-secret", "timeout": 30}
    response = Mock(status_code=200)
    response.json.return_value = {"code": 0, "tenant_access_token": "fake-token"}
    post = Mock(side_effect=[_tls_eof(), _tls_eof(), response if recovers else _tls_eof()])
    sleep = Mock()
    monkeypatch.setattr(module.requests, "post", post)
    monkeypatch.setattr(module.time, "sleep", sleep)
    monkeypatch.setattr(bitable_client_runtime, "feishu_token_manager", module.FeishuTokenManager())
    monkeypatch.setattr(inspection, "require_feishu_auth_settings", lambda _: auth)
    service = inspection.InspectionDataUploadService({})
    client = service.make_bitable_client()
    fields = Mock(status_code=200)
    fields.json.return_value = {"code": 0, "data": {"items": [{"field_name": "test"}]}}
    client.request_sender = Mock(return_value=fields)
    if recovers:
        assert client.list_fields("test-table") == [{"field_name": "test"}]
        client.request_sender.assert_called_once()
        assert client.request_sender.call_args.kwargs["method"] == "GET"
    else:
        with pytest.raises(RuntimeError, match="EOF"):
            client.list_fields("test-table")
        client.request_sender.assert_not_called()
    assert [call.args[0] for call in post.call_args_list] == [module.AUTH_URL] * 3
    assert [call.args[0] for call in sleep.call_args_list] == [1, 2]


@pytest.mark.parametrize("errors", [
    [_wrapped_reset()],
    [ConnectionResetError(10054, "test reset"), _wrapped_reset()],
    [requests.ConnectionError(MaxRetryError(None, "/token", reason=_wrapped_reset()))],
])
def test_token_recovers_from_wrapped_connection_reset(monkeypatch, errors):
    response = Mock()
    response.json.return_value = {"code": 0, "tenant_access_token": "fake-token"}
    post = Mock(side_effect=[*errors, response])
    sleep = Mock()
    monkeypatch.setattr(module.requests, "post", post)
    monkeypatch.setattr(module.time, "sleep", sleep)
    manager = module.FeishuTokenManager()
    auth = {"app_id": "test-app", "app_secret": "test-secret", "timeout": 30}
    assert manager.get_token(**auth) == manager.get_token(**auth) == "fake-token"
    assert [call.kwargs["timeout"] for call in post.call_args_list] == [30, *([5] * len(errors))]
    assert [call.args[0] for call in sleep.call_args_list] == list(range(1, len(errors) + 1))


def test_token_gives_up_after_bounded_connection_resets(monkeypatch):
    post = Mock(side_effect=[_wrapped_reset() for _ in range(3)])
    monkeypatch.setattr(module.requests, "post", post)
    monkeypatch.setattr(module.time, "sleep", lambda _: None)
    with pytest.raises(RuntimeError, match="10054"):
        module.FeishuTokenManager._fetch_token(app_id="test-app", app_secret="test-secret", timeout=2)
    assert [call.kwargs["timeout"] for call in post.call_args_list] == [2, 2, 2]


@pytest.mark.parametrize("error", [
    requests.ConnectionError("unverified string mentioning 10054"),
    requests.exceptions.SSLError(_wrapped_reset()),
    requests.exceptions.ProxyError(_wrapped_reset()),
    _wrapped_ssl(ssl.SSLCertVerificationError(1, "certificate verify failed")),
    _wrapped_ssl(ssl.SSLError(1, "TLS version mismatch")),
    requests.exceptions.SSLError("UNEXPECTED_EOF_WHILE_READING"),
])
def test_token_does_not_retry_other_connection_failures(monkeypatch, error):
    post = Mock(side_effect=error)
    monkeypatch.setattr(module.requests, "post", post)
    with pytest.raises(RuntimeError, match="飞书获取 token 失败"):
        module.FeishuTokenManager._fetch_token(app_id="test-app", app_secret="test-secret", timeout=30)
    post.assert_called_once()


def test_auth_rejection_is_not_retried(monkeypatch):
    response = Mock()
    response.json.return_value = {"code": 10001, "msg": "test credential rejection"}
    post = Mock(return_value=response)
    monkeypatch.setattr(module.requests, "post", post)
    with pytest.raises(RuntimeError, match="test credential rejection"):
        module.FeishuTokenManager._fetch_token(app_id="test-app", app_secret="test-secret", timeout=30)
    post.assert_called_once()


@pytest.mark.parametrize("propagate", [False, True])
def test_only_opted_in_target_probe_propagates_token_timeout(propagate):
    resolver = BitableTargetResolver(app_id="test-app", app_secret="test-secret",
                                    propagate_token_connect_timeout=propagate)
    client = Mock()
    client.refresh_token.side_effect = module.FeishuTokenConnectTimeout("test timeout")
    if propagate:
        with pytest.raises(module.FeishuTokenConnectTimeout, match="test timeout"):
            resolver._probe_bitable_fields(client, app_token="app", table_id="table", context_label="test")
    else:
        result = resolver._probe_bitable_fields(client, app_token="app", table_id="table", context_label="test")
        assert result["kind"] == "probe_error"
        assert "test timeout" in result["message"]
    client._request_with_retry.assert_not_called()


@pytest.mark.parametrize("timeout_type", [requests.ConnectTimeout, requests.ReadTimeout])
def test_energy_report_auth_timeout_leaves_month_pending_without_writes(monkeypatch, tmp_path, timeout_type):
    post = Mock(side_effect=timeout_type("test timeout"))
    monkeypatch.setattr(module.requests, "post", post)
    monkeypatch.setattr(module.time, "sleep", lambda _: None)
    bitable = Mock()
    bitable.list_fields.side_effect = lambda _: module.FeishuTokenManager._fetch_token(
        app_id="test-app", app_secret="test-secret", timeout=30,
    )
    config = {"paths": {"runtime_state_root": str(tmp_path)}}
    service = energy.EnergyReportUploadService(config, bitable=bitable)
    monkeypatch.setattr(service, "source_paths", lambda _, **__: {})
    now = datetime(2026, 11, 9, 7, 5)
    assert energy.pending_periods(config, now) == ("2026-10",)
    monkeypatch.setattr(energy, "EnergyReportUploadService", lambda _: service)
    result = handle_energy_report_upload(config, {"period": "2026-10"}, lambda _: None)
    assert result["status"] == "waiting_resource" and result["wait_reason"] == energy.SOURCE_WAIT_REASON
    assert "飞书鉴权连接恢复" in result["summary"]
    assert _format_job_wait_reason(result) == result["summary"]
    assert "test timeout" in result["detail"] and not result["alert"]
    assert not energy.source_retry_due(config, "2026-10", datetime.now())
    assert post.call_count == 2
    assert energy.pending_periods(config, now) == ("2026-10",)
    bitable._post_json.assert_not_called()
    bitable.upload_attachment_bytes.assert_not_called()
    bitable.create_record.assert_not_called()
    bitable.update_record.assert_not_called()
