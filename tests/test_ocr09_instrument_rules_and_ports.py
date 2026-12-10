"""Regression tests for OCR-09: ScripMaster malformed JSON/lotsize & typed ports edge cases."""

from __future__ import annotations

import httpx
import pytest
from bt_api_base.contracts.errors import MalformedPayloadError

from bt_api_angelone.instrument_rules import project_angelone_instrument_rules
from bt_api_angelone.typed_ports import (
    create_angelone_account_session_port,
    create_angelone_identity_assurance_port,
    create_angelone_market_session_port,
)
from bt_api_angelone.websocket import AngelOneMarketStream
from tests.conftest import build_default_smartapi_handler, build_mock_feed, load_golden


def test_scrip_master_malformed_json_utf8_and_fractional_lotsize_rejected() -> None:
    with pytest.raises(MalformedPayloadError, match="Malformed ScripMaster"):
        project_angelone_instrument_rules("{not-json")

    with pytest.raises(MalformedPayloadError, match="Malformed ScripMaster"):
        project_angelone_instrument_rules(b"\xff\xfe\xfd")

    rows = (
        {
            "token": "3045",
            "symbol": "SBIN-EQ",
            "lotsize": "1",
            "exch_seg": "NSE",
            "tick_size": "5.000000",
        },
        {
            "token": "9999",
            "symbol": "BROKEN-FUT",
            "lotsize": "1.5",
            "exch_seg": "NFO",
            "tick_size": "5.000000",
        },
    )
    specs = project_angelone_instrument_rules({"data": rows})
    assert [s.instrument_id.canonical_symbol for s in specs] == ["NSE:3045"]


def test_typed_ports_http401_auto_refresh_stream_health_and_dynamic_client_code() -> None:
    base_handler = build_default_smartapi_handler()
    profile_attempts = 0

    def _handler(req: httpx.Request) -> httpx.Response:
        nonlocal profile_attempts
        if req.url.path == "/rest/secure/angelbroking/user/v1/getProfile":
            profile_attempts += 1
            if profile_attempts == 1:
                return httpx.Response(401, json={"status": False, "errorcode": "AG8001"})
        return base_handler(req)

    # 1. AccountSessionAdapter auto-refreshes when get_profile() raises HTTP 401 RequestFailedError
    with build_mock_feed(handler=_handler) as feed:
        acct_port = create_angelone_account_session_port(feed)
        assert acct_port.verify_once() is True
        assert acct_port.session_generation() == 2
        assert profile_attempts == 2

        # 2. MarketSessionAdapter requires BOTH healthy feed credentials AND healthy attached stream
        stream = AngelOneMarketStream(
            route="ANGELONE___STK",
            wss_url="wss://mock.angelone.local/smart-stream",
            connect_network=False,
        )
        mkt_port = create_angelone_market_session_port(feed, stream=stream)
        # Stream not started yet -> is_healthy is False -> market MUST NOT report ready!
        assert mkt_port.is_market_ready() is False
        stream.start()
        assert mkt_port.is_market_ready() is True
        stream.handle_raw_frame('{"errorCode":"E1002","errorMessage":"Quota Exceeded"}')
        assert stream.is_healthy is False
        assert mkt_port.is_market_ready() is False
        stream.stop()

    # 3. IdentityAssuranceAdapter dynamically binds post-login feed.client_code
    with build_mock_feed(include_session=False) as prelogin_feed:
        # Constructed BEFORE login when prelogin_feed.client_code == ""
        id_port = create_angelone_identity_assurance_port(prelogin_feed, account_id="ACCT-1")
        login_data = load_golden("login_success.json")["data"]
        # Bind session with mismatched client_code ("WRONG999") vs remote profile ("A123456")
        prelogin_feed._update_session_tokens(
            jwt_token=login_data["jwtToken"],
            refresh_token=login_data["refreshToken"],
            feed_token=login_data["feedToken"],
            client_code="WRONG999",
        )
        assert id_port.verify_account_identity("ACCT-1", "paper") is False

        # Updating session to matching client_code ("A123456") succeeds
        prelogin_feed._update_session_tokens(client_code="A123456")
        assert id_port.verify_account_identity("ACCT-1", "paper") is True
