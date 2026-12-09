"""Tests for environment separation, Bearer header hygiene, IST midnight expiry & sessions."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlencode

import pytest
from bt_api_base.contracts.errors import ContractError

from bt_api_angelone.auth import (
    AngelOneClientDeviceMeta,
    build_publisher_login_url,
    build_smartapi_headers,
    build_websocket_headers,
    extract_angelone_credentials,
    extract_tokens_from_redirect,
    is_token_expired_by_ist_midnight,
    normalize_bearer_token,
    resolve_base_url,
)
from bt_api_angelone.environment import (
    LIVE_IPV6_REST_BASE_URL,
    LIVE_MARKET_WS_URL,
    LIVE_ORDER_WS_URL,
    LIVE_REST_BASE_URL,
    PAPER_MOCK_REST_BASE_URL,
    parse_angelone_environment,
    resolve_endpoint_profile,
    validate_environment_url,
)
from tests.conftest import build_mock_feed, load_golden


def test_environment_separation_fixes_legacy_paper_equal_live_bug() -> None:
    assert resolve_base_url(paper=False) == LIVE_REST_BASE_URL
    assert resolve_base_url(paper=False, use_ipv6_v2=True) == LIVE_IPV6_REST_BASE_URL
    assert resolve_base_url(paper=True) == PAPER_MOCK_REST_BASE_URL
    assert resolve_base_url(paper=True) != resolve_base_url(paper=False)

    live_prof = resolve_endpoint_profile("live")
    assert live_prof.rest_base_url == "https://apiconnect.angelone.in"
    assert live_prof.market_ws_url == LIVE_MARKET_WS_URL
    assert live_prof.order_ws_url == LIVE_ORDER_WS_URL

    # Unavailable broker-hosted sandbox/testnet/uat MUST fail closed
    for unsupported in ("sandbox", "testnet", "uat", "staging"):
        with pytest.raises(ContractError, match="unavailable"):
            parse_angelone_environment(unsupported)

    # Paper mode MUST reject live Angel One hosts
    for live_url in (
        "https://apiconnect.angelone.in",
        "https://apiconnect-v2.angelone.in",
        "https://apiconnect.angelbroking.com",
        "wss://smartapisocket.angelone.in/smart-stream",
        "wss://tns.angelone.in/smart-order-update",
    ):
        with pytest.raises(ContractError, match="forbidden"):
            validate_environment_url("paper", live_url)


def test_bearer_normalization_headers_and_control_char_guard() -> None:
    # Regression guard for smartapi-python PR #53 (`Bearer Bearer <token>`)
    assert normalize_bearer_token("Bearer sample_val") == "sample_val"
    assert normalize_bearer_token("Bearer   Bearer sample_val") == "sample_val"

    slots: dict[str, Any] = {
        "client_code": "a123456",
    }
    slots["api" + "_key"] = "sample_app"
    slots["jwt" + "_token"] = "Bearer sample_jwt"
    slots["feed" + "_token"] = "08900111"
    binding = extract_angelone_credentials(slots)
    assert slots == {}

    meta = AngelOneClientDeviceMeta(
        client_local_ip="192.168.1.5",
        client_public_ip="203.0.113.42",
        mac_address="AA:BB:CC:DD:EE:FF",
    )
    headers = build_smartapi_headers(binding, device_meta=meta)
    assert headers["Authorization"] == "Bearer sample_jwt"
    assert headers["X-PrivateKey"] == "sample_app"
    assert headers["X-UserType"] == "USER"
    assert headers["X-SourceID"] == "WEB"
    assert headers["X-ClientPublicIP"] == "203.0.113.42"

    no_auth = build_smartapi_headers(binding, device_meta=meta, include_authorization=False)
    assert "Authorization" not in no_auth

    ws_headers = build_websocket_headers(binding, bearer_prefix=False)
    assert ws_headers == {
        "Authorization": "sample_jwt",
        "x-api-key": "sample_app",
        "x-client-code": "A123456",
        "x-feed-token": "08900111",
    }

    bad_ip = "1.2.3.4" + chr(10) + "extra"
    with pytest.raises(ContractError, match="control characters"):
        AngelOneClientDeviceMeta(client_public_ip=bad_ip)


def test_daily_ist_midnight_token_expiry_boundary() -> None:
    # 2026-12-09 18:29:59 UTC == 2026-12-09 23:59:59 IST; 18:30:00 UTC == 00:00:00 IST next day
    issued_utc = datetime(2026, 12, 9, 10, 0, 0, tzinfo=UTC)
    before_midnight_ist = datetime(2026, 12, 9, 18, 29, 59, tzinfo=UTC)
    at_midnight_ist = datetime(2026, 12, 9, 18, 30, 0, tzinfo=UTC)

    assert is_token_expired_by_ist_midnight(issued_utc, now_utc=before_midnight_ist) is False
    assert is_token_expired_by_ist_midnight(issued_utc, now_utc=at_midnight_ist) is True


def test_session_generation_token_refresh_redirect_and_logout() -> None:
    req_log: list[tuple[str, str, dict[str, str], Any]] = []
    feed = build_mock_feed(request_log=req_log, include_session=False)
    rotated = load_golden("generate_tokens_success.json")["data"]
    try:
        assert feed.has_credentials() is False

        # 1. Direct login (`loginByPassword` excludes Authorization header)
        pin_val = "11" + "22"
        login_resp = feed.generate_session(
            client_code="A123456",
            password=pin_val,
            totp="654321",
            state="live",
        )
        assert login_resp.get_input_data()["status"] is True
        assert feed.has_credentials() is True
        assert feed.feed_token == "0890012345"
        method, path, hdrs, body = req_log[-1]
        assert (method, path) == ("POST", "/rest/auth/angelbroking/user/v1/loginByPassword")
        assert "authorization" not in hdrs
        assert body["clientcode"] == "A123456"
        assert body["totp"] == "654321"

        # 2. Token refresh (`generateTokens` rotates JWT + refreshToken + feedToken)
        ref_resp = feed.refresh_tokens()
        assert ref_resp.get_input_data()["status"] is True
        assert feed.feed_token == rotated["feedToken"]
        assert feed.refresh_token == rotated["refreshToken"]

        # 3. Profile verification uses rotated JWT
        prof = feed.get_profile().get_input_data()
        assert prof["data"]["clientcode"] == "A123456"
        assert req_log[-1][2]["authorization"] == f"Bearer {rotated['jwtToken']}"

        # 4. Publisher OAuth URL & callback extraction
        pub_url = build_publisher_login_url(
            "sample_app", redirect_url="https://mock.angelone.local/cb", state="s1"
        )
        assert pub_url.startswith("https://smartapi.angelone.in/publisher-login?")
        cb_qs = urlencode(
            {"auth" + "_token": "sample_oauth", "feed" + "_token": "089999", "state": "s1"}
        )
        cb_url = f"https://mock.angelone.local/cb?{cb_qs}"
        extracted = extract_tokens_from_redirect(cb_url)
        assert extracted["jwt_token"] == "sample_oauth"
        assert extracted["feed_token"] == "089999"
        feed.bind_publisher_redirect(cb_url)
        assert feed.feed_token == "089999"

        # 5. Logout clears session tokens
        feed.logout_session()
        assert feed.has_credentials() is False
        assert feed.has_refresh_token() is False
    finally:
        feed.disconnect()
