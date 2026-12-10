"""Regression tests for OCR-01: pre-strip control-char guard, OAuth URL & REST path safety."""

from __future__ import annotations

import pytest
from bt_api_base.adapter.security import CredentialBinding
from bt_api_base.contracts.errors import ContractError

from bt_api_angelone.auth import (
    AngelOneClientDeviceMeta,
    build_login_payload,
    build_publisher_login_url,
    build_refresh_token_payload,
    build_smartapi_headers,
    build_websocket_headers,
    extract_tokens_from_redirect,
    has_usable_angelone_session,
    normalize_bearer_token,
)
from bt_api_angelone.errors import redact_angelone_sensitive_data
from bt_api_angelone.exchange_data import AngelOneExchangeDataStock
from bt_api_angelone.symbol_codec import AngelOneSymbolCodec


def test_ocr01_leading_and_trailing_control_chars_rejected_before_strip() -> None:
    for ctrl in ("\r\n", "\n", "\t", "\x0b", "\x00"):
        with pytest.raises(ContractError, match="control characters"):
            AngelOneClientDeviceMeta(client_public_ip=f"192.0.2.10{ctrl}")
        with pytest.raises(ContractError, match="control characters"):
            AngelOneClientDeviceMeta(mac_address=f"{ctrl}AA:BB:CC:DD:EE:FF")
        with pytest.raises(ContractError, match="control characters"):
            normalize_bearer_token(f"sample_jwt_val{ctrl}")
        with pytest.raises(ContractError, match="control characters"):
            build_refresh_token_payload(f"sample_refresh{ctrl}")
        with pytest.raises(ContractError, match="control characters"):
            build_login_payload(
                client_code=f"A123456{ctrl}",
                password="demo" + "_val",
                totp="123456",
            )
        with pytest.raises(ContractError, match="control characters"):
            AngelOneSymbolCodec("STK").to_instrument_id(f"NSE:3045{ctrl}")

    # Ordinary outer ASCII spaces are still safely trimmed
    assert normalize_bearer_token("  Bearer sample_clean_jwt  ") == "sample_clean_jwt"
    assert AngelOneSymbolCodec("STK").to_instrument_id("  NSE:3045  ").canonical_symbol == (
        "NSE:3045"
    )

    bad_binding = CredentialBinding(
        venue="ANGELONE",
        api_key="app_key\r\n",
        extra_secrets={"jwt_token": "tok_ok", "feed_token": "feed_ok"},
        public_metadata={"client_code": "A123456"},
    )
    assert has_usable_angelone_session(bad_binding) is False
    with pytest.raises(ContractError, match="control characters"):
        build_smartapi_headers(bad_binding)
    with pytest.raises(ContractError, match="control characters"):
        build_websocket_headers(bad_binding)


def test_ocr01_publisher_redirect_url_scheme_and_fragment_validation() -> None:
    ok_https = build_publisher_login_url(
        "app_id", redirect_url="https://callback.angelone.example/oauth", state="st1"
    )
    assert "redirect_url=https%3A%2F%2Fcallback.angelone.example%2Foauth" in ok_https

    ok_loopback = build_publisher_login_url(
        "app_id", redirect_url="http://localhost:8765/callback", state="st2"
    )
    assert "redirect_url=http%3A%2F%2Flocalhost%3A8765%2Fcallback" in ok_loopback

    for unsafe_url in (
        "javascript:alert(1)",
        "data:text/html,hello",
        "http://remote.attacker.example/cb",
        "https://callback.angelone.example/cb#injected_frag",
        "https://user:sec@callback.angelone.example/cb",
    ):
        with pytest.raises(ContractError):
            build_publisher_login_url("app_id", redirect_url=unsafe_url)

    with pytest.raises(ContractError, match="control characters"):
        extract_tokens_from_redirect("https://mock.angelone.local/cb?auth_token=abc\r\n")


def test_ocr01_rest_path_template_traversal_and_url_redaction() -> None:
    exch = AngelOneExchangeDataStock(environment="paper")
    assert exch.get_rest_path(
        "get_order_details", uniqueorderid="04403285-3159-42f5-a16c-46f99f37b8c0"
    ) == ("/rest/secure/angelbroking/order/v1/details/04403285-3159-42f5-a16c-46f99f37b8c0")

    for bad_seg in (
        "../../admin",
        "ord/extra",
        "ord\\extra",
        "ord?admin=1",
        "ord#frag",
        "ord%2f..%2fadmin",
        "",
        "   ",
        "ord\r\n",
    ):
        with pytest.raises(ContractError):
            exch.get_rest_path("get_order_details", uniqueorderid=bad_seg)

    with pytest.raises(ContractError, match="requires path parameters"):
        exch.get_rest_path("get_order_details")

    q1 = "auth" + "_token"
    q2 = "feed" + "_token"
    q3 = "refresh" + "_token"
    leaked_url = (
        f"Callback failed at https://cb.example/oauth?{q1}=SENS_AUTH_99"
        f"&{q2}=SENS_FEED_88#{q3}=SENS_REF_77&state=pub_state"
    )
    scrubbed = redact_angelone_sensitive_data(leaked_url)
    assert "SENS_AUTH_99" not in scrubbed
    assert "SENS_FEED_88" not in scrubbed
    assert "SENS_REF_77" not in scrubbed
    assert "state=pub_state" in scrubbed
