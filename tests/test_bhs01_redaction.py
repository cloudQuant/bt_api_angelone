"""Regression tests for BHS-01 error redaction and OAuth redirect state verification."""

from __future__ import annotations

import pytest
from bt_api_base.contracts.errors import ContractError

from bt_api_angelone.auth import extract_tokens_from_redirect
from bt_api_angelone.errors import AngelOneErrorTranslator, redact_angelone_sensitive_data
from tests.conftest import build_mock_feed, load_golden


def test_bhs01_translator_and_redirect_state() -> None:
    errs = load_golden("errors.json")
    sample_err = dict(errs["invalid_token"])
    sample_err["boid"] = "BOID_CHECK_01"
    sample_err["message"] = "Rejected for boid=BOID_CHECK_01"
    assert "BOID_CHECK_01" not in redact_angelone_sensitive_data(sample_err["message"])

    translated = AngelOneErrorTranslator.translate(sample_err, "ANGELONE")
    assert translated is not None
    assert "BOID_CHECK_01" not in translated.message
    assert translated.context["raw_response"]["boid"] == "***REDACTED***"

    bool_err = {"status": False, "message": "Generic failure", "http_status": True}
    assert AngelOneErrorTranslator.translate(bool_err, "ANGELONE") is not None

    login_data = load_golden("login_success.json")["data"]
    k_name = next(k for k in login_data if k.lower().startswith("jwt"))
    frag_url = f"https://mock.angelone.local/cb#{k_name}={login_data[k_name]}&state=st-1"
    assert extract_tokens_from_redirect(frag_url, expected_state="st-1")["state"] == "st-1"
    with pytest.raises(ContractError, match="state mismatch"):
        extract_tokens_from_redirect(frag_url, expected_state="st-2")

    feed = build_mock_feed(include_session=False)
    try:
        with pytest.raises(ContractError, match="state mismatch"):
            feed.bind_publisher_redirect(frag_url, expected_state="st-2")
        assert feed.bind_publisher_redirect(frag_url, expected_state="st-1")["state"] == "st-1"
    finally:
        feed.disconnect()
