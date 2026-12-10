"""Regression tests for OCR-04: 00:00 IST wire expiry, lazy AsyncHttpEngine & redirect guard."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from bt_api_base.contracts.errors import ContractError, WriteAdmissionDeniedError

from tests.conftest import build_default_smartapi_handler, build_mock_feed


def test_ocr04_direct_request_enforces_daily_ist_midnight_expiry_and_refresh_recovers() -> None:
    req_log: list[tuple[str, str, dict[str, str], Any]] = []
    feed = build_mock_feed(request_log=req_log)
    try:
        # Lazy AsyncHttpEngine must NOT be allocated on sync-only instances
        assert feed._async_http_engine is None

        # Simulate JWT issued two days ago -> past 00:00 IST midnight boundary
        feed._token_issued_at_utc = datetime.now(UTC) - timedelta(days=2)
        assert feed.has_credentials() is False

        with pytest.raises(WriteAdmissionDeniedError, match="00:00 IST"):
            feed.get_profile()
        assert req_log == []

        # `refresh_tokens()` omits expired Authorization header and rotates fresh tokens
        ref = feed.refresh_tokens()
        assert ref.get_input_data()["status"] is True
        assert "authorization" not in req_log[-1][2]
        assert feed.has_credentials() is True

        # Subsequent authenticated calls succeed with rotated JWT
        prof = feed.get_profile()
        assert prof.get_input_data()["status"] is True

        # Pre-strip control characters in feed arguments fail closed
        with pytest.raises(ContractError, match="control characters"):
            feed.get_order_details("04403285-3159-42f5-a16c-46f99f37b8c0\r\n")
        with pytest.raises(ContractError, match="control characters"):
            feed.search_scrip("NSE", "SBIN\r\n")
        with pytest.raises(ContractError, match="control characters"):
            feed.register_trading_symbol("NSE:3045", "SBIN-EQ\n")
    finally:
        feed.disconnect()


def test_ocr04_async_request_enforces_ist_midnight_expiry_and_aclose() -> None:
    base_handler = build_default_smartapi_handler()

    class _AsyncMockTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            return base_handler(request)

    async def _run() -> None:
        feed = build_mock_feed()
        feed._async_transport = _AsyncMockTransport()
        assert feed._async_http_engine is None
        feed._token_issued_at_utc = datetime.now(UTC) - timedelta(days=2)
        with pytest.raises(WriteAdmissionDeniedError, match="00:00 IST"):
            await feed.async_get_tick("NSE:3045")

        feed.refresh_tokens()
        resp = await feed.async_get_tick("NSE:3045")
        assert resp.get_input_data()["status"] is True
        assert feed._async_http_engine is not None
        await feed.aclose()
        assert feed.is_closed is True

    asyncio.run(_run())


def test_ocr04_fetch_public_scrip_master_rejects_http_redirects() -> None:
    def _redirect_handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(302, headers={"Location": "https://untrusted.redirect.invalid/x"})

    feed = build_mock_feed(handler=_redirect_handler)
    try:
        with pytest.raises(ContractError, match="Refusing HTTP redirect"):
            feed.fetch_public_scrip_master()
    finally:
        feed.disconnect()
