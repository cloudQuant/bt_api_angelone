"""Regression tests for BHS-04 transport lifecycle, bounded ScripMaster, and REST guards."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpx
import pytest
from bt_api_base.contracts.errors import AmbiguousWriteError, ContractError
from bt_api_base.exceptions import RequestFailedError

from bt_api_angelone.feeds.request_base import build_default_angelone_rate_limiter
from bt_api_angelone.feeds.stock import AngelOneRequestDataStock
from tests.conftest import build_mock_feed


def test_bhs04_init_option_guards_and_context_managers() -> None:
    for bad_timeout in (True, False, 0, -5.0, float("nan"), float("inf")):
        with pytest.raises(ContractError, match="timeout_sec"):
            AngelOneRequestDataStock(environment="paper", timeout_sec=bad_timeout)

    for bad_retries in (True, -1, 1.5):
        with pytest.raises(ContractError, match="max_read_retries"):
            AngelOneRequestDataStock(environment="paper", max_read_retries=bad_retries)

    for bad_cap in (False, 0, -1024):
        with pytest.raises(ContractError, match="max_scrip_master_bytes"):
            AngelOneRequestDataStock(environment="paper", max_scrip_master_bytes=bad_cap)

    with build_mock_feed() as feed:
        assert feed.is_connected() is True
    assert feed.is_closed is True
    assert feed.is_connected() is False

    async def _run_async_ctx() -> None:
        async with build_mock_feed() as afeed:
            assert afeed.is_connected() is True
        assert afeed.is_closed is True

    asyncio.run(_run_async_ctx())


def test_bhs04_logout_clears_tokens_on_error_and_scrip_master_cap_enforced() -> None:
    def _failing_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/logout"):
            return httpx.Response(503, json={"message": "Gateway Unavailable"})
        if req.url.path.endswith("OpenAPIScripMaster.json"):
            payload = b"[" + (b'{"token":"3045","symbol":"SBIN-EQ"},' * 50) + b"{}]"
            return httpx.Response(200, content=payload)
        return httpx.Response(200, json={"status": True, "data": {}})

    with build_mock_feed(handler=_failing_handler) as feed:
        assert feed.has_credentials() is True
        with pytest.raises((AmbiguousWriteError, RequestFailedError)):
            feed.logout_session()
        # Local JWT, refresh token, and feed token MUST still be wiped in finally block
        assert feed.has_credentials() is False
        assert feed.feed_token == ""
        assert feed.refresh_token == ""

        # Streaming byte limit immediately aborts oversized OpenAPIScripMaster.json
        with pytest.raises(ContractError, match="max_bytes"):
            feed.fetch_public_scrip_master(max_bytes=256)

    def _bad_json_handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"{not-valid-json")

    with (
        build_mock_feed(handler=_bad_json_handler) as bad_feed,
        pytest.raises(ContractError, match="malformed JSON"),
    ):
        bad_feed.fetch_public_scrip_master()


def test_bhs04_rate_limiter_rules_and_strict_rest_order_historical_guards() -> None:
    limiter = build_default_angelone_rate_limiter()
    rule_names = {r.name for r in limiter.rules}
    assert {
        "angelone_user_profile",
        "angelone_ltp_data",
        "angelone_order_details",
        "angelone_convert_position",
        "angelone_margin_calculator",
        "angelone_gtt_reads",
    }.issubset(rule_names)

    with build_mock_feed() as feed:
        # 1. make_order rejects unknown order_type and fractional share volume
        with pytest.raises(ContractError, match="Unsupported make_order order_type"):
            feed.make_order("NSE:3045", 10, 565, order_type="twap-iceberg")

        with pytest.raises(ContractError, match="integral integer"):
            feed.make_order("NSE:3045", Decimal("1.5"), 565, order_type="buy-limit")

        with pytest.raises(ContractError, match="bool"):
            feed.make_order("NSE:3045", True, 565, order_type="buy-limit")

        # 2. place_order & modify_order enforce ROBO/BO, MCX+IOC, price/trigger & disclosed_qty
        with pytest.raises(ContractError, match="ROBO"):
            feed.place_order(
                symbol="NSE:3045",
                side="BUY",
                quantity=1,
                price=Decimal("565"),
                variety="ROBO",
            )
        with pytest.raises(ContractError, match="positive price"):
            feed.place_order(
                symbol="NSE:3045",
                side="BUY",
                quantity=1,
                order_type="LIMIT",
                price=Decimal("0"),
            )
        with pytest.raises(ContractError, match="trigger_price"):
            feed.place_order(
                symbol="NSE:3045",
                side="BUY",
                quantity=1,
                order_type="STOPLOSS_LIMIT",
                variety="STOPLOSS",
                price=Decimal("565"),
                trigger_price=Decimal("0"),
            )
        with pytest.raises(ContractError, match="ROBO"):
            feed.modify_order(
                order_id="201020000000080",
                symbol="NSE:3045",
                quantity=1,
                price=Decimal("565"),
                variety="ROBO",
            )
        feed.register_trading_symbol("MCX:425111", "GOLDM26FEBFUT")
        with pytest.raises(ContractError, match="MCX"):
            feed.modify_order(
                order_id="201020000000080",
                symbol="MCX:425111",
                quantity=1,
                price=Decimal("75000"),
                duration="IOC",
            )

        # 3. Historical candle inverted window & bool count rejected
        now = datetime.now(UTC)
        with pytest.raises(ContractError, match="after todate"):
            feed.get_candle_data(
                "NSE:3045",
                "1m",
                from_date=now,
                to_date=now - timedelta(hours=2),
            )
        with pytest.raises(ContractError, match="after todate"):
            feed.get_candle_data(
                "NSE:3045",
                "1m",
                from_date="2026-01-10 15:00",
                to_date="2026-01-10 09:15",
            )
        with pytest.raises(ContractError, match="bool"):
            feed.get_candle_data("NSE:3045", "1m", count=True)

        # 4. GTT & EDIS bool/empty ID guards
        with pytest.raises(ContractError, match="boolean"):
            feed.cancel_gtt_rule(True, "NSE:3045")
        with pytest.raises(ContractError, match="empty"):
            feed.edis_get_tran_status("   ")
