"""Regression tests for BHS-05 container anti-contamination, partial status, and epoch bounds."""

from __future__ import annotations

import pytest
from bt_api_base.containers.orders.order import OrderStatus

from bt_api_angelone.containers import (
    AngelOneOrderBookData,
    AngelOneOrderData,
    AngelOnePositionData,
    AngelOneSymbolData,
    AngelOneTickerData,
    AngelOneTradeData,
)
from bt_api_angelone.containers._helpers import parse_epoch_seconds
from bt_api_angelone.normalization import (
    parse_angelone_timestamp_utc,
    try_parse_angelone_timestamp_utc,
)


def test_bhs05_multi_symbol_quote_position_and_scrip_never_fallback_to_first_row() -> None:
    multi_quote = {
        "status": True,
        "data": {
            "fetched": [
                {
                    "exchange": "NSE",
                    "symbolToken": "3045",
                    "ltp": 568.25,
                    "depth": {
                        "buy": [{"price": 568.2, "quantity": 100, "orders": 1}],
                        "sell": [{"price": 568.25, "quantity": 120, "orders": 1}],
                    },
                },
                {
                    "exchange": "BSE",
                    "symbolToken": "3045",
                    "ltp": 569.10,
                    "depth": {
                        "buy": [{"price": 569.05, "quantity": 50, "orders": 1}],
                        "sell": [{"price": 569.15, "quantity": 60, "orders": 1}],
                    },
                },
            ]
        },
    }

    # Missing target symbol MUST NOT return rows[0] (NSE:3045)
    miss_tk = AngelOneTickerData(multi_quote, "NSE:9999", "STK", True).init_data()
    assert miss_tk.get_last_price() is None
    assert miss_tk.get_bid_price() is None

    miss_ob = AngelOneOrderBookData(multi_quote, "NSE:9999", "STK", True).init_data()
    assert miss_ob.extract_decimal_levels() == ((), ())

    # Same token on different exchange (BSE:3045 vs NSE:3045) resolves exact exchange row
    bse_tk = AngelOneTickerData(multi_quote, "BSE:3045", "STK", True).init_data()
    assert bse_tk.get_last_price() == pytest.approx(569.10)

    scrips = [
        {
            "token": "3045",
            "symbol": "SBIN-EQ",
            "exch_seg": "NSE",
            "tick_size": "5.0",
            "lotsize": "1",
        },
        {
            "token": "3045",
            "symbol": "OTHER",
            "exch_seg": "BSE",
            "tick_size": "10.0",
            "lotsize": "1",
        },
    ]
    bse_sym = AngelOneSymbolData(scrips, True, target_token="BSE:3045").init_data()
    assert bse_sym.get_all_data()["symbol_name"] == "BSE:3045"
    assert bse_sym.get_all_data()["price_tick"] == pytest.approx(0.10)


def test_bhs05_partial_order_status_carryforward_zero_string_avg_and_timestamp_bounds() -> None:
    # 1. Open order with 0 < filledshares < quantity maps to PARTIAL (and >= quantity to COMPLETED)
    partial_ord = AngelOneOrderData(
        {
            "data": {
                "exchange": "NSE",
                "symboltoken": "3045",
                "orderid": "201020000000123",
                "orderstatus": "open",
                "transactiontype": "BUY",
                "ordertype": "LIMIT",
                "quantity": "10",
                "filledshares": "4",
                "price": "565.00",
            }
        },
        "NSE:3045",
        "STK",
        True,
    ).init_data()
    assert partial_ord.get_order_status() == OrderStatus.PARTIAL

    # 2. Position ignores truthy "0.0" string avg price and includes cfbuyqty/cfsellqty
    pos = AngelOnePositionData(
        {
            "data": [
                {
                    "exchange": "NFO",
                    "symboltoken": "58662",
                    "producttype": "CARRYFORWARD",
                    "cfbuyqty": "50",
                    "cfsellqty": "0",
                    "buyqty": "50",
                    "sellqty": "0",
                    "totalbuyavgprice": "0.0",
                    "buyavgprice": "22450.50",
                    "ltp": "22500.00",
                }
            ]
        },
        "NFO:58662",
        "STK",
        True,
    ).init_data()
    assert pos.get_position_volume() == pytest.approx(100.0)
    assert pos.get_avg_price() == pytest.approx(22450.50)

    # 3. Trade container falls back from empty filltime to exchtime
    tr = AngelOneTradeData(
        {
            "data": {
                "exchange": "NSE",
                "symboltoken": "3045",
                "fillid": "889900",
                "orderid": "201020000000123",
                "transactiontype": "BUY",
                "fillprice": "565.00",
                "fillsize": "4",
                "filltime": "",
                "exchtime": "20-Oct-2020 13:10:59",
            }
        },
        "NSE:3045",
        "STK",
        True,
    ).init_data()
    assert tr.get_server_time() is not None

    # 4. Garbage or overflowing epoch strings return None in parse_epoch_seconds (never fake now())
    assert parse_epoch_seconds("not-a-timestamp") is None
    assert parse_epoch_seconds("999999999999999999999") is None
    assert try_parse_angelone_timestamp_utc(1e30) is None
    # Fallback parse_angelone_timestamp_utc never raises OverflowError on huge integers
    safe_dt = parse_angelone_timestamp_utc(10**25)
    assert safe_dt.tzinfo is not None
