"""Regression tests for OCR-05: frozen container extractors, list getters & REST publication."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from bt_api_base.containers.auto_init_mixin import FrozenContainerError

from bt_api_angelone.containers import (
    AngelOneAccountData,
    AngelOneBalanceData,
    AngelOneBarData,
    AngelOneOrderBookData,
    AngelOneOrderData,
    AngelOnePositionData,
    AngelOneSymbolData,
    AngelOneTickerData,
    AngelOneTradeData,
    extract_angelone_candle_rows,
    extract_angelone_order_row,
    extract_angelone_position_row,
    extract_angelone_quote_row,
    extract_angelone_trade_row,
)
from bt_api_angelone.feeds.stock import AngelOneRequestDataStock

GOLDEN_DIR = Path(__file__).resolve().parent / "golden"


from typing import cast


def _load_golden(name: str) -> dict[str, object]:
    return cast("dict[str, object]", json.loads((GOLDEN_DIR / name).read_text(encoding="utf-8")))


def test_frozen_orderbook_and_ticker_preserve_decimal_extraction_and_detached_lists() -> None:
    quote_full = _load_golden("quote_full.json")

    ob = AngelOneOrderBookData(quote_full, "NSE:3045", "STK")
    # Pre-freeze list getters return detached copies
    pre_bids = ob.get_bid_price_list()
    assert isinstance(pre_bids, list)
    assert len(pre_bids) == 5
    pre_bids.clear()
    assert len(ob.get_bid_price_list() or []) == 5

    frozen_ob = ob.init_data().freeze()
    assert isinstance(frozen_ob, AngelOneOrderBookData)
    assert frozen_ob.is_frozen() is True
    with pytest.raises(FrozenContainerError):
        frozen_ob.symbol_name = "NSE:999"

    # OCR-05 regression: extract_decimal_levels() MUST NOT collapse to ((), ()) after freeze()
    dec_bids, dec_asks = frozen_ob.extract_decimal_levels()
    assert len(dec_bids) == 5
    assert len(dec_asks) == 5
    assert dec_bids[0] == (Decimal("568.2"), Decimal("511"))
    assert dec_asks[0] == (Decimal("568.25"), Decimal("410"))

    # Post-freeze list getters MUST return detached `list`, not `tuple`
    for getter in (
        frozen_ob.get_bid_price_list,
        frozen_ob.get_ask_price_list,
        frozen_ob.get_bid_volume_list,
        frozen_ob.get_ask_volume_list,
        frozen_ob.get_bid_trade_nums,
        frozen_ob.get_ask_trade_nums,
    ):
        got = getter()
        assert isinstance(got, list)
        assert len(got) == 5
        got.append(0)
        assert len(getter() or []) == 5

    all_ob = frozen_ob.get_all_data()
    assert isinstance(all_ob["bid_price_list"], list)
    assert len(all_ob["bid_price_list"]) == 5

    # Ticker extract_decimals_inr() after freeze() on both REST FULL and WS Mode 3 best_5 tuples
    frozen_tk = AngelOneTickerData(quote_full, "NSE:3045", "STK").init_data().freeze()
    assert isinstance(frozen_tk, AngelOneTickerData)
    dec_tk = frozen_tk.extract_decimals_inr()
    assert dec_tk["last_price"] == Decimal("568.25")
    assert dec_tk["bid_price"] == Decimal("568.2")
    assert dec_tk["ask_price"] == Decimal("568.25")

    ws_snap = {
        "subscription_mode": 3,
        "exchange_type": 1,
        "token": "3045",
        "last_traded_price": 56825,
        "best_5_buy_data": [{"flag": 1, "quantity": 100, "price": 56820, "no of orders": 2}],
        "best_5_sell_data": [{"flag": 0, "quantity": 90, "price": 56840, "no of orders": 1}],
    }
    frozen_ws_tk = AngelOneTickerData(ws_snap, "NSE:3045", "STK").init_data().freeze()
    assert isinstance(frozen_ws_tk, AngelOneTickerData)
    assert frozen_ws_tk.get_bid_price() == 568.2
    assert frozen_ws_tk.get_ask_price() == 568.4
    dec_ws = frozen_ws_tk.extract_decimals_inr()
    assert dec_ws["bid_price"] == Decimal("568.20")
    assert dec_ws["ask_price"] == Decimal("568.40")


def test_tuple_backed_extractors_and_frozen_account_lists() -> None:
    # Tuple-backed payloads across all container row extractors
    q_row, is_ws = extract_angelone_quote_row(
        {"data": {"fetched": ({"exchange": "NSE", "symbolToken": "3045", "ltp": 500.0},)}},
        target_symbol="NSE:3045",
    )
    assert is_ws is False
    assert q_row["ltp"] == 500.0

    c_rows = extract_angelone_candle_rows(
        {"data": (("2026-08-01T09:15:00+05:30", 100, 105, 99, 102, 1000),)}
    )
    assert len(c_rows) == 1
    bar = AngelOneBarData(c_rows[0], "NSE:3045", "STK", True).init_data().freeze()
    assert isinstance(bar, AngelOneBarData)
    assert bar.is_frozen() is True
    assert bar.get_close_price() == 102.0

    o_row, ws_code = extract_angelone_order_row(
        {"data": ({"orderid": "101", "orderstatus": "open", "quantity": "10"},)},
        target_order_id="101",
    )
    assert ws_code is None
    assert o_row["orderid"] == "101"

    p_row = extract_angelone_position_row(
        {"data": {"holdings": ({"exchange": "NSE", "symboltoken": "3045", "quantity": 5},)}},
        target_token="NSE:3045",
    )
    assert p_row["quantity"] == 5

    t_row = extract_angelone_trade_row(
        {"data": ({"fillid": "F-1", "fillprice": "500.0", "fillsize": "10"},)},
        target_fill_id="F-1",
    )
    assert t_row["fillid"] == "F-1"

    sym = (
        AngelOneSymbolData(
            {"data": ({"exch_seg": "NSE", "token": "3045", "symbol": "SBIN-EQ", "lotsize": "1"},)},
            True,
            target_token="NSE:3045",
        )
        .init_data()
        .freeze()
    )
    assert isinstance(sym, AngelOneSymbolData)
    assert sym.is_frozen() is True
    assert sym.get_symbol_name() == "NSE:3045"

    rms = _load_golden("rms_limit.json")
    acct = AngelOneAccountData(rms, "INR", "STK", True, account_id="A12345").init_data().freeze()
    assert isinstance(acct, AngelOneAccountData)
    assert acct.is_frozen() is True
    assert isinstance(acct.get_balances(), list)
    assert isinstance(acct.get_positions(), list)


def test_rest_feed_publishes_frozen_containers() -> None:
    quote_full = _load_golden("quote_full.json")
    rms = _load_golden("rms_limit.json")
    order_book = _load_golden("order_book.json")
    trade_book = _load_golden("trade_book.json")
    positions = _load_golden("positions.json")
    candle = _load_golden("candle_data.json")

    def _handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/market/v1/quote/"):
            return httpx.Response(200, json=quote_full)
        if path.endswith("/user/v1/getRMS"):
            return httpx.Response(200, json=rms)
        if path.endswith("/order/v1/getOrderBook"):
            return httpx.Response(200, json=order_book)
        if path.endswith("/order/v1/getTradeBook"):
            return httpx.Response(200, json=trade_book)
        if path.endswith("/order/v1/getPosition"):
            return httpx.Response(200, json=positions)
        if path.endswith("/historical/v1/getCandleData"):
            return httpx.Response(200, json=candle)
        if path.endswith("/order/v1/searchScrip"):
            return httpx.Response(
                200,
                json={
                    "status": True,
                    "data": [
                        {"exchange": "NSE", "symboltoken": "3045", "tradingsymbol": "SBIN-EQ"}
                    ],
                },
            )
        raise AssertionError(f"Unexpected path {path}")

    with AngelOneRequestDataStock(
        api_key="ao-key",
        jwt_token="ao-jwt",
        client_code="A12345",
        transport=httpx.MockTransport(_handler),
    ) as feed:
        tk = feed.get_tick("NSE:3045").get_data()[0]
        assert isinstance(tk, AngelOneTickerData) and tk.is_frozen() is True

        ob = feed.get_depth("NSE:3045").get_data()[0]
        assert isinstance(ob, AngelOneOrderBookData) and ob.is_frozen() is True
        assert len(ob.extract_decimal_levels()[0]) == 5

        bal = feed.get_rms().get_data()[0]
        assert isinstance(bal, AngelOneBalanceData) and bal.is_frozen() is True

        acc = feed.get_account().get_data()[0]
        assert isinstance(acc, AngelOneAccountData) and acc.is_frozen() is True

        ords = feed.get_order_book().get_data()
        assert ords and all(isinstance(o, AngelOneOrderData) and o.is_frozen() for o in ords)

        trds = feed.get_trade_book().get_data()
        assert trds and all(isinstance(t, AngelOneTradeData) and t.is_frozen() for t in trds)

        poss = feed.get_positions().get_data()
        assert poss and all(isinstance(p, AngelOnePositionData) and p.is_frozen() for p in poss)

        bars = feed.get_candle_data("NSE:3045", "1d").get_data()
        assert bars and all(isinstance(b, AngelOneBarData) and b.is_frozen() for b in bars)

        syms = feed.search_scrip("NSE", "SBIN").get_data()
        assert syms and all(isinstance(s, AngelOneSymbolData) and s.is_frozen() for s in syms)
