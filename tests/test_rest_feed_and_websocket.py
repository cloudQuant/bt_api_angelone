"""Tests for SmartAPI REST endpoints, ScripMaster scaling, WebSocket 2.0 binary & Order WS."""

from __future__ import annotations

import json
from decimal import Decimal
from typing import Any

import pytest
from bt_api_base.contracts.errors import ContractError
from bt_api_base.contracts.models import (
    OrderBookSnapshot,
    OrderLifecycleStatus,
    OrderSnapshot,
    TickerSnapshot,
)

from bt_api_angelone.instrument_rules import project_angelone_instrument_rules
from bt_api_angelone.symbol_codec import AngelOneSymbolCodec
from bt_api_angelone.websocket import (
    WS_MODE_DEPTH_20,
    WS_MODE_LTP,
    WS_MODE_QUOTE,
    WS_MODE_SNAP_QUOTE,
    AngelOneMarketStream,
    AngelOneOrderStream,
    build_ws2_binary_packet,
    decode_ws2_binary_packet,
)
from tests.conftest import build_mock_feed, load_golden


def test_rest_market_quote_historical_gtt_calculators_and_edis() -> None:
    req_log: list[tuple[str, str, dict[str, str], Any]] = []
    feed = build_mock_feed(request_log=req_log)
    try:
        # 1. Live Market Data Quote (`POST /market/v1/quote/`, batch & 50-token cap)
        q_resp = feed.get_market_quote(["NSE:3045", "NSE:2885"], mode="FULL")
        assert q_resp.get_input_data()["status"] is True
        assert req_log[-1][1] == "/rest/secure/angelbroking/market/v1/quote/"
        assert req_log[-1][3] == {
            "mode": "FULL",
            "exchangeTokens": {"NSE": ["3045", "2885"]},
        }

        too_many = [f"NSE:{1000 + i}" for i in range(51)]
        with pytest.raises(ContractError, match="up to 50 tokens"):
            feed.get_market_quote(too_many)

        # 2. Historical Candle (`POST /historical/v1/getCandleData`) & legacy `'1W'` rejection
        bars_resp = feed.get_kline("NSE:3045", "1m", count=3)
        bars = bars_resp.get_data()
        assert len(bars) == 3
        assert req_log[-1][1] == "/rest/secure/angelbroking/historical/v1/getCandleData"
        assert req_log[-1][3]["interval"] == "ONE_MINUTE"

        with pytest.raises(ContractError, match="1W"):
            feed.get_candle_data("NSE:3045", "1W")

        # 3. Historical OI, Option Greeks, Gainers/Losers, PCR, OI Buildup, Intraday & Cautionary
        assert feed.get_oi_data("NFO:58662", "5m").get_input_data()["status"] is True
        assert feed.get_option_greek("NIFTY", "25JAN2024").get_input_data()["status"] is True
        assert feed.get_gainers_losers().get_input_data()["status"] is True
        assert feed.get_put_call_ratio().get_input_data()["status"] is True
        assert feed.get_oi_buildup().get_input_data()["status"] is True
        assert feed.get_nse_intraday().get_input_data()["status"] is True
        assert feed.get_bse_intraday().get_input_data()["status"] is True
        assert feed.get_cautionary_scrips().get_input_data()["status"] is True

        # 4. GTT rules enforce official NSE/BSE & DELIVERY/MARGIN limits
        with pytest.raises(ContractError, match="NSE and BSE"):
            feed.create_gtt_rule({"exchange": "NFO", "producttype": "DELIVERY"})
        with pytest.raises(ContractError, match="DELIVERY and MARGIN"):
            feed.create_gtt_rule({"exchange": "NSE", "producttype": "INTRADAY"})
        assert (
            feed.create_gtt_rule(
                {
                    "tradingsymbol": "SBIN-EQ",
                    "symboltoken": "3045",
                    "exchange": "NSE",
                    "producttype": "DELIVERY",
                    "transactiontype": "BUY",
                    "price": 560,
                    "qty": 10,
                    "triggerprice": 561,
                }
            ).get_input_data()["status"]
            is True
        )
        assert feed.list_gtt_rules().get_input_data()["status"] is True

        # 5. Margin Calculator (1..50 cap), Brokerage Estimator, and EDIS
        assert (
            feed.calculate_margin(
                [
                    {
                        "exchange": "NSE",
                        "qty": 10,
                        "price": 568,
                        "productType": "INTRADAY",
                        "token": "3045",
                        "tradeType": "BUY",
                    }
                ]
            ).get_input_data()["status"]
            is True
        )
        assert (
            feed.estimate_charges(
                [
                    {
                        "product_type": "INTRADAY",
                        "transaction_type": "BUY",
                        "quantity": "10",
                        "price": "568",
                        "exchange": "NSE",
                        "symbol_name": "SBIN-EQ",
                        "token": "3045",
                    }
                ]
            ).get_input_data()["status"]
            is True
        )
        assert feed.edis_verify_dis("INE062A01020", 5).get_input_data()["status"] is True

        # 6. Public ScripMaster scaling (`÷ 100` Equity/NFO, `÷ 1e7` CDS, skip AMXIDX & NCDEX)
        master_rows = feed.fetch_public_scrip_master()
        specs = project_angelone_instrument_rules(master_rows)
        by_sym = {s.instrument_id.canonical_symbol: s for s in specs}
        assert set(by_sym.keys()) == {"NSE:3045", "NFO:108725", "CDS:1234"}
        assert by_sym["NSE:3045"].tick_size == Decimal("0.05")
        assert by_sym["NFO:108725"].lot_size == Decimal("1300")
        assert by_sym["NFO:108725"].instrument_id.strike == Decimal("570")
        assert by_sym["CDS:1234"].tick_size == Decimal("0.0025")

        # Discontinued NCDEX explicitly rejected by codec
        codec = AngelOneSymbolCodec("STK")
        with pytest.raises(ContractError, match="NCDEX"):
            codec.to_canonical_symbol("NCDEX:777001")
    finally:
        feed.disconnect()


def test_websocket_2_binary_modes_1_to_4_cds_scaling_quotas_and_keepalive() -> None:
    sent: list[str] = []
    stream = AngelOneMarketStream(
        route="ANGELONE___STK",
        wss_url="wss://mock.angelone.local/smart-stream",
        connect_network=False,
        on_send=sent.append,
    )
    stream.start()
    assert stream.is_healthy is True

    # Subscribe to Mode 1 (LTP), Mode 2 (QUOTE), Mode 3 (SNAP_QUOTE), Mode 4 (DEPTH_20)
    stream.subscribe(
        [
            "ltp:NSE:3045",
            "quote:CDS:1234",
            "snap_quote:NSE:3045",
            "depth20:NSE:3045",
        ]
    )
    assert stream.subscription_count == 4
    assert len(sent) == 4
    first_frame = json.loads(sent[0])
    assert first_frame["action"] == 1
    assert first_frame["params"]["mode"] == 1

    # Mode 4 (DEPTH_20) is NSE-only (`exchangeType == 1`)
    with pytest.raises(ContractError, match="NSE"):
        stream.subscribe(["depth20:NFO:58662"])

    # Mode 4 50-token quota guard
    with pytest.raises(ContractError, match="50"):
        stream.subscribe([f"depth20:NSE:{4000 + i}" for i in range(50)])

    # Heartbeat frames (`b"\x00"` binary 1-byte and `"pong"` text) return 0 events cleanly
    assert decode_ws2_binary_packet(b"\x00") is None
    assert stream.handle_raw_frame(b"\x00") == ()
    assert stream.handle_raw_frame("pong") == ()

    # Mode 1 LTP (51B): 56825 paise -> 568.25 INR
    pkt_m1 = build_ws2_binary_packet(
        mode=WS_MODE_LTP,
        exchange_type=1,
        token="3045",
        sequence_number=101,
        exchange_timestamp_ms=1700000000000,
        ltp_scaled=56825,
    )
    assert len(pkt_m1) == 51
    ev_m1 = stream.handle_raw_frame(pkt_m1)
    assert len(ev_m1) == 1
    tk_m1 = ev_m1[0].payload
    assert isinstance(tk_m1, TickerSnapshot)
    assert tk_m1.symbol == "NSE:3045"
    assert tk_m1.last_price == Decimal("568.25")

    # Mode 2 QUOTE on CDS (`exchange_type == 13`, 123B): 842575000 / 1e7 -> 84.2575 INR
    pkt_cds = build_ws2_binary_packet(
        mode=WS_MODE_QUOTE,
        exchange_type=13,
        token="1234",
        sequence_number=102,
        exchange_timestamp_ms=1700000001000,
        ltp_scaled=842575000,
    )
    assert len(pkt_cds) == 123
    ev_cds = stream.handle_raw_frame(pkt_cds)
    tk_cds = ev_cds[0].payload
    assert isinstance(tk_cds, TickerSnapshot)
    assert tk_cds.symbol == "CDS:1234"
    assert tk_cds.last_price == Decimal("84.2575")

    # Mode 3 SNAP_QUOTE (379B): `flag == 1` is BUY (bids <= LTP) and `flag == 0` is SELL
    pkt_m3 = build_ws2_binary_packet(
        mode=WS_MODE_SNAP_QUOTE,
        exchange_type=1,
        token="3045",
        sequence_number=103,
        exchange_timestamp_ms=1700000002000,
        ltp_scaled=56825,
        best_5_buys=[(56820, 511, 2), (56815, 918, 4)],
        best_5_sells=[(56825, 410, 3), (56830, 790, 5)],
    )
    assert len(pkt_m3) == 379
    ev_m3 = stream.handle_raw_frame(pkt_m3)
    assert len(ev_m3) == 2
    tk_m3, ob_m3 = ev_m3[0].payload, ev_m3[1].payload
    assert isinstance(tk_m3, TickerSnapshot)
    assert tk_m3.bid_price == Decimal("568.2")
    assert tk_m3.ask_price == Decimal("568.25")
    assert isinstance(ob_m3, OrderBookSnapshot)
    assert ob_m3.bids[0] == (Decimal("568.2"), Decimal("511"))
    assert ob_m3.asks[0] == (Decimal("568.25"), Decimal("410"))

    # Mode 4 DEPTH_20 (443B): 20-level NSE depth
    pkt_m4 = build_ws2_binary_packet(
        mode=WS_MODE_DEPTH_20,
        exchange_type=1,
        token="3045",
        sequence_number=104,
        exchange_timestamp_ms=1700000003000,
        depth_20_buys=[(100 + i, 56820 - i * 5, 2) for i in range(20)],
        depth_20_sells=[(120 + i, 56825 + i * 5, 3) for i in range(20)],
    )
    assert len(pkt_m4) == 443
    ev_m4 = stream.handle_raw_frame(pkt_m4)
    assert len(ev_m4) == 1
    ob_m4 = ev_m4[0].payload
    assert isinstance(ob_m4, OrderBookSnapshot)
    assert len(ob_m4.bids) == 20
    assert len(ob_m4.asks) == 20
    assert ob_m4.bids[0][0] == Decimal("568.2")
    assert ob_m4.asks[0][0] == Decimal("568.25")

    page = stream.poll_events(after_sequence=0)
    assert len(page.events) == 5

    # Official WS 2.0 JSON error frame (`E1002`) marks `recovery_required=True`
    stream.handle_raw_frame(
        '{"correlationID":"ao00000001","errorCode":"E1002",'
        '"errorMessage":"Invalid Request. Subscription Limit Exceeded."}'
    )
    assert stream.recovery_required is True
    assert stream.last_error is not None
    assert stream.last_error["errorCode"] == "E1002"
    stream.stop()


def test_order_status_websocket_ab00_to_ab11_lifecycle() -> None:
    frames = load_golden("order_ws_frames.json")
    ord_stream = AngelOneOrderStream(
        route="ANGELONE___STK",
        account_id="A123456",
        wss_url="wss://mock.angelone.local/smart-order-update",
        connect_network=False,
    )
    ord_stream.start()
    ord_stream.subscribe(["orders"])

    # AB00 is handshake ACK (does not emit a fake order event)
    assert ord_stream.handle_raw_frame(json.dumps(frames["connect_ack"])) is None
    assert ord_stream.connected_ack is True

    # AB01 (`open`) & AB05 (`complete`) emit non-coalesceable OrderSnapshot envelopes
    ev_open = ord_stream.handle_raw_frame(json.dumps(frames["order_open"]))
    assert ev_open is not None
    assert ev_open.coalesceable is False
    assert isinstance(ev_open.payload, OrderSnapshot)
    assert ev_open.payload.status == OrderLifecycleStatus.OPEN
    assert ev_open.payload.order_id == "201020000000080"
    assert ev_open.payload.venue_extensions["uniqueorderid"] == (
        "04403285-3159-42f5-a16c-46f99f37b8c0"
    )

    ev_done = ord_stream.handle_raw_frame(json.dumps(frames["order_complete"]))
    assert ev_done is not None
    assert isinstance(ev_done.payload, OrderSnapshot)
    assert ev_done.payload.status == OrderLifecycleStatus.FILLED
    assert ev_done.payload.filled_quantity == Decimal("10")

    page = ord_stream.poll_events(after_sequence=0)
    assert len(page.events) == 2
    ord_stream.stop()
