"""Regression tests for BHS-06 WebSocket 4 MiB cap, topic sync, and OrderStream contract."""

from __future__ import annotations

import json

import pytest
from bt_api_base.contracts.errors import ContractError, MalformedPayloadError
from bt_api_base.contracts.models import OrderSnapshot

from bt_api_angelone.websocket import (
    MAX_WS_FRAME_BYTES,
    WS_MODE_LTP,
    AngelOneMarketStream,
    AngelOneOrderStream,
    build_ws2_binary_packet,
)


def test_bhs06_market_stream_frame_cap_canonical_unsubscribe_and_zero_seq_dedup() -> None:
    stream = AngelOneMarketStream(
        route="ANGELONE___STK",
        wss_url="wss://mock.angelone.local/smart-stream",
        session_generation=3,
        connect_network=False,
    )
    stream.start()
    try:
        # 1. Alias subscribe ("NSE:3045" -> mode 2) + unsubscribe ("quote:NSE:3045") clears _topics
        stream.subscribe(["NSE:3045"])
        assert stream.subscription_count == 1
        assert stream.active_topics == ("quote:NSE:3045",)
        stream.unsubscribe(["quote:NSE:3045"])
        assert stream.subscription_count == 0
        assert stream.active_topics == ()

        # 2. >4 MiB binary/text frames and corrupt JSON raise MalformedPayloadError
        with pytest.raises(MalformedPayloadError, match="byte limit"):
            stream.handle_raw_frame(b"x" * (MAX_WS_FRAME_BYTES + 1))

        with pytest.raises(MalformedPayloadError, match="Malformed JSON"):
            stream.handle_raw_frame("{corrupt-json")

        # 3. Same-millisecond sequence_number == 0 frames produce distinct dedup_keys & generation
        p1 = build_ws2_binary_packet(
            mode=WS_MODE_LTP,
            exchange_type=1,
            token="3045",
            sequence_number=0,
            exchange_timestamp_ms=1700000000000,
            ltp_scaled=56800,
        )
        p2 = build_ws2_binary_packet(
            mode=WS_MODE_LTP,
            exchange_type=1,
            token="3045",
            sequence_number=0,
            exchange_timestamp_ms=1700000000000,
            ltp_scaled=56825,
        )
        ev1 = stream.handle_raw_frame(p1)[0]
        ev2 = stream.handle_raw_frame(p2)[0]
        assert ev1.dedup_key != ev2.dedup_key
        assert ev1.session_generation == 3
        stream.set_session_generation(4)
        assert stream.session_generation == 4
    finally:
        stream.stop()


def test_bhs06_order_stream_full_port_contract_and_no_fabricated_sbin() -> None:
    ord_stream = AngelOneOrderStream(
        route="ANGELONE___STK",
        account_id="A123456",
        wss_url="wss://mock.angelone.local/smart-order-update",
        connect_network=False,
    )
    ord_stream.start()
    try:
        assert ord_stream.subscribe(["orders"]) == ("orders",)
        assert ord_stream.unsubscribe(["orders"]) == ("orders",)

        with pytest.raises(MalformedPayloadError, match="Malformed JSON"):
            ord_stream.handle_raw_frame("{bad-json")

        with pytest.raises(MalformedPayloadError, match="byte limit"):
            ord_stream.handle_raw_frame("x" * (MAX_WS_FRAME_BYTES + 1))

        with pytest.raises(ContractError, match="after_sequence"):
            ord_stream.poll_events(after_sequence=True)

        with pytest.raises(ContractError, match="limit"):
            ord_stream.poll_events(limit=0)

        # Unresolvable instrument MUST NOT fabricate NSE:3045; sets recovery_required=True
        unknown_frame = {
            "user-id": "A123456",
            "status-code": "200",
            "order-status": "AB01",
            "orderData": {
                "orderid": "201020999999999",
                "exchange": "NSE",
                "symboltoken": "",
                "tradingsymbol": "MYSTERYNEW-EQ",
                "transactiontype": "BUY",
                "ordertype": "LIMIT",
                "quantity": "5",
                "filledshares": "0",
                "price": 100.0,
                "orderstatus": "open",
            },
        }
        assert ord_stream.handle_raw_frame(json.dumps(unknown_frame)) is None
        assert ord_stream.recovery_required is True
        ord_stream.mark_reconciled()
        assert ord_stream.recovery_required is False

        # Once registered via register_trading_symbol, exact canonical symbol is emitted
        ord_stream.register_trading_symbol("NSE:77889", "MYSTERYNEW-EQ")
        ev = ord_stream.handle_raw_frame(json.dumps(unknown_frame))
        assert ev is not None
        assert isinstance(ev.payload, OrderSnapshot)
        assert ev.payload.symbol == "NSE:77889"
    finally:
        ord_stream.stop()
