"""Regression tests for OCR-06: WS 2.0 binary bounds, timestamp overflow, and OrderStream dedup."""

from __future__ import annotations

import json
import struct
from datetime import UTC, datetime

import pytest
from bt_api_base.contracts.errors import ContractError, MalformedPayloadError
from bt_api_base.contracts.models import OrderSnapshot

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


def test_ws2_binary_packet_rejects_nan_inf_negative_values_and_timestamp_overflow() -> None:
    stream = AngelOneMarketStream(
        route="ANGELONE___STK",
        wss_url="wss://mock.angelone.local/smart-stream",
        connect_network=False,
    )
    stream.start()
    try:
        # 1. Out-of-range 64-bit exchange_timestamp_ms raises MalformedPayloadError, not ValueError
        overflow_pkt = build_ws2_binary_packet(
            mode=WS_MODE_LTP,
            exchange_type=1,
            token="3045",
            sequence_number=1,
            exchange_timestamp_ms=9_000_000_000_000_000_000,
            ltp_scaled=56825,
        )
        with pytest.raises(MalformedPayloadError, match="exchange_timestamp"):
            stream.handle_raw_frame(overflow_pkt)

        neg_ts_pkt = build_ws2_binary_packet(
            mode=WS_MODE_LTP,
            exchange_type=1,
            token="3045",
            sequence_number=1,
            exchange_timestamp_ms=-1000,
            ltp_scaled=56825,
        )
        with pytest.raises(MalformedPayloadError, match="exchange_timestamp"):
            decode_ws2_binary_packet(neg_ts_pkt)

        # 2. Negative sequence_number or negative ltp_scaled rejected
        neg_seq_pkt = build_ws2_binary_packet(
            mode=WS_MODE_LTP,
            exchange_type=1,
            token="3045",
            sequence_number=-5,
            exchange_timestamp_ms=1700000000000,
            ltp_scaled=56825,
        )
        with pytest.raises(MalformedPayloadError, match="sequence_number"):
            decode_ws2_binary_packet(neg_seq_pkt)

        neg_ltp_pkt = build_ws2_binary_packet(
            mode=WS_MODE_LTP,
            exchange_type=1,
            token="3045",
            sequence_number=1,
            exchange_timestamp_ms=1700000000000,
            ltp_scaled=-56825,
        )
        with pytest.raises(MalformedPayloadError, match="last_traded_price"):
            decode_ws2_binary_packet(neg_ltp_pkt)

        # 3. IEEE-754 NaN / Inf / negative total_buy_qty in Mode 2 QUOTE rejected
        for bad_float in (float("nan"), float("inf"), -1.0):
            nan_quote = build_ws2_binary_packet(
                mode=WS_MODE_QUOTE,
                exchange_type=1,
                token="3045",
                sequence_number=2,
                exchange_timestamp_ms=1700000000000,
                ltp_scaled=56825,
                total_buy_qty=bad_float,
            )
            with pytest.raises(MalformedPayloadError, match="total_buy"):
                decode_ws2_binary_packet(nan_quote)

        # 4. Invalid Best-5 flag or negative level in Mode 3 SNAP_QUOTE rejected
        m3_raw = bytearray(
            build_ws2_binary_packet(
                mode=WS_MODE_SNAP_QUOTE,
                exchange_type=1,
                token="3045",
                sequence_number=3,
                exchange_timestamp_ms=1700000000000,
                ltp_scaled=56825,
            )
        )
        struct.pack_into("<HqqH", m3_raw, 147, 7, 100, 56820, 1)  # flag=7 invalid
        with pytest.raises(MalformedPayloadError, match="Best-5"):
            decode_ws2_binary_packet(bytes(m3_raw))

        # 5. Negative level in Mode 4 DEPTH_20 rejected
        bad_m4 = build_ws2_binary_packet(
            mode=WS_MODE_DEPTH_20,
            exchange_type=1,
            token="3045",
            sequence_number=4,
            exchange_timestamp_ms=1700000000000,
            depth_20_buys=[(-10, 56820, 1)],
        )
        with pytest.raises(MalformedPayloadError, match="DEPTH_20"):
            decode_ws2_binary_packet(bad_m4)
    finally:
        stream.stop()


def test_order_stream_deduplicates_replayed_frames_and_preserves_exchange_timestamp() -> None:
    ord_stream = AngelOneOrderStream(
        route="ANGELONE___STK",
        account_id="A123456",
        wss_url="wss://mock.angelone.local/smart-order-update",
        connect_network=False,
    )
    ord_stream.start()
    try:
        with pytest.raises(ContractError, match="control characters"):
            ord_stream.register_trading_symbol("NSE:3045", "SBIN-EQ\r\n")
        with pytest.raises(ContractError, match="control characters"):
            ord_stream.subscribe(["orders\n"])

        frame = {
            "user-id": "A123456",
            "status-code": "200",
            "order-status": "AB01",
            "orderData": {
                "orderid": "201020000001234",
                "uniqueorderid": "uoid-1234",
                "exchange": "NSE",
                "symboltoken": "3045",
                "tradingsymbol": "SBIN-EQ",
                "transactiontype": "BUY",
                "ordertype": "LIMIT",
                "quantity": "10",
                "filledshares": "0",
                "price": 568.25,
                "orderstatus": "open",
                "exchorderupdatetime": "20-Oct-2026 09:30:00",
            },
        }
        raw = json.dumps(frame)
        ev1 = ord_stream.handle_raw_frame(raw)
        assert ev1 is not None
        assert isinstance(ev1.payload, OrderSnapshot)
        # 09:30:00 IST == 04:00:00 UTC
        assert ev1.occurred_at_utc == datetime(2026, 10, 20, 4, 0, 0, tzinfo=UTC)

        # Identical replayed frame MUST be suppressed
        assert ord_stream.handle_raw_frame(raw) is None

        # Distinct progression (partial fill) MUST emit a new event
        frame["orderData"]["filledshares"] = "4"  # type: ignore[index]
        ev2 = ord_stream.handle_raw_frame(json.dumps(frame))
        assert ev2 is not None
        assert ev2.sequence == 2

        page = ord_stream.poll_events(after_sequence=0)
        assert len(page.events) == 2
    finally:
        ord_stream.stop()
