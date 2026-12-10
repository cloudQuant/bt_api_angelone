"""Official Angel One WebSocket Streaming 2.0 & WebSocket Order Status engines (`MarketStreamPort`).

Grounded verbatim in official Angel One SmartAPI documentation (`https://smartapi.angelbroking.com/docs`)
and verified against live wire packet traces & PR #72 of `angel-one/smartapi-python`:

1. **Market Feed WebSocket Streaming 2.0** (`wss://smartapisocket.angelone.in/smart-stream`):
   - Handshake headers: `Authorization`, `x-api-key`, `x-client-code`, `x-feed-token`.
   - Heartbeat: text `"ping"` every 10–30s -> text `"pong"` (or 1-byte binary `b"\x00"` keepalive).
   - Subscription JSON frame:
     `{"correlationID": "ao00000001", "action": 1|0, "params": {"mode": 1..4, "tokenList": [...]}}`
     - Session quota: max 1000 `(token, mode)` subscriptions per WebSocket connection.
     - Mode 4 (`DEPTH_20`): `NSE_CM` (`exchangeType == 1`) only, max 50 tokens.
   - Little-Endian (`<`) binary response framing:
     - Mode 1 (`LTP`, 51 bytes): `mode:B`, `exch:B`, `token:25s`, `seq:q`, `exch_ts_ms:q`, `ltp:q`.
     - Mode 2 (`QUOTE`, 123 bytes): Mode 1 + `ltq:q`, `avg_px:q`, `vol:q`, `tot_buy:d`,
       `tot_sell:d`, `open:q`, `high:q`, `low:q`, `close:q`.
     - Mode 3 (`SNAP_QUOTE`, 379 bytes): Mode 2 + `last_trade_ts:q`, `oi:q`, `oi_chg_dummy:q`,
       `best_5:200s` (10 packets × 20 bytes `<HqqH`: `flag` `1 == BUY` / `0 == SELL`, `qty`,
       `price`, `orders` — fixing the historical double-swap bug in `smartWebSocketV2.py`),
       `upper_circuit:q`, `lower_circuit:q`, `high_52w:q`, `low_52w:q`.
     - Mode 4 (`DEPTH_20`, 443 bytes): `mode:B`, `exch:B`, `token:25s`, `seq:q`, `pkt_ts_ms:q`,
       20 buy packets (`<iih` × 10B) + 20 sell packets (`<iih` × 10B).
     - Price scaling: `CDS` (`exchangeType == 13`) `÷ 10,000,000`; other segments `÷ 100` (paise).
2. **WebSocket Order Status** (`wss://tns.angelone.in/smart-order-update`):
   - Emits JSON frames `{"user-id": "...", "order-status": "AB00".."AB11", "orderData": {...}}`.
   - `AB00` is initial connection ACK; `AB01`..`AB11` emit strictly non-coalesceable
     (`coalesceable=False`) `OrderSnapshot` events.
3. **TLS & Payload Hardening**:
   - Official `smartapi-python` used insecure `ssl.CERT_NONE`; we enforce `ssl.CERT_REQUIRED` +
     `check_hostname=True` on all live `wss://` connections and cap inbound frames at 4 MiB.
"""

from __future__ import annotations

import contextlib
import json
import math
import ssl
import struct
import threading
import time
import uuid
from collections import OrderedDict, deque
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from bt_api_base.adapter.security import CredentialBinding
from bt_api_base.contracts.envelopes import EventPage, StreamEventEnvelope
from bt_api_base.contracts.errors import (
    ContractError,
    MalformedPayloadError,
    WriteAdmissionDeniedError,
)
from bt_api_base.contracts.models import OrderBookSnapshot, TickerSnapshot
from bt_api_base.contracts.ports import MarketStreamPort

from bt_api_angelone.auth import build_websocket_headers, clean_no_control_chars
from bt_api_angelone.containers import AngelOneOrderBookData, AngelOneTickerData
from bt_api_angelone.direct_write_provider import project_angelone_order_snapshot
from bt_api_angelone.environment import (
    LIVE_MARKET_WS_URL,
    LIVE_ORDER_WS_URL,
    validate_wss_endpoint_url,
)
from bt_api_angelone.symbol_codec import (
    EXCHANGE_TO_WS_TYPE,
    WS_TYPE_TO_EXCHANGE,
    AngelOneSymbolCodec,
    build_default_trading_symbols,
    parse_angelone_symbol,
)

WS_MODE_LTP = 1
WS_MODE_QUOTE = 2
WS_MODE_SNAP_QUOTE = 3
WS_MODE_DEPTH_20 = 4

WS_ACTION_SUBSCRIBE = 1
WS_ACTION_UNSUBSCRIBE = 0

MAX_WS_SESSION_QUOTA = 1000
MAX_WS_DEPTH20_QUOTA = 50
MAX_WS_FRAME_BYTES = 4 * 1024 * 1024  # 4 MiB defensive anti-DoS frame cap
MAX_WS_TIMESTAMP_MS = 253_402_300_799_000  # 9999-12-31T23:59:59Z upper epoch millisecond bound

_MODE_TO_CANONICAL_CHANNEL: dict[int, str] = {
    WS_MODE_LTP: "ltp",
    WS_MODE_QUOTE: "quote",
    WS_MODE_SNAP_QUOTE: "snap_quote",
    WS_MODE_DEPTH_20: "depth20",
}

_CHANNEL_TO_MODE: dict[str, int] = {
    "ltp": WS_MODE_LTP,
    "1": WS_MODE_LTP,
    "quote": WS_MODE_QUOTE,
    "ticker": WS_MODE_QUOTE,
    "2": WS_MODE_QUOTE,
    "snap_quote": WS_MODE_SNAP_QUOTE,
    "snapquote": WS_MODE_SNAP_QUOTE,
    "depth": WS_MODE_SNAP_QUOTE,
    "depth5": WS_MODE_SNAP_QUOTE,
    "orderbook": WS_MODE_SNAP_QUOTE,
    "3": WS_MODE_SNAP_QUOTE,
    "depth20": WS_MODE_DEPTH_20,
    "depth_20": WS_MODE_DEPTH_20,
    "4": WS_MODE_DEPTH_20,
}

__all__ = [
    "MAX_WS_DEPTH20_QUOTA",
    "MAX_WS_FRAME_BYTES",
    "MAX_WS_SESSION_QUOTA",
    "WS_ACTION_SUBSCRIBE",
    "WS_ACTION_UNSUBSCRIBE",
    "WS_MODE_DEPTH_20",
    "WS_MODE_LTP",
    "WS_MODE_QUOTE",
    "WS_MODE_SNAP_QUOTE",
    "AngelOneMarketStream",
    "AngelOneOrderStream",
    "build_ws2_binary_packet",
    "build_ws2_subscription_frame",
    "decode_ws2_binary_packet",
    "parse_ws2_topic",
]


def _validate_wss_url(url: str, *, allow_untrusted_host: bool = False) -> str:
    return validate_wss_endpoint_url(
        url,
        label="wss_url",
        allow_untrusted_host=allow_untrusted_host,
    )


def _validate_session_generation(value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ContractError(
            f"[ANGELONE] session_generation must be a positive integer, got {value!r}"
        )
    return value


def _enforce_ws_frame_size(raw: str | bytes | bytearray | memoryview) -> None:
    if isinstance(raw, str):
        if len(raw) > MAX_WS_FRAME_BYTES or (
            len(raw) * 4 > MAX_WS_FRAME_BYTES and len(raw.encode("utf-8")) > MAX_WS_FRAME_BYTES
        ):
            raise MalformedPayloadError(
                f"[ANGELONE] WebSocket text frame exceeds {MAX_WS_FRAME_BYTES} byte limit"
            )
    elif len(raw) > MAX_WS_FRAME_BYTES:
        raise MalformedPayloadError(
            f"[ANGELONE] WebSocket binary frame exceeds {MAX_WS_FRAME_BYTES} byte limit"
        )


def _canonical_ws2_topic(mode: int, exch: str, tok: str) -> str:
    return f"{_MODE_TO_CANONICAL_CHANNEL[mode]}:{exch}:{tok}"


def _build_tls_ssl_options() -> dict[str, Any]:
    ctx = ssl.create_default_context()
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED
    return {
        "context": ctx,
        "cert_reqs": ssl.CERT_REQUIRED,
        "check_hostname": True,
    }


def parse_ws2_topic(topic: str) -> tuple[int, str, str, int]:
    """Parse a WebSocket 2.0 subscription topic into `(mode, exchange, token, ws_exchange_type)`.

    Accepted formats:
    - `'ltp:NSE:3045'` -> `(1, 'NSE', '3045', 1)`
    - `'quote:NSE:3045'` or `'ticker:NSE:3045'` or `'NSE:3045'` -> `(2, 'NSE', '3045', 1)`
    - `'snap_quote:NSE:3045'`, `'depth:NSE:3045'`, `'orderbook:NSE:3045'` -> `(3, 'NSE', '3045', 1)`
    - `'depth20:NSE:3045'` -> `(4, 'NSE', '3045', 1)` (`NSE` only!)
    """
    if not isinstance(topic, str) or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in topic):
        raise ContractError(f"[ANGELONE] Invalid WebSocket 2.0 topic {topic!r}")
    clean = topic.strip()
    if not clean:
        raise ContractError("[ANGELONE] WebSocket 2.0 topic must not be empty")

    parts = [p.strip() for p in clean.split(":")]
    if len(parts) == 2:
        mode = WS_MODE_QUOTE
        sym_str = f"{parts[0]}:{parts[1]}"
    elif len(parts) == 3:
        chan_key = parts[0].lower()
        if chan_key not in _CHANNEL_TO_MODE:
            raise ContractError(
                f"[ANGELONE] Unsupported WebSocket 2.0 channel {parts[0]!r}; "
                f"expected one of {sorted({'ltp', 'quote', 'snap_quote', 'depth', 'depth20'})}"
            )
        mode = _CHANNEL_TO_MODE[chan_key]
        sym_str = f"{parts[1]}:{parts[2]}"
    else:
        raise ContractError(
            "[ANGELONE] Expected topic '<channel>:<EXCHANGE>:<TOKEN>' or '<EXCHANGE>:<TOKEN>', "
            f"got {topic!r}"
        )

    exch, tok = parse_angelone_symbol(sym_str)
    ws_exch = EXCHANGE_TO_WS_TYPE[exch]
    if mode == WS_MODE_DEPTH_20 and ws_exch != 1:
        raise ContractError(
            f"[ANGELONE] WS 2.0 Mode 4 (20-Depth) supports NSE (exchangeType=1) only, got {exch}"
        )
    return mode, exch, tok, ws_exch


def build_ws2_subscription_frame(
    topics: Sequence[str],
    *,
    subscribe: bool = True,
    correlation_id: str = "ao00000001",
) -> list[str]:
    """Group topics by `(mode, exchangeType)` and build official SmartAPI WS 2.0 JSON frames."""
    corr = re_alnum_10(correlation_id)
    action = WS_ACTION_SUBSCRIBE if subscribe else WS_ACTION_UNSUBSCRIBE
    grouped: dict[int, dict[int, list[str]]] = {}
    for topic in topics:
        mode, _exch, tok, ws_exch = parse_ws2_topic(topic)
        exch_bucket = grouped.setdefault(mode, {}).setdefault(ws_exch, [])
        if tok not in exch_bucket:
            exch_bucket.append(tok)

    frames: list[str] = []
    for mode in sorted(grouped):
        mode_map = grouped[mode]
        token_list: list[dict[str, Any]] = [
            {"exchangeType": ws_exch, "tokens": mode_map[ws_exch]} for ws_exch in sorted(mode_map)
        ]
        if subscribe and mode == WS_MODE_DEPTH_20:
            tot = sum(len(mode_map[ws_exch]) for ws_exch in mode_map)
            if tot > MAX_WS_DEPTH20_QUOTA:
                raise ContractError(
                    f"[ANGELONE] Mode 4 (20-Depth) quota exceeded: {tot} > {MAX_WS_DEPTH20_QUOTA}"
                )
        payload = {
            "correlationID": corr,
            "action": action,
            "params": {
                "mode": mode,
                "tokenList": token_list,
            },
        }
        frames.append(json.dumps(payload, separators=(",", ":")))
    return frames


def re_alnum_10(raw_id: str) -> str:
    cleaned = "".join(ch for ch in str(raw_id or "") if ch.isalnum())
    return (cleaned[:10] if cleaned else "ao00000001").ljust(10, "0")[:10]


def _ws_timestamp_ms_to_utc(ts_ms: int) -> datetime:
    if ts_ms < 0 or ts_ms > MAX_WS_TIMESTAMP_MS:
        raise MalformedPayloadError(f"[ANGELONE] Out-of-range WS 2.0 exchange_timestamp_ms={ts_ms}")
    if ts_ms == 0:
        return datetime.now(UTC)
    try:
        return datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC)
    except (OverflowError, OSError, ValueError) as exc:
        raise MalformedPayloadError(
            f"[ANGELONE] Invalid WS 2.0 exchange_timestamp_ms={ts_ms}: {exc}"
        ) from exc


def decode_ws2_binary_packet(binary_data: bytes | bytearray | memoryview) -> dict[str, Any] | None:
    """Decode an official Angel One WebSocket Streaming 2.0 Little-Endian binary frame.

    Returns `None` for 1–2 byte binary heartbeat/control frames (e.g. `b'\\x00'`).
    Raises `ContractError` / `MalformedPayloadError` on truncated or corrupt market packets.
    """
    _enforce_ws_frame_size(binary_data)
    buf = bytes(binary_data)
    n = len(buf)
    if n == 0 or n <= 2:
        return None
    if n < 51:
        raise MalformedPayloadError(
            f"[ANGELONE] Truncated WebSocket 2.0 binary packet: expected >= 51 bytes, got {n}"
        )

    sub_mode, exch_type = struct.unpack_from("<BB", buf, 0)
    raw_tok_bytes = buf[2:27].split(b"\x00", 1)[0]
    try:
        raw_tok_text = raw_tok_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise MalformedPayloadError(
            "[ANGELONE] Invalid UTF-8 token bytes in WS 2.0 packet"
        ) from exc
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in raw_tok_text):
        raise MalformedPayloadError("[ANGELONE] Control character in WS 2.0 token bytes")
    token = raw_tok_text.strip()
    if not token:
        raise MalformedPayloadError("[ANGELONE] Empty symbol token in WS 2.0 packet")

    seq_num, exch_ts_ms = struct.unpack_from("<qq", buf, 27)
    if seq_num < 0:
        raise MalformedPayloadError(f"[ANGELONE] Negative WS 2.0 sequence_number={seq_num}")
    if exch_ts_ms < 0 or exch_ts_ms > MAX_WS_TIMESTAMP_MS:
        raise MalformedPayloadError(
            f"[ANGELONE] Out-of-range WS 2.0 exchange_timestamp={exch_ts_ms}"
        )
    exch_code = WS_TYPE_TO_EXCHANGE.get(exch_type)
    if exch_code is None:
        raise MalformedPayloadError(f"[ANGELONE] Unknown WS 2.0 exchange_type={exch_type}")

    if sub_mode == WS_MODE_DEPTH_20:
        if n < 443:
            raise MalformedPayloadError(
                f"[ANGELONE] Truncated WS 2.0 Mode 4 (DEPTH_20) packet: expected >= 443B, got {n}"
            )
        buys_20: list[dict[str, int]] = []
        sells_20: list[dict[str, int]] = []
        for i in range(20):
            b_off = 43 + i * 10
            s_off = 243 + i * 10
            b_qty, b_px, b_ord = struct.unpack_from("<iih", buf, b_off)
            s_qty, s_px, s_ord = struct.unpack_from("<iih", buf, s_off)
            if min(b_qty, b_px, b_ord, s_qty, s_px, s_ord) < 0:
                raise MalformedPayloadError(
                    "[ANGELONE] Negative price/quantity/orders in WS 2.0 Mode 4 DEPTH_20 packet"
                )
            buys_20.append({"quantity": b_qty, "price": b_px, "num_of_orders": b_ord})
            sells_20.append({"quantity": s_qty, "price": s_px, "num_of_orders": s_ord})
        return {
            "subscription_mode": sub_mode,
            "subscription_mode_val": "DEPTH",
            "exchange_type": exch_type,
            "exchange": exch_code,
            "token": token,
            "sequence_number": seq_num,
            "exchange_timestamp": exch_ts_ms,
            "packet_received_time": exch_ts_ms,
            "depth_20_buy_data": buys_20,
            "depth_20_sell_data": sells_20,
        }

    if sub_mode not in {WS_MODE_LTP, WS_MODE_QUOTE, WS_MODE_SNAP_QUOTE}:
        raise MalformedPayloadError(f"[ANGELONE] Unknown WS 2.0 subscription_mode={sub_mode}")

    (ltp_raw,) = struct.unpack_from("<q", buf, 43)
    if ltp_raw < 0:
        raise MalformedPayloadError(f"[ANGELONE] Negative WS 2.0 last_traded_price={ltp_raw}")
    mode_names = {1: "LTP", 2: "QUOTE", 3: "SNAP_QUOTE"}
    parsed: dict[str, Any] = {
        "subscription_mode": sub_mode,
        "subscription_mode_val": mode_names[sub_mode],
        "exchange_type": exch_type,
        "exchange": exch_code,
        "token": token,
        "sequence_number": seq_num,
        "exchange_timestamp": exch_ts_ms,
        "last_traded_price": ltp_raw,
    }

    if sub_mode in {WS_MODE_QUOTE, WS_MODE_SNAP_QUOTE}:
        if n < 123:
            raise MalformedPayloadError(
                f"[ANGELONE] Truncated WS 2.0 Mode {sub_mode} packet: expected >= 123B, got {n}"
            )
        (
            ltq,
            avg_px,
            vol_day,
            tot_buy,
            tot_sell,
            open_px,
            high_px,
            low_px,
            close_px,
        ) = struct.unpack_from("<qqqddqqqq", buf, 51)
        if (
            not math.isfinite(tot_buy)
            or not math.isfinite(tot_sell)
            or tot_buy < 0.0
            or tot_sell < 0.0
        ):
            raise MalformedPayloadError(
                "[ANGELONE] Non-finite or negative total_buy/sell_quantity in WS 2.0 QUOTE packet"
            )
        if min(ltq, avg_px, vol_day, open_px, high_px, low_px, close_px) < 0:
            raise MalformedPayloadError(
                "[ANGELONE] Negative OHLC/volume field in WS 2.0 QUOTE packet"
            )
        parsed.update(
            {
                "last_traded_quantity": ltq,
                "average_traded_price": avg_px,
                "volume_trade_for_the_day": vol_day,
                "total_buy_quantity": tot_buy,
                "total_sell_quantity": tot_sell,
                "open_price_of_the_day": open_px,
                "high_price_of_the_day": high_px,
                "low_price_of_the_day": low_px,
                "closed_price": close_px,
            }
        )

    if sub_mode == WS_MODE_SNAP_QUOTE:
        if n < 379:
            raise MalformedPayloadError(
                f"[ANGELONE] Truncated WS 2.0 Mode 3 (SNAP_QUOTE) packet: expected >= 379B, got {n}"
            )
        last_trade_ts, open_int, _oi_chg_dummy = struct.unpack_from("<qqq", buf, 123)
        if last_trade_ts < 0 or last_trade_ts > MAX_WS_TIMESTAMP_MS or open_int < 0:
            raise MalformedPayloadError(
                "[ANGELONE] Invalid last_traded_timestamp or negative OI in WS 2.0 SNAP_QUOTE"
            )
        best_5_buys: list[dict[str, int]] = []
        best_5_sells: list[dict[str, int]] = []
        # Official Section-2 Best Five Data: 10 packets * 20 bytes at [147:347],
        # `flag == 1` is BUY (bids), `flag == 0` is SELL (asks)!
        for i in range(10):
            p_off = 147 + i * 20
            flag, qty, px, num_orders = struct.unpack_from("<HqqH", buf, p_off)
            if flag not in {0, 1} or qty < 0 or px < 0:
                raise MalformedPayloadError(
                    "[ANGELONE] Invalid flag or negative level in WS 2.0 SNAP_QUOTE Best-5 packet"
                )
            entry = {
                "flag": flag,
                "quantity": qty,
                "price": px,
                "orders": num_orders,
            }
            if flag == 1:
                best_5_buys.append(entry)
            else:
                best_5_sells.append(entry)
        upper_ck, lower_ck, high_52w, low_52w = struct.unpack_from("<qqqq", buf, 347)
        if min(upper_ck, lower_ck, high_52w, low_52w) < 0:
            raise MalformedPayloadError(
                "[ANGELONE] Negative circuit/52-week bound in WS 2.0 SNAP_QUOTE packet"
            )
        parsed.update(
            {
                "last_traded_timestamp": last_trade_ts,
                "open_interest": open_int,
                "best_5_buy_data": best_5_buys,
                "best_5_sell_data": best_5_sells,
                "upper_circuit_limit": upper_ck,
                "lower_circuit_limit": lower_ck,
                "52_week_high_price": high_52w,
                "52_week_low_price": low_52w,
            }
        )

    return parsed


def build_ws2_binary_packet(
    *,
    mode: int,
    exchange_type: int,
    token: str,
    sequence_number: int,
    exchange_timestamp_ms: int,
    ltp_scaled: int = 0,
    last_qty: int = 1,
    avg_price_scaled: int = 0,
    volume: int = 100,
    total_buy_qty: float = 500.0,
    total_sell_qty: float = 500.0,
    open_scaled: int = 0,
    high_scaled: int = 0,
    low_scaled: int = 0,
    close_scaled: int = 0,
    last_traded_ts: int = 0,
    open_interest: int = 0,
    best_5_buys: Sequence[tuple[int, int, int]] = (),
    best_5_sells: Sequence[tuple[int, int, int]] = (),
    upper_circuit_scaled: int = 0,
    lower_circuit_scaled: int = 0,
    high_52w_scaled: int = 0,
    low_52w_scaled: int = 0,
    depth_20_buys: Sequence[tuple[int, int, int]] = (),
    depth_20_sells: Sequence[tuple[int, int, int]] = (),
) -> bytes:
    """Encode an official Little-Endian SmartAPI WebSocket 2.0 binary packet (51/123/379/443B)."""
    tok_bytes = token.encode("utf-8")[:24]
    tok_padded = tok_bytes + b"\x00" * (25 - len(tok_bytes))
    header = struct.pack(
        "<BB25sqq", mode, exchange_type, tok_padded, sequence_number, exchange_timestamp_ms
    )

    if mode == WS_MODE_DEPTH_20:
        chunks = [header]
        for i in range(20):
            qty, px, ords = depth_20_buys[i] if i < len(depth_20_buys) else (0, 0, 0)
            chunks.append(struct.pack("<iih", qty, px, ords))
        for i in range(20):
            qty, px, ords = depth_20_sells[i] if i < len(depth_20_sells) else (0, 0, 0)
            chunks.append(struct.pack("<iih", qty, px, ords))
        out = b"".join(chunks)
        assert len(out) == 443
        return out

    m1 = header + struct.pack("<q", ltp_scaled)
    if mode == WS_MODE_LTP:
        assert len(m1) == 51
        return m1

    m2 = m1 + struct.pack(
        "<qqqddqqqq",
        last_qty,
        avg_price_scaled or ltp_scaled,
        volume,
        total_buy_qty,
        total_sell_qty,
        open_scaled or ltp_scaled,
        high_scaled or ltp_scaled,
        low_scaled or ltp_scaled,
        close_scaled or ltp_scaled,
    )
    if mode == WS_MODE_QUOTE:
        assert len(m2) == 123
        return m2

    if mode == WS_MODE_SNAP_QUOTE:
        depth_packets: list[bytes] = []
        for i in range(5):
            px, qty, ords = best_5_buys[i] if i < len(best_5_buys) else (0, 0, 0)
            depth_packets.append(struct.pack("<HqqH", 1, qty, px, ords))
        for i in range(5):
            px, qty, ords = best_5_sells[i] if i < len(best_5_sells) else (0, 0, 0)
            depth_packets.append(struct.pack("<HqqH", 0, qty, px, ords))
        m3 = (
            m2
            + struct.pack("<qqq", last_traded_ts, open_interest, 0)
            + b"".join(depth_packets)
            + struct.pack(
                "<qqqq",
                upper_circuit_scaled,
                lower_circuit_scaled,
                high_52w_scaled,
                low_52w_scaled,
            )
        )
        assert len(m3) == 379
        return m3

    raise ContractError(f"[ANGELONE] Unsupported WS 2.0 mode={mode}")


class AngelOneMarketStream(MarketStreamPort):
    """L0 `MarketStreamPort` for Angel One SmartAPI WebSocket Streaming 2.0."""

    def __init__(
        self,
        *,
        route: str = "ANGELONE___STK",
        account_id: str = "angelone-public",
        wss_url: str | None = None,
        credential_binding: CredentialBinding | None = None,
        session_generation: int = 1,
        heartbeat_interval_sec: float = 20.0,
        max_buffer_size: int = 4096,
        connect_network: bool = False,
        allow_untrusted_host: bool = False,
        on_send: Callable[[str], None] | None = None,
    ) -> None:
        self.route = str(route or "ANGELONE___STK").strip().upper()
        self.account_id = account_id
        self.wss_url = _validate_wss_url(
            wss_url or LIVE_MARKET_WS_URL,
            allow_untrusted_host=allow_untrusted_host,
        )
        self._binding = credential_binding
        self._session_generation = _validate_session_generation(session_generation)
        self._heartbeat_interval_sec = max(5.0, float(heartbeat_interval_sec))
        self._max_buffer_size = max(16, int(max_buffer_size))
        self._connect_network = connect_network
        self._on_send = on_send
        self._lock = threading.RLock()
        self._epoch = f"ao-ws2-{uuid.uuid4().hex[:12]}"
        self._started = False
        self._recovery_required = False
        self._seq = 0
        self._frame_counter = 0
        self._last_polled_seq = 0
        self._corr_seq = 0
        self._last_pong_mono = time.monotonic()
        self._last_error: dict[str, str] | None = None
        self._subscribed_keys: set[tuple[int, int, str]] = set()
        self._topics: set[str] = set()
        self._events: deque[StreamEventEnvelope] = deque(maxlen=self._max_buffer_size)
        self._sent_messages: deque[str] = deque(maxlen=256)
        self._ws_conn: Any = None
        self._ws_thread: threading.Thread | None = None
        self._stop_event = threading.Event()

    @property
    def stream_epoch(self) -> str:
        with self._lock:
            return self._epoch

    @property
    def session_generation(self) -> int:
        with self._lock:
            return self._session_generation

    def set_session_generation(self, generation: int) -> None:
        validated = _validate_session_generation(generation)
        with self._lock:
            self._session_generation = validated

    @property
    def is_healthy(self) -> bool:
        with self._lock:
            return bool(self._started and not self._recovery_required)

    @property
    def recovery_required(self) -> bool:
        with self._lock:
            return self._recovery_required

    @property
    def last_error(self) -> dict[str, str] | None:
        with self._lock:
            return dict(self._last_error) if self._last_error is not None else None

    @property
    def sent_messages(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(self._sent_messages)

    @property
    def subscription_count(self) -> int:
        with self._lock:
            return len(self._subscribed_keys)

    @property
    def active_topics(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(sorted(self._topics))

    def mark_reconciled(self) -> None:
        with self._lock:
            self._recovery_required = False
            self._last_polled_seq = self._seq

    def start(self) -> None:
        with self._lock:
            if not self._started:
                self._epoch = f"ao-ws2-{uuid.uuid4().hex[:12]}"
                self._seq = 0
                self._frame_counter = 0
                self._last_polled_seq = 0
                self._recovery_required = False
                self._last_error = None
                self._events.clear()
                self._stop_event.clear()
                self._started = True
            if self._connect_network and (
                self._ws_thread is None or not self._ws_thread.is_alive()
            ):
                if self._binding is None:
                    raise WriteAdmissionDeniedError(
                        f"[{self.route}] Live WebSocket 2.0 requires CredentialBinding "
                        "(jwt_token, api_key, client_code, feed_token)"
                    )
                build_websocket_headers(self._binding, bearer_prefix=False)
                self._ws_thread = threading.Thread(
                    target=self._network_loop,
                    name="angelone-ws2-market",
                    daemon=True,
                )
                self._ws_thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        with self._lock:
            self._started = False
            conn = self._ws_conn
            self._ws_conn = None
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.close()

    def _next_corr_id_locked(self) -> str:
        self._corr_seq += 1
        return f"ao{self._corr_seq:08d}"

    def _sync_canonical_topics_locked(self) -> None:
        self._topics = {
            _canonical_ws2_topic(mode, WS_TYPE_TO_EXCHANGE[ws_exch], tok)
            for (mode, ws_exch, tok) in self._subscribed_keys
        }

    def _emit_wire(self, message: str) -> None:
        with self._lock:
            self._sent_messages.append(message)
            conn = self._ws_conn
        if self._on_send is not None:
            self._on_send(message)
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.send(message)

    def send_ping(self) -> str:
        """Send official SmartAPI WebSocket 2.0 text heartbeat `'ping'`."""
        self._emit_wire("ping")
        return "ping"

    def subscribe(
        self,
        topics: Sequence[str],
        *,
        ack_timeout_sec: float = 5.0,
    ) -> tuple[str, ...]:
        del ack_timeout_sec
        cleaned: list[str] = []
        new_keys: set[tuple[int, int, str]] = set()
        with self._lock:
            for raw in topics:
                mode, _exch, tok, ws_exch = parse_ws2_topic(raw)
                key = (mode, ws_exch, tok)
                if key not in self._subscribed_keys:
                    new_keys.add(key)
                cleaned.append(raw.strip())

            total_after = len(self._subscribed_keys | new_keys)
            if total_after > MAX_WS_SESSION_QUOTA:
                raise ContractError(
                    f"[ANGELONE] WebSocket 2.0 1000-subscription session quota exceeded: "
                    f"{total_after} > {MAX_WS_SESSION_QUOTA} (E1002)"
                )
            depth20_after = sum(
                1 for (m, _e, _t) in (self._subscribed_keys | new_keys) if m == WS_MODE_DEPTH_20
            )
            if depth20_after > MAX_WS_DEPTH20_QUOTA:
                raise ContractError(
                    f"[ANGELONE] WebSocket 2.0 Mode 4 (20-Depth) 50-token quota exceeded: "
                    f"{depth20_after} > {MAX_WS_DEPTH20_QUOTA}"
                )
            corr_id = self._next_corr_id_locked()
            frames = build_ws2_subscription_frame(cleaned, subscribe=True, correlation_id=corr_id)
            self._subscribed_keys.update(new_keys)
            self._sync_canonical_topics_locked()

        for frame in frames:
            self._emit_wire(frame)
        return tuple(cleaned)

    def unsubscribe(self, topics: Sequence[str]) -> tuple[str, ...]:
        cleaned: list[str] = []
        with self._lock:
            for raw in topics:
                mode, _exch, tok, ws_exch = parse_ws2_topic(raw)
                self._subscribed_keys.discard((mode, ws_exch, tok))
                cleaned.append(raw.strip())
            self._sync_canonical_topics_locked()
            if not cleaned:
                return ()
            corr_id = self._next_corr_id_locked()
            frames = build_ws2_subscription_frame(cleaned, subscribe=False, correlation_id=corr_id)
        for frame in frames:
            self._emit_wire(frame)
        return tuple(cleaned)

    def _append_envelope_locked(
        self,
        payload: object,
        *,
        dedup_key: str,
        coalesceable: bool,
        occurred_at_utc: datetime,
    ) -> StreamEventEnvelope:
        if self._events.maxlen is not None and len(self._events) >= self._events.maxlen:
            oldest = self._events[0]
            if oldest.sequence > self._last_polled_seq:
                self._recovery_required = True
        self._seq += 1
        env = StreamEventEnvelope(
            route=self.route,
            account_id=self.account_id,
            strategy_scope=None,
            session_generation=self._session_generation,
            stream_epoch=self._epoch,
            sequence=self._seq,
            dedup_key=dedup_key,
            payload=payload,
            coalesceable=coalesceable,
            occurred_at_utc=occurred_at_utc,
        )
        self._events.append(env)
        return env

    def handle_raw_frame(
        self, raw: str | bytes | bytearray | memoryview
    ) -> tuple[StreamEventEnvelope, ...]:
        """Decode binary tick/depth frame, text `'pong'`, or JSON error frame (`E1001`/`E1002`)."""
        _enforce_ws_frame_size(raw)
        if isinstance(raw, str):
            text = raw.strip()
            if not text:
                return ()
            if text.lower() == "pong":
                with self._lock:
                    self._last_pong_mono = time.monotonic()
                return ()
            if text.startswith("{"):
                try:
                    err_obj = json.loads(text)
                except json.JSONDecodeError as exc:
                    raise MalformedPayloadError(
                        f"[ANGELONE] Malformed JSON control frame on WebSocket 2.0: {exc}"
                    ) from exc
                if isinstance(err_obj, Mapping) and (
                    err_obj.get("errorCode") or err_obj.get("errorMessage")
                ):
                    with self._lock:
                        self._last_error = {
                            "correlationID": str(err_obj.get("correlationID") or ""),
                            "errorCode": str(err_obj.get("errorCode") or ""),
                            "errorMessage": str(err_obj.get("errorMessage") or ""),
                        }
                        self._recovery_required = True
                return ()
            return ()

        decoded = decode_ws2_binary_packet(raw)
        if decoded is None:
            with self._lock:
                self._last_pong_mono = time.monotonic()
            return ()

        canon = f"{decoded['exchange']}:{decoded['token']}"
        ts_ms = int(decoded.get("exchange_timestamp") or 0)
        obs_utc = _ws_timestamp_ms_to_utc(ts_ms)
        mode = int(decoded["subscription_mode"])
        seq_num = int(decoded.get("sequence_number") or 0)
        with self._lock:
            if seq_num > 0:
                seq_token = str(seq_num)
            else:
                self._frame_counter += 1
                seq_token = f"f{self._frame_counter}"
        emitted: list[StreamEventEnvelope] = []

        if mode in {WS_MODE_LTP, WS_MODE_QUOTE, WS_MODE_SNAP_QUOTE}:
            tk_container = AngelOneTickerData(
                decoded, canon, "STK", True, price_is_ws_scaled=True
            ).init_data()
            tk_container.freeze()
            decs = tk_container.extract_decimals_inr()
            tk_snap = TickerSnapshot(
                route=self.route,
                symbol=canon,
                last_price=decs["last_price"],
                bid_price=decs["bid_price"],
                ask_price=decs["ask_price"],
                bid_size=decs["bid_size"],
                ask_size=decs["ask_size"],
                observed_at_utc=obs_utc,
            )
            with self._lock:
                emitted.append(
                    self._append_envelope_locked(
                        tk_snap,
                        dedup_key=f"{self.route}:ws2_tk:{canon}:{mode}:{seq_token}:{ts_ms}",
                        coalesceable=True,
                        occurred_at_utc=obs_utc,
                    )
                )

        if mode in {WS_MODE_SNAP_QUOTE, WS_MODE_DEPTH_20}:
            ob_container = AngelOneOrderBookData(
                decoded, canon, "STK", True, price_is_ws_scaled=True
            ).init_data()
            ob_container.freeze()
            bids, asks = ob_container.extract_decimal_levels()
            if bids or asks:
                ob_snap = OrderBookSnapshot(
                    route=self.route,
                    symbol=canon,
                    bids=bids,
                    asks=asks,
                    sequence=seq_num if seq_num > 0 else None,
                    observed_at_utc=obs_utc,
                )
                with self._lock:
                    emitted.append(
                        self._append_envelope_locked(
                            ob_snap,
                            dedup_key=f"{self.route}:ws2_ob:{canon}:{mode}:{seq_token}:{ts_ms}",
                            coalesceable=True,
                            occurred_at_utc=obs_utc,
                        )
                    )

        return tuple(emitted)

    def poll_events(self, *, after_sequence: int = 0, limit: int = 256) -> EventPage:
        if (
            isinstance(after_sequence, bool)
            or not isinstance(after_sequence, int)
            or after_sequence < 0
        ):
            raise ContractError(f"[ANGELONE] after_sequence must be >= 0, got {after_sequence!r}")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ContractError(f"[ANGELONE] limit must be >= 1, got {limit!r}")

        with self._lock:
            if self._events and after_sequence < (self._events[0].sequence - 1):
                self._recovery_required = True
            candidates = [ev for ev in self._events if ev.sequence > after_sequence]
            page = tuple(candidates[:limit])
            if page:
                self._last_polled_seq = max(self._last_polled_seq, page[-1].sequence)
            has_more = len(candidates) > limit
            next_seq = page[-1].sequence if page else after_sequence
            return EventPage(
                stream_epoch=self._epoch,
                events=page,
                next_after_sequence=next_seq,
                has_more=has_more,
                recovery_required=self._recovery_required,
            )

    def _network_loop(self) -> None:
        try:
            import websocket
        except ImportError:
            with self._lock:
                self._recovery_required = True
            return

        ssl_opts = _build_tls_ssl_options()
        backoff = 1.0
        while not self._stop_event.is_set():
            try:
                headers = build_websocket_headers(self._binding, bearer_prefix=False)
                header_list = [f"{k}: {v}" for k, v in headers.items()]
                ws = websocket.create_connection(
                    self.wss_url,
                    header=header_list,
                    timeout=10.0,
                    sslopt=ssl_opts,
                )
                with self._lock:
                    self._ws_conn = ws
                    topics_snap = sorted(self._topics)
                    corr = self._next_corr_id_locked() if topics_snap else ""
                if topics_snap:
                    for frame in build_ws2_subscription_frame(
                        topics_snap, subscribe=True, correlation_id=corr
                    ):
                        ws.send(frame)
                backoff = 1.0
                last_ping = time.monotonic()
                while not self._stop_event.is_set():
                    if time.monotonic() - last_ping >= self._heartbeat_interval_sec:
                        self.send_ping()
                        last_ping = time.monotonic()
                    raw = ws.recv()
                    if raw:
                        self.handle_raw_frame(raw)
            except Exception:
                if not self._stop_event.is_set():
                    with self._lock:
                        self._recovery_required = True
                    time.sleep(min(backoff, 15.0))
                    backoff = min(backoff * 2.0, 15.0)
            finally:
                with self._lock:
                    conn = self._ws_conn
                    self._ws_conn = None
                if conn is not None:
                    with contextlib.suppress(Exception):
                        conn.close()


class AngelOneOrderStream(MarketStreamPort):
    """L0 `MarketStreamPort` for official WebSocket Order Status (`wss://tns.angelone.in/smart-order-update`).

    Emits strictly non-coalesceable (`coalesceable=False`) `OrderSnapshot` envelopes for status
    updates `AB01`..`AB11` (treating `AB00` as connection handshake ACK).
    """

    def __init__(
        self,
        *,
        route: str = "ANGELONE___STK",
        account_id: str = "angelone-default",
        wss_url: str | None = None,
        credential_binding: CredentialBinding | None = None,
        session_generation: int = 1,
        max_buffer_size: int = 4096,
        connect_network: bool = False,
        allow_untrusted_host: bool = False,
        on_send: Callable[[str], None] | None = None,
    ) -> None:
        self.route = str(route or "ANGELONE___STK").strip().upper()
        self.account_id = account_id
        self.wss_url = _validate_wss_url(
            wss_url or LIVE_ORDER_WS_URL,
            allow_untrusted_host=allow_untrusted_host,
        )
        self._binding = credential_binding
        self._session_generation = _validate_session_generation(session_generation)
        self._max_buffer_size = max(16, int(max_buffer_size))
        self._max_seen_dedup_keys = max(512, self._max_buffer_size)
        self._connect_network = connect_network
        self._on_send = on_send
        self._codec = AngelOneSymbolCodec("STK")
        self._reverse_tsym: dict[str, str] = {
            f"{canon.split(':', 1)[0]}:{tsym}".upper(): canon
            for canon, tsym in build_default_trading_symbols().items()
        }
        self._lock = threading.RLock()
        self._epoch = f"ao-ordws-{uuid.uuid4().hex[:12]}"
        self._started = False
        self._connected_ack = False
        self._recovery_required = False
        self._seq = 0
        self._last_polled_seq = 0
        self._topics: set[str] = set()
        self._events: deque[StreamEventEnvelope] = deque(maxlen=self._max_buffer_size)
        self._seen_dedup_keys: OrderedDict[str, None] = OrderedDict()
        self._ws_conn: Any = None
        self._ws_thread: threading.Thread | None = None
        self._stop_event = threading.Event()

    @property
    def stream_epoch(self) -> str:
        with self._lock:
            return self._epoch

    @property
    def session_generation(self) -> int:
        with self._lock:
            return self._session_generation

    def set_session_generation(self, generation: int) -> None:
        validated = _validate_session_generation(generation)
        with self._lock:
            self._session_generation = validated

    @property
    def is_healthy(self) -> bool:
        with self._lock:
            return bool(self._started and not self._recovery_required)

    @property
    def recovery_required(self) -> bool:
        with self._lock:
            return self._recovery_required

    @property
    def connected_ack(self) -> bool:
        with self._lock:
            return self._connected_ack

    def mark_reconciled(self) -> None:
        with self._lock:
            self._recovery_required = False
            self._last_polled_seq = self._seq

    def register_trading_symbol(self, canonical_symbol: str, trading_symbol: str) -> None:
        exch, tok = parse_angelone_symbol(canonical_symbol)
        clean_tsym = clean_no_control_chars(trading_symbol, field_name="tradingsymbol")
        if clean_tsym:
            with self._lock:
                self._reverse_tsym[f"{exch}:{clean_tsym}".upper()] = f"{exch}:{tok}"

    def start(self) -> None:
        with self._lock:
            if not self._started:
                self._epoch = f"ao-ordws-{uuid.uuid4().hex[:12]}"
                self._seq = 0
                self._last_polled_seq = 0
                self._connected_ack = False
                self._recovery_required = False
                self._events.clear()
                self._seen_dedup_keys.clear()
                self._stop_event.clear()
                self._started = True
            if self._connect_network and (
                self._ws_thread is None or not self._ws_thread.is_alive()
            ):
                if self._binding is None:
                    raise WriteAdmissionDeniedError(
                        f"[{self.route}] Order Status WebSocket requires CredentialBinding"
                    )
                build_websocket_headers(self._binding, bearer_prefix=True)
                self._ws_thread = threading.Thread(
                    target=self._network_loop,
                    name="angelone-ws-orders",
                    daemon=True,
                )
                self._ws_thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        with self._lock:
            self._started = False
            self._connected_ack = False
            conn = self._ws_conn
            self._ws_conn = None
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.close()

    def subscribe(
        self,
        topics: Sequence[str],
        *,
        ack_timeout_sec: float = 5.0,
    ) -> tuple[str, ...]:
        del ack_timeout_sec
        allowed = {"orders", "order", "order_updates"}
        accepted: list[str] = []
        with self._lock:
            for raw in topics:
                norm = clean_no_control_chars(raw, field_name="topic").lower()
                if not norm:
                    continue
                if norm not in allowed:
                    raise ContractError(
                        f"[ANGELONE] AngelOneOrderStream supports {sorted(allowed)}, got {raw!r}"
                    )
                self._topics.add(norm)
                accepted.append(norm)
        return tuple(accepted)

    def unsubscribe(self, topics: Sequence[str]) -> tuple[str, ...]:
        allowed = {"orders", "order", "order_updates"}
        removed: list[str] = []
        with self._lock:
            for raw in topics:
                norm = clean_no_control_chars(raw, field_name="topic").lower()
                if not norm:
                    continue
                if norm not in allowed:
                    raise ContractError(
                        f"[ANGELONE] AngelOneOrderStream supports {sorted(allowed)}, got {raw!r}"
                    )
                self._topics.discard(norm)
                removed.append(norm)
        return tuple(removed)

    def send_ping(self) -> str:
        if self._on_send is not None:
            self._on_send("ping")
        with self._lock:
            conn = self._ws_conn
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.send("ping")
        return "ping"

    def _resolve_order_symbol(
        self, ord_data: Mapping[str, Any]
    ) -> tuple[str | None, dict[str, str]]:
        with self._lock:
            rev_snap = dict(self._reverse_tsym)
        exch = str(ord_data.get("exchange") or "NSE").strip().upper()
        tok = str(ord_data.get("symboltoken") or "").strip()
        if exch and tok.isdigit() and int(tok) > 0:
            try:
                return self._codec.to_canonical_symbol(f"{exch}:{tok}"), rev_snap
            except ContractError:
                return None, rev_snap
        tsym = str(ord_data.get("tradingsymbol") or ord_data.get("script") or "").strip().upper()
        if exch and tsym:
            mapped = rev_snap.get(f"{exch}:{tsym}")
            if mapped:
                return mapped, rev_snap
            with contextlib.suppress(ContractError):
                return self._codec.to_canonical_symbol(f"{exch}:{tsym}"), rev_snap
        return None, rev_snap

    def handle_raw_frame(self, raw: str | bytes) -> StreamEventEnvelope | None:
        """Parse an official `wss://tns.angelone.in/smart-order-update` JSON frame."""
        _enforce_ws_frame_size(raw)
        if isinstance(raw, bytes):
            try:
                text = raw.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise MalformedPayloadError(
                    f"[ANGELONE] Invalid UTF-8 bytes in Order Status WS frame: {exc}"
                ) from exc
        else:
            text = str(raw)
        cleaned = text.strip()
        if not cleaned or cleaned.lower() == "pong":
            return None

        try:
            frame = json.loads(cleaned)
        except json.JSONDecodeError as exc:
            raise MalformedPayloadError(
                f"[ANGELONE] Malformed JSON in Order Status WS frame: {exc}"
            ) from exc
        if not isinstance(frame, Mapping):
            return None

        status_code = str(frame.get("status-code") or "200").strip()
        if status_code in {"401", "403", "429"}:
            with self._lock:
                self._recovery_required = True
            return None

        ord_code = str(frame.get("order-status") or "").strip().upper()
        ord_data = frame.get("orderData")
        if not isinstance(ord_data, Mapping):
            return None

        oid = str(ord_data.get("orderid") or ord_data.get("uniqueorderid") or "").strip()
        # Official doc: `AB00` with empty `orderid` is the initial connection ACK
        if ord_code == "AB00" and not oid:
            with self._lock:
                self._connected_ack = True
            return None
        if not oid:
            return None

        resolved_sym, rev_snap = self._resolve_order_symbol(ord_data)
        if resolved_sym is None:
            # Never fabricate NSE:3045 on unresolvable instruments; trigger authoritative cut
            with self._lock:
                self._recovery_required = True
            return None

        snap = project_angelone_order_snapshot(
            frame,
            route=self.route,
            account_id=self.account_id,
            codec=self._codec,
            symbol_fallback=resolved_sym,
            fallback_order_id=oid,
            symbol_by_trading_symbol=rev_snap,
        )
        dedup = (
            f"{self.route}:ordws:{snap.order_id}:{ord_code}:{snap.status.value}:"
            f"{snap.filled_quantity}:{snap.price}"
        )
        with self._lock:
            if dedup in self._seen_dedup_keys:
                self._seen_dedup_keys.move_to_end(dedup)
                return None
            self._seen_dedup_keys[dedup] = None
            while len(self._seen_dedup_keys) > self._max_seen_dedup_keys:
                self._seen_dedup_keys.popitem(last=False)

            if self._events.maxlen is not None and len(self._events) >= self._events.maxlen:
                oldest = self._events[0]
                if oldest.sequence > self._last_polled_seq:
                    self._recovery_required = True
            self._seq += 1
            env = StreamEventEnvelope(
                route=self.route,
                account_id=self.account_id,
                strategy_scope=snap.strategy_id,
                session_generation=self._session_generation,
                stream_epoch=self._epoch,
                sequence=self._seq,
                dedup_key=dedup,
                payload=snap,
                coalesceable=False,
                occurred_at_utc=snap.updated_at_utc,
            )
            self._events.append(env)
            return env

    def poll_events(self, *, after_sequence: int = 0, limit: int = 256) -> EventPage:
        if (
            isinstance(after_sequence, bool)
            or not isinstance(after_sequence, int)
            or after_sequence < 0
        ):
            raise ContractError(f"[ANGELONE] after_sequence must be >= 0, got {after_sequence!r}")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ContractError(f"[ANGELONE] limit must be >= 1, got {limit!r}")

        with self._lock:
            if self._events and after_sequence < (self._events[0].sequence - 1):
                self._recovery_required = True
            candidates = [ev for ev in self._events if ev.sequence > after_sequence]
            page = tuple(candidates[:limit])
            if page:
                self._last_polled_seq = max(self._last_polled_seq, page[-1].sequence)
            has_more = len(candidates) > limit
            next_seq = page[-1].sequence if page else after_sequence
            return EventPage(
                stream_epoch=self._epoch,
                events=page,
                next_after_sequence=next_seq,
                has_more=has_more,
                recovery_required=self._recovery_required,
            )

    def _network_loop(self) -> None:
        try:
            import websocket
        except ImportError:
            with self._lock:
                self._recovery_required = True
            return

        ssl_opts = _build_tls_ssl_options()
        backoff = 1.0
        while not self._stop_event.is_set():
            try:
                headers = build_websocket_headers(self._binding, bearer_prefix=True)
                header_list = [f"{k}: {v}" for k, v in headers.items()]
                ws = websocket.create_connection(
                    self.wss_url,
                    header=header_list,
                    timeout=10.0,
                    sslopt=ssl_opts,
                )
                with self._lock:
                    self._ws_conn = ws
                backoff = 1.0
                last_ping = time.monotonic()
                while not self._stop_event.is_set():
                    if time.monotonic() - last_ping >= 10.0:
                        self.send_ping()
                        last_ping = time.monotonic()
                    raw = ws.recv()
                    if raw:
                        self.handle_raw_frame(raw)
            except Exception:
                if not self._stop_event.is_set():
                    with self._lock:
                        self._recovery_required = True
                    time.sleep(min(backoff, 15.0))
                    backoff = min(backoff * 2.0, 15.0)
            finally:
                with self._lock:
                    conn = self._ws_conn
                    self._ws_conn = None
                if conn is not None:
                    with contextlib.suppress(Exception):
                        conn.close()
