"""Frozen-safe Angel One SmartAPI Ticker container.

Supports all three official Angel One quote sources:
1. REST Live Market Data API (`POST /rest/secure/angelbroking/market/v1/quote/`, modes `FULL`,
   `OHLC`, `LTP`, where `data.fetched[0]` prices are in INR and `depth.buy[0]`/`depth.sell[0]`
   supply best bid/ask!).
2. REST Legacy LTP Data (`POST /rest/secure/angelbroking/order/v1/getLtpData`, in INR Rupees).
3. WebSocket Streaming 2.0 decoded binary tick dicts (`subscription_mode` 1/2/3, where prices are
   scaled integers in paise `÷ 100` or `÷ 1e7` for `CDS` `exchange_type == 13`).
"""

from __future__ import annotations

import json
import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.tickers.ticker import TickerData

from bt_api_angelone.containers._helpers import (
    decode_angelone_json,
    opt_decimal_float,
    opt_scaled_float,
    parse_epoch_seconds,
    snapshot_payload,
)
from bt_api_angelone.normalization import scaled_raw_price_to_inr, to_decimal
from bt_api_angelone.symbol_codec import WS_TYPE_TO_EXCHANGE

__all__ = [
    "AngelOneTickerData",
    "extract_angelone_quote_row",
]


def extract_angelone_quote_row(
    raw: Any,
    *,
    target_symbol: str | None = None,
) -> tuple[Mapping[str, Any], bool]:
    """Extract `(quote_row, is_ws_scaled)` from REST `/market/v1/quote/`, `getLtpData`, or WS."""
    want_exch: str | None = None
    want_tok: str | None = None
    if target_symbol:
        clean_sym = target_symbol.strip().upper()
        if ":" in clean_sym:
            lhs, rhs = clean_sym.split(":", 1)
            want_exch, want_tok = lhs.strip(), rhs.strip()
        elif clean_sym.isdigit():
            want_tok = clean_sym

    def _matches_row(row: Mapping[str, Any]) -> bool:
        if not want_tok:
            return True
        r_exch = str(row.get("exchange") or "").strip().upper()
        if not r_exch and isinstance(row.get("exchange_type"), int):
            r_exch = WS_TYPE_TO_EXCHANGE.get(int(row["exchange_type"]), "")
        r_tok = str(
            row.get("symbolToken") or row.get("symboltoken") or row.get("token") or ""
        ).strip()
        if not r_tok:
            return True
        return r_tok == want_tok and (not want_exch or not r_exch or r_exch == want_exch)

    if isinstance(raw, Mapping):
        if "subscription_mode" in raw or "last_traded_price" in raw:
            return (raw, True) if _matches_row(raw) else ({}, True)
        data = raw.get("data")
        if isinstance(data, Mapping):
            fetched = data.get("fetched")
            if isinstance(fetched, list | tuple):
                rows = [r for r in fetched if isinstance(r, Mapping)]
                if want_tok:
                    for r in rows:
                        r_exch = str(r.get("exchange") or "").strip().upper()
                        r_tok = str(
                            r.get("symbolToken") or r.get("symboltoken") or r.get("token") or ""
                        ).strip()
                        if r_tok == want_tok and (not want_exch or r_exch == want_exch):
                            return r, False
                    return {}, False
                return (rows[0], False) if rows else ({}, False)
            return (data, False) if _matches_row(data) else ({}, False)
        if isinstance(data, list | tuple):
            rows = [r for r in data if isinstance(r, Mapping)]
            if want_tok:
                for r in rows:
                    r_exch = str(r.get("exchange") or "").strip().upper()
                    r_tok = str(
                        r.get("symbolToken") or r.get("symboltoken") or r.get("token") or ""
                    ).strip()
                    if r_tok == want_tok and (not want_exch or r_exch == want_exch):
                        return r, False
                return {}, False
            return (rows[0], False) if rows else ({}, False)
        return (raw, False) if _matches_row(raw) else ({}, False)
    if isinstance(raw, list | tuple):
        rows = [r for r in raw if isinstance(r, Mapping)]
        if not rows:
            return {}, False
        is_ws = "subscription_mode" in rows[0] or "last_traded_price" in rows[0]
        if want_tok:
            for r in rows:
                if _matches_row(r):
                    return r, is_ws
            return {}, is_ws
        return rows[0], is_ws
    return {}, False


class AngelOneTickerData(TickerData):
    """Frozen-safe Angel One SmartAPI REST & WebSocket 2.0 Ticker container."""

    def __init__(
        self,
        ticker_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        price_is_ws_scaled: bool | None = None,
    ) -> None:
        isolated = snapshot_payload(ticker_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name: str = "ANGELONE"
        self.local_update_time: float = time.time()
        self.symbol_name: str = symbol_name
        self.asset_type: str = asset_type
        self._price_is_ws_scaled_override = price_is_ws_scaled
        self.ticker_data: Any = isolated if has_been_json_encoded else None
        self.ticker_symbol_name: str | None = None
        self.server_time: float | None = None
        self.bid_price: float | None = None
        self.ask_price: float | None = None
        self.bid_volume: float | None = None
        self.ask_volume: float | None = None
        self.last_price: float | None = None
        self.last_volume: float | None = None
        self.open_24h: float | None = None
        self.high_24h: float | None = None
        self.low_24h: float | None = None
        self.prev_close: float | None = None
        self.vol_24h: float | None = None
        self.all_data: dict[str, Any] | None = None
        self.has_been_init_data = False

    def _resolve_exchange(self, row: Mapping[str, Any]) -> str:
        raw_exch = row.get("exchange")
        if raw_exch:
            return str(raw_exch).strip().upper()
        exch_type = row.get("exchange_type")
        if isinstance(exch_type, int) and exch_type in WS_TYPE_TO_EXCHANGE:
            return WS_TYPE_TO_EXCHANGE[exch_type]
        if ":" in self.symbol_name:
            return self.symbol_name.split(":", 1)[0].strip().upper()
        return "NSE"

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.ticker_data = decode_angelone_json(
                self.ticker_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row, auto_scaled = extract_angelone_quote_row(
            self.ticker_data, target_symbol=self.symbol_name
        )
        use_scaled = (
            self._price_is_ws_scaled_override
            if self._price_is_ws_scaled_override is not None
            else auto_scaled
        )
        exch = self._resolve_exchange(row)
        tok = row.get("symbolToken") or row.get("symboltoken") or row.get("token")
        self.ticker_symbol_name = f"{exch}:{tok}" if exch and tok else self.symbol_name

        def _px(val: Any) -> float | None:
            return opt_scaled_float(val, exchange=exch) if use_scaled else opt_decimal_float(val)

        self.server_time = parse_epoch_seconds(
            row.get("exchange_timestamp") or row.get("exchFeedTime") or row.get("exchTradeTime")
        )
        self.last_price = _px(
            row.get("ltp") if row.get("ltp") is not None else row.get("last_traded_price")
        )
        self.open_24h = _px(
            row.get("open") if row.get("open") is not None else row.get("open_price_of_the_day")
        )
        self.high_24h = _px(
            row.get("high") if row.get("high") is not None else row.get("high_price_of_the_day")
        )
        self.low_24h = _px(
            row.get("low") if row.get("low") is not None else row.get("low_price_of_the_day")
        )
        self.prev_close = _px(
            row.get("close") if row.get("close") is not None else row.get("closed_price")
        )
        self.vol_24h = opt_decimal_float(
            row.get("tradeVolume")
            if row.get("tradeVolume") is not None
            else row.get("volume_trade_for_the_day")
        )
        self.last_volume = opt_decimal_float(
            row.get("lastTradeQty")
            if row.get("lastTradeQty") is not None
            else row.get("last_traded_quantity")
        )

        # Extract top-of-book BBO from REST `depth.buy`/`depth.sell` or WS 2.0 `best_5_*`
        if isinstance(row.get("depth"), Mapping):
            depth_map = row["depth"]
            buys = [
                b
                for b in (depth_map.get("buy") or [])
                if isinstance(b, Mapping)
                and to_decimal(b.get("price"), "0") > Decimal("0")
                and to_decimal(b.get("quantity"), "0") > Decimal("0")
            ]
            sells = [
                s
                for s in (depth_map.get("sell") or [])
                if isinstance(s, Mapping)
                and to_decimal(s.get("price"), "0") > Decimal("0")
                and to_decimal(s.get("quantity"), "0") > Decimal("0")
            ]
            if buys:
                best_b = max(buys, key=lambda b: to_decimal(b.get("price"), "0"))
                self.bid_price = _px(best_b.get("price"))
                self.bid_volume = opt_decimal_float(best_b.get("quantity"))
            if sells:
                best_s = min(sells, key=lambda s: to_decimal(s.get("price"), "0"))
                self.ask_price = _px(best_s.get("price"))
                self.ask_volume = opt_decimal_float(best_s.get("quantity"))
        elif isinstance(row.get("best_5_buy_data"), list | tuple) or isinstance(
            row.get("best_5_sell_data"), list | tuple
        ):
            ws_buys = [
                b
                for b in (row.get("best_5_buy_data") or [])
                if isinstance(b, Mapping)
                and to_decimal(b.get("price"), "0") > Decimal("0")
                and to_decimal(b.get("quantity"), "0") > Decimal("0")
            ]
            ws_sells = [
                s
                for s in (row.get("best_5_sell_data") or [])
                if isinstance(s, Mapping)
                and to_decimal(s.get("price"), "0") > Decimal("0")
                and to_decimal(s.get("quantity"), "0") > Decimal("0")
            ]
            if ws_buys:
                best_b = max(ws_buys, key=lambda b: to_decimal(b.get("price"), "0"))
                self.bid_price = _px(best_b.get("price"))
                self.bid_volume = opt_decimal_float(best_b.get("quantity"))
            if ws_sells:
                best_s = min(ws_sells, key=lambda s: to_decimal(s.get("price"), "0"))
                self.ask_price = _px(best_s.get("price"))
                self.ask_volume = opt_decimal_float(best_s.get("quantity"))

        self.all_data = {
            "exchange_name": self.exchange_name,
            "symbol_name": self.symbol_name,
            "ticker_symbol_name": self.ticker_symbol_name,
            "asset_type": self.asset_type,
            "server_time": self.server_time,
            "local_update_time": self.local_update_time,
            "last_price": self.last_price,
            "bid_price": self.bid_price,
            "ask_price": self.ask_price,
            "bid_volume": self.bid_volume,
            "ask_volume": self.ask_volume,
            "open_24h": self.open_24h,
            "high_24h": self.high_24h,
            "low_24h": self.low_24h,
            "prev_close": self.prev_close,
            "vol_24h": self.vol_24h,
            "last_volume": self.last_volume,
            "price_unit_source": "ws_scaled" if use_scaled else "inr",
        }
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        if not self.has_been_init_data:
            self.init_data()
        return dict(self.all_data or {})

    def get_exchange_name(self) -> str:
        return str(self.exchange_name)

    def get_local_update_time(self) -> float:
        return float(self.local_update_time)

    def get_symbol_name(self) -> str:
        return str(self.symbol_name)

    def get_ticker_symbol_name(self) -> str | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ticker_symbol_name

    def get_asset_type(self) -> str:
        return str(self.asset_type)

    def get_server_time(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.server_time

    def get_bid_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.bid_price

    def get_ask_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ask_price

    def get_bid_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.bid_volume

    def get_ask_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ask_volume

    def get_last_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.last_price

    def get_last_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.last_volume

    def get_open_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.open_24h

    def get_high_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.high_24h

    def get_low_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.low_24h

    def get_vol_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.vol_24h

    def extract_decimals_inr(self) -> dict[str, Decimal | None]:
        """Extract exact `Decimal` INR prices & BBO directly from payload without float drift."""
        if not self.has_been_init_data:
            self.init_data()
        row, auto_scaled = extract_angelone_quote_row(
            self.ticker_data, target_symbol=self.symbol_name
        )
        use_scaled = (
            self._price_is_ws_scaled_override
            if self._price_is_ws_scaled_override is not None
            else auto_scaled
        )
        exch = self._resolve_exchange(row)

        def _conv(raw_val: Any) -> Decimal | None:
            if raw_val is None or str(raw_val).strip() == "":
                return None
            dec = (
                scaled_raw_price_to_inr(raw_val, exchange=exch)
                if use_scaled
                else to_decimal(raw_val, default=None)
            )
            return dec if (dec is not None and dec > Decimal("0")) else None

        bid_px: Decimal | None = None
        ask_px: Decimal | None = None
        bid_sz: Decimal | None = None
        ask_sz: Decimal | None = None

        depth_src = row.get("depth") if isinstance(row.get("depth"), Mapping) else None
        raw_buys = (
            depth_src.get("buy") if depth_src is not None else row.get("best_5_buy_data")
        ) or []
        raw_sells = (
            depth_src.get("sell") if depth_src is not None else row.get("best_5_sell_data")
        ) or []

        valid_buys = [
            (px, to_decimal(b.get("quantity"), "0"))
            for b in raw_buys
            if isinstance(b, Mapping)
            and (px := _conv(b.get("price"))) is not None
            and to_decimal(b.get("quantity"), "0") > Decimal("0")
        ]
        valid_sells = [
            (px, to_decimal(s.get("quantity"), "0"))
            for s in raw_sells
            if isinstance(s, Mapping)
            and (px := _conv(s.get("price"))) is not None
            and to_decimal(s.get("quantity"), "0") > Decimal("0")
        ]
        if valid_buys:
            valid_buys.sort(key=lambda it: it[0], reverse=True)
            bid_px, bid_sz = valid_buys[0]
        if valid_sells:
            valid_sells.sort(key=lambda it: it[0])
            ask_px, ask_sz = valid_sells[0]

        return {
            "last_price": _conv(
                row.get("ltp") if row.get("ltp") is not None else row.get("last_traded_price")
            ),
            "bid_price": bid_px,
            "ask_price": ask_px,
            "bid_size": bid_sz,
            "ask_size": ask_sz,
            "open": _conv(
                row.get("open") if row.get("open") is not None else row.get("open_price_of_the_day")
            ),
            "high": _conv(
                row.get("high") if row.get("high") is not None else row.get("high_price_of_the_day")
            ),
            "low": _conv(
                row.get("low") if row.get("low") is not None else row.get("low_price_of_the_day")
            ),
            "close": _conv(
                row.get("close") if row.get("close") is not None else row.get("closed_price")
            ),
        }

    def __str__(self) -> str:
        return json.dumps(self.get_all_data())

    def __repr__(self) -> str:
        return self.__str__()
