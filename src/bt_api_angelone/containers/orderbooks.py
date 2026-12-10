"""Frozen-safe Angel One SmartAPI OrderBook / Market Depth container.

Supports:
1. REST Live Market Data API `FULL` mode (`POST /rest/secure/angelbroking/market/v1/quote/`):
   `data.fetched[0].depth.buy` & `depth.sell` (`{"price": 568.2, "quantity": 511, "orders": 2}`).
2. WebSocket Streaming 2.0 Mode 3 (`SNAP_QUOTE` Best-5) & Mode 4 (`DEPTH` Best-20 for `NSE_CM`):
   `best_5_buy_data`/`best_5_sell_data` or `depth_20_buy_data`/`depth_20_sell_data` (scaled in paise
   `÷ 100` or `÷ 1e7` for `CDS`).
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.orderbooks.orderbook import OrderBookData

from bt_api_angelone.containers._helpers import decode_angelone_json, snapshot_payload
from bt_api_angelone.containers.tickers import extract_angelone_quote_row
from bt_api_angelone.normalization import scaled_raw_price_to_inr, to_decimal
from bt_api_angelone.symbol_codec import WS_TYPE_TO_EXCHANGE

__all__ = [
    "AngelOneOrderBookData",
    "parse_angelone_depth_side",
]


def parse_angelone_depth_side(
    levels: Any,
    *,
    descending: bool,
    price_is_ws_scaled: bool = False,
    exchange: str | int = "NSE",
) -> tuple[tuple[Decimal, Decimal, int], ...]:
    """Parse, aggregate same-price levels, and sort SmartAPI depth levels in INR `Decimal`."""
    if not isinstance(levels, list | tuple):
        return ()
    aggregated: dict[Decimal, tuple[Decimal, int]] = {}
    for item in levels:
        if not isinstance(item, Mapping):
            continue
        raw_px = item.get("price")
        raw_qty = item.get("quantity")
        if raw_px is None or raw_qty is None:
            continue
        px = (
            scaled_raw_price_to_inr(raw_px, exchange=exchange)
            if price_is_ws_scaled
            else to_decimal(raw_px, "0")
        )
        qty = to_decimal(raw_qty, "0")
        orders_raw = (
            item.get("orders")
            if item.get("orders") is not None
            else (
                item.get("num_of_orders")
                if item.get("num_of_orders") is not None
                else item.get("no of orders", 0)
            )
        )
        orders = int(to_decimal(orders_raw, "0"))
        if px is None or px <= Decimal("0") or qty <= Decimal("0"):
            continue
        prev_qty, prev_orders = aggregated.get(px, (Decimal("0"), 0))
        aggregated[px] = (prev_qty + qty, prev_orders + max(0, orders))

    sorted_prices = sorted(aggregated.keys(), reverse=descending)
    return tuple((px, aggregated[px][0], aggregated[px][1]) for px in sorted_prices)


class AngelOneOrderBookData(OrderBookData):
    """Frozen-safe Angel One SmartAPI 5-level / 20-level Market Depth container."""

    def __init__(
        self,
        order_book_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        price_is_ws_scaled: bool | None = None,
    ) -> None:
        isolated = snapshot_payload(order_book_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "ANGELONE"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._price_is_ws_scaled_override = price_is_ws_scaled
        self.sequence: int | None = None
        self.has_been_init_data = False

    def _resolve_levels(
        self,
    ) -> tuple[
        str,
        int | None,
        tuple[tuple[Decimal, Decimal, int], ...],
        tuple[tuple[Decimal, Decimal, int], ...],
    ]:
        row, auto_scaled = extract_angelone_quote_row(
            self.order_book_data, target_symbol=self.symbol_name
        )
        use_scaled = (
            self._price_is_ws_scaled_override
            if self._price_is_ws_scaled_override is not None
            else auto_scaled
        )
        sym_name = str(self.symbol_name or "")
        exch = str(row.get("exchange") or "").strip().upper()
        if not exch:
            exch_type = row.get("exchange_type")
            if isinstance(exch_type, int) and exch_type in WS_TYPE_TO_EXCHANGE:
                exch = WS_TYPE_TO_EXCHANGE[exch_type]
            elif ":" in sym_name:
                exch = sym_name.split(":", 1)[0].strip().upper()
            else:
                exch = "NSE"

        tok = row.get("symbolToken") or row.get("symboltoken") or row.get("token")
        sym_out = f"{exch}:{tok}" if exch and tok else sym_name
        seq_raw = row.get("sequence_number")
        seq = int(seq_raw) if isinstance(seq_raw, int) and seq_raw > 0 else None

        if isinstance(row.get("depth"), Mapping):
            buy_raw = row["depth"].get("buy")
            sell_raw = row["depth"].get("sell")
        elif "depth_20_buy_data" in row or "depth_20_sell_data" in row:
            buy_raw = row.get("depth_20_buy_data")
            sell_raw = row.get("depth_20_sell_data")
            use_scaled = (
                self._price_is_ws_scaled_override
                if self._price_is_ws_scaled_override is not None
                else True
            )
        elif "best_5_buy_data" in row or "best_5_sell_data" in row:
            buy_raw = row.get("best_5_buy_data")
            sell_raw = row.get("best_5_sell_data")
            use_scaled = (
                self._price_is_ws_scaled_override
                if self._price_is_ws_scaled_override is not None
                else True
            )
        else:
            buy_raw = row.get("buy")
            sell_raw = row.get("sell")

        bids = parse_angelone_depth_side(
            buy_raw, descending=True, price_is_ws_scaled=use_scaled, exchange=exch
        )
        asks = parse_angelone_depth_side(
            sell_raw, descending=False, price_is_ws_scaled=use_scaled, exchange=exch
        )
        return sym_out, seq, bids, asks

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.order_book_data = decode_angelone_json(
                self.order_book_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        sym_out, seq, bids, asks = self._resolve_levels()
        self.order_book_symbol_name = sym_out
        self.sequence = seq
        self.bid_price_list = [float(px) for px, _qty, _cnt in bids]
        self.bid_volume_list = [float(qty) for _px, qty, _cnt in bids]
        self.bid_trade_nums = [cnt for _px, _qty, cnt in bids]
        self.ask_price_list = [float(px) for px, _qty, _cnt in asks]
        self.ask_volume_list = [float(qty) for _px, qty, _cnt in asks]
        self.ask_trade_nums = [cnt for _px, _qty, cnt in asks]
        self.all_data = {
            "exchange_name": self.exchange_name,
            "symbol_name": self.symbol_name,
            "asset_type": self.asset_type,
            "order_book_symbol_name": self.order_book_symbol_name,
            "local_update_time": self.local_update_time,
            "server_time": self.server_time,
            "sequence": self.sequence,
            "bid_price_list": list(self.bid_price_list),
            "ask_price_list": list(self.ask_price_list),
            "bid_volume_list": list(self.bid_volume_list),
            "ask_volume_list": list(self.ask_volume_list),
            "bid_trade_nums": list(self.bid_trade_nums),
            "ask_trade_nums": list(self.ask_trade_nums),
        }
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        if not self.has_been_init_data:
            self.init_data()
        base = dict(self.all_data or {})
        return {
            key: list(val) if isinstance(val, list | tuple) else val for key, val in base.items()
        }

    def get_bid_price_list(self) -> list[float] | None:
        if not self.has_been_init_data:
            self.init_data()
        val = getattr(self, "bid_price_list", None)
        return [float(x) for x in val] if isinstance(val, list | tuple) else None

    def get_ask_price_list(self) -> list[float] | None:
        if not self.has_been_init_data:
            self.init_data()
        val = getattr(self, "ask_price_list", None)
        return [float(x) for x in val] if isinstance(val, list | tuple) else None

    def get_bid_volume_list(self) -> list[float] | None:
        if not self.has_been_init_data:
            self.init_data()
        val = getattr(self, "bid_volume_list", None)
        return [float(x) for x in val] if isinstance(val, list | tuple) else None

    def get_ask_volume_list(self) -> list[float] | None:
        if not self.has_been_init_data:
            self.init_data()
        val = getattr(self, "ask_volume_list", None)
        return [float(x) for x in val] if isinstance(val, list | tuple) else None

    def get_bid_trade_nums(self) -> list[int] | None:
        if not self.has_been_init_data:
            self.init_data()
        val = getattr(self, "bid_trade_nums", None)
        return [int(x) for x in val] if isinstance(val, list | tuple) else None

    def get_ask_trade_nums(self) -> list[int] | None:
        if not self.has_been_init_data:
            self.init_data()
        val = getattr(self, "ask_trade_nums", None)
        return [int(x) for x in val] if isinstance(val, list | tuple) else None

    def extract_decimal_levels(
        self,
    ) -> tuple[tuple[tuple[Decimal, Decimal], ...], tuple[tuple[Decimal, Decimal], ...]]:
        """Return exact `(bids, asks)` tuples in INR `Decimal` without float loss."""
        if not self.has_been_init_data:
            self.init_data()
        _sym, _seq, bids, asks = self._resolve_levels()
        return (
            tuple((px, qty) for px, qty, _ in bids),
            tuple((px, qty) for px, qty, _ in asks),
        )
