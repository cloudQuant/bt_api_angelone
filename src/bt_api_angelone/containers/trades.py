"""Frozen-safe Angel One SmartAPI Trade container (`GET /order/v1/getTradeBook`)."""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from bt_api_base.containers.trades.trade import TradeData

from bt_api_angelone.containers._helpers import (
    decode_angelone_json,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
)

__all__ = [
    "AngelOneTradeData",
    "extract_angelone_trade_row",
]


def extract_angelone_trade_row(
    raw: Any,
    *,
    target_fill_id: str | None = None,
) -> Mapping[str, Any]:
    if isinstance(raw, list | tuple):
        rows = [r for r in raw if isinstance(r, Mapping)]
    elif isinstance(raw, Mapping):
        data_val = raw.get("data")
        if isinstance(data_val, list | tuple):
            rows = [r for r in data_val if isinstance(r, Mapping)]
        elif isinstance(data_val, Mapping):
            return dict(data_val)
        else:
            return raw
    else:
        return {}

    if not rows:
        return {}
    if target_fill_id:
        want = target_fill_id.strip()
        for row in rows:
            if str(row.get("fillid") or "").strip() == want:
                return row
        return {}
    return rows[0]


class AngelOneTradeData(TradeData):
    """Frozen-safe Angel One SmartAPI execution fill/trade container."""

    def __init__(
        self,
        trade_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        target_fill_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(trade_info)
        super().__init__(
            isolated,
            has_been_json_encoded=has_been_json_encoded,
            symbol_name=symbol_name,
            asset_type=asset_type,
        )
        self.exchange_name = "ANGELONE"
        self.local_update_time = time.time()
        self._target_fill_id = target_fill_id
        self.has_been_init_data = False

    def init_data(self) -> AngelOneTradeData:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.trade_data = decode_angelone_json(
                self.trade_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row = extract_angelone_trade_row(self.trade_data, target_fill_id=self._target_fill_id)
        exch = str(row.get("exchange") or "").strip().upper()
        token = row.get("symboltoken")
        self.trade_symbol_name = (
            f"{exch}:{token}"
            if exch and token not in (None, "", "null")
            else str(row.get("tradingsymbol") or self.symbol_name or "")
        )
        self.trade_id = str(row.get("fillid") or "").strip() or None
        self.order_id = str(row.get("orderid") or "").strip() or None
        self.trade_side = str(row.get("transactiontype") or "").strip().upper() or None
        self.trade_type = str(row.get("producttype") or "").strip().upper() or None
        self.trade_price = opt_decimal_float(row.get("fillprice"))
        self.trade_volume = opt_decimal_float(row.get("fillsize"))
        self.trade_time = parse_epoch_seconds(
            row.get("filltime") or row.get("exchtime") or row.get("updatetime")
        )
        self.server_time = self.trade_time
        self.trade_fee = 0.0
        self.trade_fee_symbol = "INR"
        self.has_been_init_data = True
        return self
