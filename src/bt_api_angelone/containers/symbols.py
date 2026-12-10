"""Frozen-safe Angel One SmartAPI Scrip Master & SearchScrip container."""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from bt_api_base.containers.symbols.symbol import SymbolData

from bt_api_angelone.containers._helpers import (
    decode_angelone_json,
    opt_decimal_float,
    opt_scaled_float,
    snapshot_payload,
)
from bt_api_angelone.symbol_codec import normalize_angelone_exchange

__all__ = [
    "AngelOneSymbolData",
]


def _extract_scrip_row(raw: Any, *, target_token: str | None = None) -> Mapping[str, Any]:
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
    if target_token is not None:
        clean_target = str(target_token).strip().upper()
        if ":" in clean_target:
            lhs, rhs = clean_target.split(":", 1)
            try:
                want_exch = normalize_angelone_exchange(lhs)
            except Exception:
                want_exch = lhs.strip()
            want_tok = rhs.strip()
        else:
            want_exch = ""
            want_tok = clean_target
        for r in rows:
            tok = str(r.get("token") or r.get("symboltoken") or "").strip()
            raw_ex = str(r.get("exch_seg") or r.get("exchange") or "").strip().upper()
            try:
                norm_ex = normalize_angelone_exchange(raw_ex) if raw_ex else ""
            except Exception:
                norm_ex = raw_ex
            if tok == want_tok and (not want_exch or not norm_ex or norm_ex == want_exch):
                return r
        return {}
    return rows[0]


class AngelOneSymbolData(SymbolData):
    """Frozen-safe Angel One SmartAPI instrument specification container."""

    def __init__(
        self,
        symbol_info: Any,
        has_been_json_encoded: bool = False,
        *,
        asset_type: str = "STK",
        target_token: str | None = None,
    ) -> None:
        isolated = snapshot_payload(symbol_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "ANGELONE"
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._target_token = target_token
        self.symbol_data: Any = isolated if has_been_json_encoded else None
        self.strike_price: float | None = None
        self.has_been_init_data = False

    def init_data(self) -> AngelOneSymbolData:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.symbol_data = decode_angelone_json(
                self.symbol_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row = _extract_scrip_row(self.symbol_data, target_token=self._target_token)
        raw_exch = str(row.get("exch_seg") or row.get("exchange") or "").strip().upper()
        try:
            exch = normalize_angelone_exchange(raw_exch) if raw_exch else ""
        except Exception:
            exch = raw_exch
        tok = row.get("token") if row.get("token") is not None else row.get("symboltoken")
        self.symbol_name = f"{exch}:{tok}" if exch and tok is not None else ""
        self.base_asset = (
            str(row.get("symbol") or row.get("tradingsymbol") or row.get("name") or "").strip()
            or None
        )
        self.quote_asset = "INR"
        self.fee_currency = "INR"

        default_tick = 0.0025 if exch == "CDS" else 0.05
        if row.get("tick_size") not in (None, "", "0", 0, "-1", "-1.000000", "0.000000"):
            scaled = opt_scaled_float(row.get("tick_size"), exchange=exch or "NSE")
            self.price_unit = scaled if (scaled is not None and scaled > 0) else default_tick
        else:
            self.price_unit = default_tick

        lot = opt_decimal_float(row.get("lotsize"))
        eff_lot = lot if (lot is not None and lot > 0) else 1.0
        self.qty_unit = eff_lot
        self.min_qty = eff_lot
        self.contract_multiplier = 1.0
        raw_strike = row.get("strike")
        if raw_strike not in (None, "", "0", 0, "-1", "-1.000000", "0.000000"):
            st = opt_scaled_float(raw_strike, exchange=exch or "NSE")
            self.strike_price = st if (st is not None and st > 0) else None
        else:
            self.strike_price = None
        self.order_types = ("LIMIT", "MARKET", "STOP_LIMIT", "STOP_MARKET")
        self.time_in_force = ("DAY", "IOC")
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        data = dict(super().get_all_data())
        data["price_tick"] = self.price_unit
        data["strike_price"] = self.strike_price
        return data
