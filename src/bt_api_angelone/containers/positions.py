"""Frozen-safe Angel One SmartAPI Position & Demat Holding container.

Supports:
1. `GET /rest/secure/angelbroking/order/v1/getPosition` (`netqty`, `buyqty`, `sellqty`,
   `cfbuyqty`, `cfsellqty`, `totalbuyavgprice`, `totalsellavgprice`, `buyavgprice`,
   `sellavgprice`, `avgnetprice`, `netprice`, `ltp`, `unrealised`, `realised`).
2. `GET /rest/secure/angelbroking/portfolio/v1/getHolding` (`data: [...]`).
3. `GET /rest/secure/angelbroking/portfolio/v1/getAllHolding` (`data.holdings` & `totalholding`).
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.positions.position import PositionData

from bt_api_angelone.containers._helpers import (
    decode_angelone_json,
    opt_decimal_float,
    snapshot_payload,
)
from bt_api_angelone.normalization import to_decimal

__all__ = [
    "AngelOnePositionData",
    "extract_angelone_position_row",
]


def _first_positive_decimal(*candidates: Any) -> Decimal:
    for cand in candidates:
        if cand is None or isinstance(cand, bool):
            continue
        dec = to_decimal(cand, "0")
        if dec > Decimal("0"):
            return dec
    return Decimal("0")


def extract_angelone_position_row(
    raw: Any,
    *,
    target_token: str | None = None,
) -> Mapping[str, Any]:
    rows: list[Mapping[str, Any]] = []
    if isinstance(raw, list | tuple):
        rows = [r for r in raw if isinstance(r, Mapping)]
    elif isinstance(raw, Mapping):
        data_val = raw.get("data")
        if isinstance(data_val, list | tuple):
            rows = [r for r in data_val if isinstance(r, Mapping)]
        elif isinstance(data_val, Mapping):
            holdings = data_val.get("holdings")
            if isinstance(holdings, list | tuple):
                rows = [r for r in holdings if isinstance(r, Mapping)]
            else:
                return dict(data_val)
        else:
            return raw

    if not rows:
        return {}
    if target_token:
        clean_target = target_token.strip().upper()
        if ":" in clean_target:
            lhs, rhs = clean_target.split(":", 1)
            want_exch, want_tok = lhs.strip(), rhs.strip()
        else:
            want_exch, want_tok = "", clean_target
        for r in rows:
            r_tok = str(r.get("symboltoken") or r.get("symbolToken") or "").strip()
            r_exch = str(r.get("exchange") or "").strip().upper()
            if r_tok == want_tok and (not want_exch or not r_exch or r_exch == want_exch):
                return r
        return {}
    return rows[0]


class AngelOnePositionData(PositionData):
    """Frozen-safe Angel One SmartAPI net position & Demat equity holding container."""

    def __init__(
        self,
        position_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        target_token: str | None = None,
    ) -> None:
        isolated = snapshot_payload(position_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "ANGELONE"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._target_token = target_token
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.position_data = decode_angelone_json(
                self.position_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        eff_target = self._target_token or (
            self.symbol_name if self.symbol_name and ":" in self.symbol_name else None
        )
        row = extract_angelone_position_row(self.position_data, target_token=eff_target)
        exch = str(row.get("exchange") or "").strip().upper()
        tok = (
            row.get("symboltoken") if row.get("symboltoken") is not None else row.get("symbolToken")
        )
        self.position_symbol_name = (
            f"{exch}:{tok}" if exch and tok not in (None, "") else self.symbol_name
        )

        # Case 1: Demat Holding (`getHolding` / `getAllHolding` with `isin` / `realisedquantity`)
        if "isin" in row or "realisedquantity" in row:
            qty = to_decimal(row.get("quantity"), "0")
            self.position_volume = float(abs(qty))
            self.position_side = "LONG" if qty >= Decimal("0") else "SHORT"
            self.avg_price = opt_decimal_float(row.get("averageprice"))
            self.mark_price = opt_decimal_float(row.get("ltp"))
            self.position_unrealized_pnl = opt_decimal_float(row.get("profitandloss"))
            self.margin_type = str(row.get("product") or "DELIVERY").strip().upper()
            self.position_id = str(row.get("isin") or self.position_symbol_name)
            self.has_been_init_data = True
            return self

        # Case 2: Trading Position (`getPosition`)
        self.margin_type = str(row.get("producttype") or "").strip().upper() or None
        if row.get("netqty") is not None and str(row.get("netqty")).strip() != "":
            net_qty = to_decimal(row.get("netqty"), "0")
        else:
            buy_qty = to_decimal(row.get("buyqty"), "0") + to_decimal(row.get("cfbuyqty"), "0")
            sell_qty = to_decimal(row.get("sellqty"), "0") + to_decimal(row.get("cfsellqty"), "0")
            net_qty = buy_qty - sell_qty

        self.position_volume = float(abs(net_qty))
        if net_qty > Decimal("0"):
            self.position_side = "LONG"
            avg_dec = _first_positive_decimal(
                row.get("totalbuyavgprice"),
                row.get("buyavgprice"),
                row.get("avgnetprice"),
                row.get("netprice"),
            )
            self.avg_price = float(avg_dec)
        elif net_qty < Decimal("0"):
            self.position_side = "SHORT"
            avg_dec = _first_positive_decimal(
                row.get("totalsellavgprice"),
                row.get("sellavgprice"),
                row.get("avgnetprice"),
                row.get("netprice"),
            )
            self.avg_price = float(avg_dec)
        else:
            self.position_side = "NET"
            self.avg_price = 0.0

        self.mark_price = opt_decimal_float(row.get("ltp"))
        self.position_unrealized_pnl = opt_decimal_float(
            row.get("unrealised") if row.get("unrealised") is not None else row.get("pnl")
        )
        self.position_realized_pnl = opt_decimal_float(row.get("realised"))
        self.position_id = f"{self.position_symbol_name}:{self.margin_type or 'INTRADAY'}"
        self.has_been_init_data = True
        return self
