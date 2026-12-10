"""Instrument rules projection from official Angel One `OpenAPIScripMaster.json` & `searchScrip`.

Grounded in official SmartAPI Instruments documentation & forum topic #467:
- Public dump URL:
  `https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json`
- Sample entry:
  `{"token":"2885","symbol":"RELIANCE-EQ","name":"RELIANCE","expiry":"","strike":"-1.000000",`
  `"lotsize":"1","instrumenttype":"","exch_seg":"NSE","tick_size":"5.000000"}`
  `{"token":"108725","symbol":"UPL25MAR21570CE","name":"UPL","expiry":"25MAR2021",`
  `"strike":"57000.000000","lotsize":"1300","instrumenttype":"OPTSTK","exch_seg":"NFO",`
  `"tick_size":"5.000000"}`
- Critical scaling rule:
  In `OpenAPIScripMaster.json`, `tick_size` and `strike` are stored in **paise** (`÷ 100`) for
  `NSE`, `BSE`, `NFO`, `BFO`, `MCX` (`"5.000000"` -> `0.05` INR, `"57000.000000"` -> `570.00` INR),
  and scaled by `10,000,000` (`÷ 1e7`) for `CDS` currency derivatives!
- Index rows (`"instrumenttype": "AMXIDX"` or `lotsize <= 0`) are non-tradable index tokens and are
  skipped by default unless `include_indices=True`.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal

from bt_api_base.contracts.errors import MalformedPayloadError
from bt_api_base.contracts.models import InstrumentId, InstrumentSpec

from bt_api_angelone.normalization import scaled_raw_price_to_inr, to_decimal
from bt_api_angelone.symbol_codec import (
    DISCONTINUED_ANGELONE_EXCHANGES,
    VALID_ANGELONE_EXCHANGES,
    normalize_angelone_exchange,
)

__all__ = [
    "project_angelone_instrument_rules",
]

_ACCEPTED_RAW_EXCHANGES: frozenset[str] = VALID_ANGELONE_EXCHANGES | frozenset(
    {
        "NSE_CM",
        "NSECASH",
        "BSE_CM",
        "BSECASH",
        "NSE_FO",
        "NSEFO",
        "BSE_FO",
        "BSEFO",
        "MCX_FO",
        "CDE_FO",
        "NSECD",
    }
)


def _extract_scrip_rows(payload: Any) -> Sequence[Mapping[str, Any]]:
    if isinstance(payload, str | bytes | bytearray | memoryview):
        try:
            raw_text = bytes(payload).decode("utf-8") if not isinstance(payload, str) else payload
            parsed = json.loads(raw_text)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise MalformedPayloadError(
                f"[ANGELONE] Malformed ScripMaster JSON payload: {exc}"
            ) from exc
        return _extract_scrip_rows(parsed)
    if isinstance(payload, list | tuple):
        return [r for r in payload if isinstance(r, Mapping)]
    if isinstance(payload, Mapping):
        data = payload.get("data")
        if isinstance(data, list | tuple):
            return [r for r in data if isinstance(r, Mapping)]
        if "token" in payload or "symboltoken" in payload:
            return [payload]
    return ()


def _normalize_expiry(raw_expiry: Any) -> str | None:
    if raw_expiry is None:
        return None
    text = str(raw_expiry).strip().upper()
    if not text or text in {"0", "-1"}:
        return None
    for fmt in ("%d%b%Y", "%d%b%y", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return text


def _detect_option_right(trading_symbol: str, instrument_type: str) -> Literal["C", "P"] | None:
    inst = instrument_type.strip().upper()
    sym = trading_symbol.strip().upper()
    if inst.startswith("OPT") or inst in {"CE", "PE"}:
        if sym.endswith("CE") or inst == "CE":
            return "C"
        if sym.endswith("PE") or inst == "PE":
            return "P"
    return None


def project_angelone_instrument_rules(
    payload: Any,
    *,
    market_type: str = "STK",
    include_indices: bool = False,
) -> tuple[InstrumentSpec, ...]:
    """Project `OpenAPIScripMaster` or `searchScrip` rows into frozen `InstrumentSpec` tuples."""
    norm_mkt = str(market_type or "STK").strip().upper()
    rows = _extract_scrip_rows(payload)
    specs: list[InstrumentSpec] = []

    for row in rows:
        inst_type = str(row.get("instrumenttype") or "").strip().upper()
        if inst_type == "AMXIDX" and not include_indices:
            continue

        raw_exch = str(row.get("exch_seg") or row.get("exchange") or "").strip().upper()
        if (
            not raw_exch
            or raw_exch in DISCONTINUED_ANGELONE_EXCHANGES
            or raw_exch not in _ACCEPTED_RAW_EXCHANGES
        ):
            continue
        exch = normalize_angelone_exchange(raw_exch)

        raw_tok = row.get("token") if row.get("token") is not None else row.get("symboltoken")
        tok_dec = to_decimal(raw_tok, "0")
        if tok_dec <= Decimal("0") or tok_dec != tok_dec.to_integral_value():
            continue
        token_int = int(tok_dec)

        lot_raw = to_decimal(row.get("lotsize"), "1")
        if lot_raw <= Decimal("0"):
            if not include_indices:
                continue
            lot_dec = Decimal("1")
        elif lot_raw != lot_raw.to_integral_value():
            continue
        else:
            lot_dec = lot_raw

        default_tick = Decimal("0.0025") if exch == "CDS" else Decimal("0.05")
        if row.get("tick_size") not in (None, "", "0", 0, "-1", "-1.000000", "0.000000"):
            scaled_tick = scaled_raw_price_to_inr(row.get("tick_size"), exchange=exch)
            tick_dec = (
                scaled_tick
                if (scaled_tick is not None and scaled_tick > Decimal("0"))
                else default_tick
            )
        else:
            tick_dec = default_tick

        trading_sym = str(
            row.get("symbol") or row.get("tradingsymbol") or row.get("name") or token_int
        ).strip()

        opt_right = _detect_option_right(trading_sym, inst_type)
        strike_dec: Decimal | None = None
        raw_strike = row.get("strike")
        if opt_right is not None and raw_strike not in (None, "", "0", 0, "-1", "-1.000000"):
            st = scaled_raw_price_to_inr(raw_strike, exchange=exch)
            if st is not None and st > Decimal("0"):
                strike_dec = st

        canon = f"{exch}:{token_int}"
        iid = InstrumentId(
            venue="ANGELONE",
            market_type=norm_mkt,
            canonical_symbol=canon,
            native_symbol=str(token_int),
            base_ccy=trading_sym or None,
            quote_ccy="INR",
            settle_ccy="INR",
            exchange_code=exch,
            conid=token_int,
            expiry=_normalize_expiry(row.get("expiry")),
            option_right=opt_right,
            strike=strike_dec,
        )
        specs.append(
            InstrumentSpec(
                instrument_id=iid,
                native_quantity_unit="shares",
                tick_size=tick_dec,
                lot_size=lot_dec,
                min_qty=lot_dec,
                contract_multiplier=Decimal("1"),
            )
        )

    return tuple(specs)
