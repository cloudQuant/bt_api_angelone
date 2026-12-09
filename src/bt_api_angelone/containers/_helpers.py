"""Shared pure helpers for frozen Angel One SmartAPI containers."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.errors import MalformedPayloadError

from bt_api_angelone.normalization import (
    parse_angelone_timestamp_utc,
    scaled_raw_price_to_inr,
    to_decimal,
)

__all__ = [
    "decode_angelone_json",
    "extract_rms_metrics",
    "opt_decimal_float",
    "opt_scaled_float",
    "parse_epoch_seconds",
    "snapshot_payload",
]


def snapshot_payload(value: Any) -> Any:
    """Create a detached plain copy of incoming JSON mappings/lists."""
    if isinstance(value, Mapping):
        return {str(k): snapshot_payload(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [snapshot_payload(v) for v in value]
    return value


def decode_angelone_json(raw: Any, *, container_name: str) -> Any:
    """Decode JSON string/bytes or snapshot an already-parsed mapping/sequence."""
    if isinstance(raw, str | bytes):
        text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
        try:
            parsed = json.loads(text)
        except Exception as exc:
            raise MalformedPayloadError(
                f"[ANGELONE] {container_name} received malformed JSON payload: {exc}"
            ) from exc
        return snapshot_payload(parsed)
    if isinstance(raw, Mapping | list | tuple):
        return snapshot_payload(raw)
    raise MalformedPayloadError(
        f"[ANGELONE] {container_name} expected JSON str or Mapping/list, got {type(raw).__name__}"
    )


def opt_decimal_float(raw: Any) -> float | None:
    """Convert numeric field to finite `float` via `Decimal`, or `None` if absent."""
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip()
    if not text:
        return None
    dec = to_decimal(text, default=None)
    val = float(dec)
    return val if math.isfinite(val) else None


def opt_scaled_float(raw: Any, *, exchange: str | int = "NSE") -> float | None:
    """Convert WS 2.0 / `OpenAPIScripMaster.json` scaled integer/decimal to INR `float`."""
    inr = scaled_raw_price_to_inr(raw, exchange=exchange)
    if inr is None:
        return None
    val = float(inr)
    return val if math.isfinite(val) else None


def parse_epoch_seconds(raw_ts: Any) -> float | None:
    """Parse SmartAPI IST timestamp or epoch ms into Unix epoch seconds, or `None` if empty."""
    if raw_ts is None or isinstance(raw_ts, bool):
        return None
    text = str(raw_ts).strip()
    if not text or text == "0":
        return None
    return parse_angelone_timestamp_utc(raw_ts).timestamp()


def extract_rms_metrics(raw: Any) -> dict[str, Decimal]:
    """Extract canonical INR margin/fund metrics from official `GET /user/v1/getRMS` payload.

    Official `getRMS` `data` keys (`https://smartapi.angelbroking.com/docs`):
    - `net`: Net trading balance / available limit
    - `availablecash`: Available cash balance
    - `availableintradaypayin`: Intraday pay-in funds
    - `availablelimitmargin`: Available limit margin
    - `collateral`: Collateral margin from pledged holdings
    - `m2munrealized`: Unrealized mark-to-market PnL
    - `m2mrealized`: Realized mark-to-market PnL
    - `utiliseddebits`: Total utilized debits (or sum of span/exposure/optionpremium/payout)
    - `utilisedspan`, `utilisedoptionpremium`, `utilisedholdingsales`,
      `utilisedexposure`, `utilisedturnover`, `utilisedpayout`
    """
    data: Mapping[str, Any]
    if isinstance(raw, Mapping) and isinstance(raw.get("data"), Mapping):
        data = raw["data"]
    elif isinstance(raw, Mapping):
        data = raw
    else:
        data = {}

    avail_cash = to_decimal(data.get("availablecash"), "0")
    intraday_payin = to_decimal(data.get("availableintradaypayin"), "0")
    avail_limit = to_decimal(data.get("availablelimitmargin"), "0")
    collateral = to_decimal(data.get("collateral"), "0")
    net_val = to_decimal(data.get("net"), "0")
    unrl_pnl = to_decimal(data.get("m2munrealized"), "0")
    real_pnl = to_decimal(data.get("m2mrealized"), "0")

    util_debits_raw = data.get("utiliseddebits")
    if util_debits_raw is not None and str(util_debits_raw).strip() not in {"", "0", "0.0"}:
        used_margin = max(Decimal("0"), to_decimal(util_debits_raw, "0"))
    else:
        used_margin = max(
            Decimal("0"),
            to_decimal(data.get("utilisedspan"), "0")
            + to_decimal(data.get("utilisedoptionpremium"), "0")
            + to_decimal(data.get("utilisedexposure"), "0")
            + to_decimal(data.get("utilisedpayout"), "0"),
        )

    if "net" in data and net_val > Decimal("0"):
        available_margin = net_val
    elif avail_limit > Decimal("0"):
        available_margin = avail_limit
    else:
        available_margin = max(Decimal("0"), avail_cash + intraday_payin + collateral - used_margin)

    gross_funds = avail_cash + intraday_payin + collateral
    total_margin = max(gross_funds, available_margin + used_margin)

    return {
        "total_margin": total_margin,
        "available_margin": available_margin,
        "used_margin": used_margin,
        "available_cash": avail_cash,
        "intraday_payin": intraday_payin,
        "collateral": collateral,
        "unrealized_pnl": unrl_pnl,
        "realized_pnl": real_pnl,
    }
