"""Decimal normalization, WS/ScripMaster price scaling, IST timestamps, and `ordertag` rules.

Critical Angel One SmartAPI domain invariants enforced here:
1. Price unit separation (REST vs WebSocket 2.0 / `OpenAPIScripMaster.json`):
   - All REST JSON responses (`/market/v1/quote/`, `/order/v1/getLtpData`,
     `/historical/v1/getCandleData`, `placeOrder`, `getOrderBook`, `getTradeBook`, `getPosition`,
     `getHolding`, `getAllHolding`, `getRMS`) report prices in **INR Rupees**.
   - WebSocket Streaming 2.0 binary packets AND `OpenAPIScripMaster.json` (`tick_size` & `strike`)
     scale prices as integers:
     - Currency derivatives (`CDS` / `exchange_type == 13`): divided by `10,000,000` (`1e7`, 4 dp).
     - All other segments (`NSE`, `NFO`, `BSE`, `BFO`, `MCX`): in **paise**, divided by `100`.
2. Order tag constraint (`AB4008`):
   - Official error table: `AB4008: ordertag length should be less than 20 characters` (i.e. 1..19).
   - `derive_angelone_order_tag()` guarantees an alphanumeric tag of at most 19 characters.
3. Timestamps:
   - Official SmartAPI timestamps use Indian Standard Time (`Asia/Kolkata`, UTC+05:30), e.g.
     `"20-Oct-2020 13:10:59"`, `"21-Jun-2023 10:46:10"`, `"2023-09-06T11:15:00+05:30"`,
     or intraday `"13:27:53"` in `getTradeBook` (`filltime`).
"""

from __future__ import annotations

import hashlib
import math
import re
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from zoneinfo import ZoneInfo

from bt_api_base.contracts.errors import (
    ContractError,
    UnsupportedQuantityConversionError,
)
from bt_api_base.contracts.models import InstrumentSpec, OrderRequest
from bt_api_base.contracts.plugins import VenueNormalizationSpec

from bt_api_angelone.auth import clean_no_control_chars

_IST = ZoneInfo("Asia/Kolkata")
_PAISE_DIVISOR = Decimal("100")
_CDS_DIVISOR = Decimal("10000000")
_MAX_VALID_EPOCH_SECONDS = 253_402_300_799.0  # 9999-12-31T23:59:59Z
_MAX_DECIMAL_INPUT_LEN = 128
_MAX_DECIMAL_ADJUSTED_EXP = 38
_MAX_DECIMAL_RAW_EXP = 64
_SCI_EXP_RE = re.compile(r"[eE][+-]?(\d+)$")
_FILL_ID_TOKEN_RE = re.compile(r"\d+|\D+")
_TAG_ALNUM_RE = re.compile(r"^[A-Za-z0-9_-]{1,19}$")
_TIME_ONLY_RE = re.compile(r"^(\d{1,2}):(\d{2}):(\d{2})$")
_NUMERIC_EPOCH_RE = re.compile(r"^\d+(?:\.\d+)?$")

ANGELONE_MAX_ORDERTAG_LEN = 19
ALLOWED_ANGELONE_QUANTITY_UNITS: frozenset[str] = frozenset({"shares", "lots", "base"})

# Official `getCandleData` intervals & max days per request (`https://smartapi.angelbroking.com/docs`)
TIMEFRAME_TO_ANGELONE_INTERVAL: dict[str, tuple[str, int, int]] = {
    "1m": ("ONE_MINUTE", 60, 30),
    "1min": ("ONE_MINUTE", 60, 30),
    "one_minute": ("ONE_MINUTE", 60, 30),
    "3m": ("THREE_MINUTE", 180, 60),
    "3min": ("THREE_MINUTE", 180, 60),
    "three_minute": ("THREE_MINUTE", 180, 60),
    "5m": ("FIVE_MINUTE", 300, 100),
    "5min": ("FIVE_MINUTE", 300, 100),
    "five_minute": ("FIVE_MINUTE", 300, 100),
    "10m": ("TEN_MINUTE", 600, 100),
    "10min": ("TEN_MINUTE", 600, 100),
    "ten_minute": ("TEN_MINUTE", 600, 100),
    "15m": ("FIFTEEN_MINUTE", 900, 200),
    "15min": ("FIFTEEN_MINUTE", 900, 200),
    "fifteen_minute": ("FIFTEEN_MINUTE", 900, 200),
    "30m": ("THIRTY_MINUTE", 1800, 200),
    "30min": ("THIRTY_MINUTE", 1800, 200),
    "thirty_minute": ("THIRTY_MINUTE", 1800, 200),
    "1h": ("ONE_HOUR", 3600, 400),
    "60m": ("ONE_HOUR", 3600, 400),
    "one_hour": ("ONE_HOUR", 3600, 400),
    "1d": ("ONE_DAY", 86400, 2000),
    "d": ("ONE_DAY", 86400, 2000),
    "one_day": ("ONE_DAY", 86400, 2000),
}

_IST_DATETIME_FORMATS: tuple[str, ...] = (
    "%d-%b-%Y %H:%M:%S",
    "%d-%b-%y %H:%M:%S",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%d/%m/%Y %H:%M:%S",
    "%d-%m-%Y %H:%M:%S",
    "%d%b%Y",
    "%d-%b-%Y",
    "%Y-%m-%d",
)

__all__ = [
    "ALLOWED_ANGELONE_QUANTITY_UNITS",
    "ANGELONE_MAX_ORDERTAG_LEN",
    "TIMEFRAME_TO_ANGELONE_INTERVAL",
    "angelone_fill_id_sort_key",
    "build_angelone_normalization_spec",
    "derive_angelone_order_tag",
    "format_angelone_candle_ist",
    "is_fill_after_cursor",
    "parse_angelone_fills_cursor",
    "parse_angelone_timestamp_utc",
    "resolve_angelone_candle_interval",
    "resolve_order_quantity_shares",
    "scaled_raw_price_to_inr",
    "to_decimal",
    "try_parse_angelone_timestamp_utc",
    "validate_angelone_quantity_unit",
]


def build_angelone_normalization_spec() -> VenueNormalizationSpec:
    """Declarative normalization spec for `ANGELONE___STK`."""
    return VenueNormalizationSpec(
        venue="ANGELONE",
        market_type="STK",
        default_quantity_unit="shares",
        requires_explicit_close_offset=False,
        supports_client_order_id=True,
    )


def _enforce_safe_decimal_bounds(dec: Decimal, raw: Any) -> Decimal:
    if not dec.is_finite():
        raise ContractError(f"[ANGELONE] Non-finite numeric value {raw!r}")
    exp = dec.as_tuple().exponent
    if not isinstance(exp, int) or abs(exp) > _MAX_DECIMAL_RAW_EXP:
        raise ContractError(f"[ANGELONE] Decimal exponent out of safe bounds: {raw!r}")
    if dec != Decimal("0") and abs(dec.adjusted()) > _MAX_DECIMAL_ADJUSTED_EXP:
        raise ContractError(f"[ANGELONE] Decimal magnitude out of safe bounds: {raw!r}")
    return dec


def to_decimal(raw: Any, default: str | None = "0") -> Decimal:
    """Convert numeric/string input to exact bounded finite `Decimal` (tolerates `'- 2235.80'`)."""
    if raw is None or isinstance(raw, bool):
        if default is None:
            raise ContractError(f"[ANGELONE] Cannot convert {raw!r} to Decimal")
        return Decimal(default)
    if isinstance(raw, Decimal):
        return _enforce_safe_decimal_bounds(raw, raw)
    if isinstance(raw, int):
        if raw != 0 and len(str(abs(raw))) > (_MAX_DECIMAL_ADJUSTED_EXP + 1):
            raise ContractError(f"[ANGELONE] Integer magnitude out of safe bounds: {raw!r}")
        return _enforce_safe_decimal_bounds(Decimal(raw), raw)
    if isinstance(raw, float) and not math.isfinite(raw):
        raise ContractError(f"[ANGELONE] Non-finite numeric value {raw!r}")
    text = str(raw) if isinstance(raw, float) else str(raw).strip()
    # Official SmartAPI `getPosition` docs show `"netvalue": "- 2235.80"` with space after minus
    if text.startswith("- ") or text.startswith("+ "):
        text = text[0] + text[2:].strip()
    text = text.replace(",", "")
    if not text:
        if default is None:
            raise ContractError("[ANGELONE] Empty string cannot convert to Decimal")
        return Decimal(default)
    if len(text) > _MAX_DECIMAL_INPUT_LEN:
        raise ContractError(
            f"[ANGELONE] Numeric string exceeds {_MAX_DECIMAL_INPUT_LEN}-char safety bound"
        )
    sci_match = _SCI_EXP_RE.search(text)
    if sci_match is not None:
        exp_digits = sci_match.group(1)
        if len(exp_digits) > 4 or int(exp_digits) > _MAX_DECIMAL_RAW_EXP:
            raise ContractError(f"[ANGELONE] Decimal exponent out of safe bounds: {raw!r}")
    try:
        dec = Decimal(text)
    except InvalidOperation as exc:
        if default is None:
            raise ContractError(f"[ANGELONE] Invalid Decimal text {raw!r}") from exc
        return Decimal(default)
    return _enforce_safe_decimal_bounds(dec, raw)


def scaled_raw_price_to_inr(
    raw_value: Any,
    *,
    exchange: str | int = "NSE",
) -> Decimal | None:
    """Convert WS 2.0 binary integer price or `OpenAPIScripMaster.json` scaled value to INR.

    Official rule:
    - Currency segment (`exchange == 'CDS'` or `exchange_type == 13`): divide by `10,000,000`.
    - All other segments (`NSE`, `NFO`, `BSE`, `BFO`, `MCX`): divide by `100` (paise -> INR).
    """
    if raw_value is None or isinstance(raw_value, bool):
        return None
    text = str(raw_value).strip()
    if not text:
        return None
    dec = to_decimal(text, default=None)
    is_cds = (isinstance(exchange, int) and exchange == 13) or (
        isinstance(exchange, str) and exchange.strip().upper() in {"CDS", "CDE_FO", "13"}
    )
    divisor = _CDS_DIVISOR if is_cds else _PAISE_DIVISOR
    return dec / divisor


def _epoch_value_to_utc(raw_num: float) -> datetime | None:
    if not math.isfinite(raw_num) or raw_num <= 0.0:
        return None
    sec = raw_num / 1000.0 if raw_num > 10_000_000_000.0 else raw_num
    if sec <= 0.0 or sec > _MAX_VALID_EPOCH_SECONDS:
        return None
    try:
        return datetime.fromtimestamp(sec, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return None


def try_parse_angelone_timestamp_utc(
    raw_ts: Any,
    *,
    reference_ist_date: date | None = None,
) -> datetime | None:
    """Strictly parse SmartAPI IST timestamps, ISO-8601, `HH:MM:SS`, or epoch ms to UTC.

    Returns `None` instead of fabricating `datetime.now(UTC)` when `raw_ts` is empty, zero,
    out of range, or unparseable garbage.
    """
    if raw_ts is None or isinstance(raw_ts, bool):
        return None
    if isinstance(raw_ts, datetime):
        if raw_ts.tzinfo is None:
            return raw_ts.replace(tzinfo=_IST).astimezone(UTC)
        return raw_ts.astimezone(UTC)

    if isinstance(raw_ts, int | float):
        return _epoch_value_to_utc(float(raw_ts))

    text = str(raw_ts).strip()
    if not text or text == "0":
        return None

    if _NUMERIC_EPOCH_RE.match(text):
        try:
            num_val = float(text)
        except ValueError:
            return None
        return _epoch_value_to_utc(num_val)

    # Intraday `getTradeBook` `filltime`: `"13:27:53"`
    time_match = _TIME_ONLY_RE.match(text)
    if time_match:
        ref_day = reference_ist_date or datetime.now(_IST).date()
        hh, mm, ss = (
            int(time_match.group(1)),
            int(time_match.group(2)),
            int(time_match.group(3)),
        )
        if 0 <= hh <= 23 and 0 <= mm <= 59 and 0 <= ss <= 59:
            return datetime(
                ref_day.year, ref_day.month, ref_day.day, hh, mm, ss, tzinfo=_IST
            ).astimezone(UTC)
        return None

    try:
        iso_dt = datetime.fromisoformat(text)
        if iso_dt.tzinfo is None:
            return iso_dt.replace(tzinfo=_IST).astimezone(UTC)
        return iso_dt.astimezone(UTC)
    except ValueError:
        pass

    for fmt in _IST_DATETIME_FORMATS:
        try:
            naive = datetime.strptime(text, fmt)
            return naive.replace(tzinfo=_IST).astimezone(UTC)
        except ValueError:
            continue

    return None


def parse_angelone_timestamp_utc(
    raw_ts: Any,
    *,
    reference_ist_date: date | None = None,
) -> datetime:
    """Parse SmartAPI IST timestamps, ISO-8601 strings, intraday `HH:MM:SS`, or epoch ms to UTC."""
    parsed = try_parse_angelone_timestamp_utc(raw_ts, reference_ist_date=reference_ist_date)
    return parsed if parsed is not None else datetime.now(UTC)


def format_angelone_candle_ist(dt_utc: datetime) -> str:
    """Format a timezone-aware datetime as official `getCandleData` `'yyyy-MM-dd HH:mm'` in IST."""
    if dt_utc.tzinfo is None:
        dt_ist = dt_utc.replace(tzinfo=UTC).astimezone(_IST)
    else:
        dt_ist = dt_utc.astimezone(_IST)
    return dt_ist.strftime("%Y-%m-%d %H:%M")


def resolve_angelone_candle_interval(timeframe: str) -> tuple[str, int, int]:
    """Map timeframe (e.g. `'1m'`, `'5m'`, `'1h'`, `'1d'`) to `(interval, sec, max_days)`."""
    key = str(timeframe or "").strip().lower()
    entry = TIMEFRAME_TO_ANGELONE_INTERVAL.get(key)
    if entry is None:
        supported = sorted({"1m", "3m", "5m", "10m", "15m", "30m", "1h", "1d"})
        raise ContractError(
            f"[ANGELONE] Unsupported SmartAPI Historical API interval {timeframe!r}; "
            f"official getCandleData supports only {supported} (legacy '1W' does not exist)"
        )
    return entry


def validate_angelone_quantity_unit(route: str, request: OrderRequest) -> None:
    """Validate `OrderRequest.quantity_unit` on `ANGELONE___STK` (`shares`, `lots`, or `base`)."""
    if request.quantity_unit not in ALLOWED_ANGELONE_QUANTITY_UNITS:
        raise UnsupportedQuantityConversionError(
            f"[{route}] Unsupported quantity_unit={request.quantity_unit!r}; "
            f"expected one of {sorted(ALLOWED_ANGELONE_QUANTITY_UNITS)}"
        )


def resolve_order_quantity_shares(
    request: OrderRequest,
    spec: InstrumentSpec | None = None,
) -> int:
    """Resolve `OrderRequest` quantity into SmartAPI integer `quantity` (units/shares).

    Official SmartAPI `placeOrder` expects integer `quantity` representing total units/shares
    (an integer multiple of `lotsize`, e.g. `1` for equity cash `SBIN-EQ`, `50` for 1 lot of NIFTY).
    """
    lot_size = spec.lot_size if spec is not None and spec.lot_size > Decimal("0") else Decimal("1")
    qty = request.quantity
    if qty <= Decimal("0"):
        raise ContractError("[ANGELONE] Order quantity must be > 0")

    if request.quantity_unit == "lots":
        if qty != qty.to_integral_value():
            raise ContractError(f"[ANGELONE] Lot quantity must be a positive integer, got {qty}")
        shares_dec = qty * lot_size
    else:
        if qty != qty.to_integral_value():
            raise ContractError(f"[ANGELONE] Order quantity must be an integer, got {qty}")
        if (qty % lot_size) != Decimal("0"):
            raise ContractError(
                f"[ANGELONE] Order quantity {qty} is not a multiple of lot_size {lot_size}"
            )
        shares_dec = qty

    if spec is not None and spec.max_qty is not None and shares_dec > spec.max_qty:
        raise ContractError(
            f"[ANGELONE] Order quantity {shares_dec} exceeds max_qty {spec.max_qty}"
        )
    return int(shares_dec)


def derive_angelone_order_tag(
    client_order_id: str | None,
    *,
    explicit_tag: str | None = None,
) -> str:
    """Produce a valid SmartAPI `ordertag` (`< 20` chars per `AB4008`, max 19 chars)."""
    if explicit_tag is not None and str(explicit_tag).strip():
        cleaned = str(explicit_tag).strip()
        if len(cleaned) >= 20 or not _TAG_ALNUM_RE.match(cleaned):
            raise ContractError(
                "[ANGELONE] venue_extensions['ordertag'] must be 1..19 alphanumeric/'_'/'-' "
                f"characters (AB4008: length < 20), got {explicit_tag!r}"
            )
        return cleaned

    if not client_order_id or not client_order_id.strip():
        return ""
    raw = client_order_id.strip()
    if _TAG_ALNUM_RE.match(raw):
        return raw
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16].upper()
    return f"AO{digest}"


def angelone_fill_id_sort_key(fill_id: str) -> tuple[tuple[int, int, str], ...]:
    """Natural alphanumeric sort key so `'TRD-9' < 'TRD-10'` and `'9' < '10'`."""
    tokens = _FILL_ID_TOKEN_RE.findall(str(fill_id or "").strip())
    return tuple((0, int(tok), tok) if tok.isdigit() else (1, 0, tok) for tok in tokens)


def parse_angelone_fills_cursor(cursor: str | None) -> tuple[int, str]:
    """Parse `<epoch_ms>:<fill_id>` cursor for monotonic fill pagination."""
    if cursor is None:
        return (0, "")
    raw = clean_no_control_chars(cursor, field_name="cursor")
    if not raw:
        return (0, "")
    if ":" not in raw:
        raise ContractError(
            f"[ANGELONE] Invalid fills cursor {cursor!r}; expected '<epoch_ms>:<fill_id>'"
        )
    ms_part, fid_part = raw.split(":", 1)
    if not ms_part.isdigit() or not fid_part.strip():
        raise ContractError(
            f"[ANGELONE] Invalid fills cursor {cursor!r}; expected '<epoch_ms>:<fill_id>'"
        )
    return (int(ms_part), fid_part.strip())


def is_fill_after_cursor(
    *,
    exec_ms: int,
    fill_id: str,
    cursor_ms: int,
    cursor_fid: str,
) -> bool:
    if not cursor_fid and cursor_ms == 0:
        return True
    if exec_ms > cursor_ms:
        return True
    if exec_ms < cursor_ms:
        return False
    return angelone_fill_id_sort_key(fill_id) > angelone_fill_id_sort_key(cursor_fid)
