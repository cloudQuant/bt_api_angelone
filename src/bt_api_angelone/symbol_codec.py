"""Lossless `(venue='ANGELONE', market_type='STK')` `SymbolCodecPort` for SmartAPI.

Canonical symbol representation: `<EXCHANGE>:<TOKEN>` (e.g. `NSE:3045` for `SBIN-EQ`,
`NSE:2885` for `RELIANCE-EQ`, `NSE:1594` for `INFY-EQ`, `NSE:11536` for `TCS-EQ`,
`NFO:58662`, `BSE:500112`, `MCX:234230`, `CDS:1234`), matching official Angel One SmartAPI
`(exchange, symboltoken)` addressing across REST Market Data, Historical API, Order APIs, and
WebSocket Streaming 2.0.

Note on `NCDEX` (`ncx_fo`):
Per Angel One's official SEBI compliance update (`topic/5254`, effective 1st August 2025),
`"Support for exchange segment of NCDEX will be stopped in SmartAPI."` Attempting to resolve or
trade `NCDEX` raises a fail-closed `ContractError` with official regulatory context.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from decimal import Decimal

from bt_api_base.contracts.errors import AmbiguousInstrumentError, ContractError
from bt_api_base.contracts.models import InstrumentId, InstrumentSpec
from bt_api_base.contracts.ports import SymbolCodecPort

from bt_api_angelone.auth import validate_no_control_chars

VALID_ANGELONE_EXCHANGES: frozenset[str] = frozenset(
    {
        "NSE",
        "BSE",
        "NFO",
        "BFO",
        "MCX",
        "CDS",
    }
)

DISCONTINUED_ANGELONE_EXCHANGES: frozenset[str] = frozenset(
    {
        "NCDEX",
        "NCX",
        "NCX_FO",
    }
)

_EXCHANGE_ALIASES: dict[str, str] = {
    "NSE_CM": "NSE",
    "NSECASH": "NSE",
    "BSE_CM": "BSE",
    "BSECASH": "BSE",
    "NSE_FO": "NFO",
    "NSEFO": "NFO",
    "BSE_FO": "BFO",
    "BSEFO": "BFO",
    "MCX_FO": "MCX",
    "CDE_FO": "CDS",
    "NSECD": "CDS",
}

_EQUITY_SERIES_SUFFIXES: tuple[str, ...] = (
    "-EQ",
    "-BE",
    "-BZ",
    "-BL",
    "-SM",
    "-ST",
)

# Official WebSocket Streaming 2.0 `exchangeType` integer codes
EXCHANGE_TO_WS_TYPE: dict[str, int] = {
    "NSE": 1,
    "NFO": 2,
    "BSE": 3,
    "BFO": 4,
    "MCX": 5,
    "CDS": 13,
}
WS_TYPE_TO_EXCHANGE: dict[int, str] = {v: k for k, v in EXCHANGE_TO_WS_TYPE.items()}

_CANONICAL_RE = re.compile(r"^([A-Z0-9_]+):([0-9]+)$")

__all__ = [
    "DISCONTINUED_ANGELONE_EXCHANGES",
    "EXCHANGE_TO_WS_TYPE",
    "VALID_ANGELONE_EXCHANGES",
    "WS_TYPE_TO_EXCHANGE",
    "AngelOneSymbolCodec",
    "build_default_angelone_specs",
    "build_default_trading_symbols",
    "normalize_angelone_exchange",
    "parse_angelone_symbol",
]


def _strip_equity_series_suffix(symbol_upper: str) -> str:
    for suffix in _EQUITY_SERIES_SUFFIXES:
        if symbol_upper.endswith(suffix) and len(symbol_upper) > len(suffix):
            return symbol_upper[: -len(suffix)]
    return symbol_upper


def normalize_angelone_exchange(raw_exchange: str) -> str:
    """Normalize SmartAPI exchange segment (e.g. `'nse_cm'` -> `'NSE'`, `'nse_fo'` -> `'NFO'`)."""
    validate_no_control_chars(str(raw_exchange or ""), field_name="exchange")
    cleaned = str(raw_exchange or "").strip().upper()
    if cleaned in DISCONTINUED_ANGELONE_EXCHANGES:
        raise ContractError(
            f"[ANGELONE] Exchange segment {raw_exchange!r} (NCDEX) was discontinued on "
            "Angel One SmartAPI effective 1st August 2025 per SEBI compliance notice (topic/5254)"
        )
    cleaned = _EXCHANGE_ALIASES.get(cleaned, cleaned)
    if cleaned not in VALID_ANGELONE_EXCHANGES:
        raise ContractError(
            f"[ANGELONE] Unsupported SmartAPI exchange {raw_exchange!r}; "
            f"expected one of {sorted(VALID_ANGELONE_EXCHANGES)}"
        )
    return cleaned


def parse_angelone_symbol(symbol: str) -> tuple[str, str]:
    """Parse canonical `<EXCHANGE>:<TOKEN>` into `(normalized_exchange, symboltoken_str)`."""
    raw = str(symbol or "")
    validate_no_control_chars(raw, field_name="symbol")
    stripped = raw.strip().upper()
    if ":" in stripped:
        lhs, _ = stripped.split(":", 1)
        if lhs.strip() in DISCONTINUED_ANGELONE_EXCHANGES:
            normalize_angelone_exchange(lhs.strip())
    match = _CANONICAL_RE.match(stripped)
    if not match:
        raise AmbiguousInstrumentError("ANGELONE", raw, candidates=0)
    exch_raw, token_raw = match.group(1), match.group(2)
    try:
        exch = normalize_angelone_exchange(exch_raw)
    except ContractError as exc:
        if exch_raw in DISCONTINUED_ANGELONE_EXCHANGES:
            raise
        raise AmbiguousInstrumentError("ANGELONE", raw, candidates=0) from exc
    token_int = int(token_raw)
    if token_int <= 0:
        raise AmbiguousInstrumentError("ANGELONE", raw, candidates=0)
    return exch, str(token_int)


class AngelOneSymbolCodec(SymbolCodecPort):
    """Lossless two-key `(venue='ANGELONE', market_type='STK')` symbol codec."""

    def __init__(self, market_type: str = "STK") -> None:
        norm_mkt = str(market_type or "").strip().upper()
        if norm_mkt != "STK":
            raise ContractError(
                f"[ANGELONE] AngelOneSymbolCodec supports market_type='STK', got {market_type!r}"
            )
        self.venue = "ANGELONE"
        self.market_type = norm_mkt

    def to_canonical_symbol(self, native_symbol: str) -> str:
        exch, token = parse_angelone_symbol(native_symbol)
        return f"{exch}:{token}"

    def to_native_symbol(self, canonical_symbol: str) -> str:
        exch, token = parse_angelone_symbol(canonical_symbol)
        return f"{exch}:{token}"

    def to_instrument_id(
        self,
        symbol: str,
        *,
        catalog: Sequence[InstrumentSpec] | None = None,
    ) -> InstrumentId:
        raw_input = "" if symbol is None else str(symbol)
        validate_no_control_chars(raw_input, field_name="symbol")
        raw = raw_input.strip()
        if not raw:
            raise AmbiguousInstrumentError(self.venue, str(symbol), candidates=0)

        # Fast path: `<EXCHANGE>:<NUMERIC_TOKEN>` (with leading-zero normalization)
        try:
            exch, token = parse_angelone_symbol(raw)
            canon = f"{exch}:{token}"
            if catalog:
                for spec in catalog:
                    if (
                        spec.instrument_id.venue == self.venue
                        and spec.instrument_id.market_type == self.market_type
                        and spec.instrument_id.canonical_symbol == canon
                    ):
                        return spec.instrument_id
            default_tsym = build_default_trading_symbols().get(canon)
            return InstrumentId(
                venue=self.venue,
                market_type=self.market_type,
                canonical_symbol=canon,
                native_symbol=token,
                base_ccy=default_tsym,
                quote_ccy="INR",
                settle_ccy="INR",
                exchange_code=exch,
                conid=int(token),
            )
        except AmbiguousInstrumentError:
            if not catalog:
                raise

        # Catalog lookup by `<EXCHANGE>:<TRADINGSYMBOL>`, `<TRADINGSYMBOL>`, or bare numeric token
        upper = raw.upper()
        exch_filter: str | None = None
        ticker_query = upper
        if ":" in upper:
            lhs, rhs = upper.split(":", 1)
            exch_filter = normalize_angelone_exchange(lhs)
            ticker_query = rhs.strip()

        query_tok = (
            str(int(ticker_query)) if (ticker_query.isdigit() and int(ticker_query) > 0) else ""
        )
        query_has_explicit_series = any(
            ticker_query.endswith(sfx) for sfx in _EQUITY_SERIES_SUFFIXES
        )

        matches: list[InstrumentId] = []
        for spec in catalog or ():
            iid = spec.instrument_id
            if iid.venue != self.venue or iid.market_type != self.market_type:
                continue
            if exch_filter is not None and iid.exchange_code != exch_filter:
                continue
            base = (iid.base_ccy or "").upper()
            base_root = _strip_equity_series_suffix(base)
            native_upper = iid.native_symbol.upper()
            native_norm = str(int(native_upper)) if native_upper.isdigit() else native_upper

            if (
                base == ticker_query
                or (not query_has_explicit_series and base_root == ticker_query)
                or native_upper == ticker_query
                or (query_tok and native_norm == query_tok)
            ):
                matches.append(iid)

        if len(matches) == 1:
            return matches[0]
        raise AmbiguousInstrumentError(self.venue, raw, candidates=len(matches))


# Baseline tokens grounded verbatim in official Angel One SmartAPI documentation examples:
# SBIN-EQ (NSE 3045), RELIANCE-EQ (NSE 2885), TATASTEEL-EQ (NSE 3499), INFY-EQ (NSE 1594),
# TCS-EQ (NSE 11536), ICICIBANK-EQ (NSE 4963), ITC-EQ (NSE 1660), BSE SBIN (500112), NFO 58662
_DEFAULT_SCRIP_ENTRIES: tuple[tuple[str, int, str, str, str], ...] = (
    ("NSE", 3045, "SBIN-EQ", "0.05", "1"),
    ("NSE", 2885, "RELIANCE-EQ", "0.05", "1"),
    ("NSE", 3499, "TATASTEEL-EQ", "0.05", "1"),
    ("NSE", 1594, "INFY-EQ", "0.05", "1"),
    ("NSE", 11536, "TCS-EQ", "0.05", "1"),
    ("NSE", 4963, "ICICIBANK-EQ", "0.05", "1"),
    ("NSE", 1660, "ITC-EQ", "0.05", "1"),
    ("NSE", 881, "DRREDDY-EQ", "0.05", "1"),
    ("NSE", 17130, "PARAGMILK-EQ", "0.05", "1"),
    ("BSE", 500112, "SBIN", "0.05", "1"),
    ("BSE", 500325, "RELIANCE", "0.05", "1"),
    ("NFO", 58662, "NIFTY25JAN24FUT", "0.05", "50"),
    ("NFO", 46823, "BANKNIFTY25JAN24FUT", "0.05", "15"),
    ("MCX", 234230, "CRUDEOIL23DECFUT", "1.00", "100"),
    ("CDS", 1234, "USDINR25JAN24FUT", "0.0025", "1"),
)


def build_default_trading_symbols() -> dict[str, str]:
    """Return canonical `<EXCHANGE>:<TOKEN>` -> official `tradingsymbol` map."""
    return {f"{exch}:{code}": tsym for exch, code, tsym, _tick, _lot in _DEFAULT_SCRIP_ENTRIES}


def build_default_angelone_specs(market_type: str = "STK") -> dict[str, InstrumentSpec]:
    """Return baseline `InstrumentSpec` entries grounded in official SmartAPI documentation."""
    norm_mkt = market_type.strip().upper()
    specs: dict[str, InstrumentSpec] = {}
    for exch, code, trading_sym, tick, lot in _DEFAULT_SCRIP_ENTRIES:
        canon = f"{exch}:{code}"
        lot_dec = Decimal(lot)
        specs[canon] = InstrumentSpec(
            instrument_id=InstrumentId(
                venue="ANGELONE",
                market_type=norm_mkt,
                canonical_symbol=canon,
                native_symbol=str(code),
                base_ccy=trading_sym,
                quote_ccy="INR",
                settle_ccy="INR",
                exchange_code=exch,
                conid=code,
            ),
            native_quantity_unit="shares",
            tick_size=Decimal(tick),
            lot_size=lot_dec,
            min_qty=lot_dec,
            contract_multiplier=Decimal("1"),
        )
    return specs
