"""Complete official Angel One SmartAPI REST feed (`AngelOneRequestDataStock`).

Implements all 34 official Angel One SmartAPI endpoints with zero hardcoded/fake responses:
- Session & User: `generate_session`, `refresh_tokens`, `get_profile`, `get_rms`, `logout_session`
- Market Data: `get_market_quote` (`LTP`/`OHLC`/`FULL`, up to 50 tokens), `get_tick`, `get_depth`,
  `get_ltp_data`
- Historical Data: `get_candle_data`, `get_kline`, `get_oi_data`
- Instruments & Analytics: `fetch_public_scrip_master`, `search_scrip`, `get_nse_intraday`,
  `get_bse_intraday`, `get_cautionary_scrips`, `get_option_greek`, `get_gainers_losers`,
  `get_put_call_ratio`, `get_oi_buildup`
- Orders & Trades: `place_order` / `make_order`, `modify_order`, `cancel_order`, `get_order_book` /
  `get_open_orders`, `get_order_details` / `query_order`, `get_trade_book` / `get_deals`
- Portfolio & Positions: `get_positions` / `get_position`, `get_holding`, `get_all_holding`,
  `convert_position`
- GTT Rules: `create_gtt_rule`, `modify_gtt_rule`, `cancel_gtt_rule`, `get_gtt_rule_details`,
  `list_gtt_rules`
- Calculators: `calculate_margin`, `estimate_charges`
- EDIS (CDSL Authorisation): `edis_verify_dis`, `edis_generate_tpin`, `edis_get_tran_status`
"""

from __future__ import annotations

import re
import threading
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from bt_api_base.containers.requestdatas.request_data import RequestData
from bt_api_base.contracts.errors import ContractError

from bt_api_angelone.auth import clean_no_control_chars
from bt_api_angelone.containers import (
    AngelOneAccountData,
    AngelOneBalanceData,
    AngelOneBarData,
    AngelOneOrderBookData,
    AngelOneOrderData,
    AngelOnePositionData,
    AngelOneSymbolData,
    AngelOneTickerData,
    AngelOneTradeData,
    extract_angelone_candle_rows,
)
from bt_api_angelone.errors import is_angelone_payload_success
from bt_api_angelone.feeds.request_base import AngelOneRequestData
from bt_api_angelone.normalization import (
    ANGELONE_MAX_ORDERTAG_LEN,
    format_angelone_candle_ist,
    resolve_angelone_candle_interval,
    to_decimal,
)
from bt_api_angelone.symbol_codec import (
    build_default_trading_symbols,
    normalize_angelone_exchange,
    parse_angelone_symbol,
)

IST_TZ = ZoneInfo("Asia/Kolkata")
_UNIQUE_OID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_VALID_QUOTE_MODES: frozenset[str] = frozenset({"LTP", "OHLC", "FULL"})
_VALID_VARIETIES: frozenset[str] = frozenset({"NORMAL", "STOPLOSS", "AMO", "ROBO"})
_VALID_ORDER_TYPES: frozenset[str] = frozenset(
    {"MARKET", "LIMIT", "STOPLOSS_LIMIT", "STOPLOSS_MARKET"}
)
_VALID_PRODUCT_TYPES: frozenset[str] = frozenset(
    {"DELIVERY", "CARRYFORWARD", "MARGIN", "INTRADAY", "BO"}
)
_VALID_DURATIONS: frozenset[str] = frozenset({"DAY", "IOC"})

_MAKE_ORDER_TYPE_MAP: dict[str, str] = {
    "limit": "LIMIT",
    "market": "MARKET",
    "stop": "STOPLOSS_LIMIT",
    "stop-limit": "STOPLOSS_LIMIT",
    "stop_limit": "STOPLOSS_LIMIT",
    "stoploss-limit": "STOPLOSS_LIMIT",
    "stoploss_limit": "STOPLOSS_LIMIT",
    "stop-market": "STOPLOSS_MARKET",
    "stop_market": "STOPLOSS_MARKET",
    "stoploss-market": "STOPLOSS_MARKET",
    "stoploss_market": "STOPLOSS_MARKET",
}

__all__ = [
    "AngelOneRequestDataStock",
]


def _validate_unique_order_id(unique_order_id: str) -> str:
    cleaned = clean_no_control_chars(unique_order_id, field_name="uniqueorderid")
    if not _UNIQUE_OID_RE.match(cleaned):
        raise ContractError(f"[ANGELONE] Invalid uniqueorderid path segment: {unique_order_id!r}")
    return cleaned


def _require_non_bool_int(value: Any, *, field_name: str, min_value: int = 1) -> int:
    if isinstance(value, bool):
        raise ContractError(f"[ANGELONE] {field_name} must be an integer, got bool {value!r}")
    if isinstance(value, int):
        parsed = value
    else:
        dec = to_decimal(value, "NaN")
        if not dec.is_finite() or dec != dec.to_integral_value():
            raise ContractError(
                f"[ANGELONE] {field_name} must be an integral integer, got {value!r}"
            )
        parsed = int(dec)
    if parsed < min_value:
        raise ContractError(f"[ANGELONE] {field_name} must be >= {min_value}, got {parsed}")
    return parsed


def _require_non_bool_id(value: Any, *, field_name: str) -> str:
    if isinstance(value, bool):
        raise ContractError(f"[ANGELONE] {field_name} must not be a boolean, got {value!r}")
    cleaned = clean_no_control_chars(value, field_name=field_name)
    if not cleaned:
        raise ContractError(f"[ANGELONE] {field_name} must not be empty")
    return cleaned


def _parse_candle_bound_ist(raw_str: str) -> datetime | None:
    text = raw_str.strip()
    for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(text, fmt).replace(tzinfo=IST_TZ)
        except ValueError:
            continue
    try:
        iso_dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if iso_dt.tzinfo is None:
        return iso_dt.replace(tzinfo=IST_TZ)
    return iso_dt.astimezone(IST_TZ)


def _extract_data_rows(raw: Any) -> list[Mapping[str, Any]]:
    if not isinstance(raw, Mapping):
        return []
    data = raw.get("data")
    if not isinstance(data, list | tuple):
        return []
    return [row for row in data if isinstance(row, Mapping)]


def _freeze_items(items: Sequence[Any]) -> list[Any]:
    return [item.init_data().freeze() for item in items]


class AngelOneRequestDataStock(AngelOneRequestData):
    """Official Angel One SmartAPI REST client for `ANGELONE___STK`."""

    def __init__(self, data_queue: Any = None, **kwargs: Any) -> None:
        super().__init__(data_queue, **kwargs)
        self._tsym_lock = threading.RLock()
        self._trading_symbol_map: dict[str, str] = build_default_trading_symbols()

    def register_trading_symbol(self, canonical_symbol: str, trading_symbol: str) -> None:
        """Cache `<EXCHANGE>:<TOKEN>` -> official `tradingsymbol` (e.g. `'SBIN-EQ'`)."""
        exch, tok = parse_angelone_symbol(canonical_symbol)
        clean_tsym = clean_no_control_chars(trading_symbol, field_name="tradingsymbol")
        if clean_tsym:
            with self._tsym_lock:
                self._trading_symbol_map[f"{exch}:{tok}"] = clean_tsym

    def resolve_trading_symbol(
        self,
        canonical_symbol: str,
        *,
        explicit_trading_symbol: str | None = None,
    ) -> str:
        exch, tok = parse_angelone_symbol(canonical_symbol)
        with self._tsym_lock:
            if explicit_trading_symbol is not None:
                clean = clean_no_control_chars(explicit_trading_symbol, field_name="tradingsymbol")
                if clean:
                    self._trading_symbol_map[f"{exch}:{tok}"] = clean
                    return clean
            cached = self._trading_symbol_map.get(f"{exch}:{tok}")
        if cached:
            return cached
        raise ContractError(
            f"[ANGELONE] tradingsymbol for {exch}:{tok} is not registered; load instrument spec "
            "or pass trading_symbol / venue_extensions['tradingsymbol']"
        )

    # ------------------------------------------------------------------
    # 1. Live Market Data Quote (`POST /market/v1/quote/`) & LTP Data
    # ------------------------------------------------------------------
    def _build_quote_body(
        self,
        symbols: str | Sequence[str] | Mapping[str, Sequence[str]],
        *,
        mode: str = "FULL",
    ) -> dict[str, Any]:
        norm_mode = clean_no_control_chars(mode or "FULL", field_name="mode").upper()
        if norm_mode not in _VALID_QUOTE_MODES:
            raise ContractError(
                f"[ANGELONE] Quote mode must be in {sorted(_VALID_QUOTE_MODES)}, got {mode!r}"
            )
        exchange_tokens: dict[str, list[str]] = {}
        total_count = 0
        if isinstance(symbols, Mapping):
            for raw_exch, tok_seq in symbols.items():
                exch = normalize_angelone_exchange(raw_exch)
                for raw_tok in tok_seq:
                    if isinstance(raw_tok, bool):
                        raise ContractError(f"[ANGELONE] Invalid symbolToken {raw_tok!r}")
                    tok = clean_no_control_chars(raw_tok, field_name="symbolToken")
                    if not tok.isdigit() or int(tok) <= 0:
                        raise ContractError(f"[ANGELONE] Invalid symbolToken {raw_tok!r}")
                    bucket = exchange_tokens.setdefault(exch, [])
                    if tok not in bucket:
                        bucket.append(tok)
                        total_count += 1
        else:
            sym_list = [symbols] if isinstance(symbols, str) else list(symbols)
            for sym in sym_list:
                exch, tok = parse_angelone_symbol(sym)
                bucket = exchange_tokens.setdefault(exch, [])
                if tok not in bucket:
                    bucket.append(tok)
                    total_count += 1

        if total_count <= 0:
            raise ContractError("[ANGELONE] Market quote request requires at least 1 symbol token")
        if total_count > 50:
            raise ContractError(
                f"[ANGELONE] Market Data API supports up to 50 tokens per call, got {total_count}"
            )
        return {"mode": norm_mode, "exchangeTokens": exchange_tokens}

    def get_market_quote(
        self,
        symbols: str | Sequence[str] | Mapping[str, Sequence[str]],
        *,
        mode: str = "FULL",
    ) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/market/v1/quote/` (`LTP`/`OHLC`/`FULL`)."""
        body = self._build_quote_body(symbols, mode=mode)
        sym_label = symbols if isinstance(symbols, str) else ""
        return self.request(
            "market_quote",
            body=body,
            operation_kind="read",
            extra_data={"symbol_name": sym_label, "mode": body["mode"]},
        )

    def get_tick(self, symbol: Any, extra_data: Any = None, **kwargs: Any) -> RequestData:
        exch, tok = parse_angelone_symbol(str(symbol))
        canon = f"{exch}:{tok}"
        mode = clean_no_control_chars(kwargs.get("mode") or "FULL", field_name="mode").upper()
        body = self._build_quote_body(canon, mode=mode)
        ext_map = dict(extra_data) if isinstance(extra_data, Mapping) else {}
        return self.request(
            "market_quote",
            body=body,
            operation_kind="read",
            extra_data={"symbol_name": canon, **ext_map},
            normalize_func=lambda raw, extra: (
                _freeze_items(
                    [
                        AngelOneTickerData(
                            raw, extra.get("symbol_name", canon), self.asset_type, True
                        )
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    async def async_get_tick(
        self, symbol: Any, extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        exch, tok = parse_angelone_symbol(str(symbol))
        canon = f"{exch}:{tok}"
        mode = clean_no_control_chars(kwargs.get("mode") or "FULL", field_name="mode").upper()
        body = self._build_quote_body(canon, mode=mode)
        ext_map = dict(extra_data) if isinstance(extra_data, Mapping) else {}
        return await self.async_request(
            "market_quote",
            body=body,
            operation_kind="read",
            extra_data={"symbol_name": canon, **ext_map},
            normalize_func=lambda raw, extra: (
                _freeze_items(
                    [
                        AngelOneTickerData(
                            raw, extra.get("symbol_name", canon), self.asset_type, True
                        )
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    def get_depth(
        self, symbol: Any, count: int = 5, extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del count, kwargs
        exch, tok = parse_angelone_symbol(str(symbol))
        canon = f"{exch}:{tok}"
        body = self._build_quote_body(canon, mode="FULL")
        ext_map = dict(extra_data) if isinstance(extra_data, Mapping) else {}
        return self.request(
            "market_quote",
            body=body,
            operation_kind="read",
            extra_data={"symbol_name": canon, **ext_map},
            normalize_func=lambda raw, extra: (
                _freeze_items(
                    [
                        AngelOneOrderBookData(
                            raw, extra.get("symbol_name", canon), self.asset_type, True
                        )
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    async def async_get_depth(
        self, symbol: Any, count: int = 5, extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del count, kwargs
        exch, tok = parse_angelone_symbol(str(symbol))
        canon = f"{exch}:{tok}"
        body = self._build_quote_body(canon, mode="FULL")
        ext_map = dict(extra_data) if isinstance(extra_data, Mapping) else {}
        return await self.async_request(
            "market_quote",
            body=body,
            operation_kind="read",
            extra_data={"symbol_name": canon, **ext_map},
            normalize_func=lambda raw, extra: (
                _freeze_items(
                    [
                        AngelOneOrderBookData(
                            raw, extra.get("symbol_name", canon), self.asset_type, True
                        )
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    def get_ltp_data(
        self,
        symbol: str,
        *,
        trading_symbol: str | None = None,
    ) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/order/v1/getLtpData`."""
        exch, tok = parse_angelone_symbol(symbol)
        canon = f"{exch}:{tok}"
        tsym = self.resolve_trading_symbol(canon, explicit_trading_symbol=trading_symbol)
        body = {
            "exchange": exch,
            "tradingsymbol": tsym,
            "symboltoken": tok,
        }
        return self.request(
            "get_ltp_data",
            body=body,
            operation_kind="read",
            extra_data={"symbol_name": canon},
            normalize_func=lambda raw, extra: (
                _freeze_items(
                    [
                        AngelOneTickerData(
                            raw, extra.get("symbol_name", canon), self.asset_type, True
                        )
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    # ------------------------------------------------------------------
    # 2. Historical Candle & OI Data (`POST /historical/v1/getCandleData`)
    # ------------------------------------------------------------------
    def _build_historical_body(
        self,
        symbol: str,
        period: str,
        *,
        count: int = 100,
        from_date: str | datetime | None = None,
        to_date: str | datetime | None = None,
    ) -> tuple[str, dict[str, str]]:
        clean_count = _require_non_bool_int(count, field_name="count", min_value=1)
        exch, tok = parse_angelone_symbol(symbol)
        canon = f"{exch}:{tok}"
        interval, bar_sec, max_days = resolve_angelone_candle_interval(period)
        now_utc = datetime.now(UTC)

        if isinstance(to_date, datetime):
            to_str = format_angelone_candle_ist(to_date)
            end_ref = to_date if to_date.tzinfo else to_date.replace(tzinfo=UTC)
            parsed_to_ist: datetime | None = end_ref.astimezone(IST_TZ)
        elif isinstance(to_date, str):
            to_clean = clean_no_control_chars(to_date, field_name="todate")
            if to_clean:
                to_str = to_clean
                parsed_to_ist = _parse_candle_bound_ist(to_str)
                end_ref = parsed_to_ist.astimezone(UTC) if parsed_to_ist is not None else now_utc
            else:
                to_str = format_angelone_candle_ist(now_utc)
                end_ref = now_utc
                parsed_to_ist = now_utc.astimezone(IST_TZ)
        elif to_date is None:
            to_str = format_angelone_candle_ist(now_utc)
            end_ref = now_utc
            parsed_to_ist = now_utc.astimezone(IST_TZ)
        else:
            raise ContractError(f"[ANGELONE] Invalid to_date parameter: {to_date!r}")

        if isinstance(from_date, datetime):
            from_str = format_angelone_candle_ist(from_date)
            from_ref = from_date if from_date.tzinfo else from_date.replace(tzinfo=UTC)
            parsed_from_ist: datetime | None = from_ref.astimezone(IST_TZ)
        elif isinstance(from_date, str):
            from_clean = clean_no_control_chars(from_date, field_name="fromdate")
            if from_clean:
                from_str = from_clean
                parsed_from_ist = _parse_candle_bound_ist(from_str)
            else:
                needed_sec = max(bar_sec * max(clean_count, 1) * 4, 86400 * 5)
                span_days = min(max_days, max(1, int(needed_sec // 86400) + 1))
                start_dt = end_ref - timedelta(days=span_days)
                from_str = format_angelone_candle_ist(start_dt)
                parsed_from_ist = start_dt.astimezone(IST_TZ)
        elif from_date is None:
            needed_sec = max(bar_sec * max(clean_count, 1) * 4, 86400 * 5)
            span_days = min(max_days, max(1, int(needed_sec // 86400) + 1))
            start_dt = end_ref - timedelta(days=span_days)
            from_str = format_angelone_candle_ist(start_dt)
            parsed_from_ist = start_dt.astimezone(IST_TZ)
        else:
            raise ContractError(f"[ANGELONE] Invalid from_date parameter: {from_date!r}")

        if (
            parsed_from_ist is not None
            and parsed_to_ist is not None
            and parsed_from_ist > parsed_to_ist
        ):
            raise ContractError(
                f"[ANGELONE] Historical fromdate ({from_str}) must not be after todate ({to_str})"
            )

        return canon, {
            "exchange": exch,
            "symboltoken": tok,
            "interval": interval,
            "fromdate": from_str,
            "todate": to_str,
        }

    def get_candle_data(
        self,
        symbol: str,
        interval: str = "1d",
        *,
        from_date: str | datetime | None = None,
        to_date: str | datetime | None = None,
        count: int = 100,
    ) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/historical/v1/getCandleData`."""
        canon, body = self._build_historical_body(
            symbol, interval, count=count, from_date=from_date, to_date=to_date
        )
        return self.request(
            "get_candle_data",
            body=body,
            operation_kind="read",
            extra_data={"symbol_name": canon, "period": interval},
            normalize_func=lambda raw, extra: (
                _freeze_items(
                    [
                        AngelOneBarData(row, extra.get("symbol_name", canon), self.asset_type, True)
                        for row in extract_angelone_candle_rows(raw)
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    def get_kline(
        self,
        symbol: Any,
        period: str,
        count: int = 100,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del extra_data
        return self.get_candle_data(
            str(symbol),
            period,
            count=count,
            from_date=kwargs.get("from_date"),
            to_date=kwargs.get("to_date"),
        )

    async def async_get_kline(
        self,
        symbol: Any,
        period: Any,
        count: int = 100,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del extra_data
        canon, body = self._build_historical_body(
            str(symbol),
            str(period),
            count=count,
            from_date=kwargs.get("from_date"),
            to_date=kwargs.get("to_date"),
        )
        return await self.async_request(
            "get_candle_data",
            body=body,
            operation_kind="read",
            extra_data={"symbol_name": canon, "period": str(period)},
            normalize_func=lambda raw, extra: (
                _freeze_items(
                    [
                        AngelOneBarData(row, extra.get("symbol_name", canon), self.asset_type, True)
                        for row in extract_angelone_candle_rows(raw)
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    def get_oi_data(
        self,
        symbol: str,
        interval: str = "3m",
        *,
        from_date: str | datetime | None = None,
        to_date: str | datetime | None = None,
        count: int = 100,
    ) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/historical/v1/getOIData`."""
        canon, body = self._build_historical_body(
            symbol, interval, count=count, from_date=from_date, to_date=to_date
        )
        return self.request(
            "get_oi_data",
            body=body,
            operation_kind="read",
            extra_data={"symbol_name": canon, "period": interval},
        )

    # ------------------------------------------------------------------
    # 3. Orders & Trade Book
    # ------------------------------------------------------------------
    def place_order(
        self,
        *,
        symbol: str,
        side: str,
        quantity: int,
        order_type: str = "LIMIT",
        price: Decimal | str | int = Decimal("0"),
        trigger_price: Decimal | str | int = Decimal("0"),
        variety: str = "NORMAL",
        product_type: str = "INTRADAY",
        duration: str = "DAY",
        disclosed_quantity: int = 0,
        squareoff: Decimal | str | int = Decimal("0"),
        stoploss: Decimal | str | int = Decimal("0"),
        trailing_stop_loss: Decimal | str | int | None = None,
        order_tag: str = "",
        scrip_consent: str = "yes",
        trading_symbol: str | None = None,
        client_order_id: str | None = None,
    ) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/order/v1/placeOrder`."""
        exch, tok = parse_angelone_symbol(symbol)
        canon = f"{exch}:{tok}"
        tsym = self.resolve_trading_symbol(canon, explicit_trading_symbol=trading_symbol)

        norm_side = clean_no_control_chars(side, field_name="transactiontype").upper()
        if norm_side not in {"BUY", "SELL"}:
            raise ContractError(f"[ANGELONE] transactiontype must be BUY or SELL, got {side!r}")
        norm_var = clean_no_control_chars(variety or "NORMAL", field_name="variety").upper()
        if norm_var not in _VALID_VARIETIES:
            allowed_vars = sorted(_VALID_VARIETIES)
            raise ContractError(
                f"[ANGELONE] variety must be in {allowed_vars} (AB1008), got {variety!r}"
            )
        if norm_var == "ROBO":
            raise ContractError(
                "[ANGELONE] ROBO bracket variety is blocked by Angel One SmartAPI (AB2002)"
            )
        norm_otype = clean_no_control_chars(order_type or "LIMIT", field_name="ordertype").upper()
        if norm_otype not in _VALID_ORDER_TYPES:
            raise ContractError(
                f"[ANGELONE] ordertype must be in {sorted(_VALID_ORDER_TYPES)}, got {order_type!r}"
            )
        norm_prod = clean_no_control_chars(
            product_type or "INTRADAY", field_name="producttype"
        ).upper()
        if norm_prod not in _VALID_PRODUCT_TYPES:
            allowed_prods = sorted(_VALID_PRODUCT_TYPES)
            raise ContractError(
                f"[ANGELONE] producttype must be in {allowed_prods} (AB1012), got {product_type!r}"
            )
        if norm_prod == "BO":
            raise ContractError(
                "[ANGELONE] BO bracket producttype is blocked by Angel One SmartAPI (AB2002)"
            )
        norm_dur = clean_no_control_chars(duration or "DAY", field_name="duration").upper()
        if norm_dur not in _VALID_DURATIONS:
            raise ContractError(
                f"[ANGELONE] duration must be in {sorted(_VALID_DURATIONS)}, got {duration!r}"
            )
        if norm_dur == "IOC" and exch == "MCX":
            raise ContractError(
                "[ANGELONE] Official SmartAPI prohibits IOC orders for MCX commodities segment"
            )

        qty_int = _require_non_bool_int(quantity, field_name="quantity", min_value=1)
        disc_int = _require_non_bool_int(
            disclosed_quantity, field_name="disclosed_quantity", min_value=0
        )
        if disc_int > qty_int:
            raise ContractError(
                f"[ANGELONE] disclosed_quantity ({disc_int}) must not exceed quantity ({qty_int})"
            )
        if disc_int > 0 and exch in {"NFO", "BFO"}:
            raise ContractError(
                f"[ANGELONE] disclosed_quantity is not permitted on {exch} F&O derivatives"
            )

        if isinstance(price, bool) or isinstance(trigger_price, bool):
            raise ContractError("[ANGELONE] price and trigger_price must not be booleans")
        price_dec = to_decimal(price, "NaN")
        trig_dec = to_decimal(trigger_price, "NaN")
        sq_dec = to_decimal(squareoff, "NaN")
        sl_dec = to_decimal(stoploss, "NaN")
        if (
            not price_dec.is_finite()
            or not trig_dec.is_finite()
            or not sq_dec.is_finite()
            or not sl_dec.is_finite()
        ):
            raise ContractError("[ANGELONE] Order price parameters must be finite numbers")
        if price_dec < Decimal("0") or trig_dec < Decimal("0"):
            raise ContractError("[ANGELONE] price and trigger_price must be non-negative")
        if sq_dec < Decimal("0") or sl_dec < Decimal("0"):
            raise ContractError("[ANGELONE] squareoff and stoploss must be non-negative")

        if norm_otype in {"LIMIT", "STOPLOSS_LIMIT"} and price_dec <= Decimal("0"):
            raise ContractError(
                f"[ANGELONE] {norm_otype} order requires a positive price, got {price_dec}"
            )
        if norm_otype in {"MARKET", "STOPLOSS_MARKET"} and price_dec != Decimal("0"):
            raise ContractError(
                f"[ANGELONE] {norm_otype} order must have price == 0, got {price_dec}"
            )
        if norm_otype in {"STOPLOSS_LIMIT", "STOPLOSS_MARKET"} and trig_dec <= Decimal("0"):
            raise ContractError(
                f"[ANGELONE] {norm_otype} order requires a positive trigger_price, got {trig_dec}"
            )

        clean_tag = clean_no_control_chars(order_tag, field_name="ordertag")
        if len(clean_tag) > ANGELONE_MAX_ORDERTAG_LEN:
            raise ContractError(
                f"[ANGELONE] ordertag length must be < 20 characters (AB4008), got {len(clean_tag)}"
            )

        body: dict[str, Any] = {
            "variety": norm_var,
            "tradingsymbol": tsym,
            "symboltoken": tok,
            "transactiontype": norm_side,
            "exchange": exch,
            "ordertype": norm_otype,
            "producttype": norm_prod,
            "duration": norm_dur,
            "price": str(price_dec),
            "squareoff": str(sq_dec),
            "stoploss": str(sl_dec),
            "quantity": str(qty_int),
            "disclosedquantity": str(disc_int),
            "scripconsent": clean_no_control_chars(
                scrip_consent or "yes", field_name="scripconsent"
            ),
        }
        if trig_dec > Decimal("0") or norm_otype in {"STOPLOSS_LIMIT", "STOPLOSS_MARKET"}:
            body["triggerprice"] = str(trig_dec)
        if trailing_stop_loss is not None:
            if isinstance(trailing_stop_loss, bool):
                raise ContractError("[ANGELONE] trailing_stop_loss must not be a boolean")
            tsl_dec = to_decimal(trailing_stop_loss, "NaN")
            if not tsl_dec.is_finite() or tsl_dec < Decimal("0"):
                raise ContractError("[ANGELONE] trailing_stop_loss must be a finite >= 0 number")
            body["trailingStopLoss"] = str(tsl_dec)
        if clean_tag:
            body["ordertag"] = clean_tag

        return self.request(
            "place_order",
            body=body,
            operation_kind="write",
            client_order_id=client_order_id or clean_tag or None,
            extra_data={"symbol_name": canon},
            normalize_func=lambda raw, extra: (
                _freeze_items(
                    [AngelOneOrderData(raw, extra.get("symbol_name", canon), self.asset_type, True)]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    def make_order(
        self,
        symbol: Any,
        volume: Any,
        price: Any = None,
        order_type: str = "buy-limit",
        offset: str = "open",
        post_only: bool = False,
        client_order_id: str | None = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del offset
        if post_only:
            raise ContractError("[ANGELONE] SmartAPI does not support post_only orders")
        ot_clean = clean_no_control_chars(order_type, field_name="order_type")
        if not ot_clean:
            raise ContractError("[ANGELONE] order_type must not be empty")
        ot_lower = ot_clean.lower()

        inferred_side = ""
        type_token = ot_lower
        for prefix, p_side in (
            ("buy-", "BUY"),
            ("buy_", "BUY"),
            ("sell-", "SELL"),
            ("sell_", "SELL"),
        ):
            if ot_lower.startswith(prefix):
                inferred_side = p_side
                type_token = ot_lower[len(prefix) :]
                break

        ao_type = _MAKE_ORDER_TYPE_MAP.get(type_token)
        if ao_type is None:
            raise ContractError(
                f"[ANGELONE] Unsupported make_order order_type: {order_type!r}; "
                f"expected buy/sell limit, market, stop-limit, or stop-market"
            )

        explicit_side = clean_no_control_chars(
            kwargs.get("side")
            or (extra_data.get("side") if isinstance(extra_data, Mapping) else "")
            or "",
            field_name="side",
        )
        side = (explicit_side or inferred_side or "BUY").upper()
        if side not in {"BUY", "SELL"}:
            raise ContractError(f"[ANGELONE] Unsupported order side: {side!r}")

        qty_int = _require_non_bool_int(volume, field_name="volume", min_value=1)
        disc_int = _require_non_bool_int(
            kwargs.get("disclosed_quantity", 0),
            field_name="disclosed_quantity",
            min_value=0,
        )
        def_var = "STOPLOSS" if "STOPLOSS" in ao_type else "NORMAL"
        return self.place_order(
            symbol=str(symbol),
            side=side,
            quantity=qty_int,
            order_type=ao_type,
            price=to_decimal(price, "0") if price is not None else Decimal("0"),
            trigger_price=to_decimal(kwargs.get("trigger_price"), "0"),
            variety=str(kwargs.get("variety") or def_var),
            product_type=str(kwargs.get("product_type") or "INTRADAY"),
            duration=str(kwargs.get("duration") or "DAY"),
            disclosed_quantity=disc_int,
            order_tag=str(kwargs.get("order_tag") or ""),
            trading_symbol=kwargs.get("trading_symbol"),
            client_order_id=client_order_id,
        )

    def modify_order(
        self,
        *,
        order_id: str,
        symbol: str,
        quantity: int,
        price: Decimal | str | int,
        order_type: str = "LIMIT",
        variety: str = "NORMAL",
        product_type: str = "INTRADAY",
        duration: str = "DAY",
        trigger_price: Decimal | str | int | None = None,
        disclosed_quantity: int | None = None,
        trading_symbol: str | None = None,
    ) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/order/v1/modifyOrder`."""
        oid = _require_non_bool_id(order_id, field_name="orderid")
        exch, tok = parse_angelone_symbol(symbol)
        canon = f"{exch}:{tok}"
        tsym = self.resolve_trading_symbol(canon, explicit_trading_symbol=trading_symbol)

        norm_var = clean_no_control_chars(variety or "NORMAL", field_name="variety").upper()
        norm_otype = clean_no_control_chars(order_type or "LIMIT", field_name="ordertype").upper()
        norm_prod = clean_no_control_chars(
            product_type or "INTRADAY", field_name="producttype"
        ).upper()
        norm_dur = clean_no_control_chars(duration or "DAY", field_name="duration").upper()
        if norm_var not in _VALID_VARIETIES:
            raise ContractError(f"[ANGELONE] Invalid variety {variety!r}")
        if norm_var == "ROBO":
            raise ContractError(
                "[ANGELONE] ROBO bracket variety is blocked by Angel One SmartAPI (AB2002)"
            )
        if norm_otype not in _VALID_ORDER_TYPES:
            raise ContractError(f"[ANGELONE] Invalid ordertype {order_type!r}")
        if norm_prod not in _VALID_PRODUCT_TYPES:
            raise ContractError(f"[ANGELONE] Invalid producttype {product_type!r}")
        if norm_prod == "BO":
            raise ContractError(
                "[ANGELONE] BO bracket producttype is blocked by Angel One SmartAPI (AB2002)"
            )
        if norm_dur not in _VALID_DURATIONS:
            raise ContractError(f"[ANGELONE] Invalid duration {duration!r}")
        if norm_dur == "IOC" and exch == "MCX":
            raise ContractError(
                "[ANGELONE] Official SmartAPI prohibits IOC orders for MCX commodities segment"
            )

        qty_int = _require_non_bool_int(quantity, field_name="quantity", min_value=1)
        if isinstance(price, bool):
            raise ContractError("[ANGELONE] price must not be a boolean")
        price_dec = to_decimal(price, "NaN")
        if not price_dec.is_finite() or price_dec < Decimal("0"):
            raise ContractError(f"[ANGELONE] Invalid modifyOrder price: {price!r}")
        if norm_otype in {"LIMIT", "STOPLOSS_LIMIT"} and price_dec <= Decimal("0"):
            raise ContractError(
                f"[ANGELONE] {norm_otype} modifyOrder requires a positive price, got {price_dec}"
            )
        if norm_otype in {"MARKET", "STOPLOSS_MARKET"} and price_dec != Decimal("0"):
            raise ContractError(
                f"[ANGELONE] {norm_otype} modifyOrder must have price == 0, got {price_dec}"
            )

        body: dict[str, Any] = {
            "variety": norm_var,
            "orderid": oid,
            "ordertype": norm_otype,
            "producttype": norm_prod,
            "duration": norm_dur,
            "price": str(price_dec),
            "quantity": str(qty_int),
            "tradingsymbol": tsym,
            "symboltoken": tok,
            "exchange": exch,
        }
        if trigger_price is not None:
            if isinstance(trigger_price, bool):
                raise ContractError("[ANGELONE] trigger_price must not be a boolean")
            trig_dec = to_decimal(trigger_price, "NaN")
            if not trig_dec.is_finite() or trig_dec < Decimal("0"):
                raise ContractError(f"[ANGELONE] Invalid trigger_price: {trigger_price!r}")
            if norm_otype in {"STOPLOSS_LIMIT", "STOPLOSS_MARKET"} and trig_dec <= Decimal("0"):
                raise ContractError(
                    f"[ANGELONE] {norm_otype} modifyOrder requires positive trigger_price"
                )
            body["triggerprice"] = str(trig_dec)
        elif norm_otype in {"STOPLOSS_LIMIT", "STOPLOSS_MARKET"}:
            raise ContractError(
                f"[ANGELONE] {norm_otype} modifyOrder requires explicit positive trigger_price"
            )

        if disclosed_quantity is not None:
            disc_int = _require_non_bool_int(
                disclosed_quantity, field_name="disclosed_quantity", min_value=0
            )
            if disc_int > qty_int:
                raise ContractError(
                    f"[ANGELONE] disclosed_quantity ({disc_int}) exceeds quantity ({qty_int})"
                )
            if disc_int > 0 and exch in {"NFO", "BFO"}:
                raise ContractError(
                    f"[ANGELONE] disclosed_quantity is not permitted on {exch} F&O derivatives"
                )
            body["disclosedquantity"] = str(disc_int)

        return self.request(
            "modify_order",
            body=body,
            operation_kind="write",
            extra_data={"symbol_name": canon},
            normalize_func=lambda raw, extra: (
                _freeze_items(
                    [AngelOneOrderData(raw, extra.get("symbol_name", canon), self.asset_type, True)]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    def cancel_order(
        self,
        symbol: Any,
        order_id: Any,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/order/v1/cancelOrder`."""
        del extra_data
        oid = _require_non_bool_id(order_id, field_name="orderid")
        variety = clean_no_control_chars(
            kwargs.get("variety") or "NORMAL", field_name="variety"
        ).upper()
        if variety not in _VALID_VARIETIES:
            raise ContractError(f"[ANGELONE] Invalid variety {variety!r} (AB1008)")
        sym_str = clean_no_control_chars(symbol, field_name="symbol")
        body = {"variety": variety, "orderid": oid}
        return self.request(
            "cancel_order",
            body=body,
            operation_kind="write",
            extra_data={"symbol_name": sym_str},
            normalize_func=lambda raw, extra: (
                _freeze_items(
                    [
                        AngelOneOrderData(
                            raw, extra.get("symbol_name", sym_str), self.asset_type, True
                        )
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    def get_order_book(self) -> RequestData:
        """Call official `GET /rest/secure/angelbroking/order/v1/getOrderBook`."""
        return self.request(
            "get_order_book",
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_items(
                    [
                        AngelOneOrderData(row, "", self.asset_type, True)
                        for row in _extract_data_rows(raw)
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    def get_open_orders(
        self, symbol: Any = None, extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del symbol, extra_data, kwargs
        return self.get_order_book()

    def get_order_details(self, unique_order_id: str, *, symbol: str = "") -> RequestData:
        """Call official `GET /rest/secure/angelbroking/order/v1/details/{UniqueOrderID}`."""
        if isinstance(unique_order_id, bool):
            raise ContractError("[ANGELONE] uniqueorderid must not be a boolean")
        clean_uoid = _validate_unique_order_id(unique_order_id)
        return self.request(
            "get_order_details",
            path_params={"uniqueorderid": clean_uoid},
            operation_kind="read",
            extra_data={"symbol_name": symbol},
            normalize_func=lambda raw, extra: (
                _freeze_items(
                    [
                        AngelOneOrderData(
                            raw, extra.get("symbol_name", symbol), self.asset_type, True
                        )
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    def query_order(
        self, symbol: Any, order_id: Any, extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del extra_data, kwargs
        if isinstance(order_id, bool):
            raise ContractError("[ANGELONE] order_id must not be a boolean")
        return self.get_order_details(str(order_id), symbol=str(symbol or ""))

    def get_trade_book(self) -> RequestData:
        """Call official `GET /rest/secure/angelbroking/order/v1/getTradeBook`."""
        return self.request(
            "get_trade_book",
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_items(
                    [
                        AngelOneTradeData(row, "", self.asset_type, True)
                        for row in _extract_data_rows(raw)
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    def get_deals(
        self,
        symbol: Any = None,
        count: int = 100,
        start_time: Any = None,
        end_time: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, count, start_time, end_time, extra_data, kwargs
        return self.get_trade_book()

    # ------------------------------------------------------------------
    # 4. Funds/Margins (`getRMS`), Positions & Demat Holdings
    # ------------------------------------------------------------------
    def get_rms(self) -> RequestData:
        """Call official `GET /rest/secure/angelbroking/user/v1/getRMS`."""
        return self.request(
            "get_rms",
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_items(
                    [
                        AngelOneBalanceData(
                            raw, "INR", self.asset_type, True, account_id=self.client_code or None
                        )
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    def get_balance(self, symbol: Any = None, extra_data: Any = None, **kwargs: Any) -> RequestData:
        del symbol, extra_data, kwargs
        return self.get_rms()

    async def async_get_balance(
        self, symbol: Any = None, extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del symbol, extra_data, kwargs
        return await self.async_request(
            "get_rms",
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_items(
                    [
                        AngelOneBalanceData(
                            raw, "INR", self.asset_type, True, account_id=self.client_code or None
                        )
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    def get_account(
        self, symbol: Any = "ALL", extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del symbol, extra_data, kwargs
        return self.request(
            "get_rms",
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_items(
                    [
                        AngelOneAccountData(
                            raw, "INR", self.asset_type, True, account_id=self.client_code or None
                        )
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    async def async_get_account(
        self, symbol: Any = "ALL", extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del symbol, extra_data, kwargs
        return await self.async_request(
            "get_rms",
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_items(
                    [
                        AngelOneAccountData(
                            raw, "INR", self.asset_type, True, account_id=self.client_code or None
                        )
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    def get_positions(self) -> RequestData:
        """Call official `GET /rest/secure/angelbroking/order/v1/getPosition`."""
        return self.request(
            "get_position",
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_items(
                    [
                        AngelOnePositionData(row, "", self.asset_type, True)
                        for row in _extract_data_rows(raw)
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    def get_position(
        self, symbol: Any = None, extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del symbol, extra_data, kwargs
        return self.get_positions()

    async def async_get_position(
        self, symbol: Any = None, extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del symbol, extra_data, kwargs
        return await self.async_request(
            "get_position",
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_items(
                    [
                        AngelOnePositionData(row, "", self.asset_type, True)
                        for row in _extract_data_rows(raw)
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    def get_holding(self) -> RequestData:
        """Call official `GET /rest/secure/angelbroking/portfolio/v1/getHolding`."""
        return self.request(
            "get_holding",
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_items(
                    [
                        AngelOnePositionData(row, "", self.asset_type, True)
                        for row in _extract_data_rows(raw)
                    ]
                ),
                is_angelone_payload_success(raw),
            ),
        )

    def get_all_holding(self) -> RequestData:
        """Call official `GET /rest/secure/angelbroking/portfolio/v1/getAllHolding`."""
        return self.request("get_all_holding", operation_kind="read")

    def convert_position(self, params: Mapping[str, Any]) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/order/v1/convertPosition`."""
        body = {str(k): v for k, v in params.items() if v is not None}
        if not body:
            raise ContractError("[ANGELONE] convertPosition requires non-empty parameters")
        return self.request("convert_position", body=body, operation_kind="write")

    # ------------------------------------------------------------------
    # 5. Instruments, GTT, Derivatives Analytics, Calculators & EDIS
    # ------------------------------------------------------------------
    def search_scrip(self, exchange: str, search_query: str) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/order/v1/searchScrip`."""
        exch = normalize_angelone_exchange(exchange)
        query = clean_no_control_chars(search_query, field_name="searchscrip")
        if not query:
            raise ContractError("[ANGELONE] searchscrip must not be empty")
        return self.request(
            "search_scrip",
            body={"exchange": exch, "searchscrip": query},
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_items([AngelOneSymbolData(row, True) for row in _extract_data_rows(raw)]),
                is_angelone_payload_success(raw),
            ),
        )

    def create_gtt_rule(self, params: Mapping[str, Any]) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/gtt/v1/createRule`."""
        body = {str(k): v for k, v in params.items() if v is not None}
        exch = normalize_angelone_exchange(str(body.get("exchange") or ""))
        if exch not in {"NSE", "BSE"}:
            raise ContractError("[ANGELONE] Official GTT supports NSE and BSE exchanges only")
        prod = clean_no_control_chars(body.get("producttype"), field_name="producttype").upper()
        if prod not in {"DELIVERY", "MARGIN"}:
            raise ContractError("[ANGELONE] Official GTT supports DELIVERY and MARGIN only")
        body["exchange"] = exch
        body["producttype"] = prod
        return self.request("gtt_create_rule", body=body, operation_kind="write")

    def modify_gtt_rule(self, params: Mapping[str, Any]) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/gtt/v1/modifyRule`."""
        body = {str(k): v for k, v in params.items() if v is not None}
        body["id"] = _require_non_bool_id(body.get("id"), field_name="id")
        return self.request("gtt_modify_rule", body=body, operation_kind="write")

    def cancel_gtt_rule(self, rule_id: str | int, symbol: str) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/gtt/v1/cancelRule`."""
        exch, tok = parse_angelone_symbol(symbol)
        rid = _require_non_bool_id(rule_id, field_name="id")
        body = {"id": rid, "symboltoken": tok, "exchange": exch}
        return self.request("gtt_cancel_rule", body=body, operation_kind="write")

    def get_gtt_rule_details(self, rule_id: str | int) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/gtt/v1/ruleDetails`."""
        rid = _require_non_bool_id(rule_id, field_name="id")
        return self.request("gtt_rule_details", body={"id": rid}, operation_kind="read")

    def list_gtt_rules(
        self,
        status: Sequence[str] = ("FORALL",),
        *,
        page: int = 1,
        count: int = 10,
    ) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/gtt/v1/ruleList`."""
        clean_page = _require_non_bool_int(page, field_name="page", min_value=1)
        clean_count = _require_non_bool_int(count, field_name="count", min_value=1)
        clean_status = [
            clean_no_control_chars(s, field_name="status").upper()
            for s in status
            if clean_no_control_chars(s, field_name="status")
        ]
        if not clean_status:
            raise ContractError("[ANGELONE] GTT status filter list must not be empty")
        body = {
            "status": clean_status,
            "page": clean_page,
            "count": clean_count,
        }
        return self.request("gtt_rule_list", body=body, operation_kind="read")

    def get_nse_intraday(self) -> RequestData:
        """Call official `GET /rest/secure/angelbroking/marketData/v1/nseIntraday`."""
        return self.request("nse_intraday", operation_kind="read")

    def get_bse_intraday(self) -> RequestData:
        """Call official `GET /rest/secure/angelbroking/marketData/v1/bseIntraday`."""
        return self.request("bse_intraday", operation_kind="read")

    def get_cautionary_scrips(self) -> RequestData:
        """Call official `GET /rest/secure/angelbroking/securities/v1/cautionaryScrips`."""
        return self.request("cautionary_scrips", operation_kind="read")

    def get_option_greek(self, underlying_name: str, expiry_date: str) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/marketData/v1/optionGreek`."""
        name = clean_no_control_chars(underlying_name, field_name="name").upper()
        exp = clean_no_control_chars(expiry_date, field_name="expirydate").upper()
        if not name or not exp:
            raise ContractError("[ANGELONE] name and expirydate are required for optionGreek")
        return self.request(
            "option_greek",
            body={"name": name, "expirydate": exp},
            operation_kind="read",
        )

    def get_gainers_losers(
        self,
        data_type: str = "PercPriceGainers",
        expiry_type: str = "NEAR",
    ) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/marketData/v1/gainersLosers`."""
        return self.request(
            "gainers_losers",
            body={
                "datatype": clean_no_control_chars(data_type, field_name="datatype"),
                "expirytype": clean_no_control_chars(expiry_type, field_name="expirytype").upper(),
            },
            operation_kind="read",
        )

    def get_put_call_ratio(self) -> RequestData:
        """Call official `GET /rest/secure/angelbroking/marketData/v1/putCallRatio`."""
        return self.request("put_call_ratio", operation_kind="read")

    def get_oi_buildup(
        self,
        data_type: str = "Long Built Up",
        expiry_type: str = "NEAR",
    ) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/marketData/v1/OIBuildup`."""
        return self.request(
            "oi_buildup",
            body={
                "datatype": clean_no_control_chars(data_type, field_name="datatype"),
                "expirytype": clean_no_control_chars(expiry_type, field_name="expirytype").upper(),
            },
            operation_kind="read",
        )

    def calculate_margin(self, positions: Sequence[Mapping[str, Any]]) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/margin/v1/batch` (max 50 positions)."""
        pos_list = [dict(p) for p in positions]
        if not pos_list or len(pos_list) > 50:
            raise ContractError(
                f"[ANGELONE] Margin Calculator supports 1..50 positions, got {len(pos_list)}"
            )
        return self.request(
            "margin_calculator",
            body={"positions": pos_list},
            operation_kind="read",
        )

    def estimate_charges(self, orders: Sequence[Mapping[str, Any]]) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/brokerage/v1/estimateCharges`."""
        ord_list = [dict(o) for o in orders]
        if not ord_list:
            raise ContractError("[ANGELONE] estimateCharges requires at least 1 order item")
        return self.request(
            "estimate_charges",
            body={"orders": ord_list},
            operation_kind="read",
        )

    def edis_verify_dis(self, isin: str, quantity: int) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/edis/v1/verifyDis`.

        Note: Non-POA Demat sell authorisation requires subsequent interactive CDSL browser form
        submission (`https://edis.cdslindia.com/eDIS/VerifyDIS/`).
        """
        clean_isin = _require_non_bool_id(isin, field_name="isin").upper()
        qty_int = _require_non_bool_int(quantity, field_name="quantity", min_value=1)
        return self.request(
            "edis_verify_dis",
            body={"isin": clean_isin, "quantity": str(qty_int)},
            operation_kind="write",
        )

    def edis_generate_tpin(
        self,
        *,
        dp_id: str,
        req_id: str,
        boid: str,
        pan: str,
    ) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/edis/v1/generateTPIN`."""
        body = {
            "dpId": _require_non_bool_id(dp_id, field_name="dpId"),
            "ReqId": _require_non_bool_id(req_id, field_name="ReqId"),
            "boid": _require_non_bool_id(boid, field_name="boid"),
            "pan": _require_non_bool_id(pan, field_name="pan").upper(),
        }
        return self.request("edis_generate_tpin", body=body, operation_kind="write")

    def edis_get_tran_status(self, req_id: str) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/edis/v1/getTranStatus`."""
        clean_req = _require_non_bool_id(req_id, field_name="ReqId")
        return self.request(
            "edis_get_tran_status",
            body={"ReqId": clean_req},
            operation_kind="read",
        )
