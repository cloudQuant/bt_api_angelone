"""Single-attempt `DirectWriteProviderPort` for Angel One SmartAPI (`ANGELONE___STK`).

Enforces L0 write-safety and official Angel One SmartAPI / SEBI regulatory invariants:
1. Atomically consumes `WriteAdmissionGrant.consume(expected_generation=...)` ONCE before wire I/O.
2. Never auto-fills `placeOrder` responses: official SmartAPI docs state
   `"When an order is successfully placed, the API returns an order_id. The status of the order is
   not known at the moment of placing because of the aforementioned reasons."`
   New orders are projected as `OrderLifecycleStatus.SUBMITTED` (`filled_quantity=0`).
3. Dual venue order identifier tracking:
   - `orderid` (numeric OMS order ID, required by `modifyOrder`, `cancelOrder`, and `getTradeBook`)
     is stored as `OrderSnapshot.order_id`.
   - `uniqueorderid` (UUID/token, required by `GET /order/v1/details/{UniqueOrderID}`) is stored in
     `OrderSnapshot.venue_extensions["uniqueorderid"]` and indexed bidirectionally so `get_order`,
     `amend_order`, and `cancel_order` accept `order_id`, `uniqueorderid`, or `client_order_id`.
4. Enforces `ordertag` `< 20` characters (`AB4008`) and rejects blocked `ROBO` variety (`AB2002`)
   or `IOC` on `MCX` commodities pre-dispatch with `DEFINITE_REJECT`.
5. Maps `AmbiguousWriteError`, post-wire timeouts/5xx, and SmartAPI `AB1004`/`AB1007`/`AB2000`/
   `AB2001`/`AB9000` to `WriteStatus.EXECUTION_UNKNOWN` (`execution_unknown=True`) without retrying.
"""

from __future__ import annotations

import inspect
import json
import threading
from collections import OrderedDict
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.errors import (
    AmbiguousWriteError,
    CapabilityNotSupportedError,
    ContractError,
    UnsupportedQuantityConversionError,
    WriteAdmissionDeniedError,
)
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    InstrumentSpec,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    OrderType,
    PositionEffect,
    QuantityUnit,
    TimeInForce,
)
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
    WriteStatus,
)
from bt_api_base.error import UnifiedRateLimitError
from bt_api_base.exceptions import RequestFailedError

from bt_api_angelone.containers import WS_ORDER_STATUS_CODE_MAP, extract_angelone_order_row
from bt_api_angelone.errors import (
    classify_angelone_error,
    extract_angelone_error_from_exception,
    is_angelone_payload_success,
    redact_angelone_sensitive_data,
)
from bt_api_angelone.feeds.stock import AngelOneRequestDataStock
from bt_api_angelone.normalization import (
    derive_angelone_order_tag,
    parse_angelone_timestamp_utc,
    resolve_order_quantity_shares,
    to_decimal,
    validate_angelone_quantity_unit,
)
from bt_api_angelone.symbol_codec import AngelOneSymbolCodec

__all__ = [
    "ANGELONE_MAX_CLIENT_ORDER_ID_LEN",
    "ANGELONE_MAX_TRACKED_ORDERS",
    "AngelOneDirectWriteProvider",
    "create_angelone_direct_write_provider",
    "map_angelone_lifecycle_status",
    "project_angelone_order_snapshot",
]

ANGELONE_MAX_CLIENT_ORDER_ID_LEN = 128
ANGELONE_MAX_TRACKED_ORDERS = 10_000
_ACTIVE_STATUSES: frozenset[OrderLifecycleStatus] = frozenset(
    {
        OrderLifecycleStatus.SUBMITTED,
        OrderLifecycleStatus.OPEN,
        OrderLifecycleStatus.PARTIALLY_FILLED,
    }
)
_ALLOWED_RAW_WRITES: frozenset[str] = frozenset(
    {
        "place_order",
        "make_order",
        "modify_order",
        "cancel_order",
        "convert_position",
        "create_gtt_rule",
        "modify_gtt_rule",
        "cancel_gtt_rule",
    }
)


def _clean_id(raw: object) -> str | None:
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip()
    return text if text and text.lower() != "null" else None


def map_angelone_lifecycle_status(
    raw_status: Any,
    *,
    ws_status_code: str | None = None,
    filled_qty: Decimal,
    orig_qty: Decimal,
    is_place_ack: bool = False,
) -> OrderLifecycleStatus:
    """Map SmartAPI `orderstatus` / `status` / WS `AB01..AB11` to `OrderLifecycleStatus`."""
    text = str(raw_status or "").strip().upper()
    if not text and ws_status_code:
        text = WS_ORDER_STATUS_CODE_MAP.get(ws_status_code.strip().upper(), "").upper()

    if is_place_ack and not text:
        return OrderLifecycleStatus.SUBMITTED

    if text in {"CANCELLED", "CANCELED", "CANCELLED AFTER MARKET ORDER"}:
        return OrderLifecycleStatus.CANCELED
    if text in {"COMPLETE", "COMPLETED", "EXECUTED", "FILLED", "TRADED"}:
        return OrderLifecycleStatus.FILLED
    if text in {"PARTIALLY EXECUTED", "PARTIALLY FILLED", "PARTIAL"}:
        return OrderLifecycleStatus.PARTIALLY_FILLED
    if text in {"REJECTED", "FAILED"}:
        return OrderLifecycleStatus.REJECTED
    if text == "EXPIRED":
        return OrderLifecycleStatus.EXPIRED
    if text in {
        "PENDING",
        "OPEN PENDING",
        "PUT ORDER REQ RECEIVED",
        "VALIDATION PENDING",
        "MODIFY PENDING",
        "AFTER MARKET ORDER REQ RECEIVED",
        "MODIFY AFTER MARKET ORDER REQ RECEIVED",
        "SUBMITTED",
    }:
        return OrderLifecycleStatus.SUBMITTED
    if text in {"OPEN", "MODIFIED", "TRIGGER PENDING", "CANCEL PENDING", "NEW"}:
        if filled_qty > Decimal("0"):
            if orig_qty > Decimal("0") and filled_qty >= orig_qty:
                return OrderLifecycleStatus.FILLED
            return OrderLifecycleStatus.PARTIALLY_FILLED
        return OrderLifecycleStatus.OPEN
    if text == "UNKNOWN":
        return OrderLifecycleStatus.EXECUTION_UNKNOWN
    return OrderLifecycleStatus.SUBMITTED if is_place_ack else OrderLifecycleStatus.OPEN


def _map_order_type(raw_type: Any, fallback: OrderType | None = None) -> OrderType:
    text = str(raw_type or "").strip().upper()
    if text in {"LIMIT", "L"}:
        return OrderType.LIMIT
    if text in {"MARKET", "M", "MKT"}:
        return OrderType.MARKET
    if text in {"STOPLOSS_LIMIT", "SL", "STOP_LIMIT"}:
        return OrderType.STOP_LIMIT
    if text in {"STOPLOSS_MARKET", "SL-M", "STOP_MARKET"}:
        return OrderType.STOP_MARKET
    return fallback if fallback is not None else OrderType.LIMIT


def project_angelone_order_snapshot(
    payload: Mapping[str, Any],
    *,
    route: str,
    account_id: str,
    codec: AngelOneSymbolCodec,
    symbol_fallback: str,
    fallback_order_id: str | None = None,
    client_order_id: str | None = None,
    strategy_id: str | None = None,
    fallback_side: OrderSide = OrderSide.BUY,
    fallback_order_type: OrderType | None = None,
    fallback_qty: Decimal | None = None,
    fallback_quantity_unit: QuantityUnit = "shares",
    fallback_price: Decimal | None = None,
    fallback_filled_qty: Decimal | None = None,
    fallback_avg_fill_price: Decimal | None = None,
    position_effect: PositionEffect = PositionEffect.AUTO,
    force_status: OrderLifecycleStatus | None = None,
    is_place_ack: bool = False,
    symbol_by_trading_symbol: Mapping[str, str] | None = None,
    lot_size: Decimal = Decimal("1"),
) -> OrderSnapshot:
    """Project a SmartAPI REST or Order-WS order payload into a canonical `shares` `OrderSnapshot`.

    Official SmartAPI REST & Order-WS wire payloads report `quantity` and `filledshares` in native
    `shares` (contracts/shares, matching `InstrumentSpec.native_quantity_unit == "shares"`). Any
    caller-supplied `fallback_qty`/`fallback_filled_qty` expressed in `"lots"` is scaled once into
    `"shares"` so `OrderSnapshot` never mixes wire share counts with `"lots"` unit tags.
    """
    row, ws_code = extract_angelone_order_row(payload, target_order_id=fallback_order_id)
    exch = str(row.get("exchange") or "").strip().upper()
    tok = _clean_id(row.get("symboltoken"))
    tsym = str(row.get("tradingsymbol") or row.get("script") or "").strip()

    canon_sym: str | None = None
    if exch and tok and tok.isdigit():
        with_tok = f"{exch}:{tok}"
        try:
            canon_sym = codec.to_canonical_symbol(with_tok)
        except Exception:
            canon_sym = None
    if canon_sym is None and tsym and symbol_by_trading_symbol:
        key = f"{exch}:{tsym}".upper() if exch else tsym.upper()
        mapped = symbol_by_trading_symbol.get(key) or symbol_by_trading_symbol.get(tsym.upper())
        if mapped:
            canon_sym = mapped
    if canon_sym is None:
        canon_sym = codec.to_canonical_symbol(symbol_fallback)

    oid = (
        _clean_id(row.get("orderid"))
        or _clean_id(fallback_order_id)
        or _clean_id(row.get("uniqueorderid"))
        or ""
    )
    uoid = _clean_id(row.get("uniqueorderid"))
    tag_val = _clean_id(row.get("ordertag"))
    eff_coid = client_order_id or tag_val

    side_raw = str(row.get("transactiontype") or "").strip().upper()
    if side_raw == "SELL":
        side = OrderSide.SELL
    elif side_raw == "BUY":
        side = OrderSide.BUY
    else:
        side = fallback_side

    o_type = _map_order_type(row.get("ordertype"), fallback_order_type)
    eff_lot = lot_size if lot_size > Decimal("0") else Decimal("1")
    if eff_lot == Decimal("1") and row.get("lotsize") not in (None, ""):
        row_lot = to_decimal(row.get("lotsize"), "1")
        if row_lot > Decimal("0"):
            eff_lot = row_lot

    if row.get("quantity") not in (None, ""):
        orig_qty = to_decimal(row.get("quantity"), "0")
    else:
        fb_qty = fallback_qty if fallback_qty is not None else Decimal("0")
        orig_qty = fb_qty * eff_lot if fallback_quantity_unit == "lots" else fb_qty

    if row.get("filledshares") not in (None, ""):
        filled_qty = to_decimal(row.get("filledshares"), "0")
    else:
        fb_fill = fallback_filled_qty if fallback_filled_qty is not None else Decimal("0")
        filled_qty = fb_fill * eff_lot if fallback_quantity_unit == "lots" else fb_fill

    price: Decimal | None = None
    if row.get("price") not in (None, ""):
        px_dec = to_decimal(row.get("price"), "0")
        if px_dec > Decimal("0"):
            price = px_dec
    if price is None and fallback_price is not None and fallback_price > Decimal("0"):
        price = fallback_price

    avg_fill_px: Decimal | None = None
    if row.get("averageprice") not in (None, ""):
        avg_dec = to_decimal(row.get("averageprice"), "0")
        if avg_dec > Decimal("0"):
            avg_fill_px = avg_dec
    if (
        avg_fill_px is None
        and fallback_avg_fill_price is not None
        and fallback_avg_fill_price > Decimal("0")
    ):
        avg_fill_px = fallback_avg_fill_price

    raw_st = row.get("orderstatus") if row.get("orderstatus") is not None else row.get("status")
    status = (
        force_status
        if force_status is not None
        else map_angelone_lifecycle_status(
            raw_st,
            ws_status_code=ws_code,
            filled_qty=filled_qty,
            orig_qty=orig_qty,
            is_place_ack=is_place_ack,
        )
    )

    ts_raw = row.get("exchorderupdatetime") or row.get("updatetime") or row.get("exchtime")
    updated_at = (
        parse_angelone_timestamp_utc(ts_raw) if ts_raw not in (None, "") else datetime.now(UTC)
    )

    extensions: dict[str, Any] = {"exchange": "ANGELONE"}
    if exch:
        extensions["angelone_exchange"] = exch
    if tsym:
        extensions["tradingsymbol"] = tsym
    if uoid:
        extensions["uniqueorderid"] = uoid
    if row.get("variety"):
        extensions["variety"] = str(row["variety"]).strip().upper()
    if row.get("producttype"):
        extensions["product_type"] = str(row["producttype"]).strip().upper()
    if row.get("duration"):
        extensions["duration"] = str(row["duration"]).strip().upper()
    if tag_val:
        extensions["ordertag"] = tag_val
    if row.get("text"):
        extensions["status_text"] = str(row["text"]).strip()
    if ws_code:
        extensions["ws_order_status_code"] = ws_code

    return OrderSnapshot(
        route=route,
        account_id=account_id,
        symbol=canon_sym,
        order_id=oid,
        client_order_id=eff_coid,
        side=side,
        order_type=o_type,
        status=status,
        quantity=orig_qty,
        filled_quantity=filled_qty,
        quantity_unit="shares",
        price=price,
        avg_fill_price=avg_fill_px,
        position_effect=position_effect,
        strategy_id=strategy_id,
        updated_at_utc=updated_at,
        venue_extensions=extensions,
    )


class AngelOneDirectWriteProvider:
    """Single-attempt SmartAPI writer implementing L0 `DirectWriteProviderPort`."""

    def __init__(
        self,
        feed: AngelOneRequestDataStock | None = None,
        *,
        route: str = "ANGELONE___STK",
        max_tracked_orders: int = ANGELONE_MAX_TRACKED_ORDERS,
        spec_resolver: Callable[[str], InstrumentSpec | None] | None = None,
    ) -> None:
        self.route = str(route or "ANGELONE___STK").strip().upper()
        self._feed = (
            feed if feed is not None else AngelOneRequestDataStock(exchange_name=self.route)
        )
        self.execution_ids_trading_day_scoped: bool = False
        self._codec = AngelOneSymbolCodec("STK")
        self._spec_resolver = spec_resolver
        self._lock = threading.RLock()
        self._generation = 1
        self._seq = 0
        self._max_tracked_orders = max(16, int(max_tracked_orders))
        self._order_id_by_coid: OrderedDict[str, str] = OrderedDict()
        self._order_id_by_acct_coid: OrderedDict[tuple[str, str], str] = OrderedDict()
        self._order_id_by_tag: OrderedDict[tuple[str, str], str] = OrderedDict()
        self._tag_by_order_id: OrderedDict[str, tuple[str, str]] = OrderedDict()
        self._order_id_by_uoid: OrderedDict[str, str] = OrderedDict()
        self._uoid_by_order_id: OrderedDict[str, str] = OrderedDict()
        self._coid_by_order_id: OrderedDict[str, str] = OrderedDict()
        self._strategy_by_order_id: OrderedDict[str, str | None] = OrderedDict()
        self._last_order_by_id: OrderedDict[str, OrderSnapshot] = OrderedDict()

    @property
    def feed(self) -> AngelOneRequestDataStock:
        return self._feed

    def current_session_generation(self) -> int:
        with self._lock:
            return self._generation

    def bump_session_generation(self) -> int:
        with self._lock:
            self._generation += 1
            return self._generation

    def reserve_native_identity(
        self,
        *,
        account_id: str,
        client_order_id: str | None = None,
    ) -> NativeOrderIdentity:
        with self._lock:
            self._seq += 1
            coid = client_order_id or f"AO{self._seq:08d}"
            return NativeOrderIdentity(
                route=self.route,
                account_id=account_id,
                client_order_id=coid,
                execution_ids_trading_day_scoped=False,
            )

    def lookup_venue_order_id(
        self,
        identifier: str,
        *,
        account_id: str | None = None,
    ) -> str | None:
        with self._lock:
            if identifier in self._last_order_by_id:
                return identifier
            if identifier in self._order_id_by_uoid:
                return self._order_id_by_uoid[identifier]
            if account_id is not None:
                found = self._order_id_by_acct_coid.get((account_id, identifier))
                if found is not None:
                    return found
                exact_tag_oid = self._order_id_by_tag.get((account_id, identifier))
                if exact_tag_oid is not None:
                    return exact_tag_oid
                tag = derive_angelone_order_tag(identifier)
                if tag:
                    cand_oid = self._order_id_by_tag.get((account_id, tag))
                    if cand_oid is not None:
                        tracked_coid = self._coid_by_order_id.get(cand_oid)
                        if tracked_coid is None or tracked_coid in {identifier, tag}:
                            return cand_oid
                return None
            return self._order_id_by_coid.get(identifier)

    def lookup_unique_order_id(self, order_id_or_uoid: str) -> str | None:
        with self._lock:
            if order_id_or_uoid in self._uoid_by_order_id:
                return self._uoid_by_order_id[order_id_or_uoid]
            if order_id_or_uoid in self._order_id_by_uoid:
                return order_id_or_uoid
            return None

    def lookup_client_order_id(
        self,
        venue_order_id: str,
        *,
        unique_order_id: str | None = None,
        tag: str | None = None,
        account_id: str | None = None,
    ) -> str | None:
        with self._lock:
            coid = self._coid_by_order_id.get(str(venue_order_id))
            if coid is not None:
                return coid
            if unique_order_id and unique_order_id in self._order_id_by_uoid:
                oid = self._order_id_by_uoid[unique_order_id]
                coid = self._coid_by_order_id.get(oid)
                if coid is not None:
                    return coid
            if tag and account_id:
                oid_by_tag = self._order_id_by_tag.get((account_id, tag))
                if oid_by_tag is not None:
                    return self._coid_by_order_id.get(oid_by_tag)
            return tag

    def lookup_strategy_id(
        self, venue_order_id: str, *, unique_order_id: str | None = None
    ) -> str | None:
        with self._lock:
            if venue_order_id in self._strategy_by_order_id:
                return self._strategy_by_order_id[venue_order_id]
            if unique_order_id and unique_order_id in self._order_id_by_uoid:
                return self._strategy_by_order_id.get(self._order_id_by_uoid[unique_order_id])
            return None

    def lookup_tracked_order(
        self,
        *,
        order_id: str | None = None,
        client_order_id: str | None = None,
        account_id: str | None = None,
    ) -> OrderSnapshot | None:
        oid_clean = _clean_id(order_id)
        with self._lock:
            found: OrderSnapshot | None = None
            if oid_clean is not None:
                mapped_oid = self._order_id_by_uoid.get(oid_clean, oid_clean)
                found = self._last_order_by_id.get(mapped_oid)
            elif client_order_id:
                oid = self.lookup_venue_order_id(client_order_id, account_id=account_id)
                if oid is not None:
                    found = self._last_order_by_id.get(oid)
            if found is not None and account_id is not None and found.account_id != account_id:
                return None
            return found

    def _record_tracked_order(
        self,
        *,
        oid_str: str,
        uoid_str: str | None,
        coid_str: str,
        tag_str: str,
        snap: OrderSnapshot,
        strategy_id: str | None,
    ) -> None:
        acct_key = (snap.account_id, coid_str)
        with self._lock:
            self._order_id_by_coid[coid_str] = oid_str
            self._order_id_by_coid.move_to_end(coid_str)
            self._order_id_by_acct_coid[acct_key] = oid_str
            self._order_id_by_acct_coid.move_to_end(acct_key)
            if tag_str:
                tag_key = (snap.account_id, tag_str)
                self._order_id_by_tag[tag_key] = oid_str
                self._order_id_by_tag.move_to_end(tag_key)
                self._tag_by_order_id[oid_str] = tag_key
                self._tag_by_order_id.move_to_end(oid_str)
            if uoid_str:
                self._order_id_by_uoid[uoid_str] = oid_str
                self._order_id_by_uoid.move_to_end(uoid_str)
                self._uoid_by_order_id[oid_str] = uoid_str
                self._uoid_by_order_id.move_to_end(oid_str)
            self._coid_by_order_id[oid_str] = coid_str
            self._coid_by_order_id.move_to_end(oid_str)
            self._last_order_by_id[oid_str] = snap
            self._last_order_by_id.move_to_end(oid_str)
            if strategy_id is not None:
                self._strategy_by_order_id[oid_str] = strategy_id
                self._strategy_by_order_id.move_to_end(oid_str)

            while len(self._coid_by_order_id) > self._max_tracked_orders:
                evict_oid = next(
                    (
                        cand
                        for cand in self._coid_by_order_id
                        if (s := self._last_order_by_id.get(cand)) is None
                        or s.status not in _ACTIVE_STATUSES
                    ),
                    None,
                )
                if evict_oid is not None:
                    evicted_oid = evict_oid
                    evicted_coid = self._coid_by_order_id.pop(evicted_oid)
                else:
                    evicted_oid, evicted_coid = self._coid_by_order_id.popitem(last=False)
                evicted_snap = self._last_order_by_id.pop(evicted_oid, None)
                evicted_uoid = self._uoid_by_order_id.pop(evicted_oid, None)
                if evicted_uoid is not None:
                    self._order_id_by_uoid.pop(evicted_uoid, None)
                evicted_tag_key = self._tag_by_order_id.pop(evicted_oid, None)
                if (
                    evicted_tag_key is not None
                    and self._order_id_by_tag.get(evicted_tag_key) == evicted_oid
                ):
                    self._order_id_by_tag.pop(evicted_tag_key, None)
                self._strategy_by_order_id.pop(evicted_oid, None)
                if self._order_id_by_coid.get(evicted_coid) == evicted_oid:
                    self._order_id_by_coid.pop(evicted_coid, None)
                if evicted_snap is not None:
                    ev_acct = (evicted_snap.account_id, evicted_coid)
                    if self._order_id_by_acct_coid.get(ev_acct) == evicted_oid:
                        self._order_id_by_acct_coid.pop(ev_acct, None)

    def _reverse_trading_symbol_map(self) -> dict[str, str]:
        out: dict[str, str] = {}
        for canon, tsym in self._feed._trading_symbol_map.items():
            exch = canon.split(":", 1)[0]
            out[f"{exch}:{tsym}".upper()] = canon
            out.setdefault(tsym.upper(), canon)
        return out

    def _redact(self, msg: object) -> str:
        return redact_angelone_sensitive_data(str(msg), self._feed.credential_binding)

    def _reject(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        code: str,
        message: object,
    ) -> WriteOutcome:
        return WriteOutcome(
            status=WriteStatus.DEFINITE_REJECT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            error_code=code,
            error_message=self._redact(message),
        )

    def _unknown(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        code: str,
        message: object,
    ) -> WriteOutcome:
        return WriteOutcome(
            status=WriteStatus.EXECUTION_UNKNOWN,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            error_code=code,
            error_message=self._redact(message),
            execution_unknown=True,
        )

    def _classify_exception(
        self,
        exc: Exception,
        *,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
    ) -> WriteOutcome:
        if isinstance(exc, WriteAdmissionDeniedError):
            raise exc
        if isinstance(exc, AmbiguousWriteError):
            return self._unknown(grant, native_id, "EXECUTION_UNKNOWN", exc)
        if isinstance(exc, UnifiedRateLimitError):
            return self._reject(grant, native_id, "ANGELONE_9_OPS_RATE_LIMIT", exc)
        if isinstance(exc, RequestFailedError):
            extracted = extract_angelone_error_from_exception(
                exc, binding=self._feed.credential_binding
            )
            if extracted is not None:
                if extracted.execution_unknown:
                    return self._unknown(grant, native_id, extracted.code, extracted.message)
                return self._reject(grant, native_id, extracted.code, extracted.message)
            sc_raw = getattr(exc, "status_code", None)
            sc = sc_raw if (not isinstance(sc_raw, bool) and isinstance(sc_raw, int)) else None
            if sc is not None and (sc >= 500 or sc == 408):
                return self._unknown(grant, native_id, f"HTTP_{sc}", exc)
            return self._reject(
                grant,
                native_id,
                f"HTTP_{sc}" if sc else "WRITE_NOT_SENT",
                exc,
            )
        return self._unknown(grant, native_id, type(exc).__name__, exc)

    def _classify_payload(
        self,
        resp: Any,
        *,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
    ) -> tuple[Mapping[str, Any] | None, WriteOutcome | None]:
        payload = resp.get_input_data() if hasattr(resp, "get_input_data") else resp
        if not isinstance(payload, Mapping):
            return None, self._unknown(
                grant,
                native_id,
                "MALFORMED_WRITE_RESPONSE",
                "Non-mapping JSON payload returned by SmartAPI write endpoint",
            )
        if not is_angelone_payload_success(payload):
            classified = classify_angelone_error(payload, binding=self._feed.credential_binding)
            if classified is not None and classified.definite_reject:
                return None, self._reject(grant, native_id, classified.code, classified.message)
            return None, self._unknown(
                grant,
                native_id,
                classified.code if classified else "EXECUTION_UNKNOWN",
                classified.message if classified else "Unconfirmed SmartAPI write response",
            )
        return payload, None

    def _precheck(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> None:
        if grant.route != self.route:
            raise WriteAdmissionDeniedError(
                f"[{self.route}] WriteAdmissionGrant route mismatch: {grant.route!r}"
            )
        if not self._feed.is_connected():
            raise WriteAdmissionDeniedError(
                f"[{self.route}] Angel One feed is disconnected; cannot execute {operation!r}"
            )
        if not self._feed.has_credentials():
            raise WriteAdmissionDeniedError(
                f"[{self.route}] Missing or expired SmartAPI JWT credentials "
                f"(daily 00:00 IST midnight expiry) for {operation!r}"
            )
        if operation in {"cancel_all", "cancel_all_orders"}:
            raise CapabilityNotSupportedError(
                "[ANGELONE___STK] Official Angel One SmartAPI provides no bulk cancel_all endpoint"
            )
        if operation == "place_order":
            if not isinstance(request, OrderRequest):
                raise ContractError(f"[{self.route}] place_order requires OrderRequest")
            if request.time_in_force == TimeInForce.FOK:
                raise CapabilityNotSupportedError(
                    "[ANGELONE___STK] Official SmartAPI duration supports DAY and IOC only (no FOK)"
                )
            return
        if operation == "cancel_order":
            if not isinstance(request, CancelOrderRequest):
                raise ContractError(f"[{self.route}] cancel_order requires CancelOrderRequest")
            return
        if operation == "amend_order":
            if not isinstance(request, AmendOrderRequest):
                raise ContractError(f"[{self.route}] amend_order requires AmendOrderRequest")
            return
        if operation.startswith("raw:"):
            raw_method = operation[4:].strip()
            if raw_method not in _ALLOWED_RAW_WRITES:
                raise CapabilityNotSupportedError(
                    f"[{self.route}] Unsupported SmartAPI raw write method {raw_method!r}"
                )
            return
        raise CapabilityNotSupportedError(
            f"[{self.route}] Unsupported SmartAPI write operation {operation!r}"
        )

    def send_single_write(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> WriteOutcome:
        self._precheck(grant, operation, request)
        native_id = grant.consume(expected_generation=self.current_session_generation())

        if len(native_id.client_order_id) > ANGELONE_MAX_CLIENT_ORDER_ID_LEN:
            return self._reject(
                grant,
                native_id,
                "CLIENT_ORDER_ID_TOO_LONG",
                f"client_order_id exceeds {ANGELONE_MAX_CLIENT_ORDER_ID_LEN} characters",
            )

        if operation == "place_order" and isinstance(request, OrderRequest):
            return self._send_place_order(grant, native_id, request)
        if operation == "cancel_order" and isinstance(request, CancelOrderRequest):
            return self._send_cancel_order(grant, native_id, request)
        if operation == "amend_order" and isinstance(request, AmendOrderRequest):
            return self._send_amend_order(grant, native_id, request)
        if operation.startswith("raw:"):
            return self._send_raw_write(grant, native_id, operation[4:].strip(), request)

        raise CapabilityNotSupportedError(
            f"[{self.route}] Unsupported SmartAPI write operation {operation!r}"
        )

    @staticmethod
    def _validate_price_against_spec(
        price: Decimal | None,
        stop_price: Decimal | None,
        spec: InstrumentSpec | None,
    ) -> tuple[str, str] | None:
        if price is not None and price <= Decimal("0"):
            return ("AB9008", f"Order price must be > 0, got {price}")
        if stop_price is not None and stop_price <= Decimal("0"):
            return ("AB9009", f"Trigger price must be > 0, got {stop_price}")
        if spec is None or spec.tick_size <= Decimal("0"):
            return None
        if price is not None and (price % spec.tick_size) != Decimal("0"):
            return (
                "AB9008",
                f"Order price {price} is not aligned to tick_size {spec.tick_size}",
            )
        if stop_price is not None and (stop_price % spec.tick_size) != Decimal("0"):
            return (
                "AB9009",
                f"Trigger price {stop_price} is not aligned to tick_size {spec.tick_size}",
            )
        return None

    @staticmethod
    def _validate_disclosed_quantity(
        raw_value: Any,
        *,
        shares_int: int,
        canon_sym: str,
    ) -> tuple[int | None, tuple[str, str] | None]:
        if raw_value is None:
            return None, None
        if isinstance(raw_value, bool):
            return None, ("AB9007", "disclosed_quantity must not be a boolean")
        try:
            dec = to_decimal(raw_value, default=None)
        except ContractError as exc:
            return None, ("AB9007", str(exc))
        if dec < Decimal("0") or dec != dec.to_integral_value():
            return None, (
                "AB9007",
                f"disclosed_quantity must be a non-negative integer, got {dec}",
            )
        disc_int = int(dec)
        if disc_int > shares_int:
            return None, (
                "AB9007",
                f"disclosed_quantity {disc_int} cannot exceed order quantity {shares_int}",
            )
        exch = canon_sym.split(":", 1)[0]
        if disc_int > 0 and exch in {"NFO", "BFO"}:
            return None, (
                "AB9007",
                f"Disclosed quantity is prohibited on derivatives segment {exch}",
            )
        return disc_int, None

    def _resolve_trading_symbol_with_spec(
        self,
        canon_sym: str,
        *,
        explicit_tsym: str | None = None,
        spec: InstrumentSpec | None = None,
    ) -> str | None:
        if explicit_tsym and explicit_tsym.strip():
            self._feed.register_trading_symbol(canon_sym, explicit_tsym.strip())
            return explicit_tsym.strip()
        if spec is not None and spec.instrument_id.base_ccy:
            self._feed.register_trading_symbol(canon_sym, spec.instrument_id.base_ccy)
            return spec.instrument_id.base_ccy
        return None

    def _send_place_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: OrderRequest,
    ) -> WriteOutcome:
        ext = request.venue_extensions
        if request.post_only or request.order_type == OrderType.POST_ONLY:
            return self._reject(
                grant,
                native_id,
                "UNSUPPORTED_ORDER_TYPE",
                "[ANGELONE___STK] Angel One SmartAPI does not support post_only orders",
            )

        variety = str(ext.get("variety") or "").strip().upper()
        if variety == "ROBO" or str(ext.get("product_type") or "").strip().upper() == "BO":
            return self._reject(
                grant,
                native_id,
                "AB2002",
                "ROBO (Bracket Order) is blocked on Angel One SmartAPI (error AB2002)",
            )

        try:
            validate_angelone_quantity_unit(self.route, request)
            canon_sym = self._codec.to_canonical_symbol(request.symbol)
        except (UnsupportedQuantityConversionError, ContractError) as exc:
            return self._reject(grant, native_id, "AB1009", exc)

        duration = "IOC" if request.time_in_force == TimeInForce.IOC else "DAY"
        if duration == "IOC" and canon_sym.startswith("MCX:"):
            return self._reject(
                grant,
                native_id,
                "AB1008",
                "Official SmartAPI prohibits IOC orders for MCX commodities segment",
            )

        spec = self._spec_resolver(canon_sym) if self._spec_resolver is not None else None
        explicit_tsym = str(ext.get("tradingsymbol")).strip() if ext.get("tradingsymbol") else None
        tsym = self._resolve_trading_symbol_with_spec(
            canon_sym, explicit_tsym=explicit_tsym, spec=spec
        )

        try:
            shares_int = resolve_order_quantity_shares(request, spec)
            coid = request.client_order_id or native_id.client_order_id
            explicit_tag = (
                str(ext.get("ordertag")).strip() if ext.get("ordertag") is not None else None
            )
            tag_str = derive_angelone_order_tag(coid, explicit_tag=explicit_tag)
        except ContractError as exc:
            err_code = "AB4008" if "ordertag" in str(exc) else "AB9006"
            return self._reject(grant, native_id, err_code, exc)

        with self._lock:
            existing_oid = self._order_id_by_acct_coid.get((native_id.account_id, coid))
            existing_snap = (
                self._last_order_by_id.get(existing_oid) if existing_oid is not None else None
            )
        if existing_snap is not None and existing_snap.status in _ACTIVE_STATUSES:
            return self._reject(
                grant,
                native_id,
                "DUPLICATE_CLIENT_ORDER_ID",
                (
                    f"Active order {existing_snap.order_id} already exists for "
                    f"client_order_id {coid!r}"
                ),
            )

        disc_val, disc_err = self._validate_disclosed_quantity(
            ext.get("disclosed_quantity", 0),
            shares_int=shares_int,
            canon_sym=canon_sym,
        )
        if disc_err is not None:
            return self._reject(grant, native_id, disc_err[0], disc_err[1])

        if request.order_type == OrderType.LIMIT:
            if request.price is None or request.price <= Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "AB9008",
                    "LIMIT order requires positive price > 0",
                )
            ao_otype = "LIMIT"
            eff_variety = variety or "NORMAL"
            trig_px: Decimal | None = None
        elif request.order_type == OrderType.STOP_LIMIT:
            if request.price is None or request.price <= Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "AB9008",
                    "STOPLOSS_LIMIT order requires positive price > 0",
                )
            ao_otype = "STOPLOSS_LIMIT"
            eff_variety = variety or "STOPLOSS"
            trig_px = (
                request.stop_price
                if request.stop_price is not None
                else to_decimal(ext.get("trigger_price"), "0")
            )
            if trig_px <= Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "AB9009",
                    "STOPLOSS_LIMIT order requires stop_price / trigger_price > 0",
                )
        elif request.order_type == OrderType.STOP_MARKET:
            if request.price is not None:
                return self._reject(
                    grant,
                    native_id,
                    "AB9008",
                    "STOPLOSS_MARKET order must not specify a limit price",
                )
            ao_otype = "STOPLOSS_MARKET"
            eff_variety = variety or "STOPLOSS"
            trig_px = (
                request.stop_price
                if request.stop_price is not None
                else to_decimal(ext.get("trigger_price"), "0")
            )
            if trig_px <= Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "AB9009",
                    "STOPLOSS_MARKET order requires stop_price / trigger_price > 0",
                )
        elif request.order_type == OrderType.MARKET:
            if request.price is not None:
                return self._reject(
                    grant,
                    native_id,
                    "AB9008",
                    "MARKET order must not specify a limit price",
                )
            ao_otype = "MARKET"
            eff_variety = variety or "NORMAL"
            trig_px = None
        else:
            return self._reject(
                grant,
                native_id,
                "AB1008",
                f"Unsupported SmartAPI order_type {request.order_type!r}",
            )

        px_err = self._validate_price_against_spec(request.price, trig_px, spec)
        if px_err is not None:
            return self._reject(grant, native_id, px_err[0], px_err[1])

        product_type = str(ext.get("product_type") or "INTRADAY").strip().upper()

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.place_order(
                    symbol=canon_sym,
                    side=request.side.value,
                    quantity=shares_int,
                    order_type=ao_otype,
                    price=request.price if request.price is not None else Decimal("0"),
                    trigger_price=trig_px if trig_px is not None else Decimal("0"),
                    variety=eff_variety,
                    product_type=product_type,
                    duration=duration,
                    disclosed_quantity=disc_val if disc_val is not None else 0,
                    order_tag=tag_str,
                    scrip_consent=str(ext.get("scrip_consent") or "yes"),
                    trading_symbol=tsym,
                    client_order_id=coid,
                )
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "AB1008", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        raw_d = payload.get("data")
        data: Mapping[str, Any] = raw_d if isinstance(raw_d, Mapping) else {}
        oid = _clean_id(data.get("orderid"))
        uoid = _clean_id(data.get("uniqueorderid"))
        if oid is None and uoid is None:
            return self._unknown(
                grant,
                native_id,
                "MISSING_ORDER_ID",
                "SmartAPI placeOrder response omitted orderid and uniqueorderid",
            )
        eff_oid = oid or (uoid or "")

        # CRITICAL: Order status at placeOrder time is SUBMITTED, never fake FILLED,
        # and tracked snapshots are normalized to canonical `shares`!
        lot_sz = (
            spec.lot_size if spec is not None and spec.lot_size > Decimal("0") else Decimal("1")
        )
        snap = project_angelone_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=canon_sym,
            fallback_order_id=eff_oid,
            client_order_id=coid,
            strategy_id=request.strategy_id,
            fallback_side=request.side,
            fallback_order_type=request.order_type,
            fallback_qty=Decimal(shares_int),
            fallback_quantity_unit="shares",
            fallback_price=request.price,
            fallback_filled_qty=Decimal("0"),
            position_effect=request.position_effect,
            force_status=OrderLifecycleStatus.SUBMITTED,
            is_place_ack=True,
            symbol_by_trading_symbol=self._reverse_trading_symbol_map(),
            lot_size=lot_sz,
        )
        self._record_tracked_order(
            oid_str=eff_oid,
            uoid_str=uoid,
            coid_str=coid,
            tag_str=tag_str,
            snap=snap,
            strategy_id=request.strategy_id,
        )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_amend_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: AmendOrderRequest,
    ) -> WriteOutcome:
        raw_oid = _clean_id(request.order_id)
        target_oid = (
            self.lookup_venue_order_id(raw_oid, account_id=native_id.account_id) or raw_oid
            if raw_oid
            else (
                self.lookup_venue_order_id(request.client_order_id, account_id=native_id.account_id)
                if request.client_order_id
                else None
            )
        )
        if target_oid is None:
            return self._reject(
                grant,
                native_id,
                "AB1013",
                "SmartAPI modifyOrder requires orderid (or tracked client_order_id)",
            )

        if request.quantity_unit is not None and request.quantity_unit not in {"shares", "lots"}:
            return self._reject(
                grant,
                native_id,
                "AB9006",
                f"Unsupported quantity_unit {request.quantity_unit!r}; expected 'shares' or 'lots'",
            )

        try:
            canon_sym = self._codec.to_canonical_symbol(request.symbol)
        except ContractError as exc:
            return self._reject(grant, native_id, "AB1009", exc)

        prior = self.lookup_tracked_order(
            order_id=target_oid,
            client_order_id=request.client_order_id,
            account_id=native_id.account_id,
        )
        if prior is not None:
            if canon_sym != prior.symbol:
                return self._reject(
                    grant,
                    native_id,
                    "ORDER_SYMBOL_MISMATCH",
                    f"Amend symbol {canon_sym!r} != tracked order symbol {prior.symbol!r}",
                )
            if prior.status not in _ACTIVE_STATUSES:
                return self._reject(
                    grant,
                    native_id,
                    "AB1014",
                    f"Cannot amend order {target_oid} in terminal status {prior.status.value}",
                )

        ext = request.venue_extensions
        spec = self._spec_resolver(canon_sym) if self._spec_resolver is not None else None
        explicit_tsym = (
            str(ext.get("tradingsymbol")).strip()
            if ext.get("tradingsymbol")
            else (
                str(prior.venue_extensions.get("tradingsymbol")).strip()
                if prior is not None and prior.venue_extensions.get("tradingsymbol")
                else None
            )
        )
        tsym = self._resolve_trading_symbol_with_spec(
            canon_sym, explicit_tsym=explicit_tsym, spec=spec
        )

        # Fetch order details (idempotent read) if prior order lacks price/quantity/tradingsymbol
        remote_row: Mapping[str, Any] = {}
        uoid = self.lookup_unique_order_id(target_oid)
        if prior is None and uoid is not None:
            try:
                det_raw = self._feed.get_order_details(uoid, symbol=canon_sym).get_input_data()
                if is_angelone_payload_success(det_raw):
                    remote_row, _ = extract_angelone_order_row(det_raw, target_order_id=target_oid)
            except Exception:
                remote_row = {}

        eff_price: Decimal | None
        if request.new_price is not None:
            eff_price = request.new_price
        elif prior is not None and prior.price is not None:
            eff_price = prior.price
        elif remote_row.get("price") not in (None, ""):
            rem_px = to_decimal(remote_row.get("price"), "0")
            eff_price = rem_px if rem_px > Decimal("0") else None
        else:
            eff_price = None

        lot_size = (
            spec.lot_size if spec is not None and spec.lot_size > Decimal("0") else Decimal("1")
        )
        if request.new_quantity is not None:
            eff_qty = request.new_quantity
            q_unit: QuantityUnit = (
                request.quantity_unit if request.quantity_unit is not None else "shares"
            )
        elif prior is not None:
            eff_qty = prior.quantity
            q_unit = prior.quantity_unit
        else:
            eff_qty = to_decimal(remote_row.get("quantity"), "0")
            q_unit = "shares"

        if eff_qty <= Decimal("0") or eff_qty != eff_qty.to_integral_value():
            return self._reject(
                grant,
                native_id,
                "AB9006",
                f"Amended quantity must be a positive integer, got {eff_qty}",
            )

        if q_unit == "lots":
            shares_int = int(eff_qty * lot_size)
        else:
            if (eff_qty % lot_size) != Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "AB9006",
                    f"Amended quantity {eff_qty} is not a multiple of lot_size {lot_size}",
                )
            shares_int = int(eff_qty)

        shares_dec = Decimal(shares_int)
        if spec is not None and spec.max_qty is not None and shares_dec > spec.max_qty:
            return self._reject(
                grant,
                native_id,
                "AB9006",
                f"Amended quantity {shares_dec} exceeds max_qty {spec.max_qty}",
            )
        prior_filled_shares = Decimal("0")
        if prior is not None and prior.filled_quantity > Decimal("0"):
            prior_filled_shares = (
                prior.filled_quantity * lot_size
                if prior.quantity_unit == "lots"
                else prior.filled_quantity
            )
            if shares_dec < prior_filled_shares:
                return self._reject(
                    grant,
                    native_id,
                    "AB9006",
                    f"Amended quantity {shares_dec} < filled_quantity {prior_filled_shares}",
                )

        variety = (
            str(
                ext.get("variety")
                or remote_row.get("variety")
                or (prior.venue_extensions.get("variety") if prior else "")
                or "NORMAL"
            )
            .strip()
            .upper()
        )
        product_type = (
            str(
                ext.get("product_type")
                or remote_row.get("producttype")
                or (prior.venue_extensions.get("product_type") if prior else "")
                or "INTRADAY"
            )
            .strip()
            .upper()
        )
        if variety == "ROBO" or product_type == "BO":
            return self._reject(
                grant,
                native_id,
                "AB2002",
                "ROBO (Bracket Order) is blocked on Angel One SmartAPI (error AB2002)",
            )
        duration = (
            str(
                ext.get("duration")
                or remote_row.get("duration")
                or (prior.venue_extensions.get("duration") if prior else "")
                or "DAY"
            )
            .strip()
            .upper()
        )
        if duration == "IOC" and canon_sym.startswith("MCX:"):
            return self._reject(
                grant,
                native_id,
                "AB1008",
                "Official SmartAPI prohibits IOC orders for MCX commodities segment",
            )
        raw_otype = (
            str(
                ext.get("new_order_type")
                or remote_row.get("ordertype")
                or (prior.order_type.value if prior is not None else "LIMIT")
            )
            .strip()
            .upper()
        )
        otype_map = {
            "STOP_LIMIT": "STOPLOSS_LIMIT",
            "STOP_MARKET": "STOPLOSS_MARKET",
        }
        new_otype = otype_map.get(raw_otype, raw_otype)

        if new_otype in {"LIMIT", "STOPLOSS_LIMIT"} and (
            eff_price is None or eff_price <= Decimal("0")
        ):
            return self._reject(
                grant,
                native_id,
                "AB9008",
                f"{new_otype} modification requires positive price > 0",
            )

        new_trig_dec: Decimal | None = (
            to_decimal(ext["new_trigger_price"], "0")
            if ext.get("new_trigger_price") is not None
            else None
        )
        if (
            new_otype in {"STOPLOSS_LIMIT", "STOPLOSS_MARKET"}
            and new_trig_dec is not None
            and new_trig_dec <= Decimal("0")
        ):
            return self._reject(
                grant,
                native_id,
                "AB9009",
                f"{new_otype} modification requires new_trigger_price > 0",
            )

        px_err = self._validate_price_against_spec(
            eff_price if new_otype in {"LIMIT", "STOPLOSS_LIMIT"} else None,
            new_trig_dec,
            spec,
        )
        if px_err is not None:
            return self._reject(grant, native_id, px_err[0], px_err[1])

        disc_val, disc_err = self._validate_disclosed_quantity(
            ext.get("new_disclosed_quantity"),
            shares_int=shares_int,
            canon_sym=canon_sym,
        )
        if disc_err is not None:
            return self._reject(grant, native_id, disc_err[0], disc_err[1])

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.modify_order(
                    order_id=target_oid,
                    symbol=canon_sym,
                    quantity=shares_int,
                    price=eff_price if eff_price is not None else Decimal("0"),
                    order_type=new_otype,
                    variety=variety,
                    product_type=product_type,
                    duration=duration,
                    trigger_price=new_trig_dec,
                    disclosed_quantity=disc_val,
                    trading_symbol=tsym,
                )
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "AB1008", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        raw_d = payload.get("data")
        data: Mapping[str, Any] = raw_d if isinstance(raw_d, Mapping) else {}
        resp_uoid = _clean_id(data.get("uniqueorderid")) or uoid
        coid_out = (
            request.client_order_id
            or (prior.client_order_id if prior is not None else None)
            or self.lookup_client_order_id(target_oid, unique_order_id=resp_uoid)
        )
        strat_out = (
            request.strategy_id
            or (prior.strategy_id if prior is not None else None)
            or self.lookup_strategy_id(target_oid, unique_order_id=resp_uoid)
        )
        snap = project_angelone_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=canon_sym,
            fallback_order_id=target_oid,
            client_order_id=coid_out,
            strategy_id=strat_out,
            fallback_side=prior.side if prior is not None else OrderSide.BUY,
            fallback_order_type=prior.order_type if prior is not None else OrderType.LIMIT,
            fallback_qty=shares_dec,
            fallback_quantity_unit="shares",
            fallback_price=eff_price,
            fallback_filled_qty=prior_filled_shares,
            fallback_avg_fill_price=prior.avg_fill_price if prior is not None else None,
            position_effect=prior.position_effect if prior is not None else PositionEffect.AUTO,
            force_status=prior.status if prior is not None else OrderLifecycleStatus.OPEN,
            symbol_by_trading_symbol=self._reverse_trading_symbol_map(),
            lot_size=lot_size,
        )
        self._record_tracked_order(
            oid_str=target_oid,
            uoid_str=resp_uoid,
            coid_str=coid_out or native_id.client_order_id,
            tag_str=str(snap.venue_extensions.get("ordertag") or ""),
            snap=snap,
            strategy_id=strat_out,
        )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_cancel_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: CancelOrderRequest,
    ) -> WriteOutcome:
        raw_oid = _clean_id(request.order_id)
        target_oid = (
            self.lookup_venue_order_id(raw_oid, account_id=native_id.account_id) or raw_oid
            if raw_oid
            else (
                self.lookup_venue_order_id(request.client_order_id, account_id=native_id.account_id)
                if request.client_order_id
                else None
            )
        )
        if target_oid is None:
            return self._reject(
                grant,
                native_id,
                "AB1013",
                "SmartAPI cancelOrder requires orderid (or tracked client_order_id)",
            )

        prior = self.lookup_tracked_order(
            order_id=target_oid,
            client_order_id=request.client_order_id,
            account_id=native_id.account_id,
        )
        cancel_canon: str | None = None
        if request.symbol and str(request.symbol).strip():
            try:
                cancel_canon = self._codec.to_canonical_symbol(request.symbol)
            except ContractError as exc:
                return self._reject(grant, native_id, "AB1009", exc)

        if prior is not None:
            if cancel_canon is not None and cancel_canon != prior.symbol:
                return self._reject(
                    grant,
                    native_id,
                    "ORDER_SYMBOL_MISMATCH",
                    f"Cancel symbol {cancel_canon!r} != tracked order symbol {prior.symbol!r}",
                )
            if prior.status not in _ACTIVE_STATUSES:
                return self._reject(
                    grant,
                    native_id,
                    "AB1014",
                    f"Cannot cancel order {target_oid} in terminal status {prior.status.value}",
                )
            sym_fb = prior.symbol
        else:
            if cancel_canon is None:
                return self._reject(
                    grant,
                    native_id,
                    "AB1009",
                    "SmartAPI cancelOrder for untracked order requires canonical symbol",
                )
            sym_fb = cancel_canon

        variety = (
            str(
                request.venue_extensions.get("variety")
                or (prior.venue_extensions.get("variety") if prior else "")
                or "NORMAL"
            )
            .strip()
            .upper()
        )
        if variety == "ROBO":
            return self._reject(
                grant,
                native_id,
                "AB2002",
                "ROBO (Bracket Order) is blocked on Angel One SmartAPI (error AB2002)",
            )

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.cancel_order(
                    sym_fb,
                    target_oid,
                    variety=variety,
                )
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "AB1013", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        raw_d = payload.get("data")
        data: Mapping[str, Any] = raw_d if isinstance(raw_d, Mapping) else {}
        resp_uoid = _clean_id(data.get("uniqueorderid")) or self.lookup_unique_order_id(target_oid)
        coid_out = (
            request.client_order_id
            or (prior.client_order_id if prior is not None else None)
            or self.lookup_client_order_id(target_oid, unique_order_id=resp_uoid)
        )
        strat_out = (
            request.strategy_id
            or (prior.strategy_id if prior is not None else None)
            or self.lookup_strategy_id(target_oid, unique_order_id=resp_uoid)
        )
        spec = self._spec_resolver(sym_fb) if self._spec_resolver is not None else None
        lot_sz = (
            spec.lot_size if spec is not None and spec.lot_size > Decimal("0") else Decimal("1")
        )
        snap = project_angelone_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=sym_fb,
            fallback_order_id=target_oid,
            client_order_id=coid_out,
            strategy_id=strat_out,
            fallback_side=prior.side if prior is not None else OrderSide.BUY,
            fallback_order_type=prior.order_type if prior is not None else OrderType.LIMIT,
            fallback_qty=prior.quantity if prior is not None else Decimal("0"),
            fallback_quantity_unit=prior.quantity_unit if prior is not None else "shares",
            fallback_price=prior.price if prior is not None else None,
            fallback_filled_qty=prior.filled_quantity if prior is not None else Decimal("0"),
            fallback_avg_fill_price=prior.avg_fill_price if prior is not None else None,
            position_effect=prior.position_effect if prior is not None else PositionEffect.AUTO,
            force_status=OrderLifecycleStatus.CANCELED,
            symbol_by_trading_symbol=self._reverse_trading_symbol_map(),
            lot_size=lot_sz,
        )
        self._record_tracked_order(
            oid_str=target_oid,
            uoid_str=resp_uoid,
            coid_str=coid_out or native_id.client_order_id,
            tag_str=str(snap.venue_extensions.get("ordertag") or ""),
            snap=snap,
            strategy_id=strat_out,
        )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_raw_write(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        raw_method: str,
        request: object,
    ) -> WriteOutcome:
        target_fn = getattr(self._feed, raw_method, None)
        if not callable(target_fn):
            raise CapabilityNotSupportedError(
                f"[{self.route}] Raw write method {raw_method!r} is not available"
            )
        call_args: tuple[Any, ...] = ()
        call_kwargs: dict[str, Any] = {}
        if isinstance(request, tuple) and len(request) == 3:
            _name, raw_args, raw_kwargs = request
            if not isinstance(raw_args, tuple | list) or not isinstance(raw_kwargs, Mapping):
                return self._reject(
                    grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Malformed 3-tuple envelope"
                )
            call_args = tuple(raw_args)
            call_kwargs = {str(k): v for k, v in raw_kwargs.items()}
        elif isinstance(request, tuple) and len(request) == 2:
            raw_args, raw_kwargs = request
            if not isinstance(raw_args, tuple | list) or not isinstance(raw_kwargs, Mapping):
                return self._reject(
                    grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Malformed 2-tuple envelope"
                )
            call_args = tuple(raw_args)
            call_kwargs = {str(k): v for k, v in raw_kwargs.items()}
        elif isinstance(request, Mapping):
            call_kwargs = {str(k): v for k, v in request.items()}
        elif request is not None:
            return self._reject(
                grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Unsupported raw request type"
            )

        try:
            inspect.signature(target_fn).bind(*call_args, **call_kwargs)
        except TypeError as sig_exc:
            return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", sig_exc)

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = target_fn(*call_args, **call_kwargs)
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (json.JSONDecodeError, UnicodeError) as dec_exc:
                if wire_state.entered:
                    return self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", dec_exc)
                return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", dec_exc)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=None,
        )


def create_angelone_direct_write_provider(
    feed: AngelOneRequestDataStock | None = None,
    *,
    route: str = "ANGELONE___STK",
    spec_resolver: Callable[[str], InstrumentSpec | None] | None = None,
) -> AngelOneDirectWriteProvider:
    """Factory bound to `RouteDescriptor.direct_write_provider_ref`."""
    return AngelOneDirectWriteProvider(feed, route=route, spec_resolver=spec_resolver)
