"""Explicitly isolated local paper simulation mixin for `AngelOneLiveRouteDriver`.

IMPORTANT EVIDENCE BOUNDARY:
- This module is ONLY active when `execution_backend == "local_paper"` (`environment == "paper"`).
- Angel One SmartAPI provides NO public broker-hosted paper/sandbox/UAT server. Every snapshot
  emitted here carries `venue_extensions["execution_backend"] = "local_paper"` and
  `venue_extensions["simulated"] = True` so local paper state is NEVER mistaken for real SmartAPI.
- Unlike the legacy fake `gateway/adapter.py` (which immediately marked every `place_order` as
  `"filled"` at hardcoded `SBIN=840.0`), resting `LIMIT` orders stay `OrderLifecycleStatus.OPEN`
  unless their limit price crosses an explicitly seeded BBO (`seed_ticker`), and SmartAPI domain
  invariants (`ordertag < 20` chars `AB4008`, `ROBO` blocked `AB2002`, `IOC` prohibited on `MCX`,
  `DAY`/`IOC` only, tick/lot alignment, short-margin reservation, atomic amend margin locking) are
  enforced identically to `venue_live`.
"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal

from bt_api_base.contracts.errors import ContractError, UnsupportedQuantityConversionError
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    FillSnapshot,
    InstrumentSpec,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    OrderType,
    PositionSnapshot,
    TickerSnapshot,
    TimeInForce,
)
from bt_api_base.contracts.plugins import RouteDescriptor
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
    WriteStatus,
)

from bt_api_angelone.normalization import (
    derive_angelone_order_tag,
    resolve_order_quantity_shares,
    to_decimal,
    validate_angelone_quantity_unit,
)

__all__ = [
    "ACTIVE_PAPER_STATUSES",
    "DEFAULT_PAPER_REF_PRICES_INR",
    "MAX_PAPER_LEDGER_HISTORY",
    "AngelOnePaperExecutionMixin",
]

MAX_PAPER_LEDGER_HISTORY = 16_384

ACTIVE_PAPER_STATUSES: frozenset[OrderLifecycleStatus] = frozenset(
    {
        OrderLifecycleStatus.SUBMITTED,
        OrderLifecycleStatus.OPEN,
        OrderLifecycleStatus.PARTIALLY_FILLED,
    }
)

_SUPPORTED_PAPER_ORDER_TYPES: frozenset[OrderType] = frozenset(
    {
        OrderType.LIMIT,
        OrderType.MARKET,
        OrderType.STOP_LIMIT,
        OrderType.STOP_MARKET,
    }
)

DEFAULT_PAPER_REF_PRICES_INR: dict[str, str] = {
    "NSE:3045": "568.25",
    "NSE:2885": "2950.00",
    "NSE:3499": "152.40",
    "NSE:1594": "1845.00",
    "NSE:11536": "3980.00",
    "NSE:4963": "1260.00",
    "NSE:1660": "485.00",
    "BSE:500112": "568.20",
    "NFO:58662": "24150.00",
    "MCX:234230": "6420.00",
    "CDS:1234": "84.2500",
}


def _to_shares(qty: Decimal, quantity_unit: str, spec: InstrumentSpec) -> Decimal:
    lot = spec.lot_size if spec.lot_size > Decimal("0") else Decimal("1")
    return qty * lot if quantity_unit == "lots" else qty


def _extract_paper_mark_price(ticker: TickerSnapshot) -> Decimal | None:
    if ticker.last_price is not None and ticker.last_price > Decimal("0"):
        return ticker.last_price
    if ticker.bid_price is not None and ticker.ask_price is not None:
        return (ticker.bid_price + ticker.ask_price) / Decimal("2")
    return ticker.bid_price or ticker.ask_price


def _validate_paper_disclosed_qty(
    raw_disc: Any,
    *,
    shares_int: int,
    canon_symbol: str,
) -> tuple[str, str] | None:
    if raw_disc is None:
        return None
    if isinstance(raw_disc, bool):
        return ("AB9007", "disclosed_quantity must be an integer, not bool")
    disc_dec = to_decimal(raw_disc, "NaN")
    if not disc_dec.is_finite() or disc_dec != disc_dec.to_integral_value():
        return ("AB9007", f"disclosed_quantity must be an integer, got {raw_disc!r}")
    disc_int = int(disc_dec)
    if disc_int < 0 or disc_int > shares_int:
        return (
            "AB9007",
            f"disclosed_quantity {disc_int} must be within 0..{shares_int}",
        )
    exch = canon_symbol.split(":", 1)[0]
    if disc_int > 0 and exch in {"NFO", "BFO"}:
        return ("AB9007", f"disclosed_quantity is not permitted on {exch} F&O segment")
    return None


class AngelOnePaperExecutionMixin:
    """Deterministic INR local paper ledger strictly isolated from `venue_live`."""

    descriptor: RouteDescriptor
    _lock: Any
    _initial_inr: Decimal
    _paper_balances: dict[str, dict[str, Decimal]]
    _paper_locked_by_oid: dict[str, tuple[str, Decimal]]
    _paper_orders: OrderedDict[str, OrderSnapshot]
    _paper_order_id_by_coid: dict[tuple[str, str], str]
    _paper_fills: list[FillSnapshot]
    _paper_positions: dict[tuple[str, str], PositionSnapshot]
    _paper_seq: int
    _tickers: OrderedDict[str, TickerSnapshot]
    canonical_symbol: Callable[[str], str]
    get_instrument_spec: Callable[[str], InstrumentSpec]
    _emit_event: Callable[..., None]

    def _short_margin_store_locked(self) -> dict[tuple[str, str], Decimal]:
        store: dict[tuple[str, str], Decimal] = self.__dict__.setdefault(
            "_paper_short_margin_by_pos", {}
        )
        return store

    def _ensure_paper_account_locked(self, account_id: str) -> dict[str, Decimal]:
        if account_id not in self._paper_balances:
            self._paper_balances[account_id] = {
                "free": self._initial_inr,
                "locked": Decimal("0"),
            }
        return self._paper_balances[account_id]

    def _release_paper_order_lock_locked(self, order_id: str) -> None:
        locked_entry = self._paper_locked_by_oid.pop(order_id, None)
        if locked_entry is None:
            return
        acct_id, locked_amt = locked_entry
        bal = self._ensure_paper_account_locked(acct_id)
        release = min(bal["locked"], locked_amt)
        bal["locked"] -= release
        bal["free"] += release

    def _prune_paper_history_locked(
        self,
        max_history: int = MAX_PAPER_LEDGER_HISTORY,
    ) -> None:
        cap = max(16, int(max_history))
        if len(self._paper_fills) > cap:
            del self._paper_fills[:-cap]
        if len(self._paper_orders) <= cap:
            return
        excess = len(self._paper_orders) - cap
        evict_ids: list[str] = []
        for oid, snap in self._paper_orders.items():
            if snap.status not in ACTIVE_PAPER_STATUSES:
                evict_ids.append(oid)
                if len(evict_ids) >= excess:
                    break
        for oid in evict_ids:
            removed = self._paper_orders.pop(oid, None)
            self._paper_locked_by_oid.pop(oid, None)
            if removed is not None and removed.client_order_id:
                coid_key = (removed.account_id, removed.client_order_id)
                if self._paper_order_id_by_coid.get(coid_key) == oid:
                    self._paper_order_id_by_coid.pop(coid_key, None)

    def _resolve_reference_bbo_locked(
        self,
        canon_symbol: str,
        spec: InstrumentSpec,
    ) -> tuple[TickerSnapshot | None, Decimal, Decimal, Decimal]:
        seeded = self._tickers.get(canon_symbol)
        default_ref = to_decimal(DEFAULT_PAPER_REF_PRICES_INR.get(canon_symbol, "100.00"), "100.00")
        if seeded is not None:
            last_px = seeded.last_price or seeded.ask_price or seeded.bid_price or default_ref
            bid_px = seeded.bid_price or last_px
            ask_px = seeded.ask_price or last_px
            return seeded, last_px, bid_px, ask_px
        bid_px = max(spec.tick_size, default_ref - spec.tick_size)
        ask_px = default_ref + spec.tick_size
        return None, default_ref, bid_px, ask_px

    def _active_resting_sell_shares_locked(
        self,
        account_id: str,
        canon_symbol: str,
        spec: InstrumentSpec,
        *,
        exclude_order_id: str | None = None,
    ) -> Decimal:
        total = Decimal("0")
        for oid, snap in self._paper_orders.items():
            if (
                oid == exclude_order_id
                or snap.account_id != account_id
                or snap.symbol != canon_symbol
                or snap.side != OrderSide.SELL
                or snap.status not in ACTIVE_PAPER_STATUSES
            ):
                continue
            rem_qty = max(Decimal("0"), snap.quantity - snap.filled_quantity)
            total += _to_shares(rem_qty, snap.quantity_unit, spec)
        return total

    def _compute_required_order_margin_locked(
        self,
        *,
        account_id: str,
        canon_symbol: str,
        side: OrderSide,
        order_type: OrderType,
        rem_shares: Decimal,
        limit_price: Decimal | None,
        stop_price: Decimal | None,
        bid_px: Decimal,
        ask_px: Decimal,
        spec: InstrumentSpec,
        exclude_order_id: str | None = None,
    ) -> Decimal:
        if rem_shares <= Decimal("0"):
            return Decimal("0")
        pos_key = (account_id, canon_symbol)
        existing_pos = self._paper_positions.get(pos_key)
        pos_shares = (
            _to_shares(existing_pos.quantity, existing_pos.quantity_unit, spec)
            if existing_pos is not None
            else Decimal("0")
        )

        if side == OrderSide.BUY:
            if order_type in {OrderType.LIMIT, OrderType.STOP_LIMIT} and limit_price is not None:
                ref_px = limit_price
            elif order_type == OrderType.STOP_MARKET and stop_price is not None:
                ref_px = max(stop_price, ask_px)
            else:
                ref_px = ask_px
            short_shares = (
                pos_shares
                if (existing_pos is not None and existing_pos.position_side == "SHORT")
                else Decimal("0")
            )
            cover_shares = min(rem_shares, short_shares)
            open_long_shares = max(Decimal("0"), rem_shares - cover_shares)
            short_entry = (
                existing_pos.avg_entry_price
                if (existing_pos is not None and existing_pos.avg_entry_price is not None)
                else ref_px
            )
            cover_loss_buffer = max(Decimal("0"), ref_px - short_entry) * cover_shares
            return ((ref_px * open_long_shares) + cover_loss_buffer).quantize(Decimal("0.01"))

        # SELL: shares backed by unencumbered LONG inventory require 0 extra margin;
        # net-short opening shares reserve 100% notional margin so naked shorts cannot mint cash.
        long_shares = (
            pos_shares
            if (existing_pos is not None and existing_pos.position_side == "LONG")
            else Decimal("0")
        )
        encumbered_long = self._active_resting_sell_shares_locked(
            account_id,
            canon_symbol,
            spec,
            exclude_order_id=exclude_order_id,
        )
        free_long = max(Decimal("0"), long_shares - encumbered_long)
        short_open_shares = max(Decimal("0"), rem_shares - free_long)
        if short_open_shares <= Decimal("0"):
            return Decimal("0")
        short_ref_px = max(
            limit_price or Decimal("0"),
            stop_price or Decimal("0"),
            bid_px,
        )
        return (short_ref_px * short_open_shares).quantize(Decimal("0.01"))

    def _apply_paper_fill_locked(
        self,
        *,
        order: OrderSnapshot,
        fill_price: Decimal,
        fill_qty: Decimal,
        now_utc: datetime,
    ) -> tuple[OrderSnapshot, FillSnapshot, PositionSnapshot]:
        self._paper_seq += 1
        spec = self.get_instrument_spec(order.symbol)
        bal = self._ensure_paper_account_locked(order.account_id)
        short_margins = self._short_margin_store_locked()

        # Recycle order's resting reservation back into free before settling fill delta
        self._release_paper_order_lock_locked(order.order_id)

        fill_shares = _to_shares(fill_qty, order.quantity_unit, spec)
        pos_key = (order.account_id, order.symbol)
        existing_pos = self._paper_positions.get(pos_key)
        signed_existing_shares = Decimal("0")
        prev_avg = fill_price
        if existing_pos is not None:
            prev_avg = existing_pos.avg_entry_price or fill_price
            ex_shares = _to_shares(existing_pos.quantity, existing_pos.quantity_unit, spec)
            signed_existing_shares = (
                ex_shares if existing_pos.position_side != "SHORT" else -ex_shares
            )

        if order.side == OrderSide.BUY:
            cover_shares = min(fill_shares, max(Decimal("0"), -signed_existing_shares))
            if cover_shares > Decimal("0"):
                tot_short = -signed_existing_shares
                tot_locked = short_margins.get(
                    pos_key, (prev_avg * tot_short).quantize(Decimal("0.01"))
                )
                rel_margin = (
                    tot_locked
                    if cover_shares >= tot_short
                    else (tot_locked * cover_shares / tot_short).quantize(Decimal("0.01"))
                )
                rel_actual = min(bal["locked"], rel_margin)
                realized_pnl = ((prev_avg - fill_price) * cover_shares).quantize(Decimal("0.01"))
                bal["locked"] -= rel_actual
                bal["free"] += rel_actual + realized_pnl
                rem_short_lock = max(Decimal("0"), tot_locked - rel_margin)
                if rem_short_lock > Decimal("0"):
                    short_margins[pos_key] = rem_short_lock
                else:
                    short_margins.pop(pos_key, None)

            open_long_shares = fill_shares - cover_shares
            if open_long_shares > Decimal("0"):
                long_cost = (fill_price * open_long_shares).quantize(Decimal("0.01"))
                bal["free"] -= long_cost
        else:
            close_long_shares = min(fill_shares, max(Decimal("0"), signed_existing_shares))
            if close_long_shares > Decimal("0"):
                proceeds = (fill_price * close_long_shares).quantize(Decimal("0.01"))
                bal["free"] += proceeds

            open_short_shares = fill_shares - close_long_shares
            if open_short_shares > Decimal("0"):
                short_lock = (fill_price * open_short_shares).quantize(Decimal("0.01"))
                bal["free"] -= short_lock
                bal["locked"] += short_lock
                short_margins[pos_key] = short_margins.get(pos_key, Decimal("0")) + short_lock

        delta_shares = fill_shares if order.side == OrderSide.BUY else -fill_shares
        new_signed_shares = signed_existing_shares + delta_shares

        new_side: Literal["LONG", "SHORT", "NET"]
        if new_signed_shares == Decimal("0"):
            new_side = "NET"
            new_avg = Decimal("0")
            short_margins.pop(pos_key, None)
        elif (signed_existing_shares >= Decimal("0") and delta_shares > Decimal("0")) or (
            signed_existing_shares <= Decimal("0") and delta_shares < Decimal("0")
        ):
            new_side = "LONG" if new_signed_shares > Decimal("0") else "SHORT"
            total_abs = abs(signed_existing_shares) + abs(delta_shares)
            new_avg = (
                (abs(signed_existing_shares) * prev_avg) + (abs(delta_shares) * fill_price)
            ) / total_abs
        else:
            new_side = "LONG" if new_signed_shares > Decimal("0") else "SHORT"
            new_avg = (
                prev_avg
                if (signed_existing_shares * new_signed_shares) > Decimal("0")
                else fill_price
            )

        lot = spec.lot_size if spec.lot_size > Decimal("0") else Decimal("1")
        pos_qty_out = (
            abs(new_signed_shares) / lot
            if order.quantity_unit == "lots"
            else abs(new_signed_shares)
        )
        pos_snap = PositionSnapshot(
            route=self.descriptor.route_key,
            account_id=order.account_id,
            symbol=order.symbol,
            position_side=new_side,
            quantity=pos_qty_out,
            quantity_unit=order.quantity_unit,
            avg_entry_price=new_avg if new_signed_shares != Decimal("0") else None,
            mark_price=fill_price,
            unrealized_pnl=Decimal("0"),
            strategy_id=order.strategy_id,
            observed_at_utc=now_utc,
            venue_extensions={
                "exchange": "ANGELONE",
                "execution_backend": "local_paper",
                "simulated": True,
            },
        )
        if new_signed_shares == Decimal("0"):
            self._paper_positions.pop(pos_key, None)
        else:
            self._paper_positions[pos_key] = pos_snap

        prev_filled = order.filled_quantity
        prev_fill_px = order.avg_fill_price or fill_price
        cum_filled = min(order.quantity, prev_filled + fill_qty)
        if prev_filled > Decimal("0") and cum_filled > Decimal("0"):
            weighted_avg = ((prev_filled * prev_fill_px) + (fill_qty * fill_price)) / cum_filled
        else:
            weighted_avg = fill_price
        new_status = (
            OrderLifecycleStatus.FILLED
            if cum_filled >= order.quantity
            else OrderLifecycleStatus.PARTIALLY_FILLED
        )

        filled_order = OrderSnapshot(
            route=order.route,
            account_id=order.account_id,
            symbol=order.symbol,
            order_id=order.order_id,
            client_order_id=order.client_order_id,
            side=order.side,
            order_type=order.order_type,
            status=new_status,
            quantity=order.quantity,
            filled_quantity=cum_filled,
            quantity_unit=order.quantity_unit,
            price=order.price,
            avg_fill_price=weighted_avg,
            position_effect=order.position_effect,
            strategy_id=order.strategy_id,
            updated_at_utc=now_utc,
            venue_extensions={
                **dict(order.venue_extensions),
                "execution_backend": "local_paper",
                "simulated": True,
            },
        )
        self._paper_orders[filled_order.order_id] = filled_order

        fill_snap = FillSnapshot(
            route=self.descriptor.route_key,
            account_id=order.account_id,
            symbol=order.symbol,
            fill_id=f"PAPER-TRD-{self._paper_seq:08d}",
            order_id=order.order_id,
            client_order_id=order.client_order_id,
            side=order.side,
            price=fill_price,
            quantity=fill_qty,
            quantity_unit=order.quantity_unit,
            fee=Decimal("0"),
            fee_currency="INR",
            strategy_id=order.strategy_id,
            occurred_at_utc=now_utc,
            venue_extensions={
                "exchange": "ANGELONE",
                "execution_backend": "local_paper",
                "simulated": True,
            },
        )
        self._paper_fills.append(fill_snap)
        self._prune_paper_history_locked()
        return filled_order, fill_snap, pos_snap

    def _try_fill_against_ticker_locked(
        self,
        order: OrderSnapshot,
        ticker: TickerSnapshot,
    ) -> tuple[OrderSnapshot, FillSnapshot | None]:
        ask_px = ticker.ask_price or ticker.last_price
        bid_px = ticker.bid_price or ticker.last_price
        last_px = ticker.last_price or (ask_px if order.side == OrderSide.BUY else bid_px)
        rem_qty = order.quantity - order.filled_quantity
        if rem_qty <= Decimal("0"):
            return order, None

        working = order
        if working.order_type in {OrderType.STOP_LIMIT, OrderType.STOP_MARKET}:
            already_triggered = bool(working.venue_extensions.get("stop_triggered"))
            raw_trig = working.venue_extensions.get("trigger_price")
            trig_px = to_decimal(raw_trig, "0") if raw_trig is not None else Decimal("0")
            if not already_triggered:
                if trig_px <= Decimal("0") or last_px is None:
                    return working, None
                triggered = (
                    (last_px >= trig_px or (ask_px is not None and ask_px >= trig_px))
                    if working.side == OrderSide.BUY
                    else (last_px <= trig_px or (bid_px is not None and bid_px <= trig_px))
                )
                if not triggered:
                    return working, None
                working = OrderSnapshot(
                    route=working.route,
                    account_id=working.account_id,
                    symbol=working.symbol,
                    order_id=working.order_id,
                    client_order_id=working.client_order_id,
                    side=working.side,
                    order_type=working.order_type,
                    status=working.status,
                    quantity=working.quantity,
                    filled_quantity=working.filled_quantity,
                    quantity_unit=working.quantity_unit,
                    price=working.price,
                    avg_fill_price=working.avg_fill_price,
                    position_effect=working.position_effect,
                    strategy_id=working.strategy_id,
                    updated_at_utc=ticker.observed_at_utc,
                    venue_extensions={**dict(working.venue_extensions), "stop_triggered": True},
                )
                self._paper_orders[working.order_id] = working

            if working.order_type == OrderType.STOP_MARKET:
                mkt_px = ask_px if working.side == OrderSide.BUY else bid_px
                if mkt_px is None:
                    return working, None
                f_ord, f_fill, _ = self._apply_paper_fill_locked(
                    order=working,
                    fill_price=mkt_px,
                    fill_qty=rem_qty,
                    now_utc=ticker.observed_at_utc,
                )
                return f_ord, f_fill

        if working.order_type == OrderType.MARKET:
            mkt_px = ask_px if working.side == OrderSide.BUY else bid_px
            if mkt_px is None:
                return working, None
            f_ord, f_fill, _ = self._apply_paper_fill_locked(
                order=working,
                fill_price=mkt_px,
                fill_qty=rem_qty,
                now_utc=ticker.observed_at_utc,
            )
            return f_ord, f_fill

        if working.price is None:
            return working, None
        if working.side == OrderSide.BUY and ask_px is not None and working.price >= ask_px:
            f_ord, f_fill, _ = self._apply_paper_fill_locked(
                order=working,
                fill_price=min(working.price, ask_px),
                fill_qty=rem_qty,
                now_utc=ticker.observed_at_utc,
            )
            return f_ord, f_fill
        if working.side == OrderSide.SELL and bid_px is not None and working.price <= bid_px:
            f_ord, f_fill, _ = self._apply_paper_fill_locked(
                order=working,
                fill_price=max(working.price, bid_px),
                fill_qty=rem_qty,
                now_utc=ticker.observed_at_utc,
            )
            return f_ord, f_fill
        return working, None

    def _revalue_paper_positions_locked(
        self,
        *,
        canon_symbol: str | None = None,
        mark_price: Decimal | None = None,
        now_utc: datetime | None = None,
    ) -> None:
        for key, pos in list(self._paper_positions.items()):
            _acct, sym = key
            if canon_symbol is not None and sym != canon_symbol:
                continue
            eff_mark: Decimal | None = None
            if mark_price is not None and mark_price > Decimal("0"):
                eff_mark = mark_price
            elif sym in self._tickers:
                eff_mark = _extract_paper_mark_price(self._tickers[sym])
            if eff_mark is None:
                eff_mark = pos.mark_price or pos.avg_entry_price
            if eff_mark is None or pos.avg_entry_price is None:
                continue
            spec = self.get_instrument_spec(sym)
            shares = _to_shares(pos.quantity, pos.quantity_unit, spec)
            if pos.position_side == "SHORT":
                unrl = ((pos.avg_entry_price - eff_mark) * shares).quantize(Decimal("0.01"))
            else:
                unrl = ((eff_mark - pos.avg_entry_price) * shares).quantize(Decimal("0.01"))
            self._paper_positions[key] = PositionSnapshot(
                route=pos.route,
                account_id=pos.account_id,
                symbol=pos.symbol,
                position_side=pos.position_side,
                quantity=pos.quantity,
                quantity_unit=pos.quantity_unit,
                avg_entry_price=pos.avg_entry_price,
                mark_price=eff_mark,
                unrealized_pnl=unrl,
                strategy_id=pos.strategy_id,
                observed_at_utc=now_utc or pos.observed_at_utc,
                venue_extensions=dict(pos.venue_extensions),
            )

    def _compute_paper_valuation_locked(
        self,
        account_id: str,
    ) -> tuple[Decimal, Decimal, Decimal]:
        self._revalue_paper_positions_locked()
        total_unrl = Decimal("0.00")
        long_mv = Decimal("0.00")
        short_unrl = Decimal("0.00")
        for (acct, sym), pos in self._paper_positions.items():
            if acct != account_id:
                continue
            spec = self.get_instrument_spec(sym)
            shares = _to_shares(pos.quantity, pos.quantity_unit, spec)
            mark = pos.mark_price or pos.avg_entry_price or Decimal("0")
            unrl = (pos.unrealized_pnl or Decimal("0")).quantize(Decimal("0.01"))
            total_unrl += unrl
            if pos.position_side == "LONG":
                long_mv += (mark * shares).quantize(Decimal("0.01"))
            elif pos.position_side == "SHORT":
                short_unrl += unrl
        return total_unrl, long_mv, short_unrl

    def _match_resting_paper_orders_locked(
        self,
        canon_symbol: str,
        ticker: TickerSnapshot,
    ) -> list[tuple[str | None, object]]:
        events: list[tuple[str | None, object]] = []
        for _oid, order in list(self._paper_orders.items()):
            if order.symbol != canon_symbol or order.status not in ACTIVE_PAPER_STATUSES:
                continue
            updated_ord, fill_ev = self._try_fill_against_ticker_locked(order, ticker)
            if fill_ev is not None:
                events.append((updated_ord.strategy_id, updated_ord))
                events.append((fill_ev.strategy_id, fill_ev))
        self._revalue_paper_positions_locked(
            canon_symbol=canon_symbol,
            mark_price=_extract_paper_mark_price(ticker),
            now_utc=ticker.observed_at_utc,
        )
        return events

    def _paper_place_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: OrderRequest,
    ) -> WriteOutcome:
        ext = request.venue_extensions
        if request.post_only or request.order_type == OrderType.POST_ONLY:
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="UNSUPPORTED_ORDER_TYPE",
                error_message="Angel One SmartAPI does not support post_only orders",
            )
        if request.order_type not in _SUPPORTED_PAPER_ORDER_TYPES:
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="UNSUPPORTED_ORDER_TYPE",
                error_message=f"Unsupported Angel One order_type: {request.order_type!r}",
            )
        if request.time_in_force == TimeInForce.FOK:
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="AB1008",
                error_message="Official Angel One SmartAPI supports DAY and IOC only (no FOK)",
            )

        variety = str(ext.get("variety") or "NORMAL").strip().upper()
        prod_type = str(ext.get("product_type") or "INTRADAY").strip().upper()
        if variety == "ROBO" or prod_type == "BO":
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="AB2002",
                error_message="ROBO (Bracket Order) is blocked on Angel One SmartAPI (AB2002)",
            )

        try:
            validate_angelone_quantity_unit(self.descriptor.route_key, request)
            canon = self.canonical_symbol(request.symbol)
            if request.time_in_force == TimeInForce.IOC and canon.startswith("MCX:"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="AB1008",
                    error_message="Official SmartAPI prohibits IOC orders on MCX commodities",
                )
            spec = self.get_instrument_spec(canon)
            shares_int = resolve_order_quantity_shares(request, spec)
            coid = request.client_order_id or native_id.client_order_id
            explicit_tag = (
                str(ext.get("ordertag")).strip() if ext.get("ordertag") is not None else None
            )
            tag_str = derive_angelone_order_tag(coid, explicit_tag=explicit_tag)
        except (UnsupportedQuantityConversionError, ContractError) as exc:
            code = "AB4008" if "ordertag" in str(exc) else "AB9006"
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code=code,
                error_message=str(exc),
            )

        disc_err = _validate_paper_disclosed_qty(
            ext.get("disclosed_quantity"),
            shares_int=shares_int,
            canon_symbol=canon,
        )
        if disc_err is not None:
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code=disc_err[0],
                error_message=disc_err[1],
            )

        if request.order_type in {OrderType.LIMIT, OrderType.STOP_LIMIT}:
            if request.price is None or request.price <= Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="AB9008",
                    error_message=f"{request.order_type.value} requires positive price",
                )
        elif request.price is not None:
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="AB9008",
                error_message=f"{request.order_type.value} must not specify a limit price",
            )

        if request.price is not None and (request.price % spec.tick_size) != Decimal("0"):
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="AB9008",
                error_message=f"Price {request.price} not aligned to tick_size {spec.tick_size}",
            )

        if request.order_type in {OrderType.STOP_LIMIT, OrderType.STOP_MARKET} and (
            request.stop_price is None or request.stop_price <= Decimal("0")
        ):
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="AB9009",
                error_message=f"{request.order_type.value} requires positive stop_price",
            )
        if request.stop_price is not None and (
            request.stop_price <= Decimal("0")
            or (request.stop_price % spec.tick_size) != Decimal("0")
        ):
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="AB9009",
                error_message=(
                    f"stop_price {request.stop_price} must be > 0 and aligned to {spec.tick_size}"
                ),
            )

        with self._lock:
            existing_oid = self._paper_order_id_by_coid.get((native_id.account_id, coid))
            existing_snap = (
                self._paper_orders.get(existing_oid) if existing_oid is not None else None
            )
            if existing_snap is not None and existing_snap.status in ACTIVE_PAPER_STATUSES:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="DUPLICATE_CLIENT_ORDER_ID",
                    error_message=(
                        f"Active paper order {existing_snap.order_id} already exists for "
                        f"client_order_id {coid!r}"
                    ),
                )

            now_utc = datetime.now(UTC)
            bal = self._ensure_paper_account_locked(native_id.account_id)
            eff_qty = Decimal(shares_int) if request.quantity_unit != "lots" else request.quantity
            shares_dec = Decimal(shares_int)
            seeded_tk, ref_last, bid_px, ask_px = self._resolve_reference_bbo_locked(canon, spec)

            required = self._compute_required_order_margin_locked(
                account_id=native_id.account_id,
                canon_symbol=canon,
                side=request.side,
                order_type=request.order_type,
                rem_shares=shares_dec,
                limit_price=request.price,
                stop_price=request.stop_price,
                bid_px=bid_px,
                ask_px=ask_px,
                spec=spec,
            )
            if bal["free"] < required:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="INSUFFICIENT_MARGIN",
                    error_message=(
                        f"Insufficient paper INR margin: free={bal['free']} < {required}"
                    ),
                )

            self._paper_seq += 1
            oid = f"PAPER-{self._paper_seq:08d}"
            uoid = f"paper-uoid-{self._paper_seq:08d}"
            if required > Decimal("0"):
                bal["free"] -= required
                bal["locked"] += required
                self._paper_locked_by_oid[oid] = (native_id.account_id, required)

            snap_ext: dict[str, Any] = {
                "exchange": "ANGELONE",
                "execution_backend": "local_paper",
                "simulated": True,
                "uniqueorderid": uoid,
                "ordertag": tag_str,
                "variety": variety,
                "product_type": prod_type,
            }
            if request.stop_price is not None:
                snap_ext["trigger_price"] = str(request.stop_price)

            snap = OrderSnapshot(
                route=self.descriptor.route_key,
                account_id=native_id.account_id,
                symbol=canon,
                order_id=oid,
                client_order_id=coid,
                side=request.side,
                order_type=request.order_type,
                status=OrderLifecycleStatus.OPEN,
                quantity=eff_qty,
                filled_quantity=Decimal("0"),
                quantity_unit=request.quantity_unit,
                price=request.price,
                avg_fill_price=None,
                position_effect=request.position_effect,
                strategy_id=request.strategy_id,
                updated_at_utc=now_utc,
                venue_extensions=snap_ext,
            )
            self._paper_orders[oid] = snap
            self._paper_order_id_by_coid[(native_id.account_id, coid)] = oid

            fill_ev: FillSnapshot | None = None
            if request.order_type == OrderType.MARKET:
                synth_tk = seeded_tk or TickerSnapshot(
                    route=self.descriptor.route_key,
                    symbol=canon,
                    last_price=ref_last,
                    bid_price=bid_px,
                    ask_price=ask_px,
                    observed_at_utc=now_utc,
                )
                snap, fill_ev = self._try_fill_against_ticker_locked(snap, synth_tk)
            elif seeded_tk is not None:
                snap, fill_ev = self._try_fill_against_ticker_locked(snap, seeded_tk)

            if request.time_in_force == TimeInForce.IOC and snap.status in ACTIVE_PAPER_STATUSES:
                self._release_paper_order_lock_locked(snap.order_id)
                snap = OrderSnapshot(
                    route=snap.route,
                    account_id=snap.account_id,
                    symbol=snap.symbol,
                    order_id=snap.order_id,
                    client_order_id=snap.client_order_id,
                    side=snap.side,
                    order_type=snap.order_type,
                    status=OrderLifecycleStatus.CANCELED,
                    quantity=snap.quantity,
                    filled_quantity=snap.filled_quantity,
                    quantity_unit=snap.quantity_unit,
                    price=snap.price,
                    avg_fill_price=snap.avg_fill_price,
                    position_effect=snap.position_effect,
                    strategy_id=snap.strategy_id,
                    updated_at_utc=now_utc,
                    venue_extensions=dict(snap.venue_extensions),
                )
                self._paper_orders[snap.order_id] = snap

            self._prune_paper_history_locked()

        if fill_ev is not None:
            self._emit_event(
                strategy_scope=fill_ev.strategy_id, payload=fill_ev, allow_coalesce=False
            )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            order=snap,
        )

    def _paper_amend_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: AmendOrderRequest,
    ) -> WriteOutcome:
        fill_ev: FillSnapshot | None = None
        with self._lock:
            oid = request.order_id or (
                self._paper_order_id_by_coid.get(
                    (native_id.account_id, request.client_order_id or "")
                )
            )
            existing = self._paper_orders.get(oid or "")
            if existing is None or existing.account_id != native_id.account_id:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="AB1013",
                    error_message="Target paper order not found for modifyOrder",
                )
            if request.symbol and request.symbol.strip():
                try:
                    req_canon = self.canonical_symbol(request.symbol)
                except ContractError as exc:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="AB1009",
                        error_message=str(exc),
                    )
                if req_canon != existing.symbol:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="ORDER_SYMBOL_MISMATCH",
                        error_message=(
                            f"Amend symbol {req_canon} mismatches order symbol {existing.symbol}"
                        ),
                    )
            if existing.status not in ACTIVE_PAPER_STATUSES:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="AB1014",
                    error_message=(
                        f"Paper order {existing.order_id} is already {existing.status.value}"
                    ),
                )
            if existing.order_type == OrderType.MARKET:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="AB1008",
                    error_message="Cannot amend a MARKET order",
                )

            spec = self.get_instrument_spec(existing.symbol)
            eff_unit = (
                request.quantity_unit
                if request.quantity_unit is not None
                else existing.quantity_unit
            )
            new_px = request.new_price if request.new_price is not None else existing.price
            if existing.order_type in {OrderType.LIMIT, OrderType.STOP_LIMIT}:
                if new_px is None or new_px <= Decimal("0"):
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="AB9008",
                        error_message="Amended price must be positive",
                    )
            elif request.new_price is not None:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="AB9008",
                    error_message=f"{existing.order_type.value} cannot carry a limit price",
                )

            if new_px is not None and (new_px % spec.tick_size) != Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="AB9008",
                    error_message=(
                        f"Amended price {new_px} not aligned to tick_size {spec.tick_size}"
                    ),
                )

            raw_new_qty = (
                request.new_quantity if request.new_quantity is not None else existing.quantity
            )
            if raw_new_qty <= Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="AB9006",
                    error_message=f"Amended quantity must be > 0, got {raw_new_qty}",
                )
            try:
                tmp_req = OrderRequest(
                    symbol=existing.symbol,
                    side=existing.side,
                    order_type=OrderType.MARKET,
                    quantity=raw_new_qty,
                    quantity_unit=eff_unit,
                )
                validate_angelone_quantity_unit(self.descriptor.route_key, tmp_req)
                new_shares_int = resolve_order_quantity_shares(tmp_req, spec)
            except (UnsupportedQuantityConversionError, ContractError) as exc:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="AB9006",
                    error_message=str(exc),
                )

            new_shares_dec = Decimal(new_shares_int)
            filled_shares_dec = _to_shares(existing.filled_quantity, existing.quantity_unit, spec)
            if new_shares_dec < filled_shares_dec:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="AB9006",
                    error_message=(
                        f"Amended shares {new_shares_dec} < already filled {filled_shares_dec}"
                    ),
                )
            new_qty = Decimal(new_shares_int) if eff_unit != "lots" else raw_new_qty

            updated_ext = dict(existing.venue_extensions)
            stop_px: Decimal | None = None
            if request.venue_extensions.get("trigger_price") is not None:
                raw_tp = request.venue_extensions["trigger_price"]
                if isinstance(raw_tp, bool):
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="AB9009",
                        error_message="trigger_price must not be a boolean",
                    )
                stop_px = to_decimal(raw_tp, "0")
                if stop_px <= Decimal("0") or (stop_px % spec.tick_size) != Decimal("0"):
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="AB9009",
                        error_message=(
                            f"Amended trigger_price {stop_px} must be > 0 and aligned to "
                            f"{spec.tick_size}"
                        ),
                    )
                updated_ext["trigger_price"] = str(stop_px)
            elif updated_ext.get("trigger_price") is not None:
                stop_px = to_decimal(updated_ext["trigger_price"], "0")

            # Atomic margin delta check: NEVER release existing order lock unless new margin passes!
            bal = self._ensure_paper_account_locked(existing.account_id)
            seeded_tk, _ref_last, bid_px, ask_px = self._resolve_reference_bbo_locked(
                existing.symbol, spec
            )
            old_locked = self._paper_locked_by_oid.get(
                existing.order_id, (existing.account_id, Decimal("0"))
            )[1]
            rem_shares = max(Decimal("0"), new_shares_dec - filled_shares_dec)
            new_required = self._compute_required_order_margin_locked(
                account_id=existing.account_id,
                canon_symbol=existing.symbol,
                side=existing.side,
                order_type=existing.order_type,
                rem_shares=rem_shares,
                limit_price=new_px,
                stop_price=stop_px,
                bid_px=bid_px,
                ask_px=ask_px,
                spec=spec,
                exclude_order_id=existing.order_id,
            )
            if (bal["free"] + old_locked) < new_required:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="INSUFFICIENT_MARGIN",
                    error_message="Insufficient paper INR margin for amended order",
                )

            delta_lock = new_required - old_locked
            bal["free"] -= delta_lock
            bal["locked"] += delta_lock
            if new_required > Decimal("0"):
                self._paper_locked_by_oid[existing.order_id] = (existing.account_id, new_required)
            else:
                self._paper_locked_by_oid.pop(existing.order_id, None)

            lot = spec.lot_size if spec.lot_size > Decimal("0") else Decimal("1")
            filled_in_eff_unit = (
                filled_shares_dec / lot if eff_unit == "lots" else filled_shares_dec
            )
            new_status = (
                OrderLifecycleStatus.FILLED
                if new_shares_dec == filled_shares_dec and filled_shares_dec > Decimal("0")
                else existing.status
            )
            amended = OrderSnapshot(
                route=existing.route,
                account_id=existing.account_id,
                symbol=existing.symbol,
                order_id=existing.order_id,
                client_order_id=existing.client_order_id,
                side=existing.side,
                order_type=existing.order_type,
                status=new_status,
                quantity=new_qty,
                filled_quantity=filled_in_eff_unit,
                quantity_unit=eff_unit,
                price=new_px,
                avg_fill_price=existing.avg_fill_price,
                position_effect=existing.position_effect,
                strategy_id=existing.strategy_id,
                updated_at_utc=datetime.now(UTC),
                venue_extensions=updated_ext,
            )
            self._paper_orders[amended.order_id] = amended

            if seeded_tk is not None and amended.status in ACTIVE_PAPER_STATUSES:
                amended, fill_ev = self._try_fill_against_ticker_locked(amended, seeded_tk)

        if fill_ev is not None:
            self._emit_event(
                strategy_scope=fill_ev.strategy_id, payload=fill_ev, allow_coalesce=False
            )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            order=amended,
        )

    def _paper_cancel_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: CancelOrderRequest,
    ) -> WriteOutcome:
        with self._lock:
            oid = request.order_id or (
                self._paper_order_id_by_coid.get(
                    (native_id.account_id, request.client_order_id or "")
                )
            )
            existing = self._paper_orders.get(oid or "")
            if existing is None or existing.account_id != native_id.account_id:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="AB1013",
                    error_message="Target paper order not found for cancelOrder",
                )
            if request.symbol and request.symbol.strip():
                try:
                    req_canon = self.canonical_symbol(request.symbol)
                except ContractError as exc:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="AB1009",
                        error_message=str(exc),
                    )
                if req_canon != existing.symbol:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="ORDER_SYMBOL_MISMATCH",
                        error_message=(
                            f"Cancel symbol {req_canon} mismatches order symbol {existing.symbol}"
                        ),
                    )
            if existing.status == OrderLifecycleStatus.CANCELED:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="AB1015",
                    error_message="Order is already cancelled",
                )
            if existing.status not in ACTIVE_PAPER_STATUSES:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="AB1014",
                    error_message=f"Order is already {existing.status.value}",
                )

            self._release_paper_order_lock_locked(existing.order_id)
            canceled = OrderSnapshot(
                route=existing.route,
                account_id=existing.account_id,
                symbol=existing.symbol,
                order_id=existing.order_id,
                client_order_id=existing.client_order_id,
                side=existing.side,
                order_type=existing.order_type,
                status=OrderLifecycleStatus.CANCELED,
                quantity=existing.quantity,
                filled_quantity=existing.filled_quantity,
                quantity_unit=existing.quantity_unit,
                price=existing.price,
                avg_fill_price=existing.avg_fill_price,
                position_effect=existing.position_effect,
                strategy_id=existing.strategy_id,
                updated_at_utc=datetime.now(UTC),
                venue_extensions=dict(existing.venue_extensions),
            )
            self._paper_orders[canceled.order_id] = canceled
            self._prune_paper_history_locked()
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            order=canceled,
        )
