"""Angel One SmartAPI route driver implementing `RouteDriverPort` & `DirectWriteProviderPort`.

Strict environment & execution-backend separation (eliminating legacy fake/live conflation):
1. `environment='live'` (`execution_backend='venue_live'`):
   - Targets official Angel One SmartAPI Production (`https://apiconnect.angelone.in`, or
     `https://apiconnect-v2.angelone.in` when `options['use_ipv6_v2'] == 'true'`).
   - Requires explicit `options['allow_production_write'] = 'true'` when `write_enabled=True`
     over a non-mock network transport.
   - Strictly refuses `execution_backend='local_paper'` or `'venue_mock'`.
2. `environment='paper'` (`execution_backend='local_paper'` default, or `'venue_mock'`):
   - Official Angel One SmartAPI provides NO public broker-hosted paper/sandbox/UAT server
     (`sandbox`/`testnet`/`uat` fail closed in `parse_angelone_environment`).
   - `'local_paper'` uses the isolated deterministic INR ledger (`_paper_mixin.py`, marked
     `simulated=True`, resting `LIMIT` orders stay `OPEN` until crossed).
   - `'venue_mock'` (selected automatically when a mock-transport `AngelOneRequestDataStock` feed
     is injected in `paper` mode) exercises the 100% real SmartAPI REST wire/container/writer path
     against local mock URLs (`https://mock.angelone.local`) while strictly forbidding live hosts.
"""

from __future__ import annotations

import contextlib
import queue
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal, Self, TypeVar

import httpx
from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    ContractError,
    SnapshotUnavailableError,
    WriteAdmissionDeniedError,
)
from bt_api_base.contracts.models import (
    AccountSummary,
    AmendOrderRequest,
    BalanceSnapshot,
    BarSnapshot,
    CancelOrderRequest,
    FillSnapshot,
    InstrumentSpec,
    OrderBookSnapshot,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    PositionSnapshot,
    TickerSnapshot,
)
from bt_api_base.contracts.plugins import RouteDescriptor, VenuePluginManifest
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
)

from bt_api_angelone._paper_mixin import (
    ACTIVE_PAPER_STATUSES,
    DEFAULT_PAPER_REF_PRICES_INR,
    AngelOnePaperExecutionMixin,
)
from bt_api_angelone.containers import (
    AngelOneOrderBookData,
    AngelOneTickerData,
    extract_rms_metrics,
    project_angelone_bar_snapshots,
)
from bt_api_angelone.direct_write_provider import (
    AngelOneDirectWriteProvider,
    project_angelone_order_snapshot,
)
from bt_api_angelone.environment import AngelOneEnvironment, parse_angelone_environment
from bt_api_angelone.errors import (
    classify_angelone_error,
    is_angelone_payload_success,
    redact_angelone_sensitive_data,
)
from bt_api_angelone.feeds.stock import AngelOneRequestDataStock
from bt_api_angelone.instrument_rules import project_angelone_instrument_rules
from bt_api_angelone.normalization import (
    angelone_fill_id_sort_key,
    is_fill_after_cursor,
    parse_angelone_fills_cursor,
    parse_angelone_timestamp_utc,
    resolve_angelone_candle_interval,
    to_decimal,
)
from bt_api_angelone.symbol_codec import (
    AngelOneSymbolCodec,
    build_default_angelone_specs,
    parse_angelone_symbol,
)

__all__ = [
    "AngelOneLiveRouteDriver",
    "create_angelone_live_route_driver",
]

_K = TypeVar("_K")
_T = TypeVar("_T")
_MAX_SNAPSHOT_CACHE = 512


class AngelOneLiveRouteDriver(AngelOnePaperExecutionMixin):
    """`ANGELONE___STK` route driver implementing `RouteDriverPort` & `DirectWriteProviderPort`."""

    def __init__(
        self,
        *,
        manifest: VenuePluginManifest,
        descriptor: RouteDescriptor,
        route_config: Any = None,
        allow_keyring: bool = False,
        event_sink: Callable[..., Any] | None = None,
        feed: AngelOneRequestDataStock | None = None,
    ) -> None:
        self.manifest = manifest
        self.descriptor = descriptor
        self.execution_ids_trading_day_scoped: bool = descriptor.execution_ids_trading_day_scoped
        self._market_type = descriptor.market_type.strip().upper()
        if self._market_type != "STK":
            raise ContractError(f"[ANGELONE] Unsupported route market_type: {self._market_type!r}")

        self._account_id = str(getattr(route_config, "account_id", "angelone-default"))
        self._write_enabled = bool(getattr(route_config, "write_enabled", False))
        raw_options = getattr(route_config, "options", None) or {}
        self._options: dict[str, str] = {str(k): str(v) for k, v in dict(raw_options).items()}
        self._event_sink = event_sink
        self._lock = threading.RLock()
        self._closed = False
        self._codec = AngelOneSymbolCodec("STK")

        rc_env = getattr(route_config, "environment", None)
        opt_env = self._options.get("environment")
        if feed is not None and rc_env is None and opt_env is None:
            self._environment: AngelOneEnvironment = feed.environment
        else:
            env_str = (
                opt_env
                if (opt_env is not None and opt_env.strip())
                else (str(rc_env) if rc_env is not None else "paper")
            )
            self._environment = parse_angelone_environment(env_str)

        if feed is not None and feed.environment != self._environment:
            raise ContractError(
                f"[ANGELONE] Injected feed environment {feed.environment!r} conflicts with "
                f"driver environment {self._environment!r}"
            )

        req_backend = self._options.get("execution_backend", "auto").strip().lower() or "auto"
        if req_backend not in {"auto", "venue_live", "venue_mock", "local_paper"}:
            raise ContractError(
                f"[ANGELONE] Unsupported execution_backend {req_backend!r}; "
                "expected 'auto', 'venue_live', 'venue_mock', or 'local_paper'"
            )

        if req_backend == "venue_live":
            if self._environment != "live":
                raise ContractError(
                    f"[ANGELONE] execution_backend='venue_live' requires environment='live', "
                    f"got {self._environment!r}"
                )
            self._active_backend = "venue_live"
        elif req_backend == "venue_mock":
            if self._environment == "live":
                raise ContractError(
                    "[ANGELONE] execution_backend='venue_mock' is forbidden when environment='live'"
                )
            self._active_backend = "venue_mock"
        elif req_backend == "local_paper":
            if self._environment == "live":
                raise ContractError(
                    "[ANGELONE] execution_backend='local_paper' is forbidden on environment='live'"
                )
            self._active_backend = "local_paper"
        else:
            if self._environment == "live":
                self._active_backend = "venue_live"
            elif feed is not None:
                self._active_backend = "venue_mock"
            else:
                self._active_backend = "local_paper"

        use_ipv6 = self._options.get("use_ipv6_v2", "").strip().lower() in {"1", "true", "yes"}
        self._owns_feed: bool = feed is None
        if feed is not None:
            self._feed = feed
        else:
            is_remote = self._active_backend in {"venue_live", "venue_mock"}
            creds = (
                self._resolve_route_credentials(route_config, allow_keyring=allow_keyring)
                if is_remote
                else {}
            )
            feed_kwargs: dict[str, Any] = {
                "exchange_name": descriptor.route_key,
                "asset_type": "STK",
                "environment": self._environment,
                "use_ipv6_v2": use_ipv6,
                "allow_env_credentials": (self._active_backend == "venue_live"),
                "custom_rest_url": getattr(route_config, "custom_rest_url", None),
                "custom_ws_url": getattr(route_config, "custom_ws_url", None),
            }
            feed_kwargs.update(creds)
            for opt_key in ("client_public_ip", "client_local_ip", "mac_address"):
                if self._options.get(opt_key):
                    feed_kwargs[opt_key] = self._options[opt_key]
            q: queue.Queue[Any] = queue.Queue(maxsize=1024)
            self._feed = AngelOneRequestDataStock(q, **feed_kwargs)

        allow_prod_write = self._options.get("allow_production_write", "").strip().lower() in {
            "1",
            "true",
            "yes",
        }
        uses_mock = isinstance(getattr(self._feed, "_sync_transport", None), httpx.MockTransport)
        if (
            self._write_enabled
            and self._active_backend == "venue_live"
            and not uses_mock
            and not allow_prod_write
        ):
            if self._owns_feed:
                self._feed.disconnect()
            raise ContractError(
                "[ANGELONE] Live production writes require options['allow_production_write']='true'"
            )

        self._specs: dict[str, InstrumentSpec] = build_default_angelone_specs("STK")
        self._specs_fetched_at: dict[str, float] = {}
        self._specs_ttl_sec: float = max(
            0.0, float(to_decimal(self._options.get("specs_cache_ttl_sec", "300"), "300"))
        )
        self._direct_writer = AngelOneDirectWriteProvider(
            self._feed,
            route=descriptor.route_key,
            spec_resolver=self._lookup_cached_spec,
        )
        self._tickers: OrderedDict[str, TickerSnapshot] = OrderedDict()
        self._books: OrderedDict[str, OrderBookSnapshot] = OrderedDict()
        self._bars: OrderedDict[tuple[str, str], tuple[BarSnapshot, ...]] = OrderedDict()
        self._subscribed: set[str] = set()

        # Isolated local paper state
        self._initial_inr: Decimal = to_decimal(
            self._options.get("initial_equity_inr", "1000000"), "1000000"
        )
        self._paper_balances: dict[str, dict[str, Decimal]] = {}
        self._ensure_paper_account_locked(self._account_id)
        self._paper_locked_by_oid: dict[str, tuple[str, Decimal]] = {}
        self._paper_short_margin_by_pos: dict[tuple[str, str], Decimal] = {}
        self._paper_orders: OrderedDict[str, OrderSnapshot] = OrderedDict()
        self._paper_order_id_by_coid: dict[tuple[str, str], str] = {}
        self._paper_fills: list[FillSnapshot] = []
        self._paper_positions: dict[tuple[str, str], PositionSnapshot] = {}
        self._paper_seq: int = 0

    @property
    def active_backend(self) -> str:
        return self._active_backend

    @property
    def is_remote_backend(self) -> bool:
        return self._active_backend in {"venue_live", "venue_mock"}

    @property
    def environment(self) -> AngelOneEnvironment:
        return self._environment

    @staticmethod
    def _resolve_route_credentials(
        route_config: Any,
        *,
        allow_keyring: bool,
    ) -> dict[str, str]:
        resolved: dict[str, str] = {}
        resolver = getattr(route_config, "resolve_credentials", None)
        if callable(resolver) and getattr(route_config, "credentials", None):
            for k, v in dict(resolver(allow_keyring=allow_keyring)).items():
                if v and str(v).strip():
                    resolved[str(k)] = str(v).strip()
        return resolved

    def _ensure_open(self) -> None:
        with self._lock:
            if self._closed:
                raise ContractError(
                    f"[{self.descriptor.route_key}] AngelOneLiveRouteDriver is already closed"
                )

    def _require_remote_credentials(self, method_name: str) -> None:
        if not self._feed.has_credentials():
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] Missing or expired SmartAPI credentials "
                f"(daily 00:00 IST midnight expiry) for {method_name}"
            )

    def _call_remote_read(self, reason: str, fn: Callable[[], _T]) -> _T:
        try:
            return fn()
        except (WriteAdmissionDeniedError, CapabilityNotSupportedError, SnapshotUnavailableError):
            raise
        except Exception as exc:
            safe = redact_angelone_sensitive_data(str(exc), self._feed.credential_binding)
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}: {safe}") from None

    def _unwrap_remote_payload(self, resp: Any, *, reason: str) -> Mapping[str, Any]:
        payload = resp.get_input_data() if hasattr(resp, "get_input_data") else resp
        if not isinstance(payload, Mapping):
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}:non_mapping")
        if not is_angelone_payload_success(payload):
            classified = classify_angelone_error(payload, binding=self._feed.credential_binding)
            if classified is not None and classified.is_auth_error:
                raise WriteAdmissionDeniedError(
                    f"[{self.descriptor.route_key}] SmartAPI auth error ({classified.code}): "
                    f"{classified.message}"
                )
            code = classified.code if classified else "ANGELONE_ERROR"
            msg = classified.message if classified else reason
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}:{code}:{msg}")
        return payload

    @staticmethod
    def _cache_put_locked(
        cache: OrderedDict[_K, _T],
        key: _K,
        value: _T,
    ) -> None:
        cache[key] = value
        cache.move_to_end(key)
        while len(cache) > _MAX_SNAPSHOT_CACHE:
            cache.popitem(last=False)

    def canonical_symbol(self, symbol: str) -> str:
        return self._codec.to_canonical_symbol(symbol)

    def native_symbol(self, symbol: str) -> str:
        return self._codec.to_native_symbol(symbol)

    def subscribe_symbols_batch(self, symbols: Sequence[str]) -> tuple[str, ...]:
        self._ensure_open()
        added: list[str] = []
        with self._lock:
            for sym in symbols:
                if sym and str(sym).strip():
                    canon = self.canonical_symbol(str(sym))
                    if canon not in self._subscribed:
                        self._subscribed.add(canon)
                        added.append(canon)
        return tuple(added)

    def _emit_event(
        self,
        *,
        strategy_scope: str | None,
        payload: object,
        allow_coalesce: bool = False,
    ) -> None:
        if self._event_sink is None:
            return
        try:
            self._event_sink(
                route=self.descriptor.route_key,
                account_id=self._account_id,
                strategy_scope=strategy_scope,
                session_generation=self.current_session_generation(),
                payload=payload,
                allow_coalesce=allow_coalesce,
            )
        except TypeError:
            self._event_sink(
                route=self.descriptor.route_key,
                account_id=self._account_id,
                strategy_scope=strategy_scope,
                session_generation=self.current_session_generation(),
                payload=payload,
            )

    # ------------------------------------------------------------------
    # Offline / Local Paper Deterministic Seeding Hooks
    # ------------------------------------------------------------------
    def seed_ticker(self, ticker: TickerSnapshot) -> None:
        self._ensure_open()
        canon = self.canonical_symbol(ticker.symbol)
        if (
            ticker.bid_price is not None
            and ticker.ask_price is not None
            and ticker.bid_price > ticker.ask_price
        ):
            raise ContractError(
                f"[{self.descriptor.route_key}] Inverted BBO on {canon}: "
                f"{ticker.bid_price} > {ticker.ask_price}"
            )
        normalized = TickerSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            last_price=ticker.last_price,
            bid_price=ticker.bid_price,
            ask_price=ticker.ask_price,
            bid_size=ticker.bid_size,
            ask_size=ticker.ask_size,
            observed_at_utc=ticker.observed_at_utc,
        )
        matched: list[tuple[str | None, object]] = []
        with self._lock:
            self._cache_put_locked(self._tickers, canon, normalized)
            if self._active_backend == "local_paper":
                matched = self._match_resting_paper_orders_locked(canon, normalized)
        self._emit_event(strategy_scope=None, payload=normalized, allow_coalesce=True)
        for scope, ev in matched:
            self._emit_event(strategy_scope=scope, payload=ev, allow_coalesce=False)

    def seed_orderbook(self, book: OrderBookSnapshot) -> None:
        self._ensure_open()
        canon = self.canonical_symbol(book.symbol)
        normalized = OrderBookSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            bids=book.bids,
            asks=book.asks,
            sequence=book.sequence,
            observed_at_utc=book.observed_at_utc,
        )
        with self._lock:
            self._cache_put_locked(self._books, canon, normalized)

    def seed_bars(self, symbol: str, timeframe: str, bars: Sequence[BarSnapshot]) -> None:
        self._ensure_open()
        canon = self.canonical_symbol(symbol)
        resolve_angelone_candle_interval(timeframe)
        with self._lock:
            self._cache_put_locked(
                self._bars,
                (canon, timeframe.strip().lower()),
                tuple(bars),
            )

    def seed_balances(self, balances: Sequence[BalanceSnapshot]) -> None:
        self._ensure_open()
        with self._lock:
            for b in balances:
                if b.currency.upper() == "INR":
                    acct = b.account_id or self._account_id
                    self._paper_balances[acct] = {
                        "free": b.available,
                        "locked": b.locked,
                    }

    def seed_positions(self, positions: Sequence[PositionSnapshot]) -> None:
        self._ensure_open()
        with self._lock:
            self._paper_positions.clear()
            self._paper_short_margin_by_pos.clear()
            for p in positions:
                acct = p.account_id or self._account_id
                canon = self.canonical_symbol(p.symbol)
                self._paper_positions[(acct, canon)] = PositionSnapshot(
                    route=self.descriptor.route_key,
                    account_id=acct,
                    symbol=canon,
                    position_side=p.position_side,
                    quantity=p.quantity,
                    quantity_unit=p.quantity_unit,
                    avg_entry_price=p.avg_entry_price,
                    mark_price=p.mark_price,
                    unrealized_pnl=p.unrealized_pnl,
                    strategy_id=p.strategy_id,
                    observed_at_utc=p.observed_at_utc,
                    venue_extensions=dict(p.venue_extensions),
                )

    def load_scrip_master_specs(self, rows: Sequence[Mapping[str, Any]]) -> int:
        """Ingest `OpenAPIScripMaster` or `searchScrip` rows into spec & tradingsymbol caches."""
        self._ensure_open()
        projected = project_angelone_instrument_rules(list(rows), market_type="STK")
        now_mono = time.monotonic()
        with self._lock:
            for sp in projected:
                canon = sp.instrument_id.canonical_symbol
                self._specs[canon] = sp
                self._specs_fetched_at[canon] = now_mono
                if sp.instrument_id.base_ccy:
                    self._feed.register_trading_symbol(canon, sp.instrument_id.base_ccy)
        return len(projected)

    # ------------------------------------------------------------------
    # DirectWriteProviderPort (4 members)
    # ------------------------------------------------------------------
    def current_session_generation(self) -> int:
        return self._direct_writer.current_session_generation()

    def bump_session_generation(self) -> int:
        self._ensure_open()
        return self._direct_writer.bump_session_generation()

    def reserve_native_identity(
        self,
        *,
        account_id: str,
        client_order_id: str | None = None,
    ) -> NativeOrderIdentity:
        self._ensure_open()
        return self._direct_writer.reserve_native_identity(
            account_id=account_id, client_order_id=client_order_id
        )

    def _lookup_cached_spec(self, canon_symbol: str) -> InstrumentSpec | None:
        with self._lock:
            return self._specs.get(canon_symbol)

    def send_single_write(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> WriteOutcome:
        self._ensure_open()
        if not self._write_enabled:
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] Write operations disabled (write_enabled=False)"
            )
        if grant.route != self.descriptor.route_key:
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] WriteAdmissionGrant route mismatch: {grant.route!r}"
            )
        if self.is_remote_backend:
            return self._direct_writer.send_single_write(grant, operation, request)

        if operation in {"cancel_all", "cancel_all_orders"}:
            raise CapabilityNotSupportedError(
                "[ANGELONE___STK] Official Angel One SmartAPI provides no bulk cancel_all endpoint"
            )
        if operation == "place_order":
            if not isinstance(request, OrderRequest):
                raise ContractError("[ANGELONE___STK] place_order requires OrderRequest")
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_place_order(grant, native_id, request)
        if operation == "amend_order":
            if not isinstance(request, AmendOrderRequest):
                raise ContractError("[ANGELONE___STK] amend_order requires AmendOrderRequest")
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_amend_order(grant, native_id, request)
        if operation == "cancel_order":
            if not isinstance(request, CancelOrderRequest):
                raise ContractError("[ANGELONE___STK] cancel_order requires CancelOrderRequest")
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_cancel_order(grant, native_id, request)

        raise CapabilityNotSupportedError(
            f"[{self.descriptor.route_key}] Unsupported write operation {operation!r}"
        )

    # ------------------------------------------------------------------
    # RouteDriverPort (11+ mandatory read & lifecycle methods)
    # ------------------------------------------------------------------
    def get_instrument_spec(self, symbol: str, *, force_refresh: bool = False) -> InstrumentSpec:
        self._ensure_open()
        canon = self.canonical_symbol(symbol)
        exch, _tok = parse_angelone_symbol(canon)

        if self.is_remote_backend:
            now_mono = time.monotonic()
            with self._lock:
                fetched_at = self._specs_fetched_at.get(canon)
                fresh = (
                    not force_refresh
                    and fetched_at is not None
                    and (now_mono - fetched_at) < self._specs_ttl_sec
                    and canon in self._specs
                )
            if not fresh and force_refresh:
                rows = self._call_remote_read(
                    "scrip_master_unavailable",
                    self._feed.fetch_public_scrip_master,
                )
                self.load_scrip_master_specs(rows)
            elif not fresh and canon not in self._specs:
                with contextlib.suppress(Exception):
                    rows = self._feed.fetch_public_scrip_master()
                    self.load_scrip_master_specs(rows)

        with self._lock:
            existing = self._specs.get(canon)
            if existing is not None:
                if existing.instrument_id.base_ccy:
                    self._feed.register_trading_symbol(canon, existing.instrument_id.base_ccy)
                return existing
            default_tick = Decimal("0.0025") if exch == "CDS" else Decimal("0.05")
            fallback = InstrumentSpec(
                instrument_id=self._codec.to_instrument_id(canon),
                native_quantity_unit="shares",
                tick_size=default_tick,
                lot_size=Decimal("1"),
                min_qty=Decimal("1"),
                contract_multiplier=Decimal("1"),
            )
            self._specs[canon] = fallback
            return fallback

    def get_ticker(self, symbol: str) -> TickerSnapshot:
        self._ensure_open()
        canon = self.canonical_symbol(symbol)

        if self.is_remote_backend:
            self._require_remote_credentials("get_ticker")
            resp = self._call_remote_read(
                "ticker_unavailable",
                lambda: self._feed.get_market_quote(canon, mode="FULL"),
            )
            payload = self._unwrap_remote_payload(resp, reason="ticker_unavailable")
            container = AngelOneTickerData(payload, canon, "STK", has_been_json_encoded=True)
            decs = container.extract_decimals_inr()
            last_px = decs["last_price"]
            bid_px = decs["bid_price"]
            ask_px = decs["ask_price"]
            if last_px is None and bid_px is None and ask_px is None:
                raise SnapshotUnavailableError(self.descriptor.route_key, "ticker_empty")
            if bid_px is not None and ask_px is not None and bid_px > ask_px:
                raise SnapshotUnavailableError(self.descriptor.route_key, f"inverted_bbo:{canon}")
            snap = TickerSnapshot(
                route=self.descriptor.route_key,
                symbol=canon,
                last_price=last_px,
                bid_price=bid_px,
                ask_price=ask_px,
                bid_size=decs["bid_size"],
                ask_size=decs["ask_size"],
                observed_at_utc=datetime.now(UTC),
            )
            with self._lock:
                self._cache_put_locked(self._tickers, canon, snap)
            return snap

        with self._lock:
            seeded = self._tickers.get(canon)
        if seeded is not None:
            return seeded
        spec = self.get_instrument_spec(canon)
        ref = to_decimal(DEFAULT_PAPER_REF_PRICES_INR.get(canon, "100.00"), "100.00")
        return TickerSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            last_price=ref,
            bid_price=max(spec.tick_size, ref - spec.tick_size),
            ask_price=ref + spec.tick_size,
            bid_size=Decimal("10"),
            ask_size=Decimal("10"),
            observed_at_utc=datetime.now(UTC),
        )

    def get_orderbook(self, symbol: str, *, depth: int = 20) -> OrderBookSnapshot:
        self._ensure_open()
        if isinstance(depth, bool) or not isinstance(depth, int) or depth <= 0:
            raise ContractError(f"[ANGELONE] depth must be a positive integer, got {depth!r}")
        canon = self.canonical_symbol(symbol)
        # REST `/market/v1/quote/` `FULL` mode provides Best-5 depth (`depth.buy` / `depth.sell`);
        # WebSocket Streaming 2.0 Mode 4 provides 20-level depth on `NSE_CM`.
        bounded = min(depth, 20)

        if self.is_remote_backend:
            self._require_remote_credentials("get_orderbook")
            resp = self._call_remote_read(
                "orderbook_unavailable",
                lambda: self._feed.get_market_quote(canon, mode="FULL"),
            )
            payload = self._unwrap_remote_payload(resp, reason="orderbook_unavailable")
            ob = AngelOneOrderBookData(payload, canon, "STK", has_been_json_encoded=True)
            bids, asks = ob.extract_decimal_levels()
            bids = bids[:bounded]
            asks = asks[:bounded]
            if bids and asks and bids[0][0] >= asks[0][0]:
                raise SnapshotUnavailableError(
                    self.descriptor.route_key, f"crossed_orderbook:{canon}"
                )
            snap = OrderBookSnapshot(
                route=self.descriptor.route_key,
                symbol=canon,
                bids=bids,
                asks=asks,
                observed_at_utc=datetime.now(UTC),
            )
            with self._lock:
                self._cache_put_locked(self._books, canon, snap)
            return snap

        with self._lock:
            seeded = self._books.get(canon)
        if seeded is not None:
            return OrderBookSnapshot(
                route=seeded.route,
                symbol=seeded.symbol,
                bids=seeded.bids[:bounded],
                asks=seeded.asks[:bounded],
                sequence=seeded.sequence,
                observed_at_utc=seeded.observed_at_utc,
            )
        tk = self.get_ticker(canon)
        return OrderBookSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            bids=((tk.bid_price, tk.bid_size or Decimal("10")),) if tk.bid_price else (),
            asks=((tk.ask_price, tk.ask_size or Decimal("10")),) if tk.ask_price else (),
            observed_at_utc=tk.observed_at_utc,
        )

    def get_bars(
        self,
        symbol: str,
        timeframe: str,
        *,
        limit: int = 100,
    ) -> tuple[BarSnapshot, ...]:
        self._ensure_open()
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ContractError(f"[ANGELONE] limit must be a positive integer, got {limit!r}")
        canon = self.canonical_symbol(symbol)
        # Fail-fast on unsupported intervals (e.g. legacy non-existent `'1W'`) across all backends
        resolve_angelone_candle_interval(timeframe)
        bar_key = (canon, timeframe.strip().lower())

        if self.is_remote_backend:
            self._require_remote_credentials("get_bars")
            resp = self._call_remote_read(
                "bars_unavailable",
                lambda: self._feed.get_candle_data(canon, timeframe, count=limit),
            )
            payload = self._unwrap_remote_payload(resp, reason="bars_unavailable")
            bars = project_angelone_bar_snapshots(
                payload,
                route=self.descriptor.route_key,
                symbol=canon,
                timeframe=timeframe,
            )
            sliced = bars[-min(limit, 2000) :]
            with self._lock:
                self._cache_put_locked(self._bars, bar_key, sliced)
            return sliced

        with self._lock:
            seeded = self._bars.get(bar_key)
            if seeded is not None:
                self._bars.move_to_end(bar_key)
        if seeded is not None:
            return seeded[-min(limit, 2000) :]
        return ()

    def fetch_balances(self, account_id: str) -> tuple[BalanceSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_balances")
            resp = self._call_remote_read("balances_unavailable", self._feed.get_rms)
            payload = self._unwrap_remote_payload(resp, reason="balances_unavailable")
            metrics = extract_rms_metrics(payload)
            avail = metrics["available_margin"]
            used = metrics["used_margin"]
            total = metrics["total_margin"]
            return (
                BalanceSnapshot(
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    currency="INR",
                    total=total,
                    available=avail,
                    locked=used,
                    observed_at_utc=datetime.now(UTC),
                    venue_extensions={
                        "exchange": "ANGELONE",
                        "environment": self._environment,
                        "execution_backend": self._active_backend,
                        "available_cash": str(metrics["available_cash"]),
                        "intraday_payin": str(metrics["intraday_payin"]),
                        "collateral": str(metrics["collateral"]),
                        "unrealized_pnl": str(metrics["unrealized_pnl"]),
                        "realized_pnl": str(metrics["realized_pnl"]),
                    },
                ),
            )

        with self._lock:
            bal = self._ensure_paper_account_locked(account_id)
            free = bal["free"]
            locked = bal["locked"]
            total_unrl, long_mv, short_unrl = self._compute_paper_valuation_locked(account_id)
        return (
            BalanceSnapshot(
                route=self.descriptor.route_key,
                account_id=account_id,
                currency="INR",
                total=free + locked,
                available=free,
                locked=locked,
                observed_at_utc=datetime.now(UTC),
                venue_extensions={
                    "exchange": "ANGELONE",
                    "environment": "paper",
                    "execution_backend": "local_paper",
                    "simulated": True,
                    "unrealized_pnl": str(total_unrl),
                    "long_market_value": str(long_mv),
                    "short_unrealized_pnl": str(short_unrl),
                },
            ),
        )

    def get_account_summary(self, account_id: str) -> AccountSummary:
        self._ensure_open()
        balances = self.fetch_balances(account_id)
        inr = balances[0]
        unrl = to_decimal(inr.venue_extensions.get("unrealized_pnl"), "0")
        ext: dict[str, Any] = {
            "exchange": "ANGELONE",
            "environment": self._environment,
            "execution_backend": self._active_backend,
            "unrealized_pnl": str(unrl),
        }
        if self._active_backend == "local_paper":
            long_mv = to_decimal(inr.venue_extensions.get("long_market_value"), "0")
            short_unrl = to_decimal(inr.venue_extensions.get("short_unrealized_pnl"), "0")
            equity = inr.total + long_mv + short_unrl
            ext["long_market_value"] = str(long_mv)
            ext["short_unrealized_pnl"] = str(short_unrl)
            ext["simulated"] = True
        else:
            equity = inr.total + unrl
        return AccountSummary(
            route=self.descriptor.route_key,
            account_id=account_id,
            valuation_currency="INR",
            equity=equity,
            available_margin=inr.available,
            used_margin=inr.locked,
            observed_at_utc=inr.observed_at_utc,
            venue_extensions=ext,
        )

    def fetch_positions(self, account_id: str) -> tuple[PositionSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_positions")
            resp = self._call_remote_read("positions_unavailable", self._feed.get_positions)
            payload = self._unwrap_remote_payload(resp, reason="positions_unavailable")
            raw_data = payload.get("data")
            if raw_data is None:
                return ()
            if not isinstance(raw_data, list):
                raise SnapshotUnavailableError(self.descriptor.route_key, "positions_malformed")
            rows: list[Any] = raw_data
            now_utc = datetime.now(UTC)
            out: list[PositionSnapshot] = []
            for row in rows:
                if not isinstance(row, Mapping):
                    continue
                exch = str(row.get("exchange") or "").strip().upper()
                tok_str = str(row.get("symboltoken") or "").strip()
                if not exch or not tok_str.isdigit() or int(tok_str) <= 0:
                    continue
                try:
                    canon = self.canonical_symbol(f"{exch}:{tok_str}")
                except ContractError:
                    continue
                tsym = str(row.get("tradingsymbol") or "").strip()
                if tsym:
                    self._feed.register_trading_symbol(canon, tsym)

                if row.get("netqty") not in (None, ""):
                    net_qty = to_decimal(row.get("netqty"), "0")
                else:
                    buy_q = to_decimal(row.get("buyqty"), "0") + to_decimal(
                        row.get("cfbuyqty"), "0"
                    )
                    sell_q = to_decimal(row.get("sellqty"), "0") + to_decimal(
                        row.get("cfsellqty"), "0"
                    )
                    net_qty = buy_q - sell_q
                if net_qty == Decimal("0"):
                    continue

                side: Literal["LONG", "SHORT"]
                if net_qty > Decimal("0"):
                    side = "LONG"
                    avg_dec = to_decimal(
                        row.get("totalbuyavgprice")
                        if row.get("totalbuyavgprice") not in (None, "", "0", "0.0")
                        else row.get("buyavgprice"),
                        "0",
                    )
                else:
                    side = "SHORT"
                    avg_dec = to_decimal(
                        row.get("totalsellavgprice")
                        if row.get("totalsellavgprice") not in (None, "", "0", "0.0")
                        else row.get("sellavgprice"),
                        "0",
                    )
                ltp_dec = to_decimal(row.get("ltp"), "0")
                unrl_dec = to_decimal(row.get("unrealised"), "0")
                real_dec = to_decimal(row.get("realised"), "0")
                out.append(
                    PositionSnapshot(
                        route=self.descriptor.route_key,
                        account_id=account_id,
                        symbol=canon,
                        position_side=side,
                        quantity=abs(net_qty),
                        quantity_unit="shares",
                        avg_entry_price=avg_dec if avg_dec > Decimal("0") else None,
                        mark_price=ltp_dec if ltp_dec > Decimal("0") else None,
                        unrealized_pnl=unrl_dec,
                        observed_at_utc=now_utc,
                        venue_extensions={
                            "exchange": "ANGELONE",
                            "angelone_exchange": exch,
                            "tradingsymbol": tsym,
                            "product_type": str(row.get("producttype") or "INTRADAY").upper(),
                            "realized_pnl": str(real_dec),
                        },
                    )
                )
            return tuple(out)

        with self._lock:
            return tuple(p for p in self._paper_positions.values() if p.account_id == account_id)

    def fetch_holdings(self, account_id: str) -> tuple[PositionSnapshot, ...]:
        """Fetch Demat holdings via `GET /rest/secure/angelbroking/portfolio/v1/getAllHolding`."""
        self._ensure_open()
        if not self.is_remote_backend:
            return ()
        self._require_remote_credentials("fetch_holdings")
        resp = self._call_remote_read("holdings_unavailable", self._feed.get_all_holding)
        payload = self._unwrap_remote_payload(resp, reason="holdings_unavailable")
        raw_data = payload.get("data")
        if raw_data is None:
            return ()
        if isinstance(raw_data, Mapping):
            rows_raw = raw_data.get("holdings")
        elif isinstance(raw_data, list):
            rows_raw = raw_data
        else:
            raise SnapshotUnavailableError(self.descriptor.route_key, "holdings_malformed")
        rows = [] if rows_raw is None else rows_raw
        if not isinstance(rows, list):
            raise SnapshotUnavailableError(self.descriptor.route_key, "holdings_malformed")

        now_utc = datetime.now(UTC)
        out: list[PositionSnapshot] = []
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            qty = to_decimal(
                row.get("quantity")
                if row.get("quantity") is not None
                else row.get("realisedquantity"),
                "0",
            )
            if qty <= Decimal("0"):
                continue
            exch = str(row.get("exchange") or "NSE").strip().upper()
            tok_str = str(row.get("symboltoken") or "").strip()
            if not tok_str.isdigit() or int(tok_str) <= 0:
                continue
            try:
                canon = self.canonical_symbol(f"{exch}:{tok_str}")
            except ContractError:
                continue
            tsym = str(row.get("tradingsymbol") or "").strip()
            if tsym:
                self._feed.register_trading_symbol(canon, tsym)
            avg_px = to_decimal(row.get("averageprice"), "0")
            ltp_px = to_decimal(row.get("ltp"), "0")
            pnl_dec = to_decimal(row.get("profitandloss"), "0")
            out.append(
                PositionSnapshot(
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    symbol=canon,
                    position_side="LONG",
                    quantity=qty,
                    quantity_unit="shares",
                    avg_entry_price=avg_px if avg_px > Decimal("0") else None,
                    mark_price=ltp_px if ltp_px > Decimal("0") else None,
                    unrealized_pnl=pnl_dec,
                    observed_at_utc=now_utc,
                    venue_extensions={
                        "exchange": "ANGELONE",
                        "holding_type": "DEMAT_HOLDING",
                        "angelone_exchange": exch,
                        "tradingsymbol": tsym,
                        "isin": str(row.get("isin") or ""),
                        "t1_quantity": str(to_decimal(row.get("t1quantity"), "0")),
                        "authorised_quantity": str(to_decimal(row.get("authorisedquantity"), "0")),
                        "collateral_quantity": str(to_decimal(row.get("collateralquantity"), "0")),
                    },
                )
            )
        return tuple(out)

    def fetch_open_orders(self, account_id: str) -> tuple[OrderSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_open_orders")
            resp = self._call_remote_read("open_orders_unavailable", self._feed.get_order_book)
            payload = self._unwrap_remote_payload(resp, reason="open_orders_unavailable")
            raw_data = payload.get("data")
            if raw_data is None:
                return ()
            if not isinstance(raw_data, list):
                raise SnapshotUnavailableError(self.descriptor.route_key, "open_orders_malformed")
            rev_map = self._direct_writer._reverse_trading_symbol_map()
            active: list[OrderSnapshot] = []
            for row in raw_data:
                if not isinstance(row, Mapping):
                    continue
                exch = str(row.get("exchange") or "NSE").strip().upper()
                tok = str(row.get("symboltoken") or "").strip()
                tsym = str(row.get("tradingsymbol") or row.get("script") or "").strip()

                resolved_canon: str | None = None
                if exch and tok.isdigit() and int(tok) > 0:
                    with contextlib.suppress(ContractError):
                        resolved_canon = self.canonical_symbol(f"{exch}:{tok}")
                elif exch and tsym:
                    resolved_canon = rev_map.get(f"{exch}:{tsym.upper()}")
                # Never fabricate NSE:3045 for rows lacking both a valid symboltoken and known tsym
                if resolved_canon is None:
                    continue
                if tsym:
                    self._feed.register_trading_symbol(resolved_canon, tsym)
                    rev_map[f"{resolved_canon.split(':', 1)[0]}:{tsym.upper()}"] = resolved_canon

                oid = str(row.get("orderid") or "").strip()
                uoid = str(row.get("uniqueorderid") or "").strip() or None
                tag_str = str(row.get("ordertag") or "").strip() or None
                coid = self._direct_writer.lookup_client_order_id(
                    oid, unique_order_id=uoid, tag=tag_str, account_id=account_id
                )
                strat = self._direct_writer.lookup_strategy_id(oid, unique_order_id=uoid)
                snap = project_angelone_order_snapshot(
                    row,
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    codec=self._codec,
                    symbol_fallback=resolved_canon,
                    fallback_order_id=oid or uoid,
                    client_order_id=coid,
                    strategy_id=strat,
                    symbol_by_trading_symbol=rev_map,
                )
                if oid and uoid:
                    self._direct_writer._record_tracked_order(
                        oid_str=oid,
                        uoid_str=uoid,
                        coid_str=coid or oid,
                        tag_str=tag_str or "",
                        snap=snap,
                        strategy_id=strat,
                    )
                if snap.status in {
                    OrderLifecycleStatus.SUBMITTED,
                    OrderLifecycleStatus.OPEN,
                    OrderLifecycleStatus.PARTIALLY_FILLED,
                }:
                    active.append(snap)
            return tuple(active)

        with self._lock:
            return tuple(
                o
                for o in self._paper_orders.values()
                if o.account_id == account_id and o.status in ACTIVE_PAPER_STATUSES
            )

    def fetch_fills(
        self,
        account_id: str,
        *,
        cursor: str | None = None,
    ) -> tuple[tuple[FillSnapshot, ...], str | None]:
        self._ensure_open()
        cur_ms, cur_fid = parse_angelone_fills_cursor(cursor)

        if self.is_remote_backend:
            self._require_remote_credentials("fetch_fills")
            resp = self._call_remote_read("fills_unavailable", self._feed.get_trade_book)
            payload = self._unwrap_remote_payload(resp, reason="fills_unavailable")
            raw_data = payload.get("data")
            if raw_data is None:
                return (), cursor
            if not isinstance(raw_data, list):
                raise SnapshotUnavailableError(self.descriptor.route_key, "fills_malformed")
            matching: list[tuple[int, FillSnapshot]] = []
            for row in raw_data:
                if not isinstance(row, Mapping):
                    continue
                exch = str(row.get("exchange") or "").strip().upper()
                tok_str = str(row.get("symboltoken") or "").strip()
                if not exch or not tok_str.isdigit() or int(tok_str) <= 0:
                    continue
                try:
                    canon = self.canonical_symbol(f"{exch}:{tok_str}")
                except ContractError:
                    continue
                tsym = str(row.get("tradingsymbol") or "").strip()
                if tsym:
                    self._feed.register_trading_symbol(canon, tsym)
                fid = str(row.get("fillid") or "").strip()
                oid = str(row.get("orderid") or "").strip()
                if not fid or not oid:
                    continue
                px = to_decimal(row.get("fillprice"), "0")
                qty = to_decimal(row.get("fillsize"), "0")
                if px <= Decimal("0") or qty <= Decimal("0"):
                    continue
                ts_utc = parse_angelone_timestamp_utc(row.get("exchtime") or row.get("filltime"))
                exec_ms = int(ts_utc.timestamp() * 1000)
                if not is_fill_after_cursor(
                    exec_ms=exec_ms, fill_id=fid, cursor_ms=cur_ms, cursor_fid=cur_fid
                ):
                    continue
                side = (
                    OrderSide.SELL
                    if str(row.get("transactiontype") or "").strip().upper() == "SELL"
                    else OrderSide.BUY
                )
                coid = self._direct_writer.lookup_client_order_id(oid, account_id=account_id)
                strat = self._direct_writer.lookup_strategy_id(oid)
                snap = FillSnapshot(
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    symbol=canon,
                    fill_id=fid,
                    order_id=oid,
                    client_order_id=coid,
                    side=side,
                    price=px,
                    quantity=qty,
                    quantity_unit="shares",
                    fee=Decimal("0"),
                    fee_currency="INR",
                    strategy_id=strat,
                    occurred_at_utc=ts_utc,
                    venue_extensions={
                        "exchange": "ANGELONE",
                        "angelone_exchange": exch,
                        "tradingsymbol": tsym,
                        "product_type": str(row.get("producttype") or "INTRADAY").upper(),
                    },
                )
                matching.append((exec_ms, snap))

            matching.sort(key=lambda it: (it[0], angelone_fill_id_sort_key(it[1].fill_id)))
            fills_out = tuple(it[1] for it in matching)
            next_cur = f"{matching[-1][0]}:{matching[-1][1].fill_id}" if matching else cursor
            return fills_out, next_cur

        with self._lock:
            paper_matching: list[tuple[int, FillSnapshot]] = []
            for f in self._paper_fills:
                if f.account_id != account_id:
                    continue
                ms = int(f.occurred_at_utc.timestamp() * 1000)
                if is_fill_after_cursor(
                    exec_ms=ms, fill_id=f.fill_id, cursor_ms=cur_ms, cursor_fid=cur_fid
                ):
                    paper_matching.append((ms, f))
        paper_matching.sort(key=lambda it: (it[0], angelone_fill_id_sort_key(it[1].fill_id)))
        out_p = tuple(it[1] for it in paper_matching)
        next_p = (
            f"{paper_matching[-1][0]}:{paper_matching[-1][1].fill_id}" if paper_matching else cursor
        )
        return out_p, next_p

    def get_order(
        self,
        account_id: str,
        symbol: str,
        *,
        order_id: str | None = None,
        client_order_id: str | None = None,
    ) -> OrderSnapshot | None:
        self._ensure_open()
        canon = self.canonical_symbol(symbol)
        oid_clean = (
            str(order_id).strip() if order_id is not None and str(order_id).strip() else None
        )
        coid_clean = (
            client_order_id.strip()
            if client_order_id is not None and client_order_id.strip()
            else None
        )
        if oid_clean is None and coid_clean is None:
            return None

        if self.is_remote_backend:
            self._require_remote_credentials("get_order")
            rev_map = self._direct_writer._reverse_trading_symbol_map()
            resolved_oid = oid_clean or (
                self._direct_writer.lookup_venue_order_id(coid_clean, account_id=account_id)
                if coid_clean
                else None
            )
            uoid: str | None = None
            if resolved_oid is not None:
                uoid = self._direct_writer.lookup_unique_order_id(resolved_oid)
                if uoid is None and "-" in resolved_oid:
                    uoid = resolved_oid

            if uoid is not None:
                resp = self._call_remote_read(
                    "order_details_unavailable",
                    lambda: self._feed.get_order_details(uoid, symbol=canon),
                )
                raw = resp.get_input_data()
                if isinstance(raw, Mapping) and not is_angelone_payload_success(raw):
                    classified = classify_angelone_error(raw, binding=self._feed.credential_binding)
                    if classified is not None and classified.code in {"AB1013", "AB4006"}:
                        return None
                    self._unwrap_remote_payload(resp, reason="order_details_unavailable")
                payload = self._unwrap_remote_payload(resp, reason="order_details_unavailable")
                if payload.get("data") is None:
                    return None
                coid = coid_clean or self._direct_writer.lookup_client_order_id(
                    resolved_oid or uoid, unique_order_id=uoid, account_id=account_id
                )
                strat = self._direct_writer.lookup_strategy_id(
                    resolved_oid or uoid, unique_order_id=uoid
                )
                snap = project_angelone_order_snapshot(
                    payload,
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    codec=self._codec,
                    symbol_fallback=canon,
                    fallback_order_id=resolved_oid or uoid,
                    client_order_id=coid,
                    strategy_id=strat,
                    symbol_by_trading_symbol=rev_map,
                )
                return snap if snap.symbol == canon else None

            # Fallback: scan `getOrderBook` by numeric `orderid`, `uniqueorderid`, or `ordertag`
            book_resp = self._call_remote_read("order_book_unavailable", self._feed.get_order_book)
            book_payload = self._unwrap_remote_payload(book_resp, reason="order_book_unavailable")
            rows = book_payload.get("data")
            if isinstance(rows, list):
                for row in rows:
                    if not isinstance(row, Mapping):
                        continue
                    r_oid = str(row.get("orderid") or "").strip()
                    r_uoid = str(row.get("uniqueorderid") or "").strip()
                    r_tag = str(row.get("ordertag") or "").strip()
                    oid_match = oid_clean is not None and oid_clean in {r_oid, r_uoid}
                    tag_match = coid_clean is not None and r_tag == coid_clean
                    if oid_match or tag_match:
                        snap = project_angelone_order_snapshot(
                            row,
                            route=self.descriptor.route_key,
                            account_id=account_id,
                            codec=self._codec,
                            symbol_fallback=canon,
                            fallback_order_id=r_oid or r_uoid,
                            client_order_id=coid_clean or (r_tag or None),
                            symbol_by_trading_symbol=rev_map,
                        )
                        if snap.symbol == canon:
                            return snap
            return None

        with self._lock:
            oid = (
                oid_clean
                if oid_clean is not None
                else self._paper_order_id_by_coid.get((account_id, coid_clean or ""))
            )
            cand = self._paper_orders.get(oid or "")
            if cand is not None and cand.account_id == account_id and cand.symbol == canon:
                return cand
        return None

    def export_hot_state(self) -> dict[str, Any]:
        self._ensure_open()
        with self._lock:
            return {
                "route": self.descriptor.route_key,
                "account_id": self._account_id,
                "environment": self._environment,
                "execution_backend": self._active_backend,
                "rest_base_url": self._feed.get_environment_info()["rest_base_url"],
                "write_enabled": self._write_enabled,
                "subscribed_symbols": sorted(self._subscribed),
            }

    def raw_target(self) -> object:
        self._ensure_open()
        return self._feed

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            owns_feed = self._owns_feed
        if owns_feed:
            self._feed.disconnect()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        self.close()


def create_angelone_live_route_driver(
    *,
    manifest: VenuePluginManifest,
    descriptor: RouteDescriptor,
    route_config: Any = None,
    allow_keyring: bool = False,
    event_sink: Callable[..., Any] | None = None,
) -> AngelOneLiveRouteDriver:
    """Factory bound to `RouteDescriptor.route_driver_ref` for `ANGELONE___STK`."""
    return AngelOneLiveRouteDriver(
        manifest=manifest,
        descriptor=descriptor,
        route_config=route_config,
        allow_keyring=allow_keyring,
        event_sink=event_sink,
    )
