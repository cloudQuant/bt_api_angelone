"""Regression tests for BHS-07 local_paper atomic margin lock, short margin, and stop matching."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal

from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderType,
    TickerSnapshot,
    TimeInForce,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_angelone.live_route_driver import AngelOneLiveRouteDriver
from bt_api_angelone.manifest import build_manifest


@dataclass
class _PaperCfg:
    account_id: str = "A123456"
    environment: str = "paper"
    write_enabled: bool = True
    options: dict[str, str] = field(default_factory=lambda: {"initial_equity_inr": "10000"})


def _grant(
    drv: AngelOneLiveRouteDriver,
    intent_id: str,
    client_order_id: str | None = None,
) -> WriteAdmissionGrant:
    native = drv.reserve_native_identity(account_id="A123456", client_order_id=client_order_id)
    return WriteAdmissionGrant(
        intent_id=intent_id,
        route="ANGELONE___STK",
        session_generation=drv.current_session_generation(),
        native_identity=native,
    )


def test_bhs07_failed_amend_preserves_margin_lock_and_cross_symbol_rejected() -> None:
    manifest = build_manifest()
    desc = manifest.routes["ANGELONE___STK"]
    with AngelOneLiveRouteDriver(
        manifest=manifest,
        descriptor=desc,
        route_config=_PaperCfg(),
    ) as drv:
        drv.seed_ticker(
            TickerSnapshot(
                route="ANGELONE___STK",
                symbol="NSE:3045",
                last_price=Decimal("570.00"),
                bid_price=Decimal("569.95"),
                ask_price=Decimal("570.05"),
                observed_at_utc=datetime.now(UTC),
            )
        )

        # FOK rejected on SmartAPI
        out_fok = drv.send_single_write(
            _grant(drv, "fok-1"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("560.00"),
                time_in_force=TimeInForce.FOK,
            ),
        )
        assert out_fok.status == WriteStatus.DEFINITE_REJECT
        assert out_fok.error_code == "AB1008"

        # Place resting BUY 10 @ 560.00 -> locks 5600.00 INR (free = 4400.00)
        out_open = drv.send_single_write(
            _grant(drv, "buy-1", client_order_id="P-LOCK-1"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("560.00"),
                client_order_id="P-LOCK-1",
            ),
        )
        assert out_open.status == WriteStatus.SENT
        bal1 = drv.fetch_balances("A123456")[0]
        assert bal1.locked == Decimal("5600.00")
        assert bal1.available == Decimal("4400.00")

        # Failed amend to 20 shares @ 560.00 (requires 11200 > 10000) MUST NOT drop 5600 lock!
        out_fail_am = drv.send_single_write(
            _grant(drv, "am-fail"),
            "amend_order",
            AmendOrderRequest(
                symbol="NSE:3045",
                client_order_id="P-LOCK-1",
                new_quantity=Decimal("20"),
                quantity_unit="shares",
                new_price=Decimal("560.00"),
            ),
        )
        assert out_fail_am.status == WriteStatus.DEFINITE_REJECT
        assert out_fail_am.error_code == "INSUFFICIENT_MARGIN"
        bal_after_fail = drv.fetch_balances("A123456")[0]
        assert bal_after_fail.locked == Decimal("5600.00")
        assert bal_after_fail.available == Decimal("4400.00")

        # Cross-symbol amend and cancel rejected
        out_x_am = drv.send_single_write(
            _grant(drv, "am-xsym"),
            "amend_order",
            AmendOrderRequest(
                symbol="NSE:2885",
                client_order_id="P-LOCK-1",
                new_price=Decimal("561.00"),
            ),
        )
        assert out_x_am.status == WriteStatus.DEFINITE_REJECT
        assert out_x_am.error_code == "ORDER_SYMBOL_MISMATCH"

        out_x_canc = drv.send_single_write(
            _grant(drv, "canc-xsym"),
            "cancel_order",
            CancelOrderRequest(symbol="NSE:2885", client_order_id="P-LOCK-1"),
        )
        assert out_x_canc.status == WriteStatus.DEFINITE_REJECT
        assert out_x_canc.error_code == "ORDER_SYMBOL_MISMATCH"

        # Amending BUY LIMIT price across ask (570.10 >= 570.05) fills immediately at 570.05!
        out_cross = drv.send_single_write(
            _grant(drv, "am-cross"),
            "amend_order",
            AmendOrderRequest(
                symbol="NSE:3045",
                client_order_id="P-LOCK-1",
                new_price=Decimal("570.10"),
            ),
        )
        assert out_cross.status == WriteStatus.SENT
        assert out_cross.order is not None
        assert out_cross.order.status == OrderLifecycleStatus.FILLED
        assert out_cross.order.avg_fill_price == Decimal("570.05")


def test_bhs07_naked_short_margin_settlement_and_stop_order_triggering() -> None:
    manifest = build_manifest()
    desc = manifest.routes["ANGELONE___STK"]
    with AngelOneLiveRouteDriver(
        manifest=manifest,
        descriptor=desc,
        route_config=_PaperCfg(),
    ) as drv:
        drv.seed_ticker(
            TickerSnapshot(
                route="ANGELONE___STK",
                symbol="NSE:3045",
                last_price=Decimal("500.00"),
                bid_price=Decimal("500.00"),
                ask_price=Decimal("500.05"),
                observed_at_utc=datetime.now(UTC),
            )
        )

        # 1. Naked short exceeding 10,000 INR equity is rejected with INSUFFICIENT_MARGIN
        out_big_short = drv.send_single_write(
            _grant(drv, "short-big"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                quantity=Decimal("50"),
                quantity_unit="shares",
            ),
        )
        assert out_big_short.status == WriteStatus.DEFINITE_REJECT
        assert out_big_short.error_code == "INSUFFICIENT_MARGIN"

        # 2. Short 10 shares @ 500.00 -> locks 5000.00 (free = 5000.00, NEVER 15000.00!)
        out_short = drv.send_single_write(
            _grant(drv, "short-10"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                quantity=Decimal("10"),
                quantity_unit="shares",
            ),
        )
        assert out_short.status == WriteStatus.SENT
        assert out_short.order is not None
        assert out_short.order.status == OrderLifecycleStatus.FILLED
        bal_short = drv.fetch_balances("A123456")[0]
        assert bal_short.available == Decimal("5000.00")
        assert bal_short.locked == Decimal("5000.00")

        # 3. Resting BUY STOP_MARKET at trigger 505.00 to cover 10 shares stays OPEN at 500.00
        out_stop = drv.send_single_write(
            _grant(drv, "stop-cov", client_order_id="STOP-1"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.STOP_MARKET,
                quantity=Decimal("10"),
                quantity_unit="shares",
                stop_price=Decimal("505.00"),
                client_order_id="STOP-1",
            ),
        )
        assert out_stop.status == WriteStatus.SENT
        assert out_stop.order is not None
        assert out_stop.order.status == OrderLifecycleStatus.OPEN

        # Ticker rallies to 505.00 -> triggers STOP_MARKET buy-to-cover at ask 505.00 (-50 INR loss)
        drv.seed_ticker(
            TickerSnapshot(
                route="ANGELONE___STK",
                symbol="NSE:3045",
                last_price=Decimal("505.00"),
                bid_price=Decimal("504.95"),
                ask_price=Decimal("505.00"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        assert drv.fetch_open_orders("A123456") == ()
        assert drv.fetch_positions("A123456") == ()
        bal_flat = drv.fetch_balances("A123456")[0]
        assert bal_flat.locked == Decimal("0")
        assert bal_flat.available == Decimal("9950.00")
