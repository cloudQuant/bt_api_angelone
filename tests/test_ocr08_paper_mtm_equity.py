"""Regression tests for OCR-08: local_paper MTM position revaluation and equity conservation."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal

from bt_api_base.contracts.models import (
    OrderRequest,
    OrderSide,
    OrderType,
    TickerSnapshot,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_angelone.live_route_driver import AngelOneLiveRouteDriver
from bt_api_angelone.manifest import build_manifest


@dataclass
class _PaperMtmCfg:
    account_id: str = "A123456"
    environment: str = "paper"
    write_enabled: bool = True
    options: dict[str, str] = field(default_factory=lambda: {"initial_equity_inr": "100000"})


def _grant(drv: AngelOneLiveRouteDriver, intent_id: str) -> WriteAdmissionGrant:
    native = drv.reserve_native_identity(account_id="A123456")
    return WriteAdmissionGrant(
        intent_id=intent_id,
        route="ANGELONE___STK",
        session_generation=drv.current_session_generation(),
        native_identity=native,
    )


def test_local_paper_mtm_revaluation_and_liquidation_equity_conservation() -> None:
    manifest = build_manifest()
    desc = manifest.routes["ANGELONE___STK"]
    with AngelOneLiveRouteDriver(
        manifest=manifest,
        descriptor=desc,
        route_config=_PaperMtmCfg(),
    ) as drv:
        assert drv.get_account_summary("A123456").equity == Decimal("100000.00")

        # 1. Seed initial flat BBO @ 500.00 and buy 10 shares LONG
        drv.seed_ticker(
            TickerSnapshot(
                route="ANGELONE___STK",
                symbol="NSE:3045",
                last_price=Decimal("500.00"),
                bid_price=Decimal("500.00"),
                ask_price=Decimal("500.00"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        out_buy = drv.send_single_write(
            _grant(drv, "mtm-buy-10"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                quantity=Decimal("10"),
                quantity_unit="shares",
            ),
        )
        assert out_buy.status == WriteStatus.SENT
        # Equity MUST stay 100,000.00 (95,000 cash + 5,000 LONG market value), NOT drop to 95,000!
        assert drv.get_account_summary("A123456").equity == Decimal("100000.00")

        # 2. Rally to 550.00 -> LONG position mark_price=550, unrealized_pnl=+500, equity=100,500
        drv.seed_ticker(
            TickerSnapshot(
                route="ANGELONE___STK",
                symbol="NSE:3045",
                last_price=Decimal("550.00"),
                bid_price=Decimal("550.00"),
                ask_price=Decimal("550.00"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        pos_long = drv.fetch_positions("A123456")[0]
        assert pos_long.position_side == "LONG"
        assert pos_long.mark_price == Decimal("550.00")
        assert pos_long.unrealized_pnl == Decimal("500.00")
        summary_long = drv.get_account_summary("A123456")
        assert summary_long.equity == Decimal("100500.00")
        assert summary_long.venue_extensions["unrealized_pnl"] == "500.00"

        # 3. Flip from +10 LONG to -15 SHORT @ 550.00 (sell 25 shares) -> equity stays 100,500.00
        out_flip = drv.send_single_write(
            _grant(drv, "mtm-flip-short"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                quantity=Decimal("25"),
                quantity_unit="shares",
            ),
        )
        assert out_flip.status == WriteStatus.SENT
        pos_short = drv.fetch_positions("A123456")[0]
        assert pos_short.position_side == "SHORT"
        assert pos_short.quantity == Decimal("15")
        assert drv.get_account_summary("A123456").equity == Decimal("100500.00")

        # 4. Drop to 530.00 -> SHORT 15 gains +300.00 unrealized -> equity=100,800.00
        drv.seed_ticker(
            TickerSnapshot(
                route="ANGELONE___STK",
                symbol="NSE:3045",
                last_price=Decimal("530.00"),
                bid_price=Decimal("530.00"),
                ask_price=Decimal("530.00"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        pos_short_mtm = drv.fetch_positions("A123456")[0]
        assert pos_short_mtm.mark_price == Decimal("530.00")
        assert pos_short_mtm.unrealized_pnl == Decimal("300.00")
        assert drv.get_account_summary("A123456").equity == Decimal("100800.00")

        # 5. Cover 15 SHORT @ 530.00 -> flat position, cash & equity both equal 100,800.00
        out_cov = drv.send_single_write(
            _grant(drv, "mtm-cover"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                quantity=Decimal("15"),
                quantity_unit="shares",
            ),
        )
        assert out_cov.status == WriteStatus.SENT
        assert drv.fetch_positions("A123456") == ()
        assert drv.fetch_balances("A123456")[0].available == Decimal("100800.00")
        assert drv.get_account_summary("A123456").equity == Decimal("100800.00")
