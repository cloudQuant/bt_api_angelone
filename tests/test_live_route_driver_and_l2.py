"""Tests for `AngelOneLiveRouteDriver` (11+ methods), typed ports, local paper & L2 `BtApi`."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from bt_api_base.contracts.errors import ContractError
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderType,
    TickerSnapshot,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_angelone.live_route_driver import AngelOneLiveRouteDriver
from bt_api_angelone.manifest import build_manifest
from bt_api_angelone.typed_ports import (
    create_angelone_account_session_port,
    create_angelone_identity_assurance_port,
    create_angelone_market_session_port,
    create_angelone_order_position_evidence_port,
)
from tests.conftest import build_mock_feed


@dataclass
class _StubRouteConfig:
    account_id: str = "A123456"
    environment: str = "paper"
    write_enabled: bool = True
    options: dict[str, str] = field(default_factory=dict)


def _driver_grant(
    driver: AngelOneLiveRouteDriver,
    *,
    intent_id: str,
    account_id: str = "A123456",
    client_order_id: str | None = None,
) -> WriteAdmissionGrant:
    native = driver.reserve_native_identity(account_id=account_id, client_order_id=client_order_id)
    return WriteAdmissionGrant(
        intent_id=intent_id,
        route="ANGELONE___STK",
        session_generation=driver.current_session_generation(),
        native_identity=native,
    )


def test_live_route_driver_remote_wire_11_plus_methods_and_typed_ports() -> None:
    manifest = build_manifest()
    desc = manifest.routes["ANGELONE___STK"]
    feed = build_mock_feed(environment="paper")

    with AngelOneLiveRouteDriver(
        manifest=manifest,
        descriptor=desc,
        route_config=_StubRouteConfig(environment="paper", write_enabled=True),
        feed=feed,
    ) as driver:
        assert driver.active_backend == "venue_mock"

        # 1. get_instrument_spec (`force_refresh=True` loads OpenAPIScripMaster.json)
        spec = driver.get_instrument_spec("NFO:108725", force_refresh=True)
        assert spec.tick_size == Decimal("0.05")
        assert spec.lot_size == Decimal("1300")

        # 2. get_ticker (`POST /market/v1/quote/` FULL)
        tk = driver.get_ticker("NSE:3045")
        assert tk.last_price == Decimal("568.25")
        assert tk.bid_price == Decimal("568.2")
        assert tk.ask_price == Decimal("568.25")

        # 3. get_orderbook
        ob = driver.get_orderbook("NSE:3045", depth=5)
        assert len(ob.bids) == 5
        assert ob.bids[0][0] == Decimal("568.2")
        assert ob.asks[0][0] == Decimal("568.25")

        # 4. get_bars (`POST /historical/v1/getCandleData`)
        bars = driver.get_bars("NSE:3045", "1m", limit=3)
        assert len(bars) == 3
        assert bars[0].open == Decimal("567.0")
        assert bars[-1].close == Decimal("568.6")

        # 5. fetch_balances & 6. get_account_summary (`GET /user/v1/getRMS`)
        bals = driver.fetch_balances("A123456")
        assert len(bals) == 1
        assert bals[0].currency == "INR"
        assert bals[0].available == Decimal("245000.50")
        assert bals[0].locked == Decimal("29999.50")

        summary = driver.get_account_summary("A123456")
        assert summary.valuation_currency == "INR"
        assert summary.available_margin == Decimal("245000.50")
        assert summary.equity == bals[0].total + Decimal("1250.25")

        # 7. fetch_positions (`GET /order/v1/getPosition`) & 8. fetch_holdings (`getAllHolding`)
        positions = driver.fetch_positions("A123456")
        assert len(positions) == 1
        assert positions[0].symbol == "NSE:3045"
        assert positions[0].quantity == Decimal("20")
        assert positions[0].unrealized_pnl == Decimal("45.00")

        holdings = driver.fetch_holdings("A123456")
        assert len(holdings) == 1
        assert holdings[0].symbol == "NSE:1594"
        assert holdings[0].quantity == Decimal("15")
        assert holdings[0].venue_extensions["isin"] == "INE009A01021"

        # 9. fetch_open_orders (`GET /order/v1/getOrderBook` filters active `open` orders)
        open_orders = driver.fetch_open_orders("A123456")
        assert len(open_orders) == 1
        assert open_orders[0].order_id == "201020000000080"
        assert open_orders[0].status == OrderLifecycleStatus.OPEN

        # 10. fetch_fills (`GET /order/v1/getTradeBook` + monotonic cursor pagination)
        fills, cur = driver.fetch_fills("A123456")
        assert len(fills) == 1
        assert fills[0].fill_id == "90001122"
        assert fills[0].price == Decimal("2945.0")
        fills_after, _ = driver.fetch_fills("A123456", cursor=cur)
        assert fills_after == ()

        # 11. get_order (by tracked numeric `orderid` -> `/order/v1/details/...`, and by `ordertag`)
        ord_detail = driver.get_order("A123456", "NSE:3045", order_id="201020000000080")
        assert ord_detail is not None
        assert ord_detail.order_id == "201020000000080"

        ord_by_tag = driver.get_order("A123456", "NSE:2885", client_order_id="AOTAG002")
        assert ord_by_tag is not None
        assert ord_by_tag.status == OrderLifecycleStatus.FILLED

        # 12. subscribe_symbols_batch, export_hot_state, raw_target
        assert driver.subscribe_symbols_batch(["NSE:3045", "NSE:2885"]) == (
            "NSE:3045",
            "NSE:2885",
        )
        hot = driver.export_hot_state()
        assert hot["execution_backend"] == "venue_mock"
        assert driver.raw_target() is feed

        # Verify typed ports against mock feed before close
        acct_port = create_angelone_account_session_port(feed)
        assert acct_port.verify_once() is True
        assert acct_port.is_ready() is True
        assert acct_port.refresh_and_bump() is True
        assert acct_port.session_generation() == 2

        mkt_port = create_angelone_market_session_port(feed)
        assert mkt_port.is_market_ready() is True

        id_port = create_angelone_identity_assurance_port(
            feed, account_id="A123456", expected_client_code="A123456"
        )
        assert id_port.verify_account_identity("A123456", "paper") is True
        assert id_port.verify_account_identity("A123456", "sandbox") is False

        ev_port = create_angelone_order_position_evidence_port(feed, account_id="A123456")
        assert ev_port.has_authoritative_cut("A123456") is True
    feed.disconnect()


def test_production_write_guard_and_isolated_local_paper_resting_orders() -> None:
    manifest = build_manifest()
    desc = manifest.routes["ANGELONE___STK"]

    # Live production writes without `allow_production_write='true'` MUST fail closed
    with pytest.raises(ContractError, match="allow_production_write"):
        AngelOneLiveRouteDriver(
            manifest=manifest,
            descriptor=desc,
            route_config=_StubRouteConfig(environment="live", write_enabled=True),
        )

    # Local paper ledger marks snapshots `simulated=True`; resting orders stay OPEN until crossed
    with AngelOneLiveRouteDriver(
        manifest=manifest,
        descriptor=desc,
        route_config=_StubRouteConfig(
            environment="paper",
            write_enabled=True,
            options={"initial_equity_inr": "100000"},
        ),
    ) as paper_drv:
        assert paper_drv.active_backend == "local_paper"
        bal0 = paper_drv.fetch_balances("A123456")[0]
        assert bal0.venue_extensions["simulated"] is True
        assert bal0.available == Decimal("100000")

        paper_drv.seed_ticker(
            TickerSnapshot(
                route="ANGELONE___STK",
                symbol="NSE:3045",
                last_price=Decimal("570.00"),
                bid_price=Decimal("569.95"),
                ask_price=Decimal("570.05"),
                observed_at_utc=datetime.now(UTC),
            )
        )

        # Resting BUY LIMIT at 565.00 (< 570.05 ask) MUST stay OPEN, NOT auto-filled!
        out1 = paper_drv.send_single_write(
            _driver_grant(paper_drv, intent_id="p-int-1", client_order_id="P-001"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("565.00"),
                client_order_id="P-001",
            ),
        )
        assert out1.status == WriteStatus.SENT
        assert out1.order is not None
        assert out1.order.status == OrderLifecycleStatus.OPEN
        assert out1.order.venue_extensions["simulated"] is True
        assert len(paper_drv.fetch_open_orders("A123456")) == 1

        # Amend to 566.00
        out2 = paper_drv.send_single_write(
            _driver_grant(paper_drv, intent_id="p-int-2"),
            "amend_order",
            AmendOrderRequest(
                symbol="NSE:3045",
                client_order_id="P-001",
                new_price=Decimal("566.00"),
            ),
        )
        assert out2.status == WriteStatus.SENT
        assert out2.order is not None
        assert out2.order.price == Decimal("566.00")

        # Seed crossing ticker (ask drops to 565.50 <= 566.00) -> fills resting order!
        paper_drv.seed_ticker(
            TickerSnapshot(
                route="ANGELONE___STK",
                symbol="NSE:3045",
                last_price=Decimal("565.50"),
                bid_price=Decimal("565.45"),
                ask_price=Decimal("565.50"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        assert paper_drv.fetch_open_orders("A123456") == ()
        pos = paper_drv.fetch_positions("A123456")
        assert len(pos) == 1
        assert pos[0].quantity == Decimal("10")
        assert pos[0].avg_entry_price == Decimal("565.50")

        # Place & cancel another order
        paper_drv.send_single_write(
            _driver_grant(paper_drv, intent_id="p-int-3", client_order_id="P-002"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("5"),
                quantity_unit="shares",
                price=Decimal("550.00"),
                client_order_id="P-002",
            ),
        )
        out_c = paper_drv.send_single_write(
            _driver_grant(paper_drv, intent_id="p-int-4"),
            "cancel_order",
            CancelOrderRequest(
                symbol="NSE:3045",
                client_order_id="P-002",
            ),
        )
        assert out_c.status == WriteStatus.SENT
        assert out_c.order is not None
        assert out_c.order.status == OrderLifecycleStatus.CANCELED


def test_l2_bt_api_discovery_and_execution_integration() -> None:
    bt_api_py = pytest.importorskip("bt_api_py")
    from bt_api_py.config import BtApiConfig, RouteConfig
    from bt_api_py.discovery import PluginCatalog

    manifest = build_manifest()
    catalog = PluginCatalog([manifest])
    assert catalog.get_manifest("ANGELONE") == manifest
    assert "ANGELONE___STK" in catalog.list_routes()

    feed = build_mock_feed(environment="paper")
    rc = RouteConfig(
        route="ANGELONE___STK",
        account_id="A123456",
        environment="paper",
        driver_mode="live",
        write_enabled=True,
    )
    cfg = BtApiConfig(write_enabled=True, routes=(rc,))
    drv = AngelOneLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["ANGELONE___STK"],
        route_config=rc,
        feed=feed,
    )
    with bt_api_py.BtApi(cfg, catalog=catalog, drivers={"ANGELONE___STK": drv}) as api:
        caps = api.capabilities("ANGELONE___STK")
        assert caps.supports("place_order") is True
        assert caps.supports("amend_order") is True
        assert caps.supports("kline_history") is True
        assert caps.supports("market_stream") is True
        assert caps.supports("cancel_all") is False

        tk = api.get_ticker("ANGELONE___STK", "NSE:3045")
        assert tk.last_price == Decimal("568.25")

        bars = api.get_bars("ANGELONE___STK", "NSE:3045", "1m", limit=3)
        assert len(bars) == 3

        bals = api.list_balances("ANGELONE___STK").unwrap_verified()
        assert bals[0].available == Decimal("245000.50")

        placed = api.place_order(
            "ANGELONE___STK",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("565.00"),
                client_order_id="L2-ORD-1",
            ),
        )
        assert placed.status == WriteStatus.SENT
        assert placed.order is not None
        assert placed.order.status == OrderLifecycleStatus.SUBMITTED

        amended = api.amend_order(
            "ANGELONE___STK",
            AmendOrderRequest(
                symbol="NSE:3045",
                order_id=placed.order.order_id,
                new_price=Decimal("566.05"),
            ),
        )
        assert amended.status == WriteStatus.SENT
        assert amended.order is not None
        assert amended.order.price == Decimal("566.05")

        canceled = api.cancel_order(
            "ANGELONE___STK",
            CancelOrderRequest(
                symbol="NSE:3045",
                order_id=placed.order.order_id,
            ),
        )
        assert canceled.status == WriteStatus.SENT
        assert canceled.order is not None
        assert canceled.order.status == OrderLifecycleStatus.CANCELED
    feed.disconnect()
