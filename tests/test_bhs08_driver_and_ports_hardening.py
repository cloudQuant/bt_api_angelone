"""Regression tests for BHS-08 driver close fence, bounded _bars LRU, and session auto-refresh."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpx
import pytest
from bt_api_base.contracts.errors import ContractError
from bt_api_base.contracts.models import BarSnapshot, OrderBookSnapshot, TickerSnapshot

from bt_api_angelone.live_route_driver import _MAX_SNAPSHOT_CACHE, AngelOneLiveRouteDriver
from bt_api_angelone.manifest import build_manifest
from bt_api_angelone.typed_ports import create_angelone_account_session_port
from tests.conftest import build_default_smartapi_handler, build_mock_feed, load_golden


@dataclass
class _StubCfg:
    account_id: str = "A123456"
    environment: str = "paper"
    write_enabled: bool = False
    options: dict[str, str] = field(default_factory=dict)


def test_bhs08_closed_driver_fence_and_bounded_bars_lru() -> None:
    manifest = build_manifest()
    desc = manifest.routes["ANGELONE___STK"]
    drv = AngelOneLiveRouteDriver(manifest=manifest, descriptor=desc, route_config=_StubCfg())
    now = datetime.now(UTC)
    sample_bar = BarSnapshot(
        route="ANGELONE___STK",
        symbol="NSE:3045",
        timeframe="1m",
        open_time_utc=now - timedelta(minutes=1),
        open=Decimal("565"),
        high=Decimal("566"),
        low=Decimal("564"),
        close=Decimal("565.5"),
        volume=Decimal("100"),
        is_closed=True,
    )
    for i in range(1, _MAX_SNAPSHOT_CACHE + 25):
        drv.seed_bars(f"NSE:{1000 + i}", "1m", (sample_bar,))
    assert len(drv._bars) == _MAX_SNAPSHOT_CACHE

    drv.close()
    for fn in (
        lambda: drv.subscribe_symbols_batch(["NSE:3045"]),
        lambda: drv.seed_ticker(
            TickerSnapshot(
                route="ANGELONE___STK",
                symbol="NSE:3045",
                last_price=Decimal("565"),
                observed_at_utc=now,
            )
        ),
        lambda: drv.seed_orderbook(
            OrderBookSnapshot(
                route="ANGELONE___STK",
                symbol="NSE:3045",
                bids=(),
                asks=(),
                observed_at_utc=now,
            )
        ),
        lambda: drv.seed_bars("NSE:3045", "1m", ()),
        lambda: drv.seed_balances(()),
        lambda: drv.seed_positions(()),
        lambda: drv.load_scrip_master_specs(()),
        drv.export_hot_state,
        drv.raw_target,
        drv.bump_session_generation,
    ):
        with pytest.raises(ContractError, match="already closed"):
            fn()


def test_bhs08_open_orders_never_fabricates_sbin_and_account_port_auto_refreshes() -> None:
    manifest = build_manifest()
    desc = manifest.routes["ANGELONE___STK"]
    base_handler = build_default_smartapi_handler()

    def _custom_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/rest/secure/angelbroking/order/v1/getOrderBook":
            return httpx.Response(
                200,
                json={
                    "status": True,
                    "message": "SUCCESS",
                    "errorcode": "",
                    "data": [
                        {
                            "orderid": "9001",
                            "uniqueorderid": "u-9001",
                            "exchange": "NSE",
                            "symboltoken": "",
                            "tradingsymbol": "TOTALLYUNKNOWN-EQ",
                            "transactiontype": "BUY",
                            "ordertype": "LIMIT",
                            "quantity": "10",
                            "filledshares": "0",
                            "price": 100.0,
                            "orderstatus": "open",
                        },
                        {
                            "orderid": "9002",
                            "uniqueorderid": "u-9002",
                            "exchange": "NSE",
                            "symboltoken": "",
                            "tradingsymbol": "INFY-EQ",
                            "transactiontype": "BUY",
                            "ordertype": "LIMIT",
                            "quantity": "5",
                            "filledshares": "0",
                            "price": 1800.0,
                            "orderstatus": "open",
                        },
                    ],
                },
            )
        return base_handler(req)

    feed = build_mock_feed(handler=_custom_handler, include_session=False)
    # Give feed ONLY a refresh_token (no active jwt_token yet) to test auto-refresh on verify_once
    login_data = load_golden("login_success.json")["data"]
    feed._update_session_tokens(
        refresh_token=login_data["refreshToken"],
        feed_token=login_data["feedToken"],
    )
    assert feed.has_credentials() is False
    assert feed.has_refresh_token() is True

    acct_port = create_angelone_account_session_port(feed)
    assert acct_port.verify_once() is True
    assert acct_port.is_ready() is True
    assert acct_port.session_generation() == 2
    assert feed.has_credentials() is True

    with AngelOneLiveRouteDriver(
        manifest=manifest,
        descriptor=desc,
        route_config=_StubCfg(),
        feed=feed,
    ) as drv:
        open_ords = drv.fetch_open_orders("A123456")
        # Row 9001 (missing token + unknown tradingsymbol) skipped instead of faking NSE:3045;
        # Row 9002 (missing token + known INFY-EQ) resolved cleanly to NSE:1594!
        assert len(open_ords) == 1
        assert open_ords[0].order_id == "9002"
        assert open_ords[0].symbol == "NSE:1594"
    feed.disconnect()
