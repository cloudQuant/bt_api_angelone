"""Regression tests for OCR-03: duplicate `client_order_id` guard & borrowed feed lifecycle."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.models import (
    CancelOrderRequest,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderType,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_angelone.direct_write_provider import AngelOneDirectWriteProvider
from bt_api_angelone.live_route_driver import AngelOneLiveRouteDriver
from bt_api_angelone.manifest import build_manifest
from bt_api_angelone.symbol_codec import build_default_angelone_specs
from tests.conftest import build_mock_feed


@dataclass
class _StubCfg:
    account_id: str = "A123456"
    environment: str = "paper"
    write_enabled: bool = True
    options: dict[str, str] = field(default_factory=dict)


def _grant(
    target: Any,
    intent_id: str,
    *,
    client_order_id: str | None = None,
    account_id: str = "A123456",
) -> WriteAdmissionGrant:
    nat = target.reserve_native_identity(account_id=account_id, client_order_id=client_order_id)
    return WriteAdmissionGrant(
        intent_id=intent_id,
        route="ANGELONE___STK",
        session_generation=target.current_session_generation(),
        native_identity=nat,
    )


def test_ocr03_direct_writer_rejects_active_duplicate_coid_and_disambiguates_tags() -> None:
    req_log: list[tuple[str, str, dict[str, str], Any]] = []
    feed = build_mock_feed(request_log=req_log)
    specs = build_default_angelone_specs("STK")
    writer = AngelOneDirectWriteProvider(feed, route="ANGELONE___STK", spec_resolver=specs.get)
    try:
        out1 = writer.send_single_write(
            _grant(writer, "ocr03-1", client_order_id="DUP-LIVE-001"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("5"),
                quantity_unit="shares",
                price=Decimal("565.00"),
                client_order_id="DUP-LIVE-001",
                venue_extensions={"ordertag": "SHAREDTAG1"},
            ),
        )
        assert out1.status == WriteStatus.SENT
        assert len(req_log) == 1

        # Second active order with same `(account_id, client_order_id)` MUST fail pre-wire
        out_dup = writer.send_single_write(
            _grant(writer, "ocr03-2", client_order_id="DUP-LIVE-001"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("5"),
                quantity_unit="shares",
                price=Decimal("565.00"),
                client_order_id="DUP-LIVE-001",
            ),
        )
        assert out_dup.status == WriteStatus.DEFINITE_REJECT
        assert out_dup.error_code == "DUPLICATE_CLIENT_ORDER_ID"
        assert len(req_log) == 1  # Zero extra wire call!

        # A distinct unknown `client_order_id` must NOT match an unrelated order unless exact tag
        assert writer.lookup_venue_order_id("UNRELATED-COID-999", account_id="A123456") is None
        assert (
            writer.lookup_venue_order_id("SHAREDTAG1", account_id="A123456") == out1.order.order_id  # type: ignore[union-attr]
        )

        # After canceling the active order, reusing `DUP-LIVE-001` is permitted
        out_cancel = writer.send_single_write(
            _grant(writer, "ocr03-3"),
            "cancel_order",
            CancelOrderRequest(symbol="NSE:3045", client_order_id="DUP-LIVE-001"),
        )
        assert out_cancel.status == WriteStatus.SENT
        assert out_cancel.order is not None
        assert out_cancel.order.status == OrderLifecycleStatus.CANCELED

        out_reuse = writer.send_single_write(
            _grant(writer, "ocr03-4", client_order_id="DUP-LIVE-001"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("2"),
                quantity_unit="shares",
                price=Decimal("565.00"),
                client_order_id="DUP-LIVE-001",
            ),
        )
        assert out_reuse.status == WriteStatus.SENT
    finally:
        feed.disconnect()


def test_ocr03_paper_duplicate_coid_guard_and_borrowed_feed_preserved_on_close() -> None:
    manifest = build_manifest()
    desc = manifest.routes["ANGELONE___STK"]
    borrowed_feed = build_mock_feed(environment="paper")
    try:
        drv_borrowed = AngelOneLiveRouteDriver(
            manifest=manifest,
            descriptor=desc,
            route_config=_StubCfg(options={"execution_backend": "local_paper"}),
            feed=borrowed_feed,
        )
        p1 = drv_borrowed.send_single_write(
            _grant(drv_borrowed, "p-1", client_order_id="PAPER-DUP-1"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("500.00"),
                client_order_id="PAPER-DUP-1",
            ),
        )
        assert p1.status == WriteStatus.SENT

        p_dup = drv_borrowed.send_single_write(
            _grant(drv_borrowed, "p-2", client_order_id="PAPER-DUP-1"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("500.00"),
                client_order_id="PAPER-DUP-1",
            ),
        )
        assert p_dup.status == WriteStatus.DEFINITE_REJECT
        assert p_dup.error_code == "DUPLICATE_CLIENT_ORDER_ID"

        drv_borrowed.close()
        assert borrowed_feed.is_closed is False
        assert borrowed_feed.is_connected() is True
    finally:
        borrowed_feed.disconnect()

    # Internally created feed (`feed=None`) MUST still be closed by `driver.close()`
    drv_owned = AngelOneLiveRouteDriver(
        manifest=manifest,
        descriptor=desc,
        route_config=_StubCfg(options={"execution_backend": "local_paper"}),
    )
    owned_feed = drv_owned._feed
    assert owned_feed.is_closed is False
    drv_owned.close()
    assert owned_feed.is_closed is True
