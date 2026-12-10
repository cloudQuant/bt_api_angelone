"""Regression tests for OCR-02: canonical `shares` normalization across `lots` & `shares` writes."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from bt_api_base.contracts.models import (
    AmendOrderRequest,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderType,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_angelone.direct_write_provider import (
    AngelOneDirectWriteProvider,
    project_angelone_order_snapshot,
)
from bt_api_angelone.symbol_codec import AngelOneSymbolCodec, build_default_angelone_specs
from tests.conftest import build_mock_feed


def _grant(
    writer: AngelOneDirectWriteProvider,
    intent_id: str,
    *,
    client_order_id: str | None = None,
) -> WriteAdmissionGrant:
    nat = writer.reserve_native_identity(account_id="A123456", client_order_id=client_order_id)
    return WriteAdmissionGrant(
        intent_id=intent_id,
        route="ANGELONE___STK",
        session_generation=writer.current_session_generation(),
        native_identity=nat,
    )


def test_ocr02_project_order_snapshot_never_labels_wire_shares_as_lots() -> None:
    codec = AngelOneSymbolCodec("STK")
    snap = project_angelone_order_snapshot(
        {
            "data": {
                "exchange": "NFO",
                "symboltoken": "58662",
                "orderid": "201020000000080",
                "quantity": "50",
                "filledshares": "25",
                "lotsize": "50",
                "orderstatus": "open",
            }
        },
        route="ANGELONE___STK",
        account_id="A123456",
        codec=codec,
        symbol_fallback="NFO:58662",
        fallback_quantity_unit="lots",
    )
    assert snap.quantity == Decimal("50")
    assert snap.filled_quantity == Decimal("25")
    assert snap.quantity_unit == "shares"
    assert snap.status == OrderLifecycleStatus.PARTIALLY_FILLED

    ack_snap = project_angelone_order_snapshot(
        {"status": True, "data": {"orderid": "201020000000080"}},
        route="ANGELONE___STK",
        account_id="A123456",
        codec=codec,
        symbol_fallback="NFO:58662",
        fallback_qty=Decimal("2"),
        fallback_quantity_unit="lots",
        lot_size=Decimal("50"),
        is_place_ack=True,
    )
    assert ack_snap.quantity == Decimal("100")
    assert ack_snap.quantity_unit == "shares"


def test_ocr02_place_in_lots_partial_fill_and_price_only_amend_prevents_50x_explosion() -> None:
    req_log: list[tuple[str, str, dict[str, str], Any]] = []
    feed = build_mock_feed(request_log=req_log)
    specs = build_default_angelone_specs("STK")
    writer = AngelOneDirectWriteProvider(feed, route="ANGELONE___STK", spec_resolver=specs.get)
    try:
        # 1. Place 1 lot of NIFTY Fut (`NFO:58662`, lot_size=50 -> 50 shares on wire)
        out_place = writer.send_single_write(
            _grant(writer, "ocr02-1", client_order_id="NFO-LOT-1"),
            "place_order",
            OrderRequest(
                symbol="NFO:58662",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1"),
                quantity_unit="lots",
                price=Decimal("24150.00"),
                client_order_id="NFO-LOT-1",
            ),
        )
        assert out_place.status == WriteStatus.SENT
        assert out_place.order is not None
        assert out_place.order.quantity == Decimal("50")
        assert out_place.order.quantity_unit == "shares"
        assert req_log[-1][3]["quantity"] == "50"

        # 2. Simulate OrderStream partial-fill update (25 shares filled out of 50 shares)
        oid = out_place.order.order_id
        uoid = out_place.order.venue_extensions["uniqueorderid"]
        ws_snap = project_angelone_order_snapshot(
            {
                "order-status": "AB09",
                "orderData": {
                    "exchange": "NFO",
                    "symboltoken": "58662",
                    "orderid": oid,
                    "uniqueorderid": uoid,
                    "quantity": "50",
                    "filledshares": "25",
                    "price": 24150.0,
                    "orderstatus": "open",
                },
            },
            route="ANGELONE___STK",
            account_id="A123456",
            codec=AngelOneSymbolCodec("STK"),
            symbol_fallback="NFO:58662",
            client_order_id="NFO-LOT-1",
        )
        writer._record_tracked_order(
            oid_str=oid,
            uoid_str=uoid,
            coid_str="NFO-LOT-1",
            tag_str="NFO-LOT-1",
            snap=ws_snap,
            strategy_id=None,
        )

        # 3. Price-only amend (even if caller passes quantity_unit="lots" with new_quantity=None)
        # MUST send 50 shares on the wire, NEVER 50 * 50 = 2500 shares!
        out_amend_px = writer.send_single_write(
            _grant(writer, "ocr02-2"),
            "amend_order",
            AmendOrderRequest(
                symbol="NFO:58662",
                client_order_id="NFO-LOT-1",
                new_price=Decimal("24155.00"),
                quantity_unit="lots",
            ),
        )
        assert out_amend_px.status == WriteStatus.SENT
        assert out_amend_px.order is not None
        assert out_amend_px.order.quantity == Decimal("50")
        assert out_amend_px.order.filled_quantity == Decimal("25")
        assert out_amend_px.order.quantity_unit == "shares"
        assert req_log[-1][3]["quantity"] == "50"

        # 4. Amending down to 0 lots / below filled 25 shares MUST reject cleanly with AB9006
        # (e.g., amending to 20 shares < 25 filled shares, or unsupported quantity_unit="quote")
        out_bad_unit = writer.send_single_write(
            _grant(writer, "ocr02-3"),
            "amend_order",
            AmendOrderRequest(
                symbol="NFO:58662",
                order_id=oid,
                new_quantity=Decimal("100"),
                quantity_unit="quote",  # type: ignore[arg-type]
            ),
        )
        assert out_bad_unit.status == WriteStatus.DEFINITE_REJECT
        assert out_bad_unit.error_code == "AB9006"

        # 5. Amending up to 2 lots (100 shares >= 25 filled shares) sends 100 shares on wire
        out_amend_2lots = writer.send_single_write(
            _grant(writer, "ocr02-4"),
            "amend_order",
            AmendOrderRequest(
                symbol="NFO:58662",
                order_id=oid,
                new_quantity=Decimal("2"),
                quantity_unit="lots",
            ),
        )
        assert out_amend_2lots.status == WriteStatus.SENT
        assert out_amend_2lots.order is not None
        assert out_amend_2lots.order.quantity == Decimal("100")
        assert out_amend_2lots.order.quantity_unit == "shares"
        assert req_log[-1][3]["quantity"] == "100"
    finally:
        feed.disconnect()
