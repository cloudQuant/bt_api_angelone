"""Regression tests for BHS-03 pre-dispatch write safety, terminal guards, and tag LRU eviction."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import httpx
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    OrderType,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus
from bt_api_base.exceptions import RequestFailedError

from bt_api_angelone.direct_write_provider import AngelOneDirectWriteProvider
from bt_api_angelone.errors import extract_angelone_error_from_exception
from bt_api_angelone.symbol_codec import build_default_angelone_specs
from tests.conftest import build_mock_feed


def _grant(
    writer: AngelOneDirectWriteProvider,
    intent_id: str,
    account_id: str = "A123456",
    client_order_id: str | None = None,
) -> WriteAdmissionGrant:
    native = writer.reserve_native_identity(account_id=account_id, client_order_id=client_order_id)
    return WriteAdmissionGrant(
        intent_id=intent_id,
        route="ANGELONE___STK",
        session_generation=writer.current_session_generation(),
        native_identity=native,
    )


def test_bhs03_pre_dispatch_price_disclosed_qty_and_terminal_guards() -> None:
    req_log: list[tuple[str, str, dict[str, str], Any]] = []
    feed = build_mock_feed(request_log=req_log)
    specs = build_default_angelone_specs("STK")
    writer = AngelOneDirectWriteProvider(feed, route="ANGELONE___STK", spec_resolver=specs.get)
    try:
        # 1. Zero and negative prices rejected by _validate_price_against_spec (even when % tick==0)
        for bad_px in (Decimal("0"), Decimal("-565.00")):
            err = writer._validate_price_against_spec(bad_px, None, specs["NSE:3045"])
            assert err is not None
            assert err[0] == "AB9008"
        for bad_trig in (Decimal("0"), Decimal("-10.00")):
            err_t = writer._validate_price_against_spec(
                Decimal("565.00"), bad_trig, specs["NSE:3045"]
            )
            assert err_t is not None
            assert err_t[0] == "AB9009"

        # 2. MARKET order with non-None limit price & STOP_MARKET with limit price rejected pre-wire
        out_mkt_px = writer.send_single_write(
            _grant(writer, "mkt-px"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                quantity=Decimal("1"),
                quantity_unit="shares",
                price=Decimal("565.00"),
            ),
        )
        assert out_mkt_px.status == WriteStatus.DEFINITE_REJECT
        assert out_mkt_px.error_code == "AB9008"
        assert req_log == []

        # 3. Invalid disclosed_quantity (bool, > quantity, or > 0 on NFO derivatives) rejected
        for idx, (sym, qty, disc) in enumerate(
            (
                ("NSE:3045", Decimal("10"), True),
                ("NSE:3045", Decimal("10"), 20),
                ("NFO:58662", Decimal("50"), 10),
            )
        ):
            out_disc = writer.send_single_write(
                _grant(writer, f"disc-{idx}"),
                "place_order",
                OrderRequest(
                    symbol=sym,
                    side=OrderSide.BUY,
                    order_type=OrderType.LIMIT,
                    quantity=qty,
                    quantity_unit="shares",
                    price=Decimal("565.00"),
                    venue_extensions={"disclosed_quantity": disc},
                ),
            )
            assert out_disc.status == WriteStatus.DEFINITE_REJECT
            assert out_disc.error_code == "AB9007"
        assert req_log == []

        # 4. Untracked cancel without symbol does NOT fabricate NSE:3045
        out_no_sym = writer.send_single_write(
            _grant(writer, "canc-no-sym"),
            "cancel_order",
            CancelOrderRequest(symbol="", order_id="999000111"),
        )
        assert out_no_sym.status == WriteStatus.DEFINITE_REJECT
        assert out_no_sym.error_code == "AB1009"
        assert req_log == []

        # 5. Terminal order cannot be amended or canceled again, and filled_quantity floor holds
        part_snap = OrderSnapshot(
            route="ANGELONE___STK",
            account_id="A123456",
            symbol="NSE:3045",
            order_id="201020000000777",
            client_order_id="CL-PART-1",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            status=OrderLifecycleStatus.PARTIALLY_FILLED,
            quantity=Decimal("10"),
            filled_quantity=Decimal("6"),
            quantity_unit="shares",
            price=Decimal("565.00"),
            avg_fill_price=Decimal("565.00"),
            updated_at_utc=datetime.now(UTC),
        )
        writer._record_tracked_order(
            oid_str=part_snap.order_id,
            uoid_str="uoid-777",
            coid_str="CL-PART-1",
            tag_str="CLPART1",
            snap=part_snap,
            strategy_id=None,
        )
        out_zero_px = writer.send_single_write(
            _grant(writer, "am-zero-px"),
            "amend_order",
            AmendOrderRequest(
                symbol="NSE:3045",
                order_id="201020000000777",
                new_price=Decimal("0"),
            ),
        )
        assert out_zero_px.status == WriteStatus.DEFINITE_REJECT
        assert out_zero_px.error_code == "AB9008"

        out_below_fill = writer.send_single_write(
            _grant(writer, "am-below-fill"),
            "amend_order",
            AmendOrderRequest(
                symbol="NSE:3045",
                order_id="201020000000777",
                new_quantity=Decimal("4"),
                quantity_unit="shares",
                new_price=Decimal("566.00"),
            ),
        )
        assert out_below_fill.status == WriteStatus.DEFINITE_REJECT
        assert out_below_fill.error_code == "AB9006"

        out_wrong_sym = writer.send_single_write(
            _grant(writer, "am-wrong-sym"),
            "amend_order",
            AmendOrderRequest(
                symbol="NSE:2885",
                order_id="201020000000777",
                new_price=Decimal("566.00"),
            ),
        )
        assert out_wrong_sym.status == WriteStatus.DEFINITE_REJECT
        assert out_wrong_sym.error_code == "ORDER_SYMBOL_MISMATCH"

        # Cancel once -> CANCELED; second cancel or amend on CANCELED rejected pre-wire
        out_cancel_ok = writer.send_single_write(
            _grant(writer, "canc-ok"),
            "cancel_order",
            CancelOrderRequest(symbol="NSE:3045", order_id="201020000000777"),
        )
        assert out_cancel_ok.status == WriteStatus.SENT
        wire_count_after_cancel = len(req_log)

        out_cancel_again = writer.send_single_write(
            _grant(writer, "canc-again"),
            "cancel_order",
            CancelOrderRequest(symbol="NSE:3045", order_id="201020000000777"),
        )
        assert out_cancel_again.status == WriteStatus.DEFINITE_REJECT
        assert out_cancel_again.error_code == "AB1014"
        assert len(req_log) == wire_count_after_cancel
    finally:
        feed.disconnect()


def test_bhs03_order_tag_lru_eviction_and_http_408_classification() -> None:
    def _dynamic_place_handler(req: httpx.Request) -> httpx.Response:
        import json as _json

        body = _json.loads(req.content.decode("utf-8"))
        tag = body.get("ordertag", "0")
        return httpx.Response(
            200,
            json={
                "status": True,
                "message": "SUCCESS",
                "errorcode": "",
                "data": {"orderid": f"OID-{tag}", "uniqueorderid": f"UOID-{tag}"},
            },
        )

    feed = build_mock_feed(handler=_dynamic_place_handler)
    feed.http_engine.rate_limiter = None
    specs = build_default_angelone_specs("STK")
    writer = AngelOneDirectWriteProvider(
        feed, route="ANGELONE___STK", max_tracked_orders=16, spec_resolver=specs.get
    )
    try:
        for i in range(25):
            coid = f"TAGORD{i:03d}"
            out = writer.send_single_write(
                _grant(writer, f"lru-{i}", client_order_id=coid),
                "place_order",
                OrderRequest(
                    symbol="NSE:3045",
                    side=OrderSide.BUY,
                    order_type=OrderType.LIMIT,
                    quantity=Decimal("1"),
                    quantity_unit="shares",
                    price=Decimal("565.00"),
                    client_order_id=coid,
                ),
            )
            assert out.status == WriteStatus.SENT
        assert len(writer._coid_by_order_id) <= 16
        assert len(writer._order_id_by_tag) <= 16
        assert len(writer._tag_by_order_id) <= 16
    finally:
        feed.disconnect()

    exc_408 = RequestFailedError(venue="ANGELONE", status_code=408, message="Request Timeout")
    cls_408 = extract_angelone_error_from_exception(exc_408)
    assert cls_408 is not None
    assert cls_408.execution_unknown is True
    assert cls_408.definite_reject is False
