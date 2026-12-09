"""Tests for single-attempt `AngelOneDirectWriteProvider` write safety & regulatory guards."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import httpx
import pytest
from bt_api_base.contracts.errors import CapabilityNotSupportedError, WriteAdmissionDeniedError
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderType,
    TimeInForce,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_angelone.direct_write_provider import AngelOneDirectWriteProvider
from bt_api_angelone.symbol_codec import build_default_angelone_specs
from tests.conftest import build_mock_feed, load_golden


def _make_grant(
    writer: AngelOneDirectWriteProvider,
    *,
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


def test_place_amend_cancel_dual_id_tracking_and_never_auto_filled() -> None:
    req_log: list[tuple[str, str, dict[str, str], Any]] = []
    feed = build_mock_feed(request_log=req_log)
    specs = build_default_angelone_specs("STK")
    writer = AngelOneDirectWriteProvider(feed, route="ANGELONE___STK", spec_resolver=specs.get)
    try:
        # 1. Place order -> SUBMITTED (never fake FILLED!), tracks both `orderid` & `uniqueorderid`
        g1 = _make_grant(writer, intent_id="int-1", client_order_id="CL-ORD-001")
        out_place = writer.send_single_write(
            g1,
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("565.00"),
                client_order_id="CL-ORD-001",
            ),
        )
        assert out_place.status == WriteStatus.SENT
        assert out_place.order is not None
        assert out_place.order.status == OrderLifecycleStatus.SUBMITTED
        assert out_place.order.filled_quantity == Decimal("0")
        assert out_place.order.order_id == "201020000000080"
        uoid = out_place.order.venue_extensions["uniqueorderid"]
        assert uoid == "04403285-3159-42f5-a16c-46f99f37b8c0"
        assert writer.lookup_venue_order_id(uoid) == "201020000000080"
        assert writer.lookup_unique_order_id("201020000000080") == uoid

        # Reusing a consumed grant MUST fail closed
        with pytest.raises(WriteAdmissionDeniedError):
            writer.send_single_write(
                g1,
                "place_order",
                OrderRequest(
                    symbol="NSE:3045",
                    side=OrderSide.BUY,
                    order_type=OrderType.LIMIT,
                    quantity=Decimal("10"),
                    quantity_unit="shares",
                    price=Decimal("565.00"),
                ),
            )

        # 2. Amend order using `uniqueorderid` resolves numeric `orderid`
        g2 = _make_grant(writer, intent_id="int-2")
        out_amend = writer.send_single_write(
            g2,
            "amend_order",
            AmendOrderRequest(
                symbol="NSE:3045",
                order_id=uoid,
                new_price=Decimal("566.05"),
                new_quantity=Decimal("15"),
                quantity_unit="shares",
            ),
        )
        assert out_amend.status == WriteStatus.SENT
        assert out_amend.order is not None
        assert out_amend.order.price == Decimal("566.05")
        assert req_log[-1][3]["orderid"] == "201020000000080"

        # 3. Cancel order by `client_order_id`
        g3 = _make_grant(writer, intent_id="int-3")
        out_cancel = writer.send_single_write(
            g3,
            "cancel_order",
            CancelOrderRequest(
                symbol="NSE:3045",
                client_order_id="CL-ORD-001",
            ),
        )
        assert out_cancel.status == WriteStatus.SENT
        assert out_cancel.order is not None
        assert out_cancel.order.status == OrderLifecycleStatus.CANCELED

        # 4. Bulk cancel_all is honestly rejected
        g4 = _make_grant(writer, intent_id="int-4")
        with pytest.raises(CapabilityNotSupportedError):
            writer.send_single_write(g4, "cancel_all", None)
    finally:
        feed.disconnect()


def test_regulatory_rejects_and_single_attempt_execution_unknown() -> None:
    specs = build_default_angelone_specs("STK")
    feed = build_mock_feed()
    writer = AngelOneDirectWriteProvider(feed, route="ANGELONE___STK", spec_resolver=specs.get)
    try:
        # 1. ROBO blocked (AB2002)
        out_robo = writer.send_single_write(
            _make_grant(writer, intent_id="r1"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1"),
                quantity_unit="shares",
                price=Decimal("565.00"),
                venue_extensions={"variety": "ROBO"},
            ),
        )
        assert out_robo.status == WriteStatus.DEFINITE_REJECT
        assert out_robo.error_code == "AB2002"

        # 2. Explicit `ordertag` >= 20 chars rejected (AB4008)
        out_tag = writer.send_single_write(
            _make_grant(writer, intent_id="r2"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1"),
                quantity_unit="shares",
                price=Decimal("565.00"),
                venue_extensions={"ordertag": "THIS_TAG_IS_20_CHARS"},
            ),
        )
        assert out_tag.status == WriteStatus.DEFINITE_REJECT
        assert out_tag.error_code == "AB4008"

        # 3. IOC prohibited on MCX commodities
        out_mcx = writer.send_single_write(
            _make_grant(writer, intent_id="r3"),
            "place_order",
            OrderRequest(
                symbol="MCX:234230",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1"),
                quantity_unit="lots",
                price=Decimal("6420.00"),
                time_in_force=TimeInForce.IOC,
            ),
        )
        assert out_mcx.status == WriteStatus.DEFINITE_REJECT

        # 4. Misaligned tick size (0.03 vs 0.05) -> AB9008
        out_tick = writer.send_single_write(
            _make_grant(writer, intent_id="r4"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1"),
                quantity_unit="shares",
                price=Decimal("565.03"),
            ),
        )
        assert out_tick.status == WriteStatus.DEFINITE_REJECT
        assert out_tick.error_code == "AB9008"
    finally:
        feed.disconnect()

    # 5. Post-wire timeout & AB1004 return EXECUTION_UNKNOWN with wire_attempts == 1 (ZERO retry!)
    wire_calls = 0

    def _timeout_handler(req: httpx.Request) -> httpx.Response:
        nonlocal wire_calls
        wire_calls += 1
        raise httpx.ReadTimeout("simulated OMS timeout", request=req)

    timeout_feed = build_mock_feed(handler=_timeout_handler)
    timeout_writer = AngelOneDirectWriteProvider(
        timeout_feed, route="ANGELONE___STK", spec_resolver=specs.get
    )
    try:
        out_amb = timeout_writer.send_single_write(
            _make_grant(timeout_writer, intent_id="amb-1"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1"),
                quantity_unit="shares",
                price=Decimal("565.00"),
            ),
        )
        assert out_amb.status == WriteStatus.EXECUTION_UNKNOWN
        assert out_amb.execution_unknown is True
        assert wire_calls == 1
    finally:
        timeout_feed.disconnect()

    errors = load_golden("errors.json")
    ab1004_feed = build_mock_feed(
        handler=lambda _req: httpx.Response(200, json=errors["internal_server_ambiguous"])
    )
    ab1004_writer = AngelOneDirectWriteProvider(
        ab1004_feed, route="ANGELONE___STK", spec_resolver=specs.get
    )
    try:
        out_1004 = ab1004_writer.send_single_write(
            _make_grant(ab1004_writer, intent_id="amb-2"),
            "place_order",
            OrderRequest(
                symbol="NSE:3045",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1"),
                quantity_unit="shares",
                price=Decimal("565.00"),
            ),
        )
        assert out_1004.status == WriteStatus.EXECUTION_UNKNOWN
        assert out_1004.error_code == "AB1004"
    finally:
        ab1004_feed.disconnect()
