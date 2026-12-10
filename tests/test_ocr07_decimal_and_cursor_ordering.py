"""Regression tests for OCR-07: to_decimal exponent-bomb DoS guard and natural cursor order."""

from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace

import httpx
import pytest
from bt_api_base.contracts.errors import ContractError

from bt_api_angelone.feeds.stock import AngelOneRequestDataStock
from bt_api_angelone.live_route_driver import AngelOneLiveRouteDriver
from bt_api_angelone.manifest import build_manifest
from bt_api_angelone.normalization import (
    angelone_fill_id_sort_key,
    is_fill_after_cursor,
    parse_angelone_fills_cursor,
    to_decimal,
)


def test_to_decimal_rejects_exponent_bombs_oversized_strings_and_non_finite() -> None:
    assert to_decimal("- 2235.80") == Decimal("-2235.80")
    assert to_decimal("1,250.75") == Decimal("1250.75")

    for hostile in (
        "1E9999999",
        "1e+999999999999",
        "1e-999999",
        Decimal("1E200"),
        10**80,
        "9" * 130,
        float("nan"),
        float("inf"),
    ):
        with pytest.raises(ContractError):
            to_decimal(hostile)
        with pytest.raises(ContractError):
            to_decimal(hostile, default=None)


def test_alphanumeric_fill_id_natural_ordering_and_pagination() -> None:
    assert angelone_fill_id_sort_key("TRD-9") < angelone_fill_id_sort_key("TRD-10")
    assert is_fill_after_cursor(
        exec_ms=1700000000000,
        fill_id="TRD-10",
        cursor_ms=1700000000000,
        cursor_fid="TRD-9",
    )
    assert not is_fill_after_cursor(
        exec_ms=1700000000000,
        fill_id="TRD-8",
        cursor_ms=1700000000000,
        cursor_fid="TRD-9",
    )
    with pytest.raises(ContractError, match="control characters"):
        parse_angelone_fills_cursor("1700000000000:TRD-9\r\n")

    trade_book = {
        "status": True,
        "message": "SUCCESS",
        "errorcode": "",
        "data": [
            {
                "exchange": "NSE",
                "tradingsymbol": "SBIN-EQ",
                "symboltoken": "3045",
                "producttype": "INTRADAY",
                "transactiontype": "BUY",
                "fillprice": "568.25",
                "fillsize": "1",
                "orderid": "201020000000090",
                "fillid": f"TRD-{idx}",
                "exchtime": "20-Oct-2026 10:15:00",
            }
            for idx in (12, 2, 10, 9, 1)
        ],
    }

    manifest = build_manifest()
    descriptor = manifest.routes["ANGELONE___STK"]

    def _handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=trade_book)

    with (
        AngelOneRequestDataStock(
            api_key="ao-key",
            jwt_token="ao-jwt",
            client_code="A123456",
            environment="paper",
            custom_rest_url="https://mock.angelone.local",
            transport=httpx.MockTransport(_handler),
        ) as feed,
        AngelOneLiveRouteDriver(
            manifest=manifest,
            descriptor=descriptor,
            route_config=SimpleNamespace(account_id="A123456", environment="paper"),
            feed=feed,
        ) as driver,
    ):
        all_fills, last_cur = driver.fetch_fills("A123456")
        assert [f.fill_id for f in all_fills] == [
            "TRD-1",
            "TRD-2",
            "TRD-9",
            "TRD-10",
            "TRD-12",
        ]
        assert last_cur is not None and last_cur.endswith(":TRD-12")

        # Paginating from TRD-9 at the identical millisecond MUST return TRD-10 and TRD-12!
        ms_prefix = last_cur.split(":", 1)[0]
        after_9, cur_after_9 = driver.fetch_fills("A123456", cursor=f"{ms_prefix}:TRD-9")
        assert [f.fill_id for f in after_9] == ["TRD-10", "TRD-12"]
        assert cur_after_9 == f"{ms_prefix}:TRD-12"
