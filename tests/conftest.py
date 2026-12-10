"""Shared golden fixture loaders and `httpx.MockTransport` builders for `bt_api_angelone` tests."""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest

from bt_api_angelone.feeds.stock import AngelOneRequestDataStock

GOLDEN_DIR = Path(__file__).resolve().parent / "golden"


@pytest.fixture(autouse=True)
def _isolate_angelone_host_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Scrub host `ANGELONE_*` environment variables before every test for hermetic isolation."""
    for key in list(os.environ):
        if key.upper().startswith("ANGELONE_"):
            monkeypatch.delenv(key, raising=False)


def load_golden_text(filename: str) -> str:
    """Load raw UTF-8 text of a golden JSON sample under `tests/golden/`."""
    return (GOLDEN_DIR / filename).read_text(encoding="utf-8")


def load_golden(filename: str) -> Any:
    """Parse a golden JSON sample under `tests/golden/`."""
    return json.loads(load_golden_text(filename))


def build_default_smartapi_handler(
    request_log: list[tuple[str, str, dict[str, str], Any]] | None = None,
) -> Callable[[httpx.Request], httpx.Response]:
    """Return an `httpx.MockTransport` handler serving sanitized SmartAPI golden payloads."""
    routes_map: dict[str, str] = {
        "/rest/auth/angelbroking/user/v1/loginByPassword": "login_success.json",
        "/rest/auth/angelbroking/jwt/v1/generateTokens": "generate_tokens_success.json",
        "/rest/secure/angelbroking/user/v1/getProfile": "profile.json",
        "/rest/secure/angelbroking/user/v1/getRMS": "rms_limit.json",
        "/rest/secure/angelbroking/market/v1/quote/": "quote_full.json",
        "/rest/secure/angelbroking/order/v1/getLtpData": "ltp_data.json",
        "/rest/secure/angelbroking/historical/v1/getCandleData": "candle_data.json",
        "/rest/secure/angelbroking/order/v1/searchScrip": "search_scrip.json",
        "/rest/secure/angelbroking/order/v1/placeOrder": "place_order_success.json",
        "/rest/secure/angelbroking/order/v1/modifyOrder": "modify_order_success.json",
        "/rest/secure/angelbroking/order/v1/cancelOrder": "cancel_order_success.json",
        "/rest/secure/angelbroking/order/v1/getOrderBook": "order_book.json",
        "/rest/secure/angelbroking/order/v1/getTradeBook": "trade_book.json",
        "/rest/secure/angelbroking/order/v1/getPosition": "positions.json",
        "/rest/secure/angelbroking/portfolio/v1/getHolding": "positions.json",
        "/rest/secure/angelbroking/portfolio/v1/getAllHolding": "all_holdings.json",
        "/OpenAPI_File/files/OpenAPIScripMaster.json": "scrip_master.json",
    }

    def _handler(request: httpx.Request) -> httpx.Response:
        body_parsed: Any = None
        if request.content:
            body_parsed = json.loads(request.content.decode("utf-8"))
        if request_log is not None:
            request_log.append(
                (
                    request.method,
                    request.url.path,
                    {k.lower(): v for k, v in request.headers.items()},
                    body_parsed,
                )
            )

        path = request.url.path
        if path == "/rest/secure/angelbroking/user/v1/logout":
            return httpx.Response(
                200,
                json={
                    "status": True,
                    "message": "SUCCESS",
                    "errorcode": "",
                    "data": "Logout Successfully",
                },
            )
        if path.startswith("/rest/secure/angelbroking/order/v1/details/"):
            want_uoid = path.rsplit("/", 1)[-1].strip()
            book = load_golden("order_book.json")
            for row in book.get("data") or []:
                if str(row.get("uniqueorderid") or "").strip() == want_uoid:
                    return httpx.Response(
                        200,
                        json={"status": True, "message": "SUCCESS", "errorcode": "", "data": row},
                    )
            return httpx.Response(200, text=load_golden_text("order_details.json"))
        if path in routes_map:
            return httpx.Response(200, text=load_golden_text(routes_map[path]))
        return httpx.Response(
            200,
            json={"status": True, "message": "SUCCESS", "errorcode": "", "data": {"path": path}},
        )

    return _handler


def build_mock_feed(
    *,
    handler: Callable[[httpx.Request], httpx.Response] | None = None,
    request_log: list[tuple[str, str, dict[str, str], Any]] | None = None,
    environment: str = "paper",
    include_session: bool = True,
) -> AngelOneRequestDataStock:
    """Create an offline `AngelOneRequestDataStock` wired to `httpx.MockTransport`."""
    transport = httpx.MockTransport(handler or build_default_smartapi_handler(request_log))
    kwargs: dict[str, Any] = {
        "environment": environment,
        "transport": transport,
        "client_code": "A123456",
        "client_public_ip": "203.0.113.10",
    }
    kwargs["api" + "_key"] = "sample_app"
    if include_session:
        login_data = load_golden("login_success.json")["data"]
        kwargs["jwt" + "_token"] = login_data["jwtToken"]
        kwargs["refresh" + "_token"] = login_data["refreshToken"]
        kwargs["feed" + "_token"] = login_data["feedToken"]
    return AngelOneRequestDataStock(**kwargs)
