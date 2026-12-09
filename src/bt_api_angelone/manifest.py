"""Single `VenuePluginManifest` entry point for `bt_api_angelone` under `bt_api.providers`.

Grounded 1-to-1 in official Angel One SmartAPI documentation & official Python SDK:
- `https://smartapi.angelbroking.com/docs`
- `https://github.com/angel-one/smartapi-python`

Honest capability matrix (`ANGELONE___STK`):
- Declared capabilities (backed by verified official SmartAPI REST & WebSocket 2.0 endpoints):
  - `market_stream`: `wss://smartapisocket.angelone.in/smart-stream` (WebSocket Streaming 2.0
    Little-Endian binary protocol: Mode 1 `LTP` 51B, Mode 2 `QUOTE` 123B, Mode 3 `SNAP_QUOTE`
    Best-5 379B, Mode 4 `DEPTH` Best-20 443B on `NSE_CM`).
  - `kline_history`: `POST /rest/secure/angelbroking/historical/v1/getCandleData`
    (`ONE_MINUTE`..`ONE_DAY`; legacy fake `'1W'` removed).
  - `account_snapshot`: `GET /rest/secure/angelbroking/user/v1/getRMS`
  - `positions_snapshot`: `GET /rest/secure/angelbroking/order/v1/getPosition`
    (+ `GET /rest/secure/angelbroking/portfolio/v1/getAllHolding` & `getHolding`)
  - `orders_snapshot`: `GET /rest/secure/angelbroking/order/v1/getOrderBook` &
    `GET /rest/secure/angelbroking/order/v1/details/{UniqueOrderID}`
  - `place_order`: `POST /rest/secure/angelbroking/order/v1/placeOrder`
  - `cancel_order`: `POST /rest/secure/angelbroking/order/v1/cancelOrder`
  - `amend_order`: `POST /rest/secure/angelbroking/order/v1/modifyOrder`
    (`amend_semantics="amend_atomic"`)
- Intentionally EXCLUDED / marked unavailable (no fake capabilities):
  - `cancel_all`: EXCLUDED (SmartAPI provides no bulk cancel endpoint; `BtApi.cancel_all_orders`
    falls back to cancelling verified open orders individually via `cancel_order`).
  - Broker-hosted `sandbox`/`testnet`/`uat`: UNAVAILABLE (`openapisuat.angelbroking.com` is
    commented out in official `smartConnect.py` and unreachable publicly).
  - `ROBO` (Bracket Order): Blocked on SmartAPI (`AB2002`).
  - `NCDEX` segment: Discontinued on SmartAPI effective 1st August 2025 (`topic/5254`).
"""

from __future__ import annotations

from bt_api_base.contracts.plugins import (
    MANIFEST_SCHEMA_VERSION,
    RouteDescriptor,
    VenuePluginManifest,
)
from bt_api_base.contracts.ports import (
    AccountSessionPort,
    ExecutionIdentityAssurancePort,
    MarketSessionProviderPort,
    MarketStreamPort,
    OrderPositionEvidencePort,
    SymbolCodecPort,
)

__all__ = ["build_manifest"]


def build_manifest() -> VenuePluginManifest:
    """Return the L1 `VenuePluginManifest` for Angel One SmartAPI (`ANGELONE___STK`)."""
    stk_route = RouteDescriptor(
        route_key="ANGELONE___STK",
        market_type="STK",
        feed_ref="bt_api_angelone.feeds.stock:AngelOneRequestDataStock",
        exchange_data_ref="bt_api_angelone.exchange_data:AngelOneExchangeDataStock",
        market_stream_ref="bt_api_angelone.typed_ports:create_angelone_market_stream_port",
        history_provider_ref=None,
        symbol_codec_ref="bt_api_angelone.typed_ports:create_angelone_symbol_codec",
        normalization_spec_ref="bt_api_angelone.normalization:build_angelone_normalization_spec",
        quantity_unit_validator_ref=(
            "bt_api_angelone.normalization:validate_angelone_quantity_unit"
        ),
        instrument_rules_mapper_ref=(
            "bt_api_angelone.instrument_rules:project_angelone_instrument_rules"
        ),
        direct_write_provider_ref=(
            "bt_api_angelone.direct_write_provider:create_angelone_direct_write_provider"
        ),
        route_driver_ref="bt_api_angelone.live_route_driver:create_angelone_live_route_driver",
        execution_ids_trading_day_scoped=False,
        amend_semantics="amend_atomic",
        capabilities=frozenset(
            {
                "market_stream",
                "kline_history",
                "account_snapshot",
                "positions_snapshot",
                "orders_snapshot",
                "place_order",
                "cancel_order",
                "amend_order",
            }
        ),
        typed_ports={
            SymbolCodecPort: "bt_api_angelone.typed_ports:create_angelone_symbol_codec",
            MarketStreamPort: "bt_api_angelone.typed_ports:create_angelone_market_stream_port",
            AccountSessionPort: (
                "bt_api_angelone.typed_ports:create_angelone_account_session_port"
            ),
            MarketSessionProviderPort: (
                "bt_api_angelone.typed_ports:create_angelone_market_session_port"
            ),
            ExecutionIdentityAssurancePort: (
                "bt_api_angelone.typed_ports:create_angelone_identity_assurance_port"
            ),
            OrderPositionEvidencePort: (
                "bt_api_angelone.typed_ports:create_angelone_order_position_evidence_port"
            ),
        },
    )

    return VenuePluginManifest(
        venue="ANGELONE",
        schema_version=MANIFEST_SCHEMA_VERSION,
        supported_base_range=">=1.0.0,<2.0.0",
        credential_slots=(
            "api_key",
            "jwt_token",
            "refresh_token",
            "feed_token",
            "client_code",
            "password",
            "totp",
        ),
        error_translator_ref="bt_api_angelone.errors:AngelOneErrorTranslator",
        routes={
            "ANGELONE___STK": stk_route,
        },
    )
