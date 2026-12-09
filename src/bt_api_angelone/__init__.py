"""Angel One SmartAPI (`ANGELONE___STK`) L1 venue provider for `bt_api_base` 1.x."""

from __future__ import annotations

from bt_api_angelone.direct_write_provider import (
    AngelOneDirectWriteProvider,
    create_angelone_direct_write_provider,
)
from bt_api_angelone.environment import (
    AngelOneEndpointProfile,
    AngelOneEnvironment,
    parse_angelone_environment,
    resolve_endpoint_profile,
)
from bt_api_angelone.errors import AngelOneErrorTranslator, classify_angelone_error
from bt_api_angelone.exchange_data import AngelOneExchangeDataStock
from bt_api_angelone.feeds.stock import AngelOneRequestDataStock
from bt_api_angelone.live_route_driver import (
    AngelOneLiveRouteDriver,
    create_angelone_live_route_driver,
)
from bt_api_angelone.manifest import build_manifest
from bt_api_angelone.symbol_codec import AngelOneSymbolCodec
from bt_api_angelone.websocket import AngelOneMarketStream, AngelOneOrderStream

__version__ = "1.0.0"

__all__ = [
    "AngelOneDirectWriteProvider",
    "AngelOneEndpointProfile",
    "AngelOneEnvironment",
    "AngelOneErrorTranslator",
    "AngelOneExchangeDataStock",
    "AngelOneLiveRouteDriver",
    "AngelOneMarketStream",
    "AngelOneOrderStream",
    "AngelOneRequestDataStock",
    "AngelOneSymbolCodec",
    "__version__",
    "build_manifest",
    "classify_angelone_error",
    "create_angelone_direct_write_provider",
    "create_angelone_live_route_driver",
    "parse_angelone_environment",
    "resolve_endpoint_profile",
]
