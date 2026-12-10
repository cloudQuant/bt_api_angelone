"""Angel One SmartAPI (`ANGELONE___STK`) L1 venue provider for `bt_api_base` 1.x.

Uses PEP 562 lazy module attribute resolution so `bt_api.providers` entry-point discovery
(`bt_api_angelone.manifest:build_manifest`) never eagerly loads `httpx`, `ssl`, `Feed`,
`HttpEngine`, WebSocket engines, or container modules at import time.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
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

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "AngelOneDirectWriteProvider": (
        "bt_api_angelone.direct_write_provider",
        "AngelOneDirectWriteProvider",
    ),
    "AngelOneEndpointProfile": ("bt_api_angelone.environment", "AngelOneEndpointProfile"),
    "AngelOneEnvironment": ("bt_api_angelone.environment", "AngelOneEnvironment"),
    "AngelOneErrorTranslator": ("bt_api_angelone.errors", "AngelOneErrorTranslator"),
    "AngelOneExchangeDataStock": ("bt_api_angelone.exchange_data", "AngelOneExchangeDataStock"),
    "AngelOneLiveRouteDriver": (
        "bt_api_angelone.live_route_driver",
        "AngelOneLiveRouteDriver",
    ),
    "AngelOneMarketStream": ("bt_api_angelone.websocket", "AngelOneMarketStream"),
    "AngelOneOrderStream": ("bt_api_angelone.websocket", "AngelOneOrderStream"),
    "AngelOneRequestDataStock": ("bt_api_angelone.feeds.stock", "AngelOneRequestDataStock"),
    "AngelOneSymbolCodec": ("bt_api_angelone.symbol_codec", "AngelOneSymbolCodec"),
    "build_manifest": ("bt_api_angelone.manifest", "build_manifest"),
    "classify_angelone_error": ("bt_api_angelone.errors", "classify_angelone_error"),
    "create_angelone_direct_write_provider": (
        "bt_api_angelone.direct_write_provider",
        "create_angelone_direct_write_provider",
    ),
    "create_angelone_live_route_driver": (
        "bt_api_angelone.live_route_driver",
        "create_angelone_live_route_driver",
    ),
    "parse_angelone_environment": ("bt_api_angelone.environment", "parse_angelone_environment"),
    "resolve_endpoint_profile": ("bt_api_angelone.environment", "resolve_endpoint_profile"),
}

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


def __getattr__(name: str) -> Any:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    mod_name, attr_name = target
    mod = importlib.import_module(mod_name)
    val = getattr(mod, attr_name)
    globals()[name] = val
    return val


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
