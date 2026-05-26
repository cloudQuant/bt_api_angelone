from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from bt_api_base.gateway.registrar import GatewayRuntimeRegistrar
    from bt_api_base.registry import ExchangeRegistry

from bt_api_base.plugins.protocol import PluginInfo

from bt_api_angelone import __version__
from bt_api_angelone.gateway.adapter import AngelOneGatewayAdapter
from bt_api_angelone.registry_registration import register_angelone


def register_plugin(
    registry: type[ExchangeRegistry], runtime_factory: type[GatewayRuntimeRegistrar]
) -> PluginInfo:
    register_angelone(registry)
    runtime_factory.register_adapter("ANGELONE", AngelOneGatewayAdapter)

    return PluginInfo(
        name="bt_api_angelone",
        version=__version__,
        core_requires=">=0.15,<1.0",
        supported_exchanges=("ANGELONE___STK",),
        supported_asset_types=("STK",),
    )
