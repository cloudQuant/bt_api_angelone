from bt_api_base.plugins.protocol import PluginInfo
from bt_api_base.registry import ExchangeRegistry

from bt_api_angelone import __version__
from bt_api_angelone.exchange_data import AngelOneExchangeDataStock
from bt_api_angelone.gateway.adapter import AngelOneGatewayAdapter
from bt_api_angelone.plugin import register_plugin
from bt_api_angelone.runtime.feed import AngelOneRequestDataStock


class _RuntimeFactory:
    adapters: dict[str, type] = {}

    @classmethod
    def register_adapter(cls, exchange: str, adapter: type) -> None:
        cls.adapters[exchange] = adapter


def test_register_plugin_returns_plugin_info() -> None:
    _RuntimeFactory.adapters = {}
    ExchangeRegistry.clear()

    info = register_plugin(ExchangeRegistry, _RuntimeFactory)

    assert isinstance(info, PluginInfo)
    assert info.name == "bt_api_angelone"
    assert info.version == __version__
    assert info.core_requires == ">=0.15,<1.0"
    assert info.supported_exchanges == ("ANGELONE___STK",)
    assert info.supported_asset_types == ("STK",)
    assert _RuntimeFactory.adapters["ANGELONE"] is AngelOneGatewayAdapter
    assert ExchangeRegistry.get_feed_class("ANGELONE___STK") is AngelOneRequestDataStock
    assert ExchangeRegistry.get_exchange_data_class("ANGELONE___STK") is AngelOneExchangeDataStock
    assert ExchangeRegistry.get_balance_handler("ANGELONE___STK") is not None
    assert ExchangeRegistry.get_stream_class("ANGELONE___STK", "subscribe") is not None
