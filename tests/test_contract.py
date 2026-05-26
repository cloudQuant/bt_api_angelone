from bt_api_angelone.gateway.adapter import AngelOneGatewayAdapter


def test_gateway_adapter_connect_balance_and_positions() -> None:
    adapter = AngelOneGatewayAdapter(access_token="demo-token", paper=True)

    adapter.connect()
    balance = adapter.get_balance()
    positions = adapter.get_positions()
    adapter.disconnect()

    assert balance["cash"] == 275000.0
    assert balance["value"] == 275000.0
    assert balance["buying_power"] == 550000.0
    assert positions == []


def test_gateway_adapter_subscribe_place_and_cancel_order() -> None:
    adapter = AngelOneGatewayAdapter(access_token="demo-token", paper=True)

    subscribed = adapter.subscribe_symbols(["SBIN"])
    order = adapter.place_order({"symbol": "SBIN", "side": "buy", "volume": 2, "price": 840.0})
    cancelled = adapter.cancel_order({"order_id": order["order_id"]})

    assert subscribed == {"symbols": ["SBIN"]}
    assert order["symbol"] == "SBIN"
    assert order["status"] == "filled"
    assert cancelled["order_id"] == order["order_id"]
