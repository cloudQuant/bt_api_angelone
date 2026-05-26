from bt_api_angelone import AngelOneExchangeDataStock
from bt_api_angelone.exchange_data import AngelOneExchangeData


def test_exchange_data_stock_exposes_expected_rest_url_and_exchange_name() -> None:
    data = AngelOneExchangeDataStock()

    assert isinstance(data, AngelOneExchangeData)
    assert data.exchange_name == "ANGELONE"
    assert data.rest_url.startswith("https://")
    assert data.wss_url.startswith("wss://")
