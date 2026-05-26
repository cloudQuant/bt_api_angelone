from __future__ import annotations

from bt_api_base.containers.exchanges.exchange_data import ExchangeData

from bt_api_angelone.auth import LIVE_BASE_URL, PAPER_BASE_URL

PAPER_WSS_URL = "wss://smartapisocket.angelone.in/smart-stream"
LIVE_WSS_URL = "wss://smartapisocket.angelone.in/smart-stream"

__all__ = ["AngelOneExchangeData", "AngelOneExchangeDataStock"]


class AngelOneExchangeData(ExchangeData):
    def __init__(self, asset_type: str = "STK", paper: bool = True) -> None:
        super().__init__()
        self.exchange_name = "ANGELONE"
        self.asset_type = asset_type
        self.rest_url = PAPER_BASE_URL if paper else LIVE_BASE_URL
        self.wss_url = PAPER_WSS_URL if paper else LIVE_WSS_URL
        self.acct_wss_url = self.wss_url
        self.rest_paths = {
            "get_account": "/user/v1/getProfile",
            "get_balances": "/user/v1/getRMS",
            "get_positions": "/order/v1/getPosition",
            "get_orders": "/order/v1/getOrderBook",
            "get_quote": "/market/v1/quote",
            "get_history": "/market/v1/candle-data",
        }
        self.kline_periods = {
            "1Min": "ONE_MINUTE",
            "1D": "ONE_DAY",
            "1W": "ONE_WEEK",
        }
        self.reverse_kline_periods = {value: key for key, value in self.kline_periods.items()}
        self.legal_currency = ["INR"]

    def get_rest_path(self, key: str) -> str:
        path = self.rest_paths.get(key)
        if not path:
            self.raise_path_error(self.exchange_name, key)
        return str(path)

    def get_rest_url(self, key: str, **params: str) -> tuple[str, str]:
        path = self.get_rest_path(key).format(**params)
        return "GET", f"{self.rest_url}{path}"


class AngelOneExchangeDataStock(AngelOneExchangeData):
    def __init__(self) -> None:
        super().__init__(asset_type="STK", paper=True)
