"""Official Angel One SmartAPI `ExchangeData` metadata & 34-endpoint REST catalog.

Fixes legacy defects in old `bt_api_angelone/exchange_data.py`:
1. Legacy `PAPER_BASE_URL == LIVE_BASE_URL == "https://apiconnect.angelone.in/rest/secure/angelbroking"`
   cross-wired `paper=True` to live servers and broke `/rest/auth/angelbroking/...` login/refresh
   endpoints. Now `environment='live'` resolves root `https://apiconnect.angelone.in` (or IPv6 v2
   `https://apiconnect-v2.angelone.in`) and `environment='paper'` resolves isolated
   `https://mock.angelone.local`.
2. Legacy fabricated `get_history: "/market/v1/candle-data"` and `"1W": "ONE_WEEK"` (neither exists
   in SmartAPI). Replaced 1-to-1 with `POST /rest/secure/angelbroking/historical/v1/getCandleData`
   and the exact 8 official interval constants (`ONE_MINUTE`..`ONE_DAY`).
3. Covers all 34 official SmartAPI REST endpoints + public `OpenAPIScripMaster.json` + WebSocket 2.0
   (`wss://smartapisocket.angelone.in/smart-stream`) + Order Status WebSocket
   (`wss://tns.angelone.in/smart-order-update`).
"""

from __future__ import annotations

from typing import Any

from bt_api_base.containers.exchanges.exchange_data import ExchangeData
from bt_api_base.contracts.errors import ContractError

from bt_api_angelone.auth import clean_no_control_chars
from bt_api_angelone.environment import (
    AngelOneEndpointProfile,
    AngelOneEnvironment,
    parse_angelone_environment,
    resolve_endpoint_profile,
)

# Official Angel One SmartAPI REST endpoint catalog: key -> (HTTP_METHOD, relative_path)
OFFICIAL_ANGELONE_ENDPOINTS: dict[str, tuple[str, str]] = {
    # 1. Authentication, Token Refresh, Profile & RMS Funds/Margins
    "login_by_password": ("POST", "/rest/auth/angelbroking/user/v1/loginByPassword"),
    "generate_tokens": ("POST", "/rest/auth/angelbroking/jwt/v1/generateTokens"),
    "get_profile": ("GET", "/rest/secure/angelbroking/user/v1/getProfile"),
    "get_rms": ("GET", "/rest/secure/angelbroking/user/v1/getRMS"),
    "logout": ("POST", "/rest/secure/angelbroking/user/v1/logout"),
    # 2. Orders & Trades
    "place_order": ("POST", "/rest/secure/angelbroking/order/v1/placeOrder"),
    "modify_order": ("POST", "/rest/secure/angelbroking/order/v1/modifyOrder"),
    "cancel_order": ("POST", "/rest/secure/angelbroking/order/v1/cancelOrder"),
    "get_order_book": ("GET", "/rest/secure/angelbroking/order/v1/getOrderBook"),
    "get_order_details": (
        "GET",
        "/rest/secure/angelbroking/order/v1/details/{uniqueorderid}",
    ),
    "get_trade_book": ("GET", "/rest/secure/angelbroking/order/v1/getTradeBook"),
    "get_ltp_data": ("POST", "/rest/secure/angelbroking/order/v1/getLtpData"),
    "search_scrip": ("POST", "/rest/secure/angelbroking/order/v1/searchScrip"),
    # 3. Portfolio & Positions
    "get_holding": ("GET", "/rest/secure/angelbroking/portfolio/v1/getHolding"),
    "get_all_holding": ("GET", "/rest/secure/angelbroking/portfolio/v1/getAllHolding"),
    "get_position": ("GET", "/rest/secure/angelbroking/order/v1/getPosition"),
    "convert_position": ("POST", "/rest/secure/angelbroking/order/v1/convertPosition"),
    # 4. Live Market Data Quote (LTP / OHLC / FULL Best-5 Depth, up to 50 symbols)
    "market_quote": ("POST", "/rest/secure/angelbroking/market/v1/quote/"),
    # 5. Historical Candle & OI Data
    "get_candle_data": ("POST", "/rest/secure/angelbroking/historical/v1/getCandleData"),
    "get_oi_data": ("POST", "/rest/secure/angelbroking/historical/v1/getOIData"),
    # 6. GTT (Good Till Triggered) Rules
    "gtt_create_rule": ("POST", "/rest/secure/angelbroking/gtt/v1/createRule"),
    "gtt_modify_rule": ("POST", "/rest/secure/angelbroking/gtt/v1/modifyRule"),
    "gtt_cancel_rule": ("POST", "/rest/secure/angelbroking/gtt/v1/cancelRule"),
    "gtt_rule_details": ("POST", "/rest/secure/angelbroking/gtt/v1/ruleDetails"),
    "gtt_rule_list": ("POST", "/rest/secure/angelbroking/gtt/v1/ruleList"),
    # 7. Derivatives Analytics & Intraday / Cautionary Lists
    "option_greek": ("POST", "/rest/secure/angelbroking/marketData/v1/optionGreek"),
    "gainers_losers": ("POST", "/rest/secure/angelbroking/marketData/v1/gainersLosers"),
    "put_call_ratio": ("GET", "/rest/secure/angelbroking/marketData/v1/putCallRatio"),
    "oi_buildup": ("POST", "/rest/secure/angelbroking/marketData/v1/OIBuildup"),
    "nse_intraday": ("GET", "/rest/secure/angelbroking/marketData/v1/nseIntraday"),
    "bse_intraday": ("GET", "/rest/secure/angelbroking/marketData/v1/bseIntraday"),
    "cautionary_scrips": ("GET", "/rest/secure/angelbroking/securities/v1/cautionaryScrips"),
    # 8. Margin & Brokerage Calculators
    "margin_calculator": ("POST", "/rest/secure/angelbroking/margin/v1/batch"),
    "estimate_charges": ("POST", "/rest/secure/angelbroking/brokerage/v1/estimateCharges"),
    # 9. EDIS (CDSL TPIN Authorisation)
    "edis_verify_dis": ("POST", "/rest/secure/angelbroking/edis/v1/verifyDis"),
    "edis_generate_tpin": ("POST", "/rest/secure/angelbroking/edis/v1/generateTPIN"),
    "edis_get_tran_status": ("POST", "/rest/secure/angelbroking/edis/v1/getTranStatus"),
    # Standard bt_api aliases mapped strictly to verified official SmartAPI endpoints
    "get_account": ("GET", "/rest/secure/angelbroking/user/v1/getRMS"),
    "get_balance": ("GET", "/rest/secure/angelbroking/user/v1/getRMS"),
    "get_tick": ("POST", "/rest/secure/angelbroking/market/v1/quote/"),
    "get_depth": ("POST", "/rest/secure/angelbroking/market/v1/quote/"),
    "get_kline": ("POST", "/rest/secure/angelbroking/historical/v1/getCandleData"),
    "get_exchange_info": ("POST", "/rest/secure/angelbroking/order/v1/searchScrip"),
    "make_order": ("POST", "/rest/secure/angelbroking/order/v1/placeOrder"),
    "amend_order": ("POST", "/rest/secure/angelbroking/order/v1/modifyOrder"),
    "query_order": (
        "GET",
        "/rest/secure/angelbroking/order/v1/details/{uniqueorderid}",
    ),
    "get_open_orders": ("GET", "/rest/secure/angelbroking/order/v1/getOrderBook"),
    "get_deals": ("GET", "/rest/secure/angelbroking/order/v1/getTradeBook"),
}

OFFICIAL_ANGELONE_KLINE_PERIODS: dict[str, str] = {
    "1m": "ONE_MINUTE",
    "3m": "THREE_MINUTE",
    "5m": "FIVE_MINUTE",
    "10m": "TEN_MINUTE",
    "15m": "FIFTEEN_MINUTE",
    "30m": "THIRTY_MINUTE",
    "1h": "ONE_HOUR",
    "1d": "ONE_DAY",
}

__all__ = [
    "AngelOneExchangeData",
    "AngelOneExchangeDataStock",
    "OFFICIAL_ANGELONE_ENDPOINTS",
    "OFFICIAL_ANGELONE_KLINE_PERIODS",
]


class AngelOneExchangeData(ExchangeData):
    """Official Angel One SmartAPI exchange metadata with strict `paper` vs `live` separation."""

    def __init__(
        self,
        asset_type: str = "STK",
        *,
        paper: bool | None = None,
        environment: str | None = None,
        use_ipv6_v2: bool = False,
        custom_rest_url: str | None = None,
        custom_market_ws_url: str | None = None,
        custom_order_ws_url: str | None = None,
        custom_scrip_master_url: str | None = None,
        allow_untrusted_host: bool = False,
    ) -> None:
        super().__init__()
        self.exchange_name = "ANGELONE"
        self.asset_type = str(asset_type or "STK").strip().upper()
        self.environment: AngelOneEnvironment = parse_angelone_environment(
            environment,
            paper=paper,
        )
        self.paper: bool = self.environment != "live"
        self.profile: AngelOneEndpointProfile = resolve_endpoint_profile(
            self.environment,
            use_ipv6_v2=use_ipv6_v2,
            custom_rest_url=custom_rest_url,
            custom_market_ws_url=custom_market_ws_url,
            custom_order_ws_url=custom_order_ws_url,
            custom_scrip_master_url=custom_scrip_master_url,
            allow_untrusted_host=allow_untrusted_host,
        )
        self.rest_url = self.profile.rest_base_url
        self.publisher_login_url = self.profile.publisher_login_url
        self.wss_url = self.profile.market_ws_url
        self.acct_wss_url = self.profile.order_ws_url
        self.scrip_master_url = self.profile.scrip_master_url
        self.rest_methods: dict[str, str] = {
            k: method for k, (method, _path) in OFFICIAL_ANGELONE_ENDPOINTS.items()
        }
        self.rest_paths: dict[str, str] = {
            k: path for k, (_method, path) in OFFICIAL_ANGELONE_ENDPOINTS.items()
        }
        self.kline_periods: dict[str, str] = dict(OFFICIAL_ANGELONE_KLINE_PERIODS)
        self.reverse_kline_periods: dict[str, str] = {v: k for k, v in self.kline_periods.items()}
        self.legal_currency = ["INR"]

    def get_rest_method(self, key: str) -> str:
        method = self.rest_methods.get(key)
        if not method:
            raise ContractError(f"[{self.exchange_name}] Unknown REST endpoint key {key!r}")
        return method

    def get_rest_path(self, key: str, **params: Any) -> str:
        path = self.rest_paths.get(key)
        if not path:
            raise ContractError(f"[{self.exchange_name}] Unknown REST endpoint key {key!r}")
        if params:
            safe_params: dict[str, str] = {}
            for name, raw_val in params.items():
                if raw_val is None or isinstance(raw_val, bool):
                    raise ContractError(
                        f"[{self.exchange_name}] Path parameter {name!r} must be a non-empty string"
                    )
                clean_val = clean_no_control_chars(raw_val, field_name=name)
                if (
                    not clean_val
                    or ".." in clean_val
                    or any(ch in clean_val for ch in ("/", "\\", "?", "#", "%"))
                ):
                    raise ContractError(
                        f"[{self.exchange_name}] Illegal path segment value for {name!r}: "
                        f"{raw_val!r}"
                    )
                safe_params[name] = clean_val
            try:
                return path.format(**safe_params)
            except KeyError as exc:
                raise ContractError(
                    f"[{self.exchange_name}] Missing required path parameter {exc} for {key!r}"
                ) from exc
        if "{" in path and "}" in path:
            raise ContractError(
                f"[{self.exchange_name}] REST endpoint {key!r} requires path parameters"
            )
        return path

    def get_rest_url(self, key: str, **params: str) -> tuple[str, str]:
        method = self.get_rest_method(key)
        path = self.get_rest_path(key, **params)
        return method, f"{self.rest_url}{path}"


class AngelOneExchangeDataStock(AngelOneExchangeData):
    """`ANGELONE___STK` exchange metadata."""

    def __init__(
        self,
        *,
        paper: bool | None = None,
        environment: str | None = None,
        use_ipv6_v2: bool = False,
        custom_rest_url: str | None = None,
        custom_market_ws_url: str | None = None,
        custom_order_ws_url: str | None = None,
        custom_scrip_master_url: str | None = None,
        allow_untrusted_host: bool = False,
    ) -> None:
        super().__init__(
            asset_type="STK",
            paper=paper,
            environment=environment,
            use_ipv6_v2=use_ipv6_v2,
            custom_rest_url=custom_rest_url,
            custom_market_ws_url=custom_market_ws_url,
            custom_order_ws_url=custom_order_ws_url,
            custom_scrip_master_url=custom_scrip_master_url,
            allow_untrusted_host=allow_untrusted_host,
        )
