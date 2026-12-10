"""Real HTTP REST transport & session lifecycle base for Angel One SmartAPI (`AngelOneRequestData`).

Replaces legacy fake `transport.py` (which returned a dict and performed zero HTTP I/O) with
`bt_api_base.adapter.transport.HttpEngine` & `AsyncHttpEngine`:
- Enforces single-attempt writes (`operation_kind="write"`, `max_attempts == 1`, raising
  `AmbiguousWriteError` on post-connect timeouts or HTTP 5xx).
- Enforces official SmartAPI Rate Limit table (`https://smartapi.angelone.in/docs/RateLimit`):
  - Cumulative 9 req/s across `placeOrder`, `modifyOrder`, `cancelOrder` (and GTT write rules)
  - 3 req/s on `getProfile`
  - 2 req/s on `getRMS` and `getCandleData`
  - 10 req/s on `market/v1/quote/`, `getLtpData`, `details/*`, `convertPosition`,
    `margin/v1/batch`, and `gtt/v1/rule*`
- Implements real session generation (`POST /rest/auth/angelbroking/user/v1/loginByPassword`),
  token refresh/rotation (`POST /rest/auth/angelbroking/jwt/v1/generateTokens`), publisher OAuth
  redirect binding, profile fetch, logout, and daily `00:00 IST` midnight session expiry.
"""

from __future__ import annotations

import contextlib
import json
import math
import os
import threading
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Self

import httpx
from bt_api_base.adapter.security import CredentialBinding
from bt_api_base.adapter.transport import (
    AsyncHttpEngine,
    EndpointSpec,
    HttpEngine,
    OperationKind,
    RestFeedMixin,
)
from bt_api_base.containers.requestdatas.request_data import RequestData
from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    ContractError,
    WriteAdmissionDeniedError,
)
from bt_api_base.error import UnifiedError
from bt_api_base.exceptions import RequestFailedError
from bt_api_base.feeds.capability import Capability
from bt_api_base.feeds.feed import Feed
from bt_api_base.rate_limiter import RateLimiter, RateLimitRule, RateLimitScope, RateLimitType

from bt_api_angelone.auth import (
    AngelOneClientDeviceMeta,
    build_login_payload,
    build_publisher_login_url,
    build_refresh_token_payload,
    build_smartapi_headers,
    clean_no_control_chars,
    extract_angelone_credentials,
    extract_tokens_from_redirect,
    has_refreshable_angelone_session,
    has_usable_angelone_session,
    is_token_expired_by_ist_midnight,
    normalize_bearer_token,
)
from bt_api_angelone.environment import AngelOneEndpointProfile, AngelOneEnvironment
from bt_api_angelone.errors import AngelOneErrorTranslator, is_angelone_payload_success
from bt_api_angelone.exchange_data import AngelOneExchangeDataStock

DEFAULT_MAX_SCRIP_MASTER_BYTES: int = 64 * 1024 * 1024  # 64 MiB defensive streaming cap

__all__ = [
    "DEFAULT_MAX_SCRIP_MASTER_BYTES",
    "AngelOneRequestData",
    "WireEntryTracker",
    "build_default_angelone_rate_limiter",
]


@dataclass
class WireEntryTracker:
    """Tracks whether execution entered the HTTP wire call during a single-attempt write."""

    entered: bool = False


def _validate_timeout_sec(raw_value: Any) -> float:
    if isinstance(raw_value, bool) or not isinstance(raw_value, int | float | str | Decimal):
        raise ContractError(
            f"[ANGELONE] timeout_sec must be a finite positive number, got {raw_value!r}"
        )
    try:
        timeout = float(raw_value)
    except (TypeError, ValueError) as exc:
        raise ContractError(
            f"[ANGELONE] timeout_sec must be a finite positive number, got {raw_value!r}"
        ) from exc
    if not math.isfinite(timeout) or timeout <= 0.0:
        raise ContractError(
            f"[ANGELONE] timeout_sec must be a finite positive number, got {raw_value!r}"
        )
    return timeout


def _validate_int_option(raw_value: Any, *, field_name: str, min_value: int = 0) -> int:
    if isinstance(raw_value, bool):
        raise ContractError(f"[ANGELONE] {field_name} must be an integer, got bool {raw_value!r}")
    if isinstance(raw_value, int):
        parsed = raw_value
    elif isinstance(raw_value, str) and raw_value.strip().lstrip("-").isdigit():
        parsed = int(raw_value.strip())
    else:
        raise ContractError(
            f"[ANGELONE] {field_name} must be an integer >= {min_value}, got {raw_value!r}"
        )
    if parsed < min_value:
        raise ContractError(f"[ANGELONE] {field_name} must be >= {min_value}, got {parsed}")
    return parsed


def build_default_angelone_rate_limiter() -> RateLimiter:
    """Build SmartAPI `RateLimiter` matching the official Angel One Rate Limit table.

    Official cumulative order rule (`https://smartapi.angelbroking.com/docs`):
    `"The rate limit for order APIs is enforced cumulatively across place order, modify order,
    and cancel order requests. The combined request count must not exceed 9 requests per second."`
    """
    return RateLimiter(
        [
            # Cumulative 9 req/s across order mutation endpoints (`.../order/v1/*Order`)
            RateLimitRule(
                name="angelone_cumulative_9_ops_orders",
                type=RateLimitType.SLIDING_WINDOW,
                limit=9,
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/rest/secure/angelbroking/order/v1/*Order",
            ),
            # GTT rule mutations: 9 req/s
            RateLimitRule(
                name="angelone_gtt_mutations",
                type=RateLimitType.SLIDING_WINDOW,
                limit=9,
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/rest/secure/angelbroking/gtt/v1/*Rule",
            ),
            # Historical candle data: 2 req/s (official RateLimit table: 2/s, 40/min, 2000/hr)
            RateLimitRule(
                name="angelone_historical_candle",
                type=RateLimitType.SLIDING_WINDOW,
                limit=2,
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/rest/secure/angelbroking/historical/v1/getCandleData",
            ),
            # RMS Funds & Margins: 2 req/s
            RateLimitRule(
                name="angelone_rms_limit",
                type=RateLimitType.SLIDING_WINDOW,
                limit=2,
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/rest/secure/angelbroking/user/v1/getRMS",
            ),
            # User Profile: 3 req/s
            RateLimitRule(
                name="angelone_user_profile",
                type=RateLimitType.SLIDING_WINDOW,
                limit=3,
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/rest/secure/angelbroking/user/v1/getProfile",
            ),
            # Market Data Quote API: 10 req/s (500/min, 5000/hr)
            RateLimitRule(
                name="angelone_market_quote",
                type=RateLimitType.SLIDING_WINDOW,
                limit=10,
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/rest/secure/angelbroking/market/v1/quote*",
            ),
            # LTP Data: 10 req/s
            RateLimitRule(
                name="angelone_ltp_data",
                type=RateLimitType.SLIDING_WINDOW,
                limit=10,
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/rest/secure/angelbroking/order/v1/getLtpData",
            ),
            # Individual Order Details: 10 req/s
            RateLimitRule(
                name="angelone_order_details",
                type=RateLimitType.SLIDING_WINDOW,
                limit=10,
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/rest/secure/angelbroking/order/v1/details/*",
            ),
            # Convert Position: 10 req/s
            RateLimitRule(
                name="angelone_convert_position",
                type=RateLimitType.SLIDING_WINDOW,
                limit=10,
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/rest/secure/angelbroking/order/v1/convertPosition",
            ),
            # Batch Margin Calculator: 10 req/s
            RateLimitRule(
                name="angelone_margin_calculator",
                type=RateLimitType.SLIDING_WINDOW,
                limit=10,
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/rest/secure/angelbroking/margin/v1/batch",
            ),
            # GTT Rule Details & List: 10 req/s
            RateLimitRule(
                name="angelone_gtt_reads",
                type=RateLimitType.SLIDING_WINDOW,
                limit=10,
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/rest/secure/angelbroking/gtt/v1/rule*",
            ),
            # Global safety ceiling
            RateLimitRule(
                name="angelone_global_rest",
                type=RateLimitType.SLIDING_WINDOW,
                limit=30,
                interval=1,
                scope=RateLimitScope.GLOBAL,
            ),
        ]
    )


class AngelOneRequestData(Feed, RestFeedMixin):
    """Zero-fake-data HTTP REST base feed for Angel One SmartAPI."""

    @classmethod
    def _capabilities(cls) -> set[Capability]:
        return {
            Capability.GET_TICK,
            Capability.GET_DEPTH,
            Capability.GET_KLINE,
            Capability.GET_EXCHANGE_INFO,
            Capability.MAKE_ORDER,
            Capability.CANCEL_ORDER,
            Capability.QUERY_ORDER,
            Capability.QUERY_OPEN_ORDERS,
            Capability.GET_DEALS,
            Capability.GET_BALANCE,
            Capability.GET_ACCOUNT,
            Capability.GET_POSITION,
        }

    def __init__(self, data_queue: Any = None, **kwargs: Any) -> None:
        working_kwargs = dict(kwargs)
        raw_env = working_kwargs.pop("environment", None)
        raw_paper = working_kwargs.pop("paper", None)
        use_ipv6_v2 = bool(working_kwargs.pop("use_ipv6_v2", False))
        custom_rest_url = working_kwargs.pop("custom_rest_url", None) or working_kwargs.pop(
            "base_url", None
        )
        custom_market_ws_url = working_kwargs.pop(
            "custom_market_ws_url", None
        ) or working_kwargs.pop("custom_ws_url", None)
        custom_order_ws_url = working_kwargs.pop("custom_order_ws_url", None)
        custom_scrip_master_url = working_kwargs.pop("custom_scrip_master_url", None)
        allow_untrusted_host = bool(working_kwargs.pop("allow_untrusted_host", False))
        allow_env_credentials = bool(working_kwargs.pop("allow_env_credentials", False))
        device_meta = working_kwargs.pop("device_meta", None)
        sync_transport: httpx.BaseTransport | None = working_kwargs.pop("transport", None)
        async_transport: httpx.AsyncBaseTransport | None = working_kwargs.pop(
            "async_transport", None
        )
        rate_limiter: RateLimiter | None = working_kwargs.pop("rate_limiter", None)
        raw_timeout = working_kwargs.pop("timeout_sec", working_kwargs.get("timeout", 10.0))
        raw_retries = working_kwargs.pop("max_read_retries", 2)
        raw_max_scrip_bytes = working_kwargs.pop(
            "max_scrip_master_bytes", DEFAULT_MAX_SCRIP_MASTER_BYTES
        )

        timeout_sec = _validate_timeout_sec(raw_timeout)
        max_read_retries = _validate_int_option(
            raw_retries, field_name="max_read_retries", min_value=0
        )
        max_scrip_master_bytes = _validate_int_option(
            raw_max_scrip_bytes, field_name="max_scrip_master_bytes", min_value=1
        )
        # Ensure base Feed doesn't trip if caller passed non-float timeout
        working_kwargs["timeout"] = timeout_sec

        if allow_env_credentials:
            self._populate_env_credentials_if_missing(working_kwargs)
        binding = extract_angelone_credentials(working_kwargs)

        working_kwargs.setdefault("exchange_name", "ANGELONE")
        super().__init__(data_queue, **working_kwargs)
        # Immediately close base Feed's unused legacy HttpClient pool to prevent socket leaks
        self._http_client.close()

        try:
            self._session_lock = threading.RLock()
            self._wire_local = threading.local()
            self._max_scrip_master_bytes = max_scrip_master_bytes
            self.asset_type = str(working_kwargs.get("asset_type") or "STK").strip().upper()
            self._params = AngelOneExchangeDataStock(
                paper=raw_paper,
                environment=str(raw_env) if raw_env is not None else None,
                use_ipv6_v2=use_ipv6_v2,
                custom_rest_url=str(custom_rest_url) if custom_rest_url is not None else None,
                custom_market_ws_url=(
                    str(custom_market_ws_url) if custom_market_ws_url is not None else None
                ),
                custom_order_ws_url=(
                    str(custom_order_ws_url) if custom_order_ws_url is not None else None
                ),
                custom_scrip_master_url=(
                    str(custom_scrip_master_url) if custom_scrip_master_url is not None else None
                ),
                allow_untrusted_host=allow_untrusted_host,
            )
            self._environment: AngelOneEnvironment = self._params.environment
            self.paper: bool = self._params.paper
            self._profile: AngelOneEndpointProfile = self._params.profile
            self._credential_binding: CredentialBinding = binding
            self._device_meta: AngelOneClientDeviceMeta = (
                device_meta
                if isinstance(device_meta, AngelOneClientDeviceMeta)
                else self._build_device_meta_from_kwargs(working_kwargs)
            )
            self._token_issued_at_utc: datetime | None = (
                datetime.now(UTC) if has_usable_angelone_session(binding) else None
            )
            self._rate_limiter = (
                rate_limiter if rate_limiter is not None else build_default_angelone_rate_limiter()
            )
            self._sync_transport = sync_transport
            self._async_transport = async_transport
            self._timeout_sec = timeout_sec
            self._max_read_retries = max_read_retries
            self._async_http_engine: AsyncHttpEngine | None = None
            self.http_engine = HttpEngine(
                venue="ANGELONE",
                base_url=self._profile.rest_base_url,
                timeout_sec=timeout_sec,
                max_read_retries=max_read_retries,
                rate_limiter=self._rate_limiter,
                binding=self._credential_binding,
                transport=sync_transport,
            )
            self._is_closed = False
            self._connected = True
        except BaseException:
            with contextlib.suppress(Exception):
                if hasattr(self, "http_engine"):
                    self.http_engine.close()
            raise

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        self.disconnect()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        await self.aclose()

    @staticmethod
    def _populate_env_credentials_if_missing(target: dict[str, Any]) -> None:
        env_mapping = {
            "api_key": "ANGELONE_API_KEY",
            "jwt_token": "ANGELONE_JWT_TOKEN",
            "refresh_token": "ANGELONE_REFRESH_TOKEN",
            "feed_token": "ANGELONE_FEED_TOKEN",
            "client_code": "ANGELONE_CLIENT_CODE",
            "password": "ANGELONE_PASSWORD",
            "totp": "ANGELONE_TOTP",
            "client_public_ip": "ANGELONE_CLIENT_PUBLIC_IP",
            "client_local_ip": "ANGELONE_CLIENT_LOCAL_IP",
            "mac_address": "ANGELONE_MAC_ADDRESS",
        }
        for slot, env_name in env_mapping.items():
            if slot not in target and os.environ.get(env_name, "").strip():
                target[slot] = os.environ[env_name].strip()

    @staticmethod
    def _build_device_meta_from_kwargs(kwargs: Mapping[str, Any]) -> AngelOneClientDeviceMeta:
        return AngelOneClientDeviceMeta(
            user_type=str(kwargs.get("user_type") or "USER"),
            source_id=str(kwargs.get("source_id") or "WEB"),
            client_local_ip=str(kwargs.get("client_local_ip") or "127.0.0.1"),
            client_public_ip=str(kwargs.get("client_public_ip") or "127.0.0.1"),
            mac_address=str(kwargs.get("mac_address") or "00:00:00:00:00:00"),
        )

    @property
    def async_http_engine(self) -> AsyncHttpEngine:
        with self._session_lock:
            if self._async_http_engine is None:
                self._async_http_engine = AsyncHttpEngine(
                    venue="ANGELONE",
                    base_url=self._profile.rest_base_url,
                    timeout_sec=self._timeout_sec,
                    max_read_retries=self._max_read_retries,
                    rate_limiter=self._rate_limiter,
                    binding=self._credential_binding,
                    transport=self._async_transport,
                )
            return self._async_http_engine

    @property
    def credential_binding(self) -> CredentialBinding:
        with self._session_lock:
            return self._credential_binding

    @property
    def environment(self) -> AngelOneEnvironment:
        return self._environment

    @property
    def is_closed(self) -> bool:
        return self._is_closed

    @property
    def client_code(self) -> str:
        with self._session_lock:
            return (
                str(self._credential_binding.public_metadata.get("client_code") or "")
                .strip()
                .upper()
            )

    @property
    def feed_token(self) -> str:
        with self._session_lock:
            return str(self._credential_binding.extra_secrets.get("feed_token") or "").strip()

    @property
    def refresh_token(self) -> str:
        with self._session_lock:
            return str(self._credential_binding.extra_secrets.get("refresh_token") or "").strip()

    def has_credentials(self) -> bool:
        with self._session_lock:
            if self._is_closed:
                return False
            if not has_usable_angelone_session(self._credential_binding):
                return False
            issued_at = self._token_issued_at_utc
        return not (
            issued_at is not None
            and is_token_expired_by_ist_midnight(issued_at, now_utc=datetime.now(UTC))
        )

    def has_refresh_token(self) -> bool:
        with self._session_lock:
            return (not self._is_closed) and has_refreshable_angelone_session(
                self._credential_binding
            )

    def is_connected(self) -> bool:
        return self._connected and not self._is_closed

    def connect(self) -> None:
        if self._is_closed:
            raise ContractError("[ANGELONE] Cannot reconnect a closed AngelOneRequestData instance")
        self._connected = True

    def disconnect(self) -> None:
        self._connected = False
        self._is_closed = True
        self.http_engine.close()
        super().disconnect()

    async def aclose(self) -> None:
        self._connected = False
        self._is_closed = True
        self.http_engine.close()
        with self._session_lock:
            async_engine = self._async_http_engine
        if async_engine is not None:
            await async_engine.aclose()
        super().disconnect()

    def get_environment_info(self) -> dict[str, Any]:
        return {
            "venue": "ANGELONE",
            "environment": self._environment,
            "paper": self.paper,
            "rest_base_url": self._profile.rest_base_url,
            "publisher_login_url": self._profile.publisher_login_url,
            "market_ws_url": self._profile.market_ws_url,
            "order_ws_url": self._profile.order_ws_url,
            "scrip_master_url": self._profile.scrip_master_url,
            "use_ipv6_v2": self._profile.use_ipv6_v2,
            "verified": True,
        }

    def translate_error(self, payload: Any) -> UnifiedError | None:
        if not isinstance(payload, Mapping):
            return None
        return AngelOneErrorTranslator.translate(dict(payload), "ANGELONE")

    @contextlib.contextmanager
    def track_wire_entry(self) -> Iterator[WireEntryTracker]:
        tracker = WireEntryTracker(entered=False)
        prev = getattr(self._wire_local, "tracker", None)
        self._wire_local.tracker = tracker
        try:
            yield tracker
        finally:
            self._wire_local.tracker = prev

    def _mark_wire_entered(self) -> None:
        tracker = getattr(self._wire_local, "tracker", None)
        if isinstance(tracker, WireEntryTracker):
            tracker.entered = True

    def _build_headers(
        self,
        *,
        include_authorization: bool = True,
        allow_expired_token: bool = False,
    ) -> dict[str, str]:
        with self._session_lock:
            binding = self._credential_binding
            issued_at = self._token_issued_at_utc
        if (
            include_authorization
            and not allow_expired_token
            and issued_at is not None
            and is_token_expired_by_ist_midnight(issued_at, now_utc=datetime.now(UTC))
        ):
            raise WriteAdmissionDeniedError(
                "[ANGELONE] SmartAPI JWT session expired at daily 00:00 IST midnight; "
                "call refresh_tokens() or generate_session()"
            )
        return build_smartapi_headers(
            binding,
            device_meta=self._device_meta,
            include_authorization=include_authorization,
        )

    def request(
        self,
        endpoint_key_or_path: str,
        *,
        method: str | None = None,
        path_params: Mapping[str, str] | None = None,
        params: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | None = None,
        extra_data: Mapping[str, Any] | None = None,
        operation_kind: OperationKind = "read",
        include_authorization: bool = True,
        allow_expired_token: bool = False,
        client_order_id: str | None = None,
        normalize_func: Callable[[Any, dict[str, Any]], Any] | None = None,
    ) -> RequestData:
        """Execute a synchronous SmartAPI HTTP JSON call via `HttpEngine`."""
        if self._is_closed:
            raise ContractError("[ANGELONE] AngelOneRequestData is already closed")
        if endpoint_key_or_path in self._params.rest_paths:
            resolved_method = method or self._params.get_rest_method(endpoint_key_or_path)
            resolved_path = self._params.get_rest_path(
                endpoint_key_or_path, **(dict(path_params) if path_params else {})
            )
        else:
            resolved_method = method or "POST"
            resolved_path = (
                endpoint_key_or_path
                if endpoint_key_or_path.startswith("/")
                else f"/{endpoint_key_or_path}"
            )

        headers = self._build_headers(
            include_authorization=include_authorization,
            allow_expired_token=allow_expired_token,
        )
        spec = EndpointSpec(
            method=resolved_method.upper(),
            path=resolved_path,
            operation_kind=operation_kind,
            encoding="json" if resolved_method.upper() != "GET" else "query",
            signed=False,
        )
        self._mark_wire_entered()
        raw_resp = self.http_engine.request(
            spec,
            params=params,
            body=body if resolved_method.upper() != "GET" else None,
            headers=headers,
            client_order_id=client_order_id,
        )
        merged_extra: dict[str, Any] = {
            "exchange_name": self.exchange_name,
            "asset_type": self.asset_type,
            "environment": self._environment,
            "request_type": endpoint_key_or_path,
            **(dict(extra_data) if extra_data else {}),
        }
        return RequestData(raw_resp, merged_extra, normalize_func=normalize_func)

    async def async_request(
        self,
        endpoint_key_or_path: str,
        *,
        method: str | None = None,
        path_params: Mapping[str, str] | None = None,
        params: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | None = None,
        extra_data: Mapping[str, Any] | None = None,
        operation_kind: OperationKind = "read",
        include_authorization: bool = True,
        allow_expired_token: bool = False,
        client_order_id: str | None = None,
        normalize_func: Callable[[Any, dict[str, Any]], Any] | None = None,
    ) -> RequestData:
        """Execute an asynchronous SmartAPI HTTP JSON call via `AsyncHttpEngine`."""
        if self._is_closed:
            raise ContractError("[ANGELONE] AngelOneRequestData is already closed")
        if endpoint_key_or_path in self._params.rest_paths:
            resolved_method = method or self._params.get_rest_method(endpoint_key_or_path)
            resolved_path = self._params.get_rest_path(
                endpoint_key_or_path, **(dict(path_params) if path_params else {})
            )
        else:
            resolved_method = method or "POST"
            resolved_path = (
                endpoint_key_or_path
                if endpoint_key_or_path.startswith("/")
                else f"/{endpoint_key_or_path}"
            )

        headers = self._build_headers(
            include_authorization=include_authorization,
            allow_expired_token=allow_expired_token,
        )
        spec = EndpointSpec(
            method=resolved_method.upper(),
            path=resolved_path,
            operation_kind=operation_kind,
            encoding="json" if resolved_method.upper() != "GET" else "query",
            signed=False,
        )
        self._mark_wire_entered()
        raw_resp = await self.async_http_engine.request(
            spec,
            params=params,
            body=body if resolved_method.upper() != "GET" else None,
            headers=headers,
            client_order_id=client_order_id,
        )
        merged_extra: dict[str, Any] = {
            "exchange_name": self.exchange_name,
            "asset_type": self.asset_type,
            "environment": self._environment,
            "request_type": endpoint_key_or_path,
            **(dict(extra_data) if extra_data else {}),
        }
        return RequestData(raw_resp, merged_extra, normalize_func=normalize_func)

    def fetch_public_scrip_master(self, *, max_bytes: int | None = None) -> list[dict[str, Any]]:
        """Download public `OpenAPIScripMaster.json` catalog with streaming byte-cap guard."""
        if self._is_closed:
            raise ContractError("[ANGELONE] AngelOneRequestData is already closed")
        limit_bytes = (
            self._max_scrip_master_bytes
            if max_bytes is None
            else _validate_int_option(max_bytes, field_name="max_bytes", min_value=1)
        )
        client = self.http_engine._get_client()
        raw_buf = bytearray()
        try:
            with client.stream(
                "GET",
                self._profile.scrip_master_url,
                headers={"Accept": "application/json"},
                follow_redirects=False,
            ) as resp:
                if 300 <= resp.status_code < 400:
                    raise ContractError(
                        "[ANGELONE] Refusing HTTP redirect on OpenAPIScripMaster.json "
                        f"(HTTP {resp.status_code})"
                    )
                if resp.status_code >= 400:
                    raise RequestFailedError(
                        venue="ANGELONE",
                        status_code=resp.status_code,
                        message=(
                            f"GET OpenAPIScripMaster.json failed with HTTP {resp.status_code}"
                        ),
                    )
                content_length = resp.headers.get("Content-Length")
                if content_length and content_length.strip().isdigit():
                    declared_len = int(content_length.strip())
                    if declared_len > limit_bytes:
                        raise ContractError(
                            f"[ANGELONE] OpenAPIScripMaster.json Content-Length {declared_len} "
                            f"exceeds max_bytes {limit_bytes}"
                        )
                for chunk in resp.iter_bytes():
                    raw_buf.extend(chunk)
                    if len(raw_buf) > limit_bytes:
                        raise ContractError(
                            f"[ANGELONE] OpenAPIScripMaster.json payload exceeded max_bytes "
                            f"limit ({limit_bytes} bytes)"
                        )
        except httpx.HTTPError as exc:
            raise RequestFailedError(
                venue="ANGELONE",
                status_code=None,
                message=f"GET OpenAPIScripMaster.json transport error: {exc}",
            ) from exc

        try:
            parsed = json.loads(raw_buf.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ContractError(
                f"[ANGELONE] OpenAPIScripMaster.json returned malformed JSON: {exc}"
            ) from exc

        if not isinstance(parsed, list):
            raise ContractError("[ANGELONE] OpenAPIScripMaster.json did not return a JSON array")
        return [dict(r) for r in parsed if isinstance(r, Mapping)]

    # ------------------------------------------------------------------
    # Official Authentication, Session Generation, Token Refresh & Logout
    # ------------------------------------------------------------------
    def get_publisher_login_url(
        self,
        *,
        redirect_url: str | None = None,
        state: str | None = None,
    ) -> str:
        """Return official SmartAPI Publisher OAuth login URL."""
        with self._session_lock:
            api_key = self._credential_binding.api_key
        if not api_key:
            raise ContractError("[ANGELONE] api_key is required to generate publisher login URL")
        return build_publisher_login_url(
            api_key,
            redirect_url=redirect_url,
            state=state,
            environment=self._environment,
        )

    def bind_publisher_redirect(
        self,
        redirect_url: str,
        *,
        expected_state: str | None = None,
    ) -> dict[str, str]:
        """Extract `auth_token` & `feed_token` from redirect URL and bind into active session."""
        tokens = extract_tokens_from_redirect(redirect_url, expected_state=expected_state)
        self._update_session_tokens(
            jwt_token=tokens.get("jwt_token"),
            refresh_token=tokens.get("refresh_token"),
            feed_token=tokens.get("feed_token"),
        )
        return tokens

    def _update_session_tokens(
        self,
        *,
        jwt_token: str | None = None,
        refresh_token: str | None = None,
        feed_token: str | None = None,
        client_code: str | None = None,
    ) -> None:
        with self._session_lock:
            extra = dict(self._credential_binding.extra_secrets)
            meta = dict(self._credential_binding.public_metadata)
            if jwt_token is not None:
                jwt_clean = clean_no_control_chars(jwt_token, field_name="jwt_token")
                if jwt_clean:
                    extra["jwt_token"] = normalize_bearer_token(jwt_token)
            if refresh_token is not None:
                rt_clean = clean_no_control_chars(refresh_token, field_name="refresh_token")
                if rt_clean:
                    extra["refresh_token"] = rt_clean
            if feed_token is not None:
                ft_clean = clean_no_control_chars(feed_token, field_name="feed_token")
                if ft_clean:
                    extra["feed_token"] = ft_clean
            if client_code is not None:
                cc_clean = clean_no_control_chars(client_code, field_name="client_code").upper()
                if cc_clean:
                    meta["client_code"] = cc_clean
            self._credential_binding = CredentialBinding(
                venue="ANGELONE",
                api_key=self._credential_binding.api_key,
                api_secret=self._credential_binding.api_secret,
                passphrase=self._credential_binding.passphrase,
                extra_secrets=extra,
                public_metadata=meta,
            )
            self.http_engine.binding = self._credential_binding
            if self._async_http_engine is not None:
                self._async_http_engine.binding = self._credential_binding
            if jwt_token is not None and extra.get("jwt_token"):
                self._token_issued_at_utc = datetime.now(UTC)

    def _clear_session_tokens(self) -> None:
        with self._session_lock:
            extra = dict(self._credential_binding.extra_secrets)
            extra.pop("jwt_token", None)
            extra.pop("refresh_token", None)
            extra.pop("feed_token", None)
            self._credential_binding = CredentialBinding(
                venue="ANGELONE",
                api_key=self._credential_binding.api_key,
                api_secret=self._credential_binding.api_secret,
                passphrase=self._credential_binding.passphrase,
                extra_secrets=extra,
                public_metadata=dict(self._credential_binding.public_metadata),
            )
            self.http_engine.binding = self._credential_binding
            if self._async_http_engine is not None:
                self._async_http_engine.binding = self._credential_binding
            self._token_issued_at_utc = None

    def generate_session(
        self,
        *,
        client_code: str | None = None,
        password: str | None = None,
        totp: str | None = None,
        state: str | None = None,
    ) -> RequestData:
        """Call official `POST /rest/auth/angelbroking/user/v1/loginByPassword`."""
        with self._session_lock:
            binding = self._credential_binding
        cc = client_code if client_code is not None else self.client_code
        pwd = (
            password
            if password is not None
            else (
                str(binding.extra_secrets.get("password") or "")
                or (binding.passphrase or "")
                or (binding.api_secret or "")
            )
        )
        totp_val = totp if totp is not None else str(binding.extra_secrets.get("totp") or "")
        body = build_login_payload(
            client_code=cc,
            password=pwd,
            totp=totp_val,
            state=state,
        )
        resp = self.request(
            "login_by_password",
            body=body,
            operation_kind="write",
            include_authorization=False,
        )
        raw = resp.get_input_data()
        if isinstance(raw, Mapping) and is_angelone_payload_success(raw):
            data = raw.get("data")
            if isinstance(data, Mapping):
                self._update_session_tokens(
                    jwt_token=str(data.get("jwtToken") or ""),
                    refresh_token=str(data.get("refreshToken") or ""),
                    feed_token=str(data.get("feedToken") or ""),
                    client_code=cc,
                )
        return resp

    def refresh_tokens(
        self,
        *,
        refresh_token: str | None = None,
    ) -> RequestData:
        """Call official `POST /rest/auth/angelbroking/jwt/v1/generateTokens`.

        Rotates and updates `jwt_token`, `refresh_token`, and `feed_token` atomically.
        """
        has_valid_jwt = self.has_credentials()
        rt = refresh_token if refresh_token is not None else self.refresh_token
        body = build_refresh_token_payload(rt)
        resp = self.request(
            "generate_tokens",
            body=body,
            operation_kind="write",
            include_authorization=has_valid_jwt,
        )
        raw = resp.get_input_data()
        if isinstance(raw, Mapping) and is_angelone_payload_success(raw):
            data = raw.get("data")
            if isinstance(data, Mapping):
                self._update_session_tokens(
                    jwt_token=str(data.get("jwtToken") or ""),
                    refresh_token=str(data.get("refreshToken") or rt),
                    feed_token=str(data.get("feedToken") or ""),
                )
        return resp

    def get_profile(self, *, refresh_token: str | None = None) -> RequestData:
        """Call official `GET /rest/secure/angelbroking/user/v1/getProfile`."""
        rt = refresh_token if refresh_token is not None else self.refresh_token
        params = {"refreshToken": rt} if rt else None
        return self.request("get_profile", params=params, operation_kind="read")

    def logout_session(self, *, client_code: str | None = None) -> RequestData:
        """Call official `POST /rest/secure/angelbroking/user/v1/logout` and clear active JWT."""
        raw_cc = client_code if client_code is not None else self.client_code
        cc = clean_no_control_chars(raw_cc, field_name="clientcode").upper()
        if not cc:
            raise ContractError("[ANGELONE] clientcode is required for logout")
        try:
            resp = self.request(
                "logout",
                body={"clientcode": cc},
                operation_kind="write",
                include_authorization=True,
                allow_expired_token=True,
            )
        finally:
            self._clear_session_tokens()
        return resp

    def cancel_all(self, symbol: Any = None, extra_data: Any = None, **kwargs: Any) -> Any:
        del symbol, extra_data, kwargs
        raise CapabilityNotSupportedError(
            "[ANGELONE___STK] Official Angel One SmartAPI provides no bulk cancel_all endpoint; "
            "cancel open orders individually via cancel_order()"
        )
