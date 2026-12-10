"""Strict environment separation & host allowlist for Angel One SmartAPI (`ANGELONE___STK`).

Grounded in official Angel One SmartAPI Documentation (`https://smartapi.angelbroking.com/docs`)
and official `smartapi-python` SDK (`https://github.com/angel-one/smartapi-python`):

1. `live`:
   - REST IPv4 root: `https://apiconnect.angelone.in`
   - REST IPv4/IPv6 root (`use_ipv6_v2=True`): `https://apiconnect-v2.angelone.in`
   - Publisher OAuth login: `https://smartapi.angelone.in/publisher-login`
   - Market Feed WebSocket 2.0: `wss://smartapisocket.angelone.in/smart-stream`
   - Order Status WebSocket: `wss://tns.angelone.in/smart-order-update`
   - Public ScripMaster JSON: `https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json`
2. `paper`:
   - Angel One SmartAPI does NOT provide an official public paper/sandbox/UAT server
     (`openapisuat.angelbroking.com` is commented out in official `smartConnect.py` and
     unreachable publicly). Legacy `bt_api_angelone` erroneously set
     `PAPER_BASE_URL == LIVE_BASE_URL == "https://apiconnect.angelone.in/rest/secure/angelbroking"`.
   - `paper` is strictly isolated from live Angel One hosts (`apiconnect.angelone.in`,
     `apiconnect-v2.angelone.in`, `apiconnect.angelbroking.com`, `smartapisocket.angelone.in`,
     `tns.angelone.in`). Network mock URLs in `paper` mode are permitted ONLY against local mock
     hosts (`localhost`, `127.0.0.1`, `::1`, `mock.angelone.local`, `test.angelone.local`).
3. `sandbox` / `testnet` / `uat`:
   - Unavailable on Angel One SmartAPI; rejected fail-closed with `ContractError` so callers never
     mistake live endpoints or local simulation for a broker-hosted sandbox.
"""

from __future__ import annotations

import ipaddress
from dataclasses import dataclass
from typing import Literal
from urllib.parse import urlparse

from bt_api_base.contracts.errors import ContractError

AngelOneEnvironment = Literal["live", "paper"]

LIVE_REST_BASE_URL = "https://apiconnect.angelone.in"
LIVE_IPV6_REST_BASE_URL = "https://apiconnect-v2.angelone.in"
LEGACY_LIVE_REST_HOST = "apiconnect.angelbroking.com"

LIVE_PUBLISHER_LOGIN_URL = "https://smartapi.angelone.in/publisher-login"
LIVE_MARKET_WS_URL = "wss://smartapisocket.angelone.in/smart-stream"
LIVE_ORDER_WS_URL = "wss://tns.angelone.in/smart-order-update"
LIVE_SCRIP_MASTER_URL = (
    "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json"
)

PAPER_MOCK_REST_BASE_URL = "https://mock.angelone.local"
PAPER_MOCK_LOGIN_URL = "https://mock.angelone.local/publisher-login"
PAPER_MOCK_MARKET_WS_URL = "wss://mock.angelone.local/smart-stream"
PAPER_MOCK_ORDER_WS_URL = "wss://mock.angelone.local/smart-order-update"
PAPER_MOCK_SCRIP_MASTER_URL = (
    "https://mock.angelone.local/OpenAPI_File/files/OpenAPIScripMaster.json"
)

_LIVE_HOSTS: frozenset[str] = frozenset(
    {
        "apiconnect.angelone.in",
        "apiconnect-v2.angelone.in",
        "apiconnect.angelbroking.com",
        "smartapi.angelone.in",
        "smartapi.angelbroking.com",
        "smartapisocket.angelone.in",
        "tns.angelone.in",
        "margincalculator.angelone.in",
        "margincalculator.angelbroking.com",
    }
)

_LOCAL_MOCK_HOSTS: frozenset[str] = frozenset(
    {
        "localhost",
        "127.0.0.1",
        "::1",
        "mock.angelone.local",
        "test.angelone.local",
    }
)

_UNAVAILABLE_SANDBOX_TOKENS: frozenset[str] = frozenset(
    {
        "sandbox",
        "testnet",
        "uat",
        "staging",
    }
)

__all__ = [
    "AngelOneEndpointProfile",
    "AngelOneEnvironment",
    "LEGACY_LIVE_REST_HOST",
    "LIVE_IPV6_REST_BASE_URL",
    "LIVE_MARKET_WS_URL",
    "LIVE_ORDER_WS_URL",
    "LIVE_PUBLISHER_LOGIN_URL",
    "LIVE_REST_BASE_URL",
    "LIVE_SCRIP_MASTER_URL",
    "PAPER_MOCK_LOGIN_URL",
    "PAPER_MOCK_MARKET_WS_URL",
    "PAPER_MOCK_ORDER_WS_URL",
    "PAPER_MOCK_REST_BASE_URL",
    "PAPER_MOCK_SCRIP_MASTER_URL",
    "parse_angelone_environment",
    "resolve_endpoint_profile",
    "validate_environment_url",
    "validate_wss_endpoint_url",
]


@dataclass(frozen=True, slots=True)
class AngelOneEndpointProfile:
    """Resolved endpoint URLs for a concrete Angel One environment."""

    environment: AngelOneEnvironment
    rest_base_url: str
    publisher_login_url: str
    market_ws_url: str
    order_ws_url: str
    scrip_master_url: str
    use_ipv6_v2: bool = False

    @property
    def is_live(self) -> bool:
        return self.environment == "live"

    @property
    def is_paper(self) -> bool:
        return self.environment == "paper"


def _is_forbidden_non_public_ip(host: str) -> bool:
    """Return True if `host` is a private, link-local, loopback, multicast, or reserved IP."""
    try:
        addr = ipaddress.ip_address(host)
    except ValueError:
        return False
    effective = (
        addr.ipv4_mapped if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped else addr
    )
    return bool(
        effective.is_private
        or effective.is_loopback
        or effective.is_link_local
        or effective.is_multicast
        or effective.is_reserved
        or effective.is_unspecified
    )


def parse_angelone_environment(
    raw_environment: str | None = None,
    *,
    paper: bool | None = None,
) -> AngelOneEnvironment:
    """Normalize environment string / `paper` flag fail-closed.

    Angel One SmartAPI provides NO public broker-hosted sandbox/UAT environment;
    requesting `'sandbox'`, `'testnet'`, or `'uat'` raises `ContractError`.
    """
    if raw_environment is not None and str(raw_environment).strip():
        token = str(raw_environment).strip().lower()
        if token in _UNAVAILABLE_SANDBOX_TOKENS:
            raise ContractError(
                f"[ANGELONE] Broker-hosted {raw_environment!r} environment is unavailable on "
                "Angel One SmartAPI (no public UAT/sandbox server exists); use 'live' for real "
                "SmartAPI hosts or 'paper' for isolated local paper execution"
            )
        if token in {"live", "prod", "production"}:
            resolved: AngelOneEnvironment = "live"
        elif token in {"paper", "demo", "local_paper", "sim"}:
            resolved = "paper"
        else:
            raise ContractError(
                f"[ANGELONE] Unsupported environment {raw_environment!r}; "
                "expected 'live'/'production' or 'paper'/'local_paper'"
            )
        if paper is True and resolved == "live":
            raise ContractError(
                "[ANGELONE] Conflicting environment config: paper=True with environment='live'"
            )
        if paper is False and resolved == "paper":
            raise ContractError(
                "[ANGELONE] Conflicting environment config: paper=False with environment='paper'"
            )
        return resolved

    if paper is False:
        return "live"
    return "paper"


def validate_environment_url(
    environment: AngelOneEnvironment,
    url: str,
    *,
    label: str = "rest_base_url",
    allow_untrusted_host: bool = False,
) -> str:
    """Ensure a configured URL matches `environment`, blocking SSRF and credential exfiltration."""
    cleaned = str(url or "").strip().rstrip("/")
    if not cleaned:
        raise ContractError(f"[ANGELONE] {label} must not be empty")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in cleaned):
        raise ContractError(f"[ANGELONE] {label} contains illegal control characters")

    parsed = urlparse(cleaned)
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower()
    if scheme not in {"https", "wss", "http", "ws"} or not host:
        raise ContractError(f"[ANGELONE] Invalid {label} URL: {url!r}")
    if parsed.username is not None or parsed.password is not None:
        raise ContractError(f"[ANGELONE] Embedded userinfo is forbidden in {label}")
    if parsed.query or parsed.fragment:
        raise ContractError(f"[ANGELONE] Query string or fragment is forbidden in {label}")
    if scheme in {"http", "ws"} and host not in _LOCAL_MOCK_HOSTS:
        raise ContractError(
            f"[ANGELONE] Non-TLS {label} {url!r} is forbidden outside local test hosts"
        )
    if environment == "paper":
        if host in _LIVE_HOSTS:
            raise ContractError(
                f"[ANGELONE] Environment 'paper' is forbidden from targeting live host {host!r}"
            )
        if host not in _LOCAL_MOCK_HOSTS:
            raise ContractError(
                f"[ANGELONE] Environment 'paper' only allows local mock hosts "
                f"{sorted(_LOCAL_MOCK_HOSTS)}, got {host!r}"
            )
        return cleaned

    # environment == "live": block private/link-local/reserved IPs & untrusted domains by default
    if host not in _LOCAL_MOCK_HOSTS and _is_forbidden_non_public_ip(host):
        raise ContractError(
            f"[ANGELONE] Private, link-local, or reserved IP host {host!r} is forbidden in {label}"
        )
    if not allow_untrusted_host and host not in _LIVE_HOSTS and host not in _LOCAL_MOCK_HOSTS:
        raise ContractError(
            f"[ANGELONE] Untrusted host {host!r} is forbidden in {label} "
            "(pass allow_untrusted_host=True only for trusted proxy testing)"
        )
    return cleaned


def validate_wss_endpoint_url(
    url: str,
    *,
    label: str = "wss_url",
    allow_untrusted_host: bool = False,
) -> str:
    """Validate a WebSocket URL (`wss://` trusted hosts, `ws://` local mock hosts only)."""
    cleaned = str(url or "").strip()
    if not cleaned:
        raise ContractError(f"[ANGELONE] {label} must not be empty")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in cleaned):
        raise ContractError(f"[ANGELONE] {label} contains illegal control characters")
    parsed = urlparse(cleaned)
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower()
    if scheme not in {"wss", "ws"} or not host:
        raise ContractError(f"[ANGELONE] Invalid WebSocket URL {url!r}")
    if parsed.username is not None or parsed.password is not None:
        raise ContractError(f"[ANGELONE] Embedded userinfo is forbidden in {label}")
    if parsed.query or parsed.fragment:
        raise ContractError(f"[ANGELONE] Query string or fragment is forbidden in {label}")
    if scheme == "ws" and host not in _LOCAL_MOCK_HOSTS:
        raise ContractError(
            f"[ANGELONE] Non-TLS ws:// URL is forbidden outside local test hosts: {url!r}"
        )
    if host not in _LOCAL_MOCK_HOSTS and _is_forbidden_non_public_ip(host):
        raise ContractError(
            f"[ANGELONE] Private, link-local, or reserved IP host {host!r} is forbidden in {label}"
        )
    if not allow_untrusted_host and host not in _LIVE_HOSTS and host not in _LOCAL_MOCK_HOSTS:
        raise ContractError(f"[ANGELONE] Untrusted WebSocket host {host!r} is forbidden in {label}")
    return cleaned


def resolve_endpoint_profile(
    environment: AngelOneEnvironment = "paper",
    *,
    use_ipv6_v2: bool = False,
    custom_rest_url: str | None = None,
    custom_market_ws_url: str | None = None,
    custom_order_ws_url: str | None = None,
    custom_scrip_master_url: str | None = None,
    allow_untrusted_host: bool = False,
) -> AngelOneEndpointProfile:
    """Resolve and validate the complete SmartAPI URL set for `environment`."""
    if environment == "live":
        rest_url = LIVE_IPV6_REST_BASE_URL if use_ipv6_v2 else LIVE_REST_BASE_URL
        login_url = LIVE_PUBLISHER_LOGIN_URL
        market_ws = LIVE_MARKET_WS_URL
        order_ws = LIVE_ORDER_WS_URL
        scrip_url = LIVE_SCRIP_MASTER_URL
    else:
        rest_url = PAPER_MOCK_REST_BASE_URL
        login_url = PAPER_MOCK_LOGIN_URL
        market_ws = PAPER_MOCK_MARKET_WS_URL
        order_ws = PAPER_MOCK_ORDER_WS_URL
        scrip_url = PAPER_MOCK_SCRIP_MASTER_URL

    if custom_rest_url is not None and custom_rest_url.strip():
        rest_url = validate_environment_url(
            environment,
            custom_rest_url,
            label="custom_rest_url",
            allow_untrusted_host=allow_untrusted_host,
        )
    else:
        rest_url = validate_environment_url(
            environment,
            rest_url,
            label="rest_base_url",
            allow_untrusted_host=allow_untrusted_host,
        )

    if custom_market_ws_url is not None and custom_market_ws_url.strip():
        market_ws = validate_environment_url(
            environment,
            custom_market_ws_url,
            label="custom_market_ws_url",
            allow_untrusted_host=allow_untrusted_host,
        )
    else:
        market_ws = validate_environment_url(
            environment,
            market_ws,
            label="market_ws_url",
            allow_untrusted_host=allow_untrusted_host,
        )

    if custom_order_ws_url is not None and custom_order_ws_url.strip():
        order_ws = validate_environment_url(
            environment,
            custom_order_ws_url,
            label="custom_order_ws_url",
            allow_untrusted_host=allow_untrusted_host,
        )
    else:
        order_ws = validate_environment_url(
            environment,
            order_ws,
            label="order_ws_url",
            allow_untrusted_host=allow_untrusted_host,
        )

    if custom_scrip_master_url is not None and custom_scrip_master_url.strip():
        scrip_url = validate_environment_url(
            environment,
            custom_scrip_master_url,
            label="custom_scrip_master_url",
            allow_untrusted_host=allow_untrusted_host,
        )

    return AngelOneEndpointProfile(
        environment=environment,
        rest_base_url=rest_url,
        publisher_login_url=login_url,
        market_ws_url=market_ws,
        order_ws_url=order_ws,
        scrip_master_url=scrip_url,
        use_ipv6_v2=bool(use_ipv6_v2 and environment == "live"),
    )
