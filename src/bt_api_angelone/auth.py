"""Official Angel One SmartAPI authentication, session refresh, WebSocket headers & IST expiry.

Grounded verbatim in official Angel One SmartAPI Documentation (`https://smartapi.angelbroking.com/docs`):
- Publisher Web Login:
  `https://smartapi.angelone.in/publisher-login?api_key={api_key}&redirect_url={url}&state={state}`
  Redirects with `auth_token` (JWT) and `feed_token` query parameters.
- Direct Login (`POST /rest/auth/angelbroking/user/v1/loginByPassword`):
  Body: `{"clientcode": "...", "password": "<pin_or_mpin>", "totp": "<6_digit>", "state": "..."}`.
  Returns `data: {"jwtToken": "...", "refreshToken": "...", "feedToken": "...", "state": "..."}`.
  `Authorization` header is excluded on `loginByPassword`.
- Token Refresh (`POST /rest/auth/angelbroking/jwt/v1/generateTokens`):
  Body: `{"refreshToken": "..."}`.
  Returns new `jwtToken`, `refreshToken`, and `feedToken`.
- Mandatory SmartAPI HTTP Headers:
  `Content-Type: application/json`, `Accept: application/json`, `X-UserType: USER`,
  `X-SourceID: WEB`, `X-ClientLocalIP`, `X-ClientPublicIP` (registered static IPv4 for SEBI order
  validation), `X-MACAddress`, `X-PrivateKey` (`api_key`), and `Authorization: Bearer <jwtToken>`.
- WebSocket 2.0 & Order Status WS Headers:
  `Authorization`, `x-api-key`, `x-client-code`, `x-feed-token`.
- Daily Midnight Session Expiry:
  Official docs & SEBI notice (`topic/5254`) specify:
  `"The session established via SmartAPI remains active till 12 midnight, unless the user chooses
  to log out."` / `"Authentication token will be expired at 00:00 hours everyday."` (IST).
"""

from __future__ import annotations

import hmac
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, time, timedelta
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse
from zoneinfo import ZoneInfo

from bt_api_base.adapter.security import (
    CredentialBinding,
    CredentialSlotSpec,
    extract_credentials_from_kwargs,
)
from bt_api_base.contracts.errors import ContractError

from bt_api_angelone.environment import (
    AngelOneEnvironment,
    parse_angelone_environment,
    resolve_endpoint_profile,
)

_IST = ZoneInfo("Asia/Kolkata")
_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")
_VALID_USER_TYPES: frozenset[str] = frozenset({"USER"})
_VALID_SOURCE_IDS: frozenset[str] = frozenset({"WEB", "MOBILE", "DESKTOP"})

ANGELONE_CREDENTIAL_SLOTS: tuple[CredentialSlotSpec, ...] = (
    CredentialSlotSpec(
        "api_key", ("private_key", "x_private_key", "public_key", "apikey"), secret=True
    ),
    CredentialSlotSpec(
        "jwt_token",
        ("access_token", "auth_token", "jwttoken", "authorization_token"),
        secret=True,
    ),
    CredentialSlotSpec("refresh_token", ("refreshtoken",), secret=True),
    CredentialSlotSpec("feed_token", ("feedtoken",), secret=True),
    CredentialSlotSpec("password", ("pin", "mpin", "passphrase", "api_secret"), secret=True),
    CredentialSlotSpec("totp", ("totp_code",), secret=True),
    CredentialSlotSpec(
        "client_code", ("clientcode", "user_id", "userid", "username"), secret=False
    ),
)

__all__ = [
    "ANGELONE_CREDENTIAL_SLOTS",
    "AngelOneClientDeviceMeta",
    "build_login_payload",
    "build_publisher_login_url",
    "build_refresh_token_payload",
    "build_smartapi_headers",
    "build_websocket_headers",
    "extract_angelone_credentials",
    "extract_tokens_from_redirect",
    "has_refreshable_angelone_session",
    "has_usable_angelone_session",
    "has_usable_angelone_ws_session",
    "is_token_expired_by_ist_midnight",
    "next_ist_midnight_expiry",
    "normalize_bearer_token",
    "resolve_base_url",
    "validate_no_control_chars",
]


def validate_no_control_chars(value: str, *, field_name: str) -> str:
    """Reject CR/LF/NUL/control characters to prevent HTTP header or URL injection."""
    if _CONTROL_CHAR_RE.search(value):
        raise ContractError(f"[ANGELONE] {field_name} contains illegal control characters")
    return value


def normalize_bearer_token(raw_token: str) -> str:
    """Strip any redundant `'Bearer '` prefix so headers never emit `'Bearer Bearer ...'`."""
    cleaned = validate_no_control_chars(str(raw_token or "").strip(), field_name="jwt_token")
    while cleaned.lower().startswith("bearer "):
        cleaned = cleaned[7:].strip()
    if not cleaned:
        raise ContractError("[ANGELONE] jwt_token must not be empty")
    return cleaned


@dataclass(frozen=True, slots=True)
class AngelOneClientDeviceMeta:
    """Mandatory SmartAPI header metadata (`X-UserType`, `X-SourceID`, IPs, MAC).

    Note: Never performs blocking outbound calls to `api.ipify.org` at import or init time
    (preventing the hang documented in `smartapi-python` PR #65); callers pass their registered
    SEBI static IPv4 explicitly via `client_public_ip` or `ANGELONE_CLIENT_PUBLIC_IP`.
    """

    user_type: str = "USER"
    source_id: str = "WEB"
    client_local_ip: str = "127.0.0.1"
    client_public_ip: str = "127.0.0.1"
    mac_address: str = "00:00:00:00:00:00"

    def __post_init__(self) -> None:
        norm_ut = self.user_type.strip().upper()
        if norm_ut not in _VALID_USER_TYPES:
            raise ContractError(
                f"[ANGELONE] X-UserType must be 'USER' (AB1005), got {self.user_type!r}"
            )
        norm_src = self.source_id.strip().upper()
        if norm_src not in _VALID_SOURCE_IDS:
            allowed_srcs = sorted(_VALID_SOURCE_IDS)
            raise ContractError(
                f"[ANGELONE] X-SourceID must be one of {allowed_srcs}, got {self.source_id!r}"
            )
        object.__setattr__(self, "user_type", norm_ut)
        object.__setattr__(self, "source_id", norm_src)
        for attr in ("client_local_ip", "client_public_ip", "mac_address"):
            val = str(getattr(self, attr) or "").strip()
            if not val:
                raise ContractError(f"[ANGELONE] Header metadata {attr!r} must be non-empty")
            validate_no_control_chars(val, field_name=attr)
            object.__setattr__(self, attr, val)


def resolve_base_url(
    paper: bool = True,
    *,
    environment: str | None = None,
    use_ipv6_v2: bool = False,
) -> str:
    """Resolve validated SmartAPI REST base URL (`live` vs isolated `paper` mock host)."""
    env = parse_angelone_environment(environment, paper=paper if environment is None else None)
    return resolve_endpoint_profile(env, use_ipv6_v2=use_ipv6_v2).rest_base_url


def extract_angelone_credentials(kwargs: dict[str, Any]) -> CredentialBinding:
    """Extract and scrub all Angel One SmartAPI credential slots from mutable `kwargs`."""
    return extract_credentials_from_kwargs("ANGELONE", kwargs, ANGELONE_CREDENTIAL_SLOTS)


def _get_jwt_token(binding: CredentialBinding | None) -> str:
    if binding is None:
        return ""
    return str(binding.extra_secrets.get("jwt_token") or "").strip()


def _get_refresh_token(binding: CredentialBinding | None) -> str:
    if binding is None:
        return ""
    return str(binding.extra_secrets.get("refresh_token") or "").strip()


def _get_feed_token(binding: CredentialBinding | None) -> str:
    if binding is None:
        return ""
    return str(binding.extra_secrets.get("feed_token") or "").strip()


def has_usable_angelone_session(binding: CredentialBinding | None) -> bool:
    """Return True if `binding` holds both `api_key` (`X-PrivateKey`) and `jwt_token`."""
    if binding is None or not binding.api_key or not binding.api_key.strip():
        return False
    raw_jwt = _get_jwt_token(binding)
    if not raw_jwt:
        return False
    try:
        normalize_bearer_token(raw_jwt)
    except ContractError:
        return False
    return True


def has_refreshable_angelone_session(binding: CredentialBinding | None) -> bool:
    """Return True if `binding` holds `api_key` and `refresh_token` for `generateTokens`."""
    if binding is None or not binding.api_key or not binding.api_key.strip():
        return False
    return bool(_get_refresh_token(binding))


def has_usable_angelone_ws_session(binding: CredentialBinding | None) -> bool:
    """Return True if `binding` holds all 4 tokens required by WebSocket Streaming 2.0."""
    if not has_usable_angelone_session(binding) or binding is None:
        return False
    client_code = str(binding.public_metadata.get("client_code") or "").strip()
    return bool(client_code and _get_feed_token(binding))


def build_publisher_login_url(
    api_key: str,
    *,
    redirect_url: str | None = None,
    state: str | None = None,
    environment: AngelOneEnvironment = "live",
) -> str:
    """Build official SmartAPI Publisher OAuth login URL."""
    clean_key = validate_no_control_chars(str(api_key or "").strip(), field_name="api_key")
    if not clean_key:
        raise ContractError("[ANGELONE] api_key is required to build publisher login URL")
    profile = resolve_endpoint_profile(environment)
    params: dict[str, str] = {"api_key": clean_key}
    if redirect_url is not None and str(redirect_url).strip():
        params["redirect_url"] = validate_no_control_chars(
            str(redirect_url).strip(), field_name="redirect_url"
        )
    if state is not None and str(state).strip():
        params["state"] = validate_no_control_chars(str(state).strip(), field_name="state")
    return f"{profile.publisher_login_url}?{urlencode(params)}"


def extract_tokens_from_redirect(
    redirect_url: str,
    *,
    expected_state: str | None = None,
) -> dict[str, str]:
    """Extract `auth_token`, optional `feed_token`/`refresh_token`, and verify OAuth `state`."""
    raw = str(redirect_url or "").strip()
    if not raw:
        raise ContractError("[ANGELONE] redirect_url must not be empty")
    parsed = urlparse(raw)
    qs = parse_qs(parsed.query)
    if not qs and parsed.fragment:
        qs = parse_qs(parsed.fragment)
    auth_candidates = qs.get("auth_token") or qs.get("jwtToken") or []
    auth_tok = normalize_bearer_token(auth_candidates[0]) if auth_candidates else ""
    if not auth_tok:
        raise ContractError("[ANGELONE] No 'auth_token' parameter found in redirect URL")

    out: dict[str, str] = {"jwt_token": auth_tok}
    feed_candidates = qs.get("feed_token") or qs.get("feedToken") or []
    if feed_candidates and str(feed_candidates[0]).strip():
        out["feed_token"] = validate_no_control_chars(
            str(feed_candidates[0]).strip(), field_name="feed_token"
        )
    refresh_candidates = qs.get("refresh_token") or qs.get("refreshToken") or []
    if refresh_candidates and str(refresh_candidates[0]).strip():
        out["refresh_token"] = validate_no_control_chars(
            str(refresh_candidates[0]).strip(), field_name="refresh_token"
        )
    state_candidates = qs.get("state") or []
    returned_state = (
        validate_no_control_chars(str(state_candidates[0]).strip(), field_name="state")
        if (state_candidates and str(state_candidates[0]).strip())
        else ""
    )
    if expected_state is not None:
        clean_expected = validate_no_control_chars(
            str(expected_state).strip(), field_name="expected_state"
        )
        if (
            not clean_expected
            or not returned_state
            or not hmac.compare_digest(
                returned_state.encode("utf-8"),
                clean_expected.encode("utf-8"),
            )
        ):
            raise ContractError("[ANGELONE] OAuth redirect state mismatch or missing")
    if returned_state:
        out["state"] = returned_state
    return out


def build_login_payload(
    *,
    client_code: str,
    password: str,
    totp: str,
    state: str | None = None,
) -> dict[str, str]:
    """Construct official `POST /rest/auth/angelbroking/user/v1/loginByPassword` JSON body."""
    cc = validate_no_control_chars(str(client_code or "").strip().upper(), field_name="clientcode")
    pwd = validate_no_control_chars(str(password or "").strip(), field_name="password")
    totp_clean = validate_no_control_chars(str(totp or "").strip(), field_name="totp")
    if not cc:
        raise ContractError("[ANGELONE] clientcode must not be empty")
    if not pwd:
        raise ContractError("[ANGELONE] password (PIN/MPIN) must not be empty")
    if not (len(totp_clean) == 6 and totp_clean.isdigit()):
        raise ContractError("[ANGELONE] totp must be a 6-digit numeric authenticator code")
    payload: dict[str, str] = {
        "clientcode": cc,
        "password": pwd,
        "totp": totp_clean,
    }
    if state is not None and str(state).strip():
        payload["state"] = validate_no_control_chars(str(state).strip(), field_name="state")
    return payload


def build_refresh_token_payload(refresh_token: str) -> dict[str, str]:
    """Construct official `POST /rest/auth/angelbroking/jwt/v1/generateTokens` JSON body."""
    rt = validate_no_control_chars(str(refresh_token or "").strip(), field_name="refreshToken")
    if not rt:
        raise ContractError("[ANGELONE] refreshToken must not be empty")
    return {"refreshToken": rt}


def build_smartapi_headers(
    binding: CredentialBinding | None,
    *,
    device_meta: AngelOneClientDeviceMeta | None = None,
    include_authorization: bool = True,
    extra_headers: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build mandatory Angel One SmartAPI REST HTTP headers."""
    if binding is None or not binding.api_key or not binding.api_key.strip():
        raise ContractError(
            "[ANGELONE] Missing mandatory api_key (X-PrivateKey) in CredentialBinding"
        )

    meta = device_meta if device_meta is not None else AngelOneClientDeviceMeta()
    api_key = validate_no_control_chars(binding.api_key.strip(), field_name="X-PrivateKey")

    headers: dict[str, str] = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "X-UserType": meta.user_type,
        "X-SourceID": meta.source_id,
        "X-ClientLocalIP": meta.client_local_ip,
        "X-ClientPublicIP": meta.client_public_ip,
        "X-MACAddress": meta.mac_address,
        "X-PrivateKey": api_key,
    }

    if include_authorization:
        raw_jwt = _get_jwt_token(binding)
        if not raw_jwt:
            raise ContractError(
                "[ANGELONE] Authenticated request requires jwt_token (AG8003 Token missing)"
            )
        clean_jwt = normalize_bearer_token(raw_jwt)
        headers["Authorization"] = f"Bearer {clean_jwt}"

    if extra_headers:
        for k, v in extra_headers.items():
            clean_k = validate_no_control_chars(str(k).strip(), field_name="header_name")
            clean_v = validate_no_control_chars(str(v).strip(), field_name=clean_k)
            headers[clean_k] = clean_v

    return headers


def build_websocket_headers(
    binding: CredentialBinding | None,
    *,
    bearer_prefix: bool = True,
) -> dict[str, str]:
    """Build official WebSocket 2.0 / Order Status WS handshake headers.

    Official WS 2.0 & Order Status WS require:
    `Authorization`, `x-api-key`, `x-client-code`, `x-feed-token`.
    """
    if binding is None or not binding.api_key or not binding.api_key.strip():
        raise ContractError("[ANGELONE] WebSocket connection requires api_key (x-api-key)")
    api_key = validate_no_control_chars(binding.api_key.strip(), field_name="x-api-key")
    raw_jwt = _get_jwt_token(binding)
    if not raw_jwt:
        raise ContractError("[ANGELONE] WebSocket connection requires jwt_token (Authorization)")
    clean_jwt = normalize_bearer_token(raw_jwt)
    client_code = validate_no_control_chars(
        str(binding.public_metadata.get("client_code") or "").strip().upper(),
        field_name="x-client-code",
    )
    if not client_code:
        raise ContractError("[ANGELONE] WebSocket connection requires client_code (x-client-code)")
    feed_token = validate_no_control_chars(
        _get_feed_token(binding),
        field_name="x-feed-token",
    )
    if not feed_token:
        raise ContractError("[ANGELONE] WebSocket connection requires feed_token (x-feed-token)")

    return {
        "Authorization": f"Bearer {clean_jwt}" if bearer_prefix else clean_jwt,
        "x-api-key": api_key,
        "x-client-code": client_code,
        "x-feed-token": feed_token,
    }


def next_ist_midnight_expiry(issued_at_utc: datetime) -> datetime:
    """Compute official SmartAPI session hard expiry (`00:00:00 IST` midnight boundary)."""
    if issued_at_utc.tzinfo is None:
        raise ContractError("[ANGELONE] issued_at_utc must be timezone-aware")
    issued_ist = issued_at_utc.astimezone(_IST)
    next_day = issued_ist.date() + timedelta(days=1)
    midnight_ist = datetime.combine(next_day, time(0, 0, 0), tzinfo=_IST)
    return midnight_ist.astimezone(issued_at_utc.tzinfo)


def is_token_expired_by_ist_midnight(
    issued_at_utc: datetime,
    *,
    now_utc: datetime,
) -> bool:
    """Return True if `now_utc` has reached or passed the daily `00:00 IST` midnight reset."""
    if now_utc.tzinfo is None:
        raise ContractError("[ANGELONE] now_utc must be timezone-aware")
    return now_utc >= next_ist_midnight_expiry(issued_at_utc)
