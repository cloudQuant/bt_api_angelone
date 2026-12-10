"""Official Angel One SmartAPI error taxonomy and `AngelOneErrorTranslator`.

Grounded 1-to-1 in the official SmartAPI "Error Codes and Description", "GTT Error Codes",
"Rate Limit", and "WebSocket Streaming 2.0" tables (`https://smartapi.angelbroking.com/docs`):

Wire envelope variations handled:
1. Standard REST envelope:
   - Success: `{"status": true, "message": "SUCCESS", "errorcode": "", "data": ...}`
   - Failure: `{"status": false, "message": "...", "errorcode": "AB1007", "data": null}`
     (Note: official docs also show string `"status": "false"` and `"data": "null"`!)
2. Live Market Data `/market/v1/quote/` partial/error envelope:
   - Uses `"status"` or `"success"` boolean and `"errorcode"` or `"errorCode"` string, plus
     `data.unfetched: [{"exchange": "...", "symbolToken": "...", "errorCode": "AB4018"}]`.
3. HTTP 403 Rate Limit rejection:
   - Official docs: `"403 Access denied because of exceeding rate limit."`

Write-safety classification (`classify_angelone_error`):
- `AB1004` (`Something Went Wrong, Please Try After Sometime`), `AB1007` (`AMX Error` when returned
  without definite validation message), `AB2000` (`Error not specified`), `AB2001` (`Internal Error,
  Please try after sometime`), `AB9000` (`Internal Server Error`), and `AG2001` (`Something went
  wrong. Please try again`) indicate ambiguous OMS/AMX host execution state
  (`execution_unknown=True`, `definite_reject=False`) and MUST NEVER be retried on writes!
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, ClassVar

from bt_api_base.adapter.errors import DeclarativeErrorTranslator
from bt_api_base.adapter.security import CredentialBinding, redact_sensitive_text
from bt_api_base.error import ErrorCategory, UnifiedError, UnifiedErrorCode
from bt_api_base.exceptions import RequestFailedError

__all__ = [
    "AMBIGUOUS_ANGELONE_WRITE_CODES",
    "ANGELONE_ERROR_MAP",
    "AUTH_ANGELONE_ERROR_CODES",
    "AngelOneClassifiedError",
    "AngelOneErrorTranslator",
    "classify_angelone_error",
    "extract_angelone_error_from_exception",
    "is_angelone_payload_success",
    "redact_angelone_sensitive_data",
]

_SECRET_FIELD_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(
        r"(?i)([?&;#])(auth_token|jwt_token|jwttoken|access_token|refresh_token|refreshtoken|"
        r"feed_token|feedtoken|api_key|apikey|api_secret|password|mpin|pin|passphrase|totp|"
        r"pan|boid)=([^&#\s\"',}]+)"
    ),
    re.compile(
        r"(?i)\b(authorization|jwttoken|jwt_token|auth_token|access_token|refreshtoken|"
        r"refresh_token|feedtoken|feed_token|x-privatekey|x-api-key|x-feed-token|"
        r"api_key|apikey|api_secret|password|mpin|pin|passphrase|totp|pan|boid)"
        r"([\"'\s:=]+(?:bearer\s+)?)([^\s\"',}&#]+)"
    ),
    re.compile(r"\beyJ[A-Za-z0-9_-]{4,}\.eyJ[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]{4,}\b"),
)

_SENSITIVE_MAP_KEYS: frozenset[str] = frozenset(
    {
        "authorization",
        "jwttoken",
        "jwt_token",
        "auth_token",
        "access_token",
        "refreshtoken",
        "refresh_token",
        "feedtoken",
        "feed_token",
        "x-privatekey",
        "x-api-key",
        "x-feed-token",
        "api_key",
        "apikey",
        "api_secret",
        "password",
        "mpin",
        "pin",
        "passphrase",
        "totp",
        "pan",
        "boid",
    }
)

# Official Angel One SmartAPI error code -> (UnifiedErrorCode | None, official description)
ANGELONE_ERROR_MAP: dict[str, tuple[UnifiedErrorCode | None, str]] = {
    "": (None, "SUCCESS"),
    "0": (None, "SUCCESS"),
    # Token & Session Errors (AG8001..AB8051, AB1010..AB1011)
    "AG8001": (UnifiedErrorCode.INVALID_API_KEY, "Invalid Token"),
    "AG8002": (UnifiedErrorCode.SESSION_EXPIRED, "Token Expired"),
    "AG8003": (UnifiedErrorCode.INVALID_API_KEY, "Token missing"),
    "AB8050": (UnifiedErrorCode.INVALID_API_KEY, "Invalid Refresh Token"),
    "AB8051": (UnifiedErrorCode.SESSION_EXPIRED, "Refresh Token Expired"),
    "AB1010": (UnifiedErrorCode.SESSION_EXPIRED, "AMX Session Expired"),
    "AB1011": (UnifiedErrorCode.SESSION_EXPIRED, "Client not login"),
    # User & Login Errors (AB1000..AB1007, AB1031..AB1032)
    "AB1000": (UnifiedErrorCode.INVALID_API_KEY, "Invalid Email Or Password"),
    "AB1001": (UnifiedErrorCode.INVALID_PARAMETER, "Invalid Email"),
    "AB1002": (UnifiedErrorCode.INVALID_PARAMETER, "Invalid Password Length"),
    "AB1003": (UnifiedErrorCode.DUPLICATE_ORDER, "Client Already Exists"),
    "AB1004": (UnifiedErrorCode.INTERNAL_ERROR, "Something Went Wrong, Please Try After Sometime"),
    "AB1005": (UnifiedErrorCode.INVALID_PARAMETER, "User Type Must Be USER"),
    "AB1006": (UnifiedErrorCode.PERMISSION_DENIED, "Client Is Block For Trading"),
    "AB1007": (UnifiedErrorCode.API_ERROR, "AMX Error"),
    "AB1031": (UnifiedErrorCode.INVALID_API_KEY, "Old Password Mismatch"),
    "AB1032": (UnifiedErrorCode.INVALID_API_KEY, "User Not Found"),
    # Order, Portfolio & Market Data Errors (AB1008..AB1018, AB2000..AB2002, AB4008, AB4018)
    "AB1008": (UnifiedErrorCode.INVALID_ORDER_TYPE, "Invalid Order Variety"),
    "AB1009": (UnifiedErrorCode.INVALID_SYMBOL, "Symbol Not Found"),
    "AB1012": (UnifiedErrorCode.INVALID_PARAMETER, "Invalid Product Type"),
    "AB1013": (UnifiedErrorCode.ORDER_NOT_FOUND, "Order not found"),
    "AB1014": (UnifiedErrorCode.TRADE_ERROR, "Trade not found"),
    "AB1015": (UnifiedErrorCode.POSITION_NOT_FOUND, "Holding not found"),
    "AB1016": (UnifiedErrorCode.POSITION_NOT_FOUND, "Position not found"),
    "AB1017": (UnifiedErrorCode.ORDER_ERROR, "Position conversion failed"),
    "AB1018": (UnifiedErrorCode.INVALID_SYMBOL, "Failed to get symbol details"),
    "AB2000": (UnifiedErrorCode.INTERNAL_ERROR, "Error not specified"),
    "AB2001": (UnifiedErrorCode.INTERNAL_ERROR, "Internal Error, Please try after sometime"),
    "AB2002": (UnifiedErrorCode.UNSUPPORTED_OPERATION, "ROBO order is block"),
    "AB4008": (
        UnifiedErrorCode.INVALID_PARAMETER,
        "ordertag length should be less than 20 characters",
    ),
    "AB4018": (UnifiedErrorCode.MISSING_PARAMETER, "Symbol token cannot be empty"),
    # GTT Error Codes (AB9000..AB9018)
    "AB9000": (UnifiedErrorCode.INTERNAL_ERROR, "Internal Server Error"),
    "AB9001": (UnifiedErrorCode.INVALID_PARAMETER, "Invalid Parameters"),
    "AB9002": (UnifiedErrorCode.UNSUPPORTED_OPERATION, "Method Not Allowed"),
    "AB9003": (UnifiedErrorCode.INVALID_API_KEY, "Invalid Client ID"),
    "AB9004": (UnifiedErrorCode.INVALID_PARAMETER, "Invalid Status Array Size"),
    "AB9005": (UnifiedErrorCode.SESSION_EXPIRED, "Invalid Session ID"),
    "AB9006": (UnifiedErrorCode.INVALID_VOLUME, "Invalid Order Quantity"),
    "AB9007": (UnifiedErrorCode.INVALID_VOLUME, "Invalid Disclosed Quantity"),
    "AB9008": (UnifiedErrorCode.INVALID_PRICE, "Invalid Price"),
    "AB9009": (UnifiedErrorCode.INVALID_PRICE, "Invalid Trigger Price"),
    "AB9010": (UnifiedErrorCode.INVALID_SYMBOL, "Invalid Exchange Segment"),
    "AB9011": (UnifiedErrorCode.INVALID_SYMBOL, "Invalid Symbol Token"),
    "AB9012": (UnifiedErrorCode.INVALID_SYMBOL, "Invalid Trading Symbol"),
    "AB9013": (UnifiedErrorCode.ORDER_NOT_FOUND, "Invalid Rule ID"),
    "AB9014": (UnifiedErrorCode.INVALID_SIDE, "Invalid Order Side"),
    "AB9015": (UnifiedErrorCode.INVALID_PARAMETER, "Invalid Product Type"),
    "AB9016": (UnifiedErrorCode.INVALID_PARAMETER, "Invalid Time Period"),
    "AB9017": (UnifiedErrorCode.INVALID_PARAMETER, "Invalid Page Value"),
    "AB9018": (UnifiedErrorCode.INVALID_PARAMETER, "Invalid Count Value"),
    # EDIS & WebSocket 2.0 Error Codes
    "AG1000": (
        UnifiedErrorCode.DUPLICATE_ORDER,
        "You have already been registered with CDSL for today",
    ),
    "AG2001": (UnifiedErrorCode.INTERNAL_ERROR, "Something went wrong. Please try again"),
    "E1001": (UnifiedErrorCode.INVALID_PARAMETER, "Invalid Request Payload"),
    "E1002": (
        UnifiedErrorCode.TOO_MANY_REQUESTS,
        "Invalid Request. Subscription Limit Exceeded",
    ),
}

AMBIGUOUS_ANGELONE_WRITE_CODES: frozenset[str] = frozenset(
    {
        "AB1004",
        "AB1007",
        "AB2000",
        "AB2001",
        "AB9000",
        "AG2001",
    }
)

AUTH_ANGELONE_ERROR_CODES: frozenset[str] = frozenset(
    {
        "AG8001",
        "AG8002",
        "AG8003",
        "AB8050",
        "AB8051",
        "AB1000",
        "AB1005",
        "AB1006",
        "AB1010",
        "AB1011",
        "AB1031",
        "AB1032",
        "AB9003",
        "AB9005",
    }
)


def redact_angelone_sensitive_data(text: str, binding: CredentialBinding | None = None) -> str:
    """Scrub SmartAPI JWTs, refresh/feed tokens, API keys, MPINs, TOTPs, and PAN/BOID from text."""
    scrubbed = redact_sensitive_text(str(text), binding)
    scrubbed = _SECRET_FIELD_PATTERNS[0].sub(r"\1\2=***REDACTED***", scrubbed)
    scrubbed = _SECRET_FIELD_PATTERNS[1].sub(r"\1\2***REDACTED***", scrubbed)
    scrubbed = _SECRET_FIELD_PATTERNS[2].sub("***REDACTED***", scrubbed)
    return scrubbed


def _redact_error_mapping(value: Any, binding: CredentialBinding | None = None) -> Any:
    """Recursively scrub sensitive credentials and PII from error context mappings."""
    if isinstance(value, Mapping):
        out: dict[str, Any] = {}
        for k, v in value.items():
            k_str = str(k)
            if k_str.strip().lower() in _SENSITIVE_MAP_KEYS:
                out[k_str] = "***REDACTED***"
            else:
                out[k_str] = _redact_error_mapping(v, binding)
        return out
    if isinstance(value, list | tuple):
        return [_redact_error_mapping(item, binding) for item in value]
    if isinstance(value, str):
        return redact_angelone_sensitive_data(value, binding)
    return value


def _extract_error_code(payload: Mapping[str, Any]) -> str:
    return (
        str(
            payload.get("errorcode")
            or payload.get("errorCode")
            or payload.get("error_code")
            or payload.get("code")
            or ""
        )
        .strip()
        .upper()
    )


def _extract_error_message(payload: Mapping[str, Any]) -> str:
    return str(
        payload.get("message")
        or payload.get("errorMessage")
        or payload.get("error-message")
        or payload.get("msg")
        or payload.get("error")
        or ""
    ).strip()


def is_angelone_payload_success(payload: Any) -> bool:
    """Return True iff `payload` is a successful SmartAPI response envelope."""
    if not isinstance(payload, Mapping):
        return False
    err_code = _extract_error_code(payload)
    if err_code and err_code not in {"", "0"}:
        return False
    if payload.get("error_type"):
        return False

    raw_status = payload.get("status")
    if raw_status is None:
        raw_status = payload.get("success")
    if isinstance(raw_status, bool):
        return raw_status
    if raw_status is not None:
        norm = str(raw_status).strip().lower()
        if norm in {"true", "success", "1"}:
            return True
        if norm in {"false", "error", "fail", "failure", "0"}:
            return False
    return False


@dataclass(frozen=True, slots=True)
class AngelOneClassifiedError:
    """Structured classification of a SmartAPI error envelope for read/write safety decisions."""

    code: str
    message: str
    unified_code: UnifiedErrorCode
    definite_reject: bool
    execution_unknown: bool
    is_auth_error: bool


class AngelOneErrorTranslator(DeclarativeErrorTranslator):
    """Declarative L1 error translator for Angel One SmartAPI (`error_translator_ref`)."""

    CODE_FIELDS: ClassVar[tuple[str, ...]] = ("errorcode", "errorCode", "error_code", "code")
    MESSAGE_FIELDS: ClassVar[tuple[str, ...]] = ("message", "errorMessage", "msg", "error")
    ERROR_MAP: ClassVar[dict[Any, tuple[UnifiedErrorCode | None, str]]] = dict(ANGELONE_ERROR_MAP)
    normalize_code_to_str: ClassVar[bool] = True

    @classmethod
    def translate(cls, raw_error: dict[str, Any], venue: str = "ANGELONE") -> UnifiedError | None:
        if not isinstance(raw_error, Mapping):
            return UnifiedError(
                code=UnifiedErrorCode.INTERNAL_ERROR,
                category=ErrorCategory.SYSTEM,
                venue=venue,
                message="Malformed non-mapping SmartAPI response",
            )
        if is_angelone_payload_success(raw_error):
            return None

        raw_code = _extract_error_code(raw_error)
        msg = _extract_error_message(raw_error)
        msg_lower = msg.lower()
        safe_msg = redact_angelone_sensitive_data(msg)
        safe_context = {"raw_response": _redact_error_mapping(dict(raw_error))}

        # Note: official docs show AB1007 used both for "Login Id or password is invalid" and
        # generic "AMX Error". Distinguish explicit credential failure cleanly!
        if raw_code == "AB1007" and (
            "login id" in msg_lower or "password" in msg_lower or "totp" in msg_lower
        ):
            return UnifiedError(
                code=UnifiedErrorCode.INVALID_API_KEY,
                category=ErrorCategory.AUTH,
                venue=venue,
                message=safe_msg,
                original_error=f"{raw_code}: {safe_msg}",
                context=safe_context,
            )

        if raw_code and raw_code in cls.ERROR_MAP:
            unified_code, default_msg = cls.ERROR_MAP[raw_code]
            if unified_code is None:
                return None
            eff_msg = safe_msg or default_msg
            return UnifiedError(
                code=unified_code,
                category=cls._get_category(unified_code),
                venue=venue,
                message=eff_msg,
                original_error=f"{raw_code}: {eff_msg}",
                context=safe_context,
            )

        if (
            "exceeding rate limit" in msg_lower
            or "rate limit" in msg_lower
            or "throttl" in msg_lower
        ):
            inferred = UnifiedErrorCode.RATE_LIMIT_EXCEEDED
        elif (
            "static ip" in msg_lower
            or "unregistered ip" in msg_lower
            or "unauthorized ip" in msg_lower
        ):
            inferred = UnifiedErrorCode.PERMISSION_DENIED
        elif "insufficient funds" in msg_lower or "insufficient balance" in msg_lower:
            inferred = UnifiedErrorCode.INSUFFICIENT_BALANCE
        elif "insufficient margin" in msg_lower or "margin shortfall" in msg_lower:
            inferred = UnifiedErrorCode.INSUFFICIENT_MARGIN
        elif "invalid token" in msg_lower or "api key" in msg_lower:
            inferred = UnifiedErrorCode.INVALID_API_KEY
        elif "token expired" in msg_lower or "session expired" in msg_lower:
            inferred = UnifiedErrorCode.SESSION_EXPIRED
        elif "transition from continuous trading to cas" in msg_lower:
            inferred = UnifiedErrorCode.MARKET_CLOSED
        else:
            http_status = raw_error.get("http_status")
            if (
                not isinstance(http_status, bool)
                and isinstance(http_status, int)
                and http_status in cls.HTTP_STATUS_MAP
            ):
                inferred, default_http_msg = cls.HTTP_STATUS_MAP[http_status]
                safe_msg = safe_msg or default_http_msg
            else:
                inferred = UnifiedErrorCode.API_ERROR

        return UnifiedError(
            code=inferred,
            category=cls._get_category(inferred),
            venue=venue,
            message=safe_msg or "Angel One SmartAPI error",
            original_error=f"{raw_code or 'ANGELONE_ERR'}: {safe_msg}",
            context=safe_context,
        )


def classify_angelone_error(
    payload: Any,
    *,
    binding: CredentialBinding | None = None,
) -> AngelOneClassifiedError | None:
    """Classify a failed SmartAPI payload into `definite_reject` vs `execution_unknown`."""
    if not isinstance(payload, Mapping) or is_angelone_payload_success(payload):
        return None
    translated = AngelOneErrorTranslator.translate(dict(payload), "ANGELONE")
    if translated is None:
        return None
    raw_code = _extract_error_code(payload)
    code = raw_code or translated.code.name
    msg_lower = translated.message.lower()

    # AB1007 with explicit login/password/totp invalid message is a definite auth reject,
    # whereas generic AB1007 ("AMX Error") on a write is ambiguous OMS/AMX state!
    is_ab1007_login_reject = code == "AB1007" and (
        "login id" in msg_lower or "password" in msg_lower or "totp" in msg_lower
    )
    is_ambiguous = (code in AMBIGUOUS_ANGELONE_WRITE_CODES) and not is_ab1007_login_reject
    is_auth = (
        code in AUTH_ANGELONE_ERROR_CODES
        or is_ab1007_login_reject
        or translated.category == ErrorCategory.AUTH
    )
    safe_msg = redact_angelone_sensitive_data(translated.message, binding)
    return AngelOneClassifiedError(
        code=code,
        message=safe_msg,
        unified_code=translated.code,
        definite_reject=not is_ambiguous,
        execution_unknown=is_ambiguous,
        is_auth_error=is_auth,
    )


def extract_angelone_error_from_exception(
    exc: RequestFailedError,
    *,
    binding: CredentialBinding | None = None,
) -> AngelOneClassifiedError | None:
    """Parse JSON body, HTTP 403/429 rate-limit text, or HTTP 408/5xx ambiguity inside `exc`."""
    raw_text = str(exc).strip()
    raw_lower = raw_text.lower()
    sc_raw = getattr(exc, "status_code", None)
    sc = sc_raw if (not isinstance(sc_raw, bool) and isinstance(sc_raw, int)) else None

    if (sc == 403 and "exceeding rate limit" in raw_lower) or sc == 429:
        return AngelOneClassifiedError(
            code=f"HTTP_{sc}_RATE_LIMIT",
            message=redact_angelone_sensitive_data(raw_text, binding),
            unified_code=UnifiedErrorCode.RATE_LIMIT_EXCEEDED,
            definite_reject=True,
            execution_unknown=False,
            is_auth_error=False,
        )
    if (
        sc == 408
        or (sc is not None and sc >= 500)
        or any(tok in raw_lower for tok in ("gateway time-out", "gateway timeout", "maintenance"))
    ):
        return AngelOneClassifiedError(
            code=f"HTTP_{sc}" if sc is not None else "GATEWAY_AMBIGUOUS",
            message=redact_angelone_sensitive_data(raw_text, binding),
            unified_code=(
                UnifiedErrorCode.NETWORK_TIMEOUT if sc == 408 else UnifiedErrorCode.INTERNAL_ERROR
            ),
            definite_reject=False,
            execution_unknown=True,
            is_auth_error=False,
        )
    idx = raw_text.find("{")
    if idx >= 0:
        try:
            parsed = json.loads(raw_text[idx:])
        except Exception:
            parsed = None
        if isinstance(parsed, Mapping):
            classified = classify_angelone_error(parsed, binding=binding)
            if classified is not None:
                return classified
    return None
