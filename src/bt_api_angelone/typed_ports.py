"""Concrete L0 typed ports for Angel One SmartAPI (`ANGELONE___STK`).

Implements all 6 neutral L0 provider ports from `bt_api_base.contracts.ports`:
1. `AngelOneSymbolCodec` (`SymbolCodecPort`)
2. `AngelOneMarketStream` (`MarketStreamPort` — official WebSocket Streaming 2.0 binary protocol)
3. `AngelOneAccountSessionAdapter` (`AccountSessionPort` — verifies via `GET /user/v1/getProfile`,
   supports token refresh via `POST /jwt/v1/generateTokens`, and honors `00:00 IST` midnight expiry)
4. `AngelOneMarketSessionAdapter` (`MarketSessionProviderPort`)
5. `AngelOneExecutionIdentityAssuranceAdapter` (`ExecutionIdentityAssurancePort` — verifies remote
   `clientcode` from `getProfile` and `live`/`paper` environment, failing closed on `sandbox`/`uat`)
6. `AngelOneOrderPositionEvidenceAdapter` (`OrderPositionEvidencePort` — verifies authoritative
   `getOrderBook` + `getPosition` cuts)
"""

from __future__ import annotations

import threading
from collections.abc import Mapping
from typing import Any

from bt_api_base.contracts.ports import (
    AccountSessionPort,
    ExecutionIdentityAssurancePort,
    MarketSessionProviderPort,
    MarketStreamPort,
    OrderPositionEvidencePort,
)

from bt_api_angelone.environment import parse_angelone_environment
from bt_api_angelone.errors import is_angelone_payload_success
from bt_api_angelone.feeds.stock import AngelOneRequestDataStock
from bt_api_angelone.symbol_codec import AngelOneSymbolCodec
from bt_api_angelone.websocket import AngelOneMarketStream, AngelOneOrderStream

__all__ = [
    "AngelOneAccountSessionAdapter",
    "AngelOneExecutionIdentityAssuranceAdapter",
    "AngelOneMarketSessionAdapter",
    "AngelOneMarketStream",
    "AngelOneOrderPositionEvidenceAdapter",
    "AngelOneOrderStream",
    "AngelOneSymbolCodec",
    "create_angelone_account_session_port",
    "create_angelone_identity_assurance_port",
    "create_angelone_market_session_port",
    "create_angelone_market_stream_port",
    "create_angelone_order_position_evidence_port",
    "create_angelone_order_stream_port",
    "create_angelone_symbol_codec",
]


class AngelOneAccountSessionAdapter(AccountSessionPort):
    """Thread-safe account session port verified via `GET /user/v1/getProfile`."""

    def __init__(
        self,
        feed: AngelOneRequestDataStock,
        *,
        auto_refresh_on_expiry: bool = True,
    ) -> None:
        self._feed = feed
        self._auto_refresh_on_expiry = bool(auto_refresh_on_expiry)
        self._lock = threading.RLock()
        self._generation = 1
        self._verified_ok = False

    def bump_generation(self) -> int:
        with self._lock:
            self._generation += 1
            self._verified_ok = False
            return self._generation

    def session_generation(self) -> int:
        with self._lock:
            return self._generation

    def refresh_and_bump(self) -> bool:
        """Refresh JWT/feed/refresh tokens via `generateTokens` and bump `session_generation`."""
        with self._lock:
            if self._feed.is_closed or not self._feed.has_refresh_token():
                self._verified_ok = False
                return False
            try:
                resp = self._feed.refresh_tokens()
                raw = resp.get_input_data()
                ok = is_angelone_payload_success(raw)
                if ok:
                    self._generation += 1
                self._verified_ok = ok
                return ok
            except Exception:
                self._verified_ok = False
                return False

    def _check_profile_once(self) -> bool:
        resp = self._feed.get_profile()
        raw = resp.get_input_data()
        return bool(
            is_angelone_payload_success(raw)
            and isinstance(raw.get("data") if isinstance(raw, Mapping) else None, Mapping)
        )

    def verify_once(self) -> bool:
        with self._lock:
            if self._feed.is_closed:
                self._verified_ok = False
                return False
            if not self._feed.has_credentials() and not (
                self._auto_refresh_on_expiry
                and self._feed.has_refresh_token()
                and self.refresh_and_bump()
            ):
                self._verified_ok = False
                return False
            try:
                ok = self._check_profile_once()
            except Exception:
                ok = False
            if (
                not ok
                and self._auto_refresh_on_expiry
                and self._feed.has_refresh_token()
                and self.refresh_and_bump()
            ):
                try:
                    ok = self._check_profile_once()
                except Exception:
                    ok = False
            self._verified_ok = ok
            return ok

    def is_ready(self) -> bool:
        with self._lock:
            if self._feed.is_closed or not self._feed.has_credentials():
                return False
            return self._verified_ok


class AngelOneMarketSessionAdapter(MarketSessionProviderPort):
    """Market data session readiness port checking both verified feed session and stream health."""

    def __init__(
        self,
        feed: AngelOneRequestDataStock,
        stream: MarketStreamPort | None = None,
    ) -> None:
        self._feed = feed
        self._stream = stream

    def is_market_ready(self) -> bool:
        if (
            self._feed.is_closed
            or not self._feed.is_connected()
            or not self._feed.has_credentials()
        ):
            return False
        if self._stream is not None:
            return bool(self._stream.is_healthy)
        return True


class AngelOneExecutionIdentityAssuranceAdapter(ExecutionIdentityAssurancePort):
    """Verifies configured environment (`live`/`paper`) and remote `clientcode` via `getProfile`.

    Fails closed (`False`) if `expected_environment` is `'sandbox'` / `'testnet'` / `'uat'`
    (unavailable on Angel One SmartAPI) or if remote `clientcode` mismatches.
    """

    def __init__(
        self,
        feed: AngelOneRequestDataStock,
        account_id: str = "angelone-default",
        *,
        expected_client_code: str | None = None,
    ) -> None:
        self._feed = feed
        self._account_id = account_id
        self._explicit_expected_client_code = (
            expected_client_code.strip().upper()
            if expected_client_code and expected_client_code.strip()
            else None
        )

    def verify_account_identity(self, expected_account_id: str, expected_environment: str) -> bool:
        if self._feed.is_closed or expected_account_id != self._account_id:
            return False
        try:
            norm_env = parse_angelone_environment(expected_environment)
        except Exception:
            return False
        env_info = self._feed.get_environment_info()
        if not env_info.get("verified") or env_info.get("environment") != norm_env:
            return False
        if not self._feed.has_credentials():
            return False
        expected_code = self._explicit_expected_client_code or (self._feed.client_code or None)
        try:
            resp = self._feed.get_profile()
            raw = resp.get_input_data()
            if not is_angelone_payload_success(raw) or not isinstance(raw, Mapping):
                return False
            data = raw.get("data")
            if not isinstance(data, Mapping):
                return False
            remote_code = str(data.get("clientcode") or "").strip().upper()
            if not remote_code:
                return False
            return expected_code is None or remote_code == expected_code
        except Exception:
            return False


class AngelOneOrderPositionEvidenceAdapter(OrderPositionEvidencePort):
    """Verifies authoritative open-order (`getOrderBook`) and position (`getPosition`) cuts.

    Note: SmartAPI returns `"data": null` when an account has zero orders or zero positions today
    (`{"status": true, "message": "SUCCESS", "errorcode": "", "data": null}`), which is an
    authoritative empty cut (`data is None or isinstance(data, list)`).
    """

    def __init__(
        self,
        feed: AngelOneRequestDataStock,
        account_id: str = "angelone-default",
    ) -> None:
        self._feed = feed
        self._account_id = account_id

    def has_authoritative_cut(self, account_id: str) -> bool:
        if self._feed.is_closed or account_id != self._account_id:
            return False
        if not self._feed.has_credentials():
            return False
        try:
            ord_raw = self._feed.get_order_book().get_input_data()
            pos_raw = self._feed.get_positions().get_input_data()
            if not (is_angelone_payload_success(ord_raw) and is_angelone_payload_success(pos_raw)):
                return False
            ord_data = ord_raw.get("data") if isinstance(ord_raw, Mapping) else False
            pos_data = pos_raw.get("data") if isinstance(pos_raw, Mapping) else False
            return (ord_data is None or isinstance(ord_data, list | tuple)) and (
                pos_data is None or isinstance(pos_data, list | tuple)
            )
        except Exception:
            return False


def create_angelone_symbol_codec() -> AngelOneSymbolCodec:
    return AngelOneSymbolCodec("STK")


def create_angelone_market_stream_port(
    route: str = "ANGELONE___STK", **kwargs: Any
) -> AngelOneMarketStream:
    return AngelOneMarketStream(route=route, **kwargs)


def create_angelone_order_stream_port(
    route: str = "ANGELONE___STK", **kwargs: Any
) -> AngelOneOrderStream:
    return AngelOneOrderStream(route=route, **kwargs)


def create_angelone_account_session_port(
    feed: AngelOneRequestDataStock,
    *,
    auto_refresh_on_expiry: bool = True,
) -> AngelOneAccountSessionAdapter:
    return AngelOneAccountSessionAdapter(feed, auto_refresh_on_expiry=auto_refresh_on_expiry)


def create_angelone_market_session_port(
    feed: AngelOneRequestDataStock,
    stream: MarketStreamPort | None = None,
) -> AngelOneMarketSessionAdapter:
    return AngelOneMarketSessionAdapter(feed, stream=stream)


def create_angelone_identity_assurance_port(
    feed: AngelOneRequestDataStock,
    account_id: str = "angelone-default",
    *,
    expected_client_code: str | None = None,
) -> AngelOneExecutionIdentityAssuranceAdapter:
    return AngelOneExecutionIdentityAssuranceAdapter(
        feed, account_id=account_id, expected_client_code=expected_client_code
    )


def create_angelone_order_position_evidence_port(
    feed: AngelOneRequestDataStock,
    account_id: str = "angelone-default",
) -> AngelOneOrderPositionEvidenceAdapter:
    return AngelOneOrderPositionEvidenceAdapter(feed, account_id=account_id)
