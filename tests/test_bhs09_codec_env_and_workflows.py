"""Regression tests for BHS-09 symbol codec equity series suffixes, env isolation, and CI/CD."""

from __future__ import annotations

import os
from decimal import Decimal
from pathlib import Path

from bt_api_base.contracts.models import InstrumentId, InstrumentSpec

from bt_api_angelone.feeds.stock import AngelOneRequestDataStock
from bt_api_angelone.symbol_codec import AngelOneSymbolCodec

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_bhs09_symbol_codec_equity_series_suffixes_and_leading_zero_tokens() -> None:
    codec = AngelOneSymbolCodec("STK")
    assert codec.to_canonical_symbol("nse_cm:003045") == "NSE:3045"

    catalog = (
        InstrumentSpec(
            instrument_id=InstrumentId(
                venue="ANGELONE",
                market_type="STK",
                canonical_symbol="NSE:21234",
                native_symbol="21234",
                base_ccy="SUZLON-BE",
                quote_ccy="INR",
                settle_ccy="INR",
                exchange_code="NSE",
                conid=21234,
            ),
            native_quantity_unit="shares",
            tick_size=Decimal("0.05"),
            lot_size=Decimal("1"),
            min_qty=Decimal("1"),
            contract_multiplier=Decimal("1"),
        ),
        InstrumentSpec(
            instrument_id=InstrumentId(
                venue="ANGELONE",
                market_type="STK",
                canonical_symbol="NSE:31234",
                native_symbol="31234",
                base_ccy="ZTRADE-BZ",
                quote_ccy="INR",
                settle_ccy="INR",
                exchange_code="NSE",
                conid=31234,
            ),
            native_quantity_unit="shares",
            tick_size=Decimal("0.05"),
            lot_size=Decimal("1"),
            min_qty=Decimal("1"),
            contract_multiplier=Decimal("1"),
        ),
    )

    assert codec.to_instrument_id("NSE:SUZLON", catalog=catalog).canonical_symbol == "NSE:21234"
    assert codec.to_instrument_id("SUZLON-BE", catalog=catalog).canonical_symbol == "NSE:21234"
    assert codec.to_instrument_id("ZTRADE", catalog=catalog).canonical_symbol == "NSE:31234"
    assert codec.to_instrument_id("0021234", catalog=catalog).canonical_symbol == "NSE:21234"


def test_bhs09_host_env_scrubbed_and_github_workflows_hardened() -> None:
    assert not [k for k in os.environ if k.upper().startswith("ANGELONE_")]
    with AngelOneRequestDataStock(environment="paper", allow_env_credentials=True) as feed:
        assert feed.has_credentials() is False

    ci_text = (REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "bt_api_base>=1.0.0,<2.0.0" in ci_text
    assert "bt_api_base>=0.15" not in ci_text
    assert "ruff check src tests" in ci_text
    assert "ruff format --check src tests" in ci_text
    assert "mypy --config-file pyproject.toml src/bt_api_angelone tests" in ci_text
    assert "-W error::ResourceWarning" in ci_text
    assert "persist-credentials: false" in ci_text
    assert "contents: read" in ci_text

    rel_text = (REPO_ROOT / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
    assert "twine check dist/*" in rel_text
    assert "persist-credentials: false" in rel_text
    assert "id-token: write" in rel_text
    assert "PYPI_API_TOKEN" not in rel_text
