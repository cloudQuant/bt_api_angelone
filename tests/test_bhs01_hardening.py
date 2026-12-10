"""Regression tests for BHS-01 endpoint host allowlist, redirect state, and error redaction."""

from __future__ import annotations

import pytest
from bt_api_base.contracts.errors import ContractError

from bt_api_angelone.environment import validate_environment_url, validate_wss_endpoint_url


def test_bhs01_live_host_allowlist() -> None:
    with pytest.raises(ContractError):
        validate_environment_url("live", "https://other-host.invalid")
    with pytest.raises(ContractError):
        validate_wss_endpoint_url("wss://other-ws.invalid/smart-stream")
