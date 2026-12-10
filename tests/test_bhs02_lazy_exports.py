"""Regression tests for BHS-02 PEP 562 lazy top-level exports and discovery import isolation."""

from __future__ import annotations

import os
import subprocess
import sys

import pytest

import bt_api_angelone


def test_bhs02_subprocess_manifest_import_avoids_heavy_runtime_modules() -> None:
    code = (
        "import sys, bt_api_angelone.manifest as m; "
        "manifest = m.build_manifest(); "
        "assert manifest.venue == 'ANGELONE'; "
        "heavy = ("
        "'bt_api_angelone.feeds.stock', "
        "'bt_api_angelone.websocket', "
        "'bt_api_angelone.live_route_driver', "
        "'bt_api_angelone.direct_write_provider'"
        "); "
        "loaded = [mod for mod in heavy if mod in sys.modules]; "
        "assert not loaded, f'Unexpected eager imports: {loaded}'"
    )
    proc = subprocess.run(  # noqa: S603
        [sys.executable, "-c", code],
        env=dict(os.environ),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"


def test_bhs02_all_public_symbols_resolve_lazily() -> None:
    names = dir(bt_api_angelone)
    for export_name in bt_api_angelone.__all__:
        assert export_name in names
        assert getattr(bt_api_angelone, export_name) is not None

    with pytest.raises(AttributeError):
        _ = bt_api_angelone.NON_EXISTENT_SYMBOL_BHS02
