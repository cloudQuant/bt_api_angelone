"""Regression tests for OCR-10: root MIT LICENSE presence and .gitignore secret-file hygiene."""

from __future__ import annotations

import tomllib
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent


def test_mit_license_and_gitignore_secret_hygiene() -> None:
    license_path = ROOT_DIR / "LICENSE"
    assert license_path.is_file()
    license_text = license_path.read_text(encoding="utf-8")
    assert "MIT License" in license_text
    assert "Copyright (c) 2026 cloudQuant" in license_text

    pyproject = tomllib.loads((ROOT_DIR / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["license"]["text"] == "MIT"

    gitignore_lines = {
        line.strip()
        for line in (ROOT_DIR / ".gitignore").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    }
    for required in (
        ".env",
        ".env.*",
        "!.env.example",
        "*.pem",
        "*.key",
        "*credentials*.json",
        "*secret*.json",
        "*tokens*.json",
        "!tests/golden/*.json",
    ):
        assert required in gitignore_lines
