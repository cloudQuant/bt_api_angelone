from __future__ import annotations

PAPER_BASE_URL = "https://apiconnect.angelone.in/rest/secure/angelbroking"
LIVE_BASE_URL = "https://apiconnect.angelone.in/rest/secure/angelbroking"


def resolve_base_url(paper: bool) -> str:
    return PAPER_BASE_URL if paper else LIVE_BASE_URL


def validate_credentials(*, access_token: str) -> None:
    if not access_token:
        raise ValueError("angelone access_token must not be empty")


def build_auth_headers(*, access_token: str) -> dict[str, str]:
    validate_credentials(access_token=access_token)
    return {
        "Authorization": f"Bearer {access_token}",
        "Accept": "application/json",
    }
