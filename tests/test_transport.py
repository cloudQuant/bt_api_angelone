from bt_api_angelone.transport import AngelOneTransportConfig, build_request_context


def test_transport_config_uses_timeout_and_base_url() -> None:
    config = AngelOneTransportConfig(
        base_url="https://apiconnect.angelone.in/rest/secure/angelbroking",
        timeout_sec=12.5,
    )

    assert config.base_url == "https://apiconnect.angelone.in/rest/secure/angelbroking"
    assert config.timeout_sec == 12.5


def test_build_request_context_combines_method_path_headers_and_timeout() -> None:
    context = build_request_context(
        method="GET",
        path="/user/v1/getRMS",
        headers={"Authorization": "Bearer demo"},
        timeout_sec=8.0,
    )

    assert context["method"] == "GET"
    assert context["path"] == "/user/v1/getRMS"
    assert context["headers"]["Authorization"] == "Bearer demo"
    assert context["timeout_sec"] == 8.0
