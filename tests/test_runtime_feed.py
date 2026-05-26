from bt_api_base.balance_utils import simple_balance_handler

from bt_api_angelone.runtime.feed import AngelOneRequestDataStock


def test_runtime_feed_balance_returns_request_data_with_account_container() -> None:
    feed = AngelOneRequestDataStock(account_id="angelone-paper")

    balance_data = feed.get_balance()
    balance_data.init_data()
    accounts = balance_data.get_data()
    value_result, cash_result = simple_balance_handler(accounts)

    assert len(accounts) == 1
    assert accounts[0].get_account_id() == "angelone-paper"
    assert value_result["INR"]["value"] == 275000.0
    assert cash_result["INR"]["cash"] == 550000.0


def test_runtime_feed_kline_make_order_and_cancel_order_have_minimal_behavior() -> None:
    feed = AngelOneRequestDataStock(account_id="angelone-paper")

    bars = feed.get_kline("SBIN", "1D", count=3)
    order = feed.make_order("SBIN", 2, 840.0, "limit")
    cancelled = feed.cancel_order("SBIN", order["order_id"])

    bars.init_data()
    rows = bars.get_data()

    assert len(rows) == 3
    assert rows[0]["symbol"] == "SBIN"
    assert order["symbol"] == "SBIN"
    assert order["status"] == "filled"
    assert cancelled["status"] == "canceled"
