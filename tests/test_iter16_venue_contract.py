"""L1 Venue Contract Suite for `bt_api_angelone` (`BaseVenueContractSuite` + golden containers)."""

from __future__ import annotations

import ast
import tomllib
from pathlib import Path

import pytest
from bt_api_base.adapter.plugins import resolve_lazy_ref
from bt_api_base.containers.orders.order import OrderStatus
from bt_api_base.error import UnifiedErrorCode
from bt_api_base.testing.contract_suite import BaseVenueContractSuite

from bt_api_angelone.containers import (
    AngelOneAccountData,
    AngelOneBalanceData,
    AngelOneBarData,
    AngelOneOrderBookData,
    AngelOneOrderData,
    AngelOnePositionData,
    AngelOneSymbolData,
    AngelOneTickerData,
    AngelOneTradeData,
)
from bt_api_angelone.errors import AngelOneErrorTranslator, classify_angelone_error
from bt_api_angelone.manifest import build_manifest
from tests.conftest import load_golden, load_golden_text

REPO_ROOT = Path(__file__).resolve().parents[1]


class TestAngelOneVenueContract(BaseVenueContractSuite):
    manifest_factory = staticmethod(build_manifest)
    expected_venue = "ANGELONE"

    def test_pyproject_single_entrypoint_src_layout_and_python_311(self) -> None:
        pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
        project = pyproject["project"]
        assert project["requires-python"] == ">=3.11"
        assert any("bt_api_base>=1.0.0,<2.0.0" in dep for dep in project["dependencies"])

        entry_points = project["entry-points"]
        assert list(entry_points.keys()) == ["bt_api.providers"]
        assert "bt_api.plugins" not in entry_points
        assert entry_points["bt_api.providers"] == {
            "angelone": "bt_api_angelone.manifest:build_manifest"
        }

        # Verify legacy top-level fake package is completely removed
        assert not (REPO_ROOT / "bt_api_angelone").exists()
        assert (REPO_ROOT / "src" / "bt_api_angelone" / "manifest.py").is_file()

    def test_zero_bt_api_py_reverse_imports_in_src(self) -> None:
        src_root = REPO_ROOT / "src" / "bt_api_angelone"
        for py_file in src_root.rglob("*.py"):
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        assert not alias.name.startswith("bt_api_py"), (
                            f"Reverse import in {py_file}"
                        )
                elif isinstance(node, ast.ImportFrom) and node.module:
                    assert not node.module.startswith("bt_api_py"), f"Reverse import in {py_file}"

    def test_honest_capability_matrix_and_manifest_descriptors(self) -> None:
        manifest = self.build_manifest()
        assert manifest.credential_slots == (
            "api_key",
            "jwt_token",
            "refresh_token",
            "feed_token",
            "client_code",
            "password",
            "totp",
        )
        route = manifest.routes["ANGELONE___STK"]
        assert route.route_driver_ref is not None
        assert resolve_lazy_ref(route.route_driver_ref) is not None
        assert route.market_stream_ref is not None
        assert resolve_lazy_ref(route.market_stream_ref) is not None
        assert route.amend_semantics == "amend_atomic"
        assert route.capabilities == frozenset(
            {
                "market_stream",
                "kline_history",
                "account_snapshot",
                "positions_snapshot",
                "orders_snapshot",
                "place_order",
                "cancel_order",
                "amend_order",
            }
        )
        # SmartAPI has NO bulk cancel_all endpoint
        assert "cancel_all" not in route.capabilities

    def test_error_translator_and_ambiguous_write_classification(self) -> None:
        errors = load_golden("errors.json")

        tok_err = AngelOneErrorTranslator.translate(errors["invalid_token"], "ANGELONE")
        assert tok_err is not None
        assert tok_err.code == UnifiedErrorCode.INVALID_API_KEY

        exp_err = AngelOneErrorTranslator.translate(errors["session_expired"], "ANGELONE")
        assert exp_err is not None
        assert exp_err.code == UnifiedErrorCode.SESSION_EXPIRED

        tag_err = AngelOneErrorTranslator.translate(errors["ordertag_too_long"], "ANGELONE")
        assert tag_err is not None
        assert tag_err.code == UnifiedErrorCode.INVALID_PARAMETER

        robo_err = AngelOneErrorTranslator.translate(errors["robo_blocked"], "ANGELONE")
        assert robo_err is not None
        assert robo_err.code == UnifiedErrorCode.UNSUPPORTED_OPERATION

        ok_res = AngelOneErrorTranslator.translate(
            load_golden("place_order_success.json"), "ANGELONE"
        )
        assert ok_res is None

        c_reject = classify_angelone_error(errors["ordertag_too_long"])
        assert c_reject is not None
        assert c_reject.definite_reject is True
        assert c_reject.execution_unknown is False

        for amb_key in ("internal_server_ambiguous", "amx_ambiguous"):
            c_amb = classify_angelone_error(errors[amb_key])
            assert c_amb is not None
            assert c_amb.execution_unknown is True
            assert c_amb.definite_reject is False

    def test_all_frozen_containers_against_official_golden_samples(self) -> None:
        # 1. REST Market Data `FULL` Ticker (in INR Rupees, with top-of-book BBO from depth)
        ticker = AngelOneTickerData(load_golden_text("quote_full.json"), "NSE:3045", "STK", False)
        tk_data = self.assert_container_contract(ticker)
        assert tk_data["last_price"] == pytest.approx(568.25)
        assert tk_data["bid_price"] == pytest.approx(568.20)
        assert tk_data["ask_price"] == pytest.approx(568.25)
        assert tk_data["vol_24h"] == pytest.approx(3741225.0)
        assert tk_data["price_unit_source"] == "inr"

        # 2. Legacy LTP Ticker (`getLtpData`)
        ltp_ticker = AngelOneTickerData(load_golden_text("ltp_data.json"), "NSE:3045", "STK", False)
        ltp_data = self.assert_container_contract(ltp_ticker)
        assert ltp_data["last_price"] == pytest.approx(568.25)

        # 3. 5-Level OrderBook (`depth.buy` descending, `depth.sell` ascending)
        book = AngelOneOrderBookData(load_golden_text("quote_full.json"), "NSE:3045", "STK", False)
        ob_data = self.assert_container_contract(book)
        assert len(ob_data["bid_price_list"]) == 5
        assert len(ob_data["ask_price_list"]) == 5
        assert ob_data["bid_price_list"][0] == pytest.approx(568.20)
        assert ob_data["ask_price_list"][0] == pytest.approx(568.25)

        # 4. Historical Candle (`getCandleData` `[iso_ts, o, h, l, c, v]`)
        bar = AngelOneBarData(load_golden_text("candle_data.json"), "NSE:3045", "STK", False)
        bar_data = self.assert_container_contract(bar)
        assert bar_data["open_price"] == pytest.approx(567.0)
        assert bar_data["high_price"] == pytest.approx(569.5)
        assert bar_data["low_price"] == pytest.approx(566.2)
        assert bar_data["close_price"] == pytest.approx(568.0)
        assert bar_data["volume"] == pytest.approx(120500.0)

        # 5. Order (`placeOrder` -> SUBMITTED, NEVER auto-FILLED!)
        place_ord = AngelOneOrderData(
            load_golden_text("place_order_success.json"), "NSE:3045", "STK", False
        )
        po_data = self.assert_container_contract(place_ord)
        assert po_data["order_id"] == "201020000000080"
        assert po_data["unique_order_id"] == "04403285-3159-42f5-a16c-46f99f37b8c0"
        assert po_data["order_status"] == OrderStatus.SUBMITTED.value

        # 6. OrderBook & Order WS (`AB05` -> COMPLETED)
        book_ord = AngelOneOrderData(
            load_golden_text("order_book.json"),
            "NSE:3045",
            "STK",
            False,
            target_order_id="201020000000080",
        )
        bo_data = self.assert_container_contract(book_ord)
        assert bo_data["order_status"] == OrderStatus.ACCEPTED.value
        assert bo_data["client_order_id"] == "AOTAG001"

        ws_frames = load_golden("order_ws_frames.json")
        ws_ord = AngelOneOrderData(ws_frames["order_complete"], "NSE:3045", "STK", True)
        ws_data = self.assert_container_contract(ws_ord)
        assert ws_data["order_status"] == OrderStatus.COMPLETED.value
        assert ws_data["executed_qty"] == pytest.approx(10.0)

        # 7. TradeBook (`fillid`, `fillprice`, `fillsize`)
        trade = AngelOneTradeData(load_golden_text("trade_book.json"), "NSE:2885", "STK", False)
        tr_data = self.assert_container_contract(trade)
        assert tr_data["trade_id"] == "90001122"
        assert tr_data["trade_price"] == pytest.approx(2945.0)
        assert tr_data["trade_volume"] == pytest.approx(5.0)

        # 8. Position (`getPosition` with space-after-minus `"- 11300.00"`) & Demat Holding
        pos = AngelOnePositionData(load_golden_text("positions.json"), "NSE:3045", "STK", False)
        pos_data = self.assert_container_contract(pos)
        assert pos_data["position_side"] == "LONG"
        assert pos_data["position_volume"] == pytest.approx(20.0)
        assert pos_data["avg_price"] == pytest.approx(566.0)
        assert pos_data["position_unrealized_pnl"] == pytest.approx(45.0)

        hold_rows = load_golden("all_holdings.json")["data"]["holdings"]
        hold = AngelOnePositionData(hold_rows[0], "NSE:1594", "STK", True)
        hold_data = self.assert_container_contract(hold)
        assert hold_data["position_volume"] == pytest.approx(15.0)
        assert hold_data["avg_price"] == pytest.approx(1780.5)

        # 9. Account & Balance (`getRMS`) & ScripMaster (`tick_size: "5.000000"` -> 0.05 INR)
        acct = AngelOneAccountData(
            load_golden_text("rms_limit.json"), "INR", "STK", False, account_id="A123456"
        )
        ac_data = self.assert_container_contract(acct)
        assert ac_data["account_id"] == "A123456"
        assert ac_data["total_available_margin"] == pytest.approx(245000.5)
        assert ac_data["total_used_margin"] == pytest.approx(29999.5)

        bal = AngelOneBalanceData(
            load_golden_text("rms_limit.json"), "INR", "STK", False, account_id="A123456"
        )
        bal_data = self.assert_container_contract(bal)
        assert bal_data["available_margin"] == pytest.approx(245000.5)
        assert bal_data["cash_balance"] == pytest.approx(250000.0)

        scrips = load_golden("scrip_master.json")
        sym = AngelOneSymbolData(scrips[1], True)
        sym_data = self.assert_container_contract(sym)
        assert sym_data["symbol_name"] == "NFO:108725"
        assert sym_data["price_tick"] == pytest.approx(0.05)
        assert sym_data["min_qty"] == pytest.approx(1300.0)
        assert sym_data["strike_price"] == pytest.approx(570.0)
