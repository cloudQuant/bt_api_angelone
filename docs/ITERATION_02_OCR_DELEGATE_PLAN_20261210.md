# Iteration 02 — Alibaba Open Code Review (`open-code-review-delegate`) Audit & Atomic Remediation Plan (`bt_api_angelone`)

- **Audit Date**: `2026-12-10`
- **Target Branch**: `dev` (baseline HEAD `3dd977c`; initial plan commit `c0bc55e`; `main` untouched at `f886aa2`)
- **Review Engine & Mode**: `user:open-code-review-delegate` (Delegation Mode — Full-Repository Deterministic Inventory, `ocr_not_installed` local CLI fallback)
- **Upstream Contract Baseline**: `bt_api_base >= 1.0.0, < 2.0.0` (`ANGELONE___STK`)

## 1. File Coverage Accounting (`100.0%` Verified)

- `total_files`: **70** (baseline tracked files at `3dd977c`)
- `reviewed_files`: **70**
- `skipped_files`: **0**
- `coverage_rate`: **`100.0%`**

| File Category | Count | Reviewed | Skipped | Tracked Paths |
| --- | --- | --- | --- | --- |
| Root, CI/CD & Docs | 6 | 6 | 0 | `.github/workflows/ci.yml`, `.github/workflows/release.yml`, `.gitignore`, `README.md`, `pyproject.toml`, `docs/ITERATION_01_BUGHUNTER_SECURITY_AUDIT_PLAN_20261210.md` |
| Core Runtime (`src/bt_api_angelone/`) | 18 | 18 | 0 | `__init__.py`, `py.typed`, `_paper_mixin.py`, `auth.py`, `direct_write_provider.py`, `environment.py`, `errors.py`, `exchange_data.py`, `instrument_rules.py`, `live_route_driver.py`, `manifest.py`, `normalization.py`, `symbol_codec.py`, `typed_ports.py`, `websocket.py`, `feeds/__init__.py`, `feeds/request_base.py`, `feeds/stock.py` |
| Containers (`src/bt_api_angelone/containers/`) | 10 | 10 | 0 | `__init__.py`, `_helpers.py`, `accounts.py`, `bars.py`, `orderbooks.py`, `orders.py`, `positions.py`, `symbols.py`, `tickers.py`, `trades.py` |
| Test Suite (`tests/*.py`) | 17 | 17 | 0 | `__init__.py`, `conftest.py`, `test_bhs01_hardening.py`, `test_bhs01_redaction.py`, `test_bhs02_lazy_exports.py`, `test_bhs03_write_safety.py`, `test_bhs04_transport_and_rest_guards.py`, `test_bhs05_containers_and_normalization.py`, `test_bhs06_websocket_hardening.py`, `test_bhs07_paper_ledger_safety.py`, `test_bhs08_driver_and_ports_hardening.py`, `test_bhs09_codec_env_and_workflows.py`, `test_direct_write_provider.py`, `test_environment_and_auth.py`, `test_iter16_venue_contract.py`, `test_live_route_driver_and_l2.py`, `test_rest_feed_and_websocket.py` |
| Golden Wire Fixtures (`tests/golden/*.json`) | 19 | 19 | 0 | `all_holdings.json`, `cancel_order_success.json`, `candle_data.json`, `errors.json`, `generate_tokens_success.json`, `login_success.json`, `ltp_data.json`, `modify_order_success.json`, `order_book.json`, `order_details.json`, `order_ws_frames.json`, `place_order_success.json`, `positions.json`, `profile.json`, `quote_full.json`, `rms_limit.json`, `scrip_master.json`, `search_scrip.json`, `trade_book.json` |

*(Note: `6 + 18 + 10 + 17 + 19 = 70` baseline tracked files reviewed line-by-line; `12` new files added during Iteration 02 bring post-iteration tracked file count to `82`.)*

## 2. Explicitly Pruned False Positives (`FP-01..FP-05`)

Every candidate hypothesis was cross-checked against official Angel One SmartAPI specifications, upstream `bt_api_base` contracts, and offline reproduction probes. The following 5 candidates were ruled out and excluded from remediation:

1. **`FP-01` (Rejected)** — *"WebSocket 2.0 Mode 3 `SNAP_QUOTE` Best-5 buy/sell flag (`flag == 1` vs `flag == 0`) is inverted"*: Official SmartAPI WebSocket 2.0 Section-2 binary layout and `smartapi-python` PR #72 confirm `flag == 1` is BUY (`bids`) and `flag == 0` is SELL (`asks`); `websocket.py` is already accurate.
2. **`FP-02` (Rejected)** — *"WebSocket 2.0 `Authorization` header omits `'Bearer '` prefix (`bearer_prefix=False`)"*: Official SmartAPI Market WebSocket 2.0 (`wss://smartapisocket.angelone.in/smart-stream`) expects raw `jwt_token` in `Authorization`, whereas Order Status WebSocket (`wss://tns.angelone.in/smart-order-update`) expects `Bearer <jwt_token>`. Both streams already pass the exact wire format required by each gateway.
3. **`FP-03` (Rejected)** — *"`cancel_all` is not implemented on `AngelOneDirectWriteProvider` / `AngelOneLiveRouteDriver`"*: SmartAPI provides no bulk cancel endpoint; omitting `"cancel_all"` from `RouteDescriptor.capabilities` and raising `CapabilityNotSupportedError` is intentional and enables safe L2 per-order fallback.
4. **`FP-04` (Rejected)** — *"`placeOrder` returns `OrderLifecycleStatus.SUBMITTED` (`filled_quantity=0`) without polling `details/{uniqueorderid}` inside `send_single_write`"*: Official SmartAPI docs state order status is asynchronous at `placeOrder` time, and `DirectWriteProviderPort.send_single_write` must execute a single non-retrying mutation within the consumed grant boundary.
5. **`FP-05` (Rejected)** — *"PEP 562 `__getattr__` lazy export caching in `bt_api_angelone/__init__.py` needs an explicit `threading.Lock` around `import_module`"*: Python's per-module import lock already serializes `importlib.import_module`, whereas wrapping `import_module` in a custom module lock risks lock-order inversion deadlocks.

## 3. Confirmed Findings & Atomic Execution Matrix (`OCR-01..OCR-10` — `100%` Completed)

| ID | Severity | OCR Rule Group | Target Files | Verified Defect & Concrete Fix | Commit |
| --- | --- | --- | --- | --- | --- |
| `OCR-01` | `High` | Group 4 & 1 (Security & Boundary Logic) | `src/bt_api_angelone/auth.py`, `src/bt_api_angelone/exchange_data.py`, `src/bt_api_angelone/symbol_codec.py`, `src/bt_api_angelone/errors.py`, `tests/test_ocr01_security_and_boundary_guards.py` | Validated control chars on raw input before `.strip()` via `clean_no_control_chars`, enforced `https://` (or loopback `http://`) fragment-free/userinfo-free `redirect_url` in `build_publisher_login_url`, sanitized REST path placeholders against traversal/query injection, and extended URL query/fragment secret redaction. | `498d02b` |
| `OCR-02` | `High` | Group 1 (Financial Write-Safety) | `src/bt_api_angelone/direct_write_provider.py`, `tests/test_ocr02_lots_shares_normalization.py` | Normalized all projected and tracked `OrderSnapshot`s to canonical `quantity_unit="shares"` (preventing 50x order size double-scaling when `OrderStream` frames precede price-only `amend_order`) while preserving `lots` input conversion on requests and rejecting unsupported `AmendOrderRequest.quantity_unit`. | `fd0952e` |
| `OCR-03` | `High` | Group 2 & 3 (Idempotency & Resource Ownership) | `src/bt_api_angelone/direct_write_provider.py`, `src/bt_api_angelone/_paper_mixin.py`, `src/bt_api_angelone/live_route_driver.py`, `tests/test_ocr03_idempotency_and_feed_ownership.py` | Rejected active duplicate `(account_id, client_order_id)` pre-wire with `DUPLICATE_CLIENT_ORDER_ID`, disambiguated derived-`ordertag` lookup across distinct `client_order_id`s, and tracked `_owns_feed = feed is None` so `driver.close()` preserves caller-injected feeds. | `09be2ae` |
| `OCR-04` | `High` | Group 4 & 3 (Session Expiry, SSRF & Async Lifecycle) | `src/bt_api_angelone/feeds/request_base.py`, `src/bt_api_angelone/feeds/stock.py`, `tests/test_ocr04_session_expiry_and_transport_guards.py` | Enforced daily `00:00 IST` midnight JWT expiry fail-closed in `_build_headers` (`WriteAdmissionDeniedError`), made `async_http_engine` lazy, enforced `follow_redirects=False` + `3xx` redirect rejection on `OpenAPIScripMaster.json`, and validated raw feed parameters pre-strip. | `7715bd1` |
| `OCR-05` | `Medium` | Group 1 & 3 (Immutability & Container Contracts) | `src/bt_api_angelone/containers/*.py`, `src/bt_api_angelone/feeds/stock.py`, `tests/test_ocr05_frozen_containers.py` | Supported `list \| tuple` across all container row extractors after `AutoInitMixin.freeze()`, returned detached `list` copies from orderbook/account list getters, and published initialized frozen containers (`_freeze_items`) across all REST `normalize_func` endpoints. | `d493220` |
| `OCR-06` | `Medium` | Group 1 & 2 (WebSocket 2.0 & OrderStream Protocol) | `src/bt_api_angelone/websocket.py`, `tests/test_ocr06_websocket_protocol_guards.py` | Enforced `MAX_WS_TIMESTAMP_MS`, finite `<d` float checks, and non-negative sequence/price/quantity/flag bounds (`MalformedPayloadError`), plus bounded LRU `dedup_key` replay suppression and exchange timestamp preservation on `AngelOneOrderStream`. | `d3b9dce` |
| `OCR-07` | `Medium` | Group 1 & 5 (DoS Guard & Cursor Pagination) | `src/bt_api_angelone/normalization.py`, `src/bt_api_angelone/live_route_driver.py`, `tests/test_ocr07_decimal_and_cursor_ordering.py` | Enforced string-length (`<= 128`) and exponent/magnitude safety bounds in `to_decimal` against exponent-bomb DoS, and implemented homogeneous natural alphanumeric `angelone_fill_id_sort_key` across cursor filtering and `fetch_fills` sorting. | `e2514f4` |
| `OCR-08` | `Medium` | Group 1 (Paper Ledger MTM & Equity Conservation) | `src/bt_api_angelone/_paper_mixin.py`, `src/bt_api_angelone/live_route_driver.py`, `tests/test_ocr08_paper_mtm_equity.py` | Revalued open `_paper_positions` (`mark_price` & `unrealized_pnl`) on `seed_ticker` and conserved liquidation equity (`free + locked + long_market_value + short_unrealized_pnl`) across LONG/SHORT entries, MTM moves, flips, and closes. | `2d38e19` |
| `OCR-09` | `Low` | Group 1 & 2 (ScripMaster & Typed Ports Hygiene) | `src/bt_api_angelone/instrument_rules.py`, `src/bt_api_angelone/typed_ports.py`, `tests/test_ocr09_instrument_rules_and_ports.py` | Wrapped ScripMaster JSON/UTF-8 decode errors in `MalformedPayloadError`, rejected fractional `lotsize` rows, required both valid feed session and healthy attached stream in `AngelOneMarketSessionAdapter`, dynamically bound post-login `feed.client_code` in `AngelOneExecutionIdentityAssuranceAdapter`, and triggered `refresh_and_bump()` on profile HTTP/auth exceptions in `AngelOneAccountSessionAdapter`. | `3efc7c9` |
| `OCR-10` | `Low` | Group 4 & 5 (Packaging & Secret File Hygiene) | `LICENSE`, `.gitignore`, `tests/test_ocr10_packaging_and_hygiene.py` | Added standard MIT `LICENSE` matching `pyproject.toml` and expanded `.gitignore` with `.env`, `*.pem`, `*.key`, `*credentials*.json`, `*secret*.json`, `*tokens*.json` (while exempting `tests/golden/*.json`). | `18eb9af` |

## 4. Mandatory 5-Gate Verification Results (`100%` Green)

All 10 atomic remediation commits (`498d02b..18eb9af`) passed all 5 offline verification gates cleanly:

1. `ruff format --no-cache --check src tests`: **`54 files already formatted` (`0` issues)**
2. `ruff check --no-cache src tests`: **`All checks passed!` (`0` issues)**
3. `mypy --cache-dir=/tmp/mypy_angelone --config-file pyproject.toml src/bt_api_angelone tests`: **`Success: no issues found in 54 source files`**
4. Full L1+L2 `pytest -p no:postgresql -W error::ResourceWarning tests/ -q`: **`62 passed`**
5. Pure L1+L0 `pytest -p no:postgresql -W error::ResourceWarning tests/ -q` (no `bt_api_py`): **`61 passed, 1 skipped`**
6. Branch invariant: all commits landed exclusively on `dev`; `main` remains untouched at `f886aa2`.
