# bt_api_angelone

Angel One SmartAPI (`ANGELONE___STK`) L1 venue provider for `bt_api_base` 1.x (`requires-python = ">=3.11"`, `src/` layout, single `[project.entry-points."bt_api.providers"]` entry point).

## Key Architecture & Regulatory Capabilities

- **Single Provider Entry Point**: `angelone = "bt_api_angelone.manifest:build_manifest"` (`VenuePluginManifest`, zero `bt_api_py` reverse imports in `src/`).
- **Real HTTP REST Transport (`AngelOneRequestDataStock`)**: Covers all 34 official SmartAPI REST endpoints (`loginByPassword`, `generateTokens`, `getProfile`, `getRMS`, `logout`, `market/v1/quote/` `LTP`/`OHLC`/`FULL`, `getLtpData`, `getCandleData`, `getOIData`, `placeOrder`, `modifyOrder`, `cancelOrder`, `getOrderBook`, `details/{UniqueOrderID}`, `getTradeBook`, `getPosition`, `convertPosition`, `getHolding`, `getAllHolding`, `searchScrip`, GTT v1 rules, Option Greeks/PCR/OI Buildup/GainersLosers, Margin & Brokerage Calculators, EDIS v1) plus public `OpenAPIScripMaster.json`.
- **WebSocket Streaming 2.0 & Order Status WebSocket**:
  - `AngelOneMarketStream` (`wss://smartapisocket.angelone.in/smart-stream`): Full Little-Endian binary decoder for Mode 1 (`LTP`, 51B), Mode 2 (`QUOTE`, 123B), Mode 3 (`SNAP_QUOTE` Best-5, 379B), and Mode 4 (`DEPTH_20` Best-20 on `NSE_CM`, 443B), `÷ 100` paise / `÷ 1e7` `CDS` price scaling, 30s `"ping"`/`"pong"` + `b"\x00"` keepalive, and 1000-token / 50-token (`DEPTH_20`) session quota guards.
  - `AngelOneOrderStream` (`wss://tns.angelone.in/smart-order-update`): JSON order status updates (`AB00`..`AB11`) with 10s `"ping"`/`"pong"` keepalive.
- **Single-Attempt Write Safety (`AngelOneDirectWriteProvider`)**:
  - Atomic `WriteAdmissionGrant.consume()`, cumulative `9 req/s` order mutation rate limiter, `ordertag < 20` character enforcement (`AB4008`), `ROBO` rejection (`AB2002`), `MCX` `IOC` rejection, dual `orderid` / `uniqueorderid` tracking, and `WriteStatus.EXECUTION_UNKNOWN` classification on post-wire timeouts/5xx or `AB1004`/`AB1007`.
- **Strict Environment Separation**:
  - `environment="live"` (`execution_backend="venue_live"`): Targets `https://apiconnect.angelone.in` (or `https://apiconnect-v2.angelone.in` with `use_ipv6_v2=True`) and requires `options["allow_production_write"] = "true"` for live writes.
  - `environment="paper"`: Isolated local paper execution (`execution_backend="local_paper"`, marked `simulated=True`) or local mock transport (`https://mock.angelone.local`); forbidden from connecting to live Angel One hosts.
  - Broker-hosted `sandbox` / `testnet` / `uat`: **Unavailable** on official Angel One SmartAPI (rejected fail-closed with `ContractError`).
