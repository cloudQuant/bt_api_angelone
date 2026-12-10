"""Frozen-safe Angel One SmartAPI Order container (`placeOrder`, `getOrderBook`, `details/*`, WS).

Honors official SmartAPI `Place Order` specification:
`"When an order is successfully placed, the API returns an order_id. The status of the order is
not known at the moment of placing because of the aforementioned reasons."`
When `placeOrder` returns `{"status": true, "data": {"script": "SBIN-EQ", "orderid": "...",
"uniqueorderid": "..."}}` without `orderstatus`, `order_status` maps to `OrderStatus.SUBMITTED`
(NEVER fake `COMPLETED` / `FILLED`).

Also supports WebSocket Order Status (`wss://tns.angelone.in/smart-order-update`) envelopes
carrying `"order-status"` codes `AB01`..`AB11` and `"orderData"`.
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.orders.order import OrderData, OrderStatus

from bt_api_angelone.containers._helpers import (
    decode_angelone_json,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
)

__all__ = [
    "AngelOneOrderData",
    "WS_ORDER_STATUS_CODE_MAP",
    "extract_angelone_order_row",
    "map_angelone_container_order_status",
]

# Official WebSocket Order Status codes (`AB00`..`AB11`)
WS_ORDER_STATUS_CODE_MAP: dict[str, str] = {
    "AB01": "open",
    "AB02": "cancelled",
    "AB03": "rejected",
    "AB04": "modified",
    "AB05": "complete",
    "AB06": "after market order req received",
    "AB07": "cancelled after market order",
    "AB08": "modify after market order req received",
    "AB09": "open pending",
    "AB10": "trigger pending",
    "AB11": "modify pending",
}

_ANGELONE_CONTAINER_STATUS_MAP: dict[str, OrderStatus] = {
    "SUBMITTED": OrderStatus.SUBMITTED,
    "PENDING": OrderStatus.SUBMITTED,
    "OPEN PENDING": OrderStatus.SUBMITTED,
    "PUT ORDER REQ RECEIVED": OrderStatus.SUBMITTED,
    "VALIDATION PENDING": OrderStatus.SUBMITTED,
    "MODIFY PENDING": OrderStatus.SUBMITTED,
    "CANCEL PENDING": OrderStatus.ACCEPTED,
    "TRIGGER PENDING": OrderStatus.ACCEPTED,
    "AFTER MARKET ORDER REQ RECEIVED": OrderStatus.SUBMITTED,
    "MODIFY AFTER MARKET ORDER REQ RECEIVED": OrderStatus.SUBMITTED,
    "OPEN": OrderStatus.ACCEPTED,
    "MODIFIED": OrderStatus.ACCEPTED,
    "NEW": OrderStatus.ACCEPTED,
    "PARTIALLY EXECUTED": OrderStatus.PARTIAL,
    "PARTIALLY FILLED": OrderStatus.PARTIAL,
    "PARTIAL": OrderStatus.PARTIAL,
    "COMPLETE": OrderStatus.COMPLETED,
    "COMPLETED": OrderStatus.COMPLETED,
    "EXECUTED": OrderStatus.COMPLETED,
    "FILLED": OrderStatus.COMPLETED,
    "TRADED": OrderStatus.COMPLETED,
    "CANCELLED": OrderStatus.CANCELED,
    "CANCELED": OrderStatus.CANCELED,
    "CANCELLED AFTER MARKET ORDER": OrderStatus.CANCELED,
    "REJECTED": OrderStatus.REJECTED,
    "EXPIRED": OrderStatus.EXPIRED,
}


def map_angelone_container_order_status(
    raw_status: Any,
    *,
    ws_status_code: str | None = None,
    is_place_ack: bool = False,
    filled_qty: float | None = None,
    total_qty: float | None = None,
) -> OrderStatus:
    text = str(raw_status or "").strip().upper()
    if not text and ws_status_code:
        mapped = WS_ORDER_STATUS_CODE_MAP.get(ws_status_code.strip().upper(), "")
        text = mapped.upper()
    if not text:
        base = OrderStatus.SUBMITTED if is_place_ack else OrderStatus.UNKNOWN
    else:
        base = _ANGELONE_CONTAINER_STATUS_MAP.get(text, OrderStatus.UNKNOWN)

    if base in {OrderStatus.ACCEPTED, OrderStatus.SUBMITTED} and (
        filled_qty is not None and filled_qty > 0.0
    ):
        if total_qty is not None and total_qty > 0.0 and filled_qty >= total_qty:
            return OrderStatus.COMPLETED
        return OrderStatus.PARTIAL
    return base


def extract_angelone_order_row(
    raw: Any,
    *,
    target_order_id: str | None = None,
) -> tuple[Mapping[str, Any], str | None]:
    """Extract `(order_row, ws_order_status_code)` from REST or Order Status WS payload."""
    if isinstance(raw, list | tuple):
        rows = [r for r in raw if isinstance(r, Mapping)]
        ws_code: str | None = None
    elif isinstance(raw, Mapping):
        if isinstance(raw.get("orderData"), Mapping):
            ws_code = str(raw.get("order-status") or "").strip().upper() or None
            return dict(raw["orderData"]), ws_code
        data_val = raw.get("data")
        if isinstance(data_val, list | tuple):
            rows = [r for r in data_val if isinstance(r, Mapping)]
            ws_code = None
        elif isinstance(data_val, Mapping):
            return dict(data_val), None
        else:
            return raw, None
    else:
        return {}, None

    if not rows:
        return {}, ws_code
    if target_order_id:
        want = target_order_id.strip()
        for row in rows:
            oid = str(row.get("orderid") or "").strip()
            uoid = str(row.get("uniqueorderid") or "").strip()
            if want in {oid, uoid}:
                return row, ws_code
        return {}, ws_code
    return rows[0], ws_code


class AngelOneOrderData(OrderData):
    """Frozen-safe Angel One SmartAPI order container."""

    def __init__(
        self,
        order_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        target_order_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(order_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "ANGELONE"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._target_order_id = target_order_id
        self.unique_order_id: str | None = None
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.order_data = decode_angelone_json(
                self.order_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row, ws_code = extract_angelone_order_row(
            self.order_data, target_order_id=self._target_order_id
        )
        is_place_ack = bool(
            (row.get("orderid") or row.get("uniqueorderid"))
            and "orderstatus" not in row
            and "status" not in row
            and ws_code is None
        )

        exch = str(row.get("exchange") or "").strip().upper()
        token = row.get("symboltoken")
        self.order_exchange_id = exch or None
        self.order_symbol_name = (
            f"{exch}:{token}"
            if exch and token not in (None, "", "null")
            else str(row.get("tradingsymbol") or row.get("script") or self.symbol_name)
        )
        self.order_id = str(row.get("orderid") or row.get("uniqueorderid") or "").strip() or None
        self.unique_order_id = str(row.get("uniqueorderid") or "").strip() or None
        tag_val = str(row.get("ordertag") or "").strip()
        self.client_order_id = tag_val or None

        side_raw = str(row.get("transactiontype") or "").strip().upper()
        self.order_side = side_raw if side_raw in {"BUY", "SELL"} else None

        otype_raw = str(row.get("ordertype") or "").strip().upper()
        self.order_type = otype_raw or None
        self.origin_order_type = str(row.get("producttype") or "").strip().upper() or None
        self.order_time_in_force = str(row.get("duration") or "").strip().upper() or None

        self.order_size = opt_decimal_float(row.get("quantity"))
        self.executed_qty = opt_decimal_float(row.get("filledshares"))
        self.order_price = opt_decimal_float(row.get("price"))
        self.order_avg_price = opt_decimal_float(row.get("averageprice"))
        self.stop_loss_trigger_price = opt_decimal_float(row.get("triggerprice"))
        raw_st = row.get("orderstatus") if row.get("orderstatus") is not None else row.get("status")
        self.order_status = map_angelone_container_order_status(
            raw_st,
            ws_status_code=ws_code,
            is_place_ack=is_place_ack,
            filled_qty=self.executed_qty,
            total_qty=self.order_size,
        )
        self.server_time = parse_epoch_seconds(
            row.get("exchorderupdatetime") or row.get("updatetime") or row.get("exchtime")
        )
        self.has_been_init_data = True
        return self

    def get_unique_order_id(self) -> str | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.unique_order_id

    def get_all_data(self) -> dict[str, Any]:
        data = dict(super().get_all_data())
        data["unique_order_id"] = self.unique_order_id
        return data
