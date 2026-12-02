"""Deterministic E-Commerce Orders CDC event generator and schema validator."""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import Any

VALID_OPERATIONS = ("INSERT", "UPDATE", "DELETE")
VALID_SCENARIOS = ("initial_load", "updates_and_deletes", "out_of_order_late_events", "full_demo")
REQUIRED_CDC_COLUMNS = (
    "order_id",
    "customer_id",
    "product_sku",
    "order_status",
    "quantity",
    "unit_price_usd",
    "shipping_region",
    "op",
    "sequence_num",
    "event_timestamp",
)


def build_initial_load_events() -> list[dict[str, Any]]:
    """Return 5 initial INSERT order events (sequence_num 1..5)."""
    return [
        {
            "order_id": "ORD-1001",
            "customer_id": "CUST-501",
            "product_sku": "SKU-LAPTOP-PRO",
            "order_status": "CREATED",
            "quantity": 1,
            "unit_price_usd": 1499.00,
            "shipping_region": "US-WEST",
            "op": "INSERT",
            "sequence_num": 1,
            "event_timestamp": "2026-11-28T10:00:00Z",
        },
        {
            "order_id": "ORD-1002",
            "customer_id": "CUST-502",
            "product_sku": "SKU-HEADPHONES",
            "order_status": "CREATED",
            "quantity": 2,
            "unit_price_usd": 199.50,
            "shipping_region": "US-EAST",
            "op": "INSERT",
            "sequence_num": 2,
            "event_timestamp": "2026-11-28T10:01:00Z",
        },
        {
            "order_id": "ORD-1003",
            "customer_id": "CUST-503",
            "product_sku": "SKU-MONITOR-4K",
            "order_status": "PROCESSING",
            "quantity": 1,
            "unit_price_usd": 549.00,
            "shipping_region": "EU-WEST",
            "op": "INSERT",
            "sequence_num": 3,
            "event_timestamp": "2026-11-28T10:02:00Z",
        },
        {
            "order_id": "ORD-1004",
            "customer_id": "CUST-504",
            "product_sku": "SKU-KEYBOARD-MECH",
            "order_status": "CREATED",
            "quantity": 1,
            "unit_price_usd": 149.00,
            "shipping_region": "US-CENTRAL",
            "op": "INSERT",
            "sequence_num": 4,
            "event_timestamp": "2026-11-28T10:03:00Z",
        },
        {
            "order_id": "ORD-1005",
            "customer_id": "CUST-505",
            "product_sku": "SKU-DOCK-USBC",
            "order_status": "SHIPPED",
            "quantity": 3,
            "unit_price_usd": 89.00,
            "shipping_region": "AP-SOUTH",
            "op": "INSERT",
            "sequence_num": 5,
            "event_timestamp": "2026-11-28T10:04:00Z",
        },
    ]


def build_updates_and_deletes_events() -> list[dict[str, Any]]:
    """Return UPDATEs (ORD-1001..1003), DELETE (ORD-1004), and new INSERT (ORD-1006)."""
    return [
        {
            "order_id": "ORD-1001",
            "customer_id": "CUST-501",
            "product_sku": "SKU-LAPTOP-PRO",
            "order_status": "PROCESSING",
            "quantity": 2,
            "unit_price_usd": 1499.00,
            "shipping_region": "US-WEST",
            "op": "UPDATE",
            "sequence_num": 6,
            "event_timestamp": "2026-11-28T10:10:00Z",
        },
        {
            "order_id": "ORD-1002",
            "customer_id": "CUST-502",
            "product_sku": "SKU-HEADPHONES",
            "order_status": "SHIPPED",
            "quantity": 2,
            "unit_price_usd": 199.50,
            "shipping_region": "US-EAST",
            "op": "UPDATE",
            "sequence_num": 7,
            "event_timestamp": "2026-11-28T10:11:00Z",
        },
        {
            "order_id": "ORD-1003",
            "customer_id": "CUST-503",
            "product_sku": "SKU-MONITOR-4K",
            "order_status": "SHIPPED",
            "quantity": 1,
            "unit_price_usd": 549.00,
            "shipping_region": "EU-WEST",
            "op": "UPDATE",
            "sequence_num": 8,
            "event_timestamp": "2026-11-28T10:12:00Z",
        },
        {
            "order_id": "ORD-1004",
            "customer_id": "CUST-504",
            "product_sku": "SKU-KEYBOARD-MECH",
            "order_status": "CANCELLED",
            "quantity": 1,
            "unit_price_usd": 149.00,
            "shipping_region": "US-CENTRAL",
            "op": "DELETE",
            "sequence_num": 9,
            "event_timestamp": "2026-11-28T10:13:00Z",
        },
        {
            "order_id": "ORD-1006",
            "customer_id": "CUST-506",
            "product_sku": "SKU-WEBCAM-HD",
            "order_status": "CREATED",
            "quantity": 4,
            "unit_price_usd": 129.00,
            "shipping_region": "US-WEST",
            "op": "INSERT",
            "sequence_num": 10,
            "event_timestamp": "2026-11-28T10:14:00Z",
        },
    ]


def build_out_of_order_events() -> list[dict[str, Any]]:
    """Return a stale late-arriving UPDATE for ORD-1001 (seq=5 < seq=6) plus a newer UPDATE for ORD-1003 (seq=11)."""
    return [
        {
            "order_id": "ORD-1001",
            "customer_id": "CUST-501",
            "product_sku": "SKU-LAPTOP-PRO",
            "order_status": "PENDING_PAYMENT",
            "quantity": 1,
            "unit_price_usd": 1499.00,
            "shipping_region": "US-WEST",
            "op": "UPDATE",
            "sequence_num": 5,
            "event_timestamp": "2026-11-28T10:05:00Z",
        },
        {
            "order_id": "ORD-1003",
            "customer_id": "CUST-503",
            "product_sku": "SKU-MONITOR-4K",
            "order_status": "DELIVERED",
            "quantity": 1,
            "unit_price_usd": 549.00,
            "shipping_region": "EU-WEST",
            "op": "UPDATE",
            "sequence_num": 11,
            "event_timestamp": "2026-11-28T10:20:00Z",
        },
    ]


def generate_cdc_batch(scenario: str) -> list[dict[str, Any]]:
    """Generate a deterministic CDC event batch for the requested scenario."""
    if scenario == "initial_load":
        return build_initial_load_events()
    if scenario == "updates_and_deletes":
        return build_updates_and_deletes_events()
    if scenario == "out_of_order_late_events":
        return build_out_of_order_events()
    if scenario == "full_demo":
        return (
            build_initial_load_events()
            + build_updates_and_deletes_events()
            + build_out_of_order_events()
        )
    raise ValueError(f"Unsupported batch_scenario '{scenario}'. Must be one of: {VALID_SCENARIOS}.")


def validate_cdc_events(events: Sequence[dict[str, Any]]) -> None:
    """Validate that all CDC events satisfy the required schema and domain constraints."""
    if not events:
        raise ValueError("CDC event batch cannot be empty.")

    for idx, event in enumerate(events):
        missing = [col for col in REQUIRED_CDC_COLUMNS if col not in event]
        if missing:
            raise ValueError(f"Event at index {idx} is missing required columns: {missing}")

        if event["op"] not in VALID_OPERATIONS:
            raise ValueError(f"Event at index {idx} has invalid op '{event['op']}'; expected {VALID_OPERATIONS}.")

        seq = event["sequence_num"]
        if not isinstance(seq, int) or isinstance(seq, bool) or seq <= 0:
            raise ValueError(f"Event at index {idx} has invalid sequence_num '{seq}'; expected positive integer.")

        if event["quantity"] < 0 or event["unit_price_usd"] < 0:
            raise ValueError(f"Event at index {idx} has negative quantity or unit_price_usd.")


def serialize_events_ndjson(events: Sequence[dict[str, Any]]) -> str:
    """Serialize validated CDC events to newline-delimited JSON (NDJSON)."""
    validate_cdc_events(events)
    return "\n".join(json.dumps(event, separators=(",", ":")) for event in events) + "\n"
