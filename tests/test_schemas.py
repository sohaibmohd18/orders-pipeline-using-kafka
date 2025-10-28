import json, math
from jsonschema import validate
import pytest

from pathlib import Path

SCHEMA_DIR = Path(__file__).parent.parent / "schemas"

def test_order_schema_valid():
    order_schema = json.loads((SCHEMA_DIR / "order.schema.json").read_text())
    sample = {
        "order_id": "o-1",
        "customer_id": "c-1",
        "amount_usd": 101.0,
        "items": [{"sku": "x", "qty": 1}],
        "payment_method": "card",
        "ts_iso": "2025-01-01T00:00:00Z"
    }
    validate(sample, order_schema)

def test_enriched_schema_valid():
    order_schema = json.loads((SCHEMA_DIR / "order.schema.json").read_text())
    enriched_schema = json.loads((SCHEMA_DIR / "order_enriched.schema.json").read_text())
    base = {
        "order_id": "o-1",
        "customer_id": "c-1",
        "amount_usd": 250.0,
        "items": [{"sku": "x", "qty": 1}],
        "payment_method": "cod",
        "ip_address": "203.0.113.9",
        "ts_iso": "2025-01-01T00:00:00Z"
    }
    enriched = dict(base)
    enriched.update({"risk_score": 0.9, "decision": "reject"})
    validate(enriched, enriched_schema)

