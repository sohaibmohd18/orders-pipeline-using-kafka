import os
import json
import math
import asyncio
from typing import Dict, Any
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from jsonschema import Draft202012Validator
from pathlib import Path

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9092")
RAW_TOPIC = os.getenv("RAW_TOPIC", "orders.raw")
ENRICHED_TOPIC = os.getenv("ENRICHED_TOPIC", "orders.enriched")
SCHEMA_DIR = os.getenv("SCHEMA_DIR", "/app/schemas")
RISK_THRESHOLD = float(os.getenv("RISK_THRESHOLD", "0.7"))

async def run() -> None:
    with open(Path(SCHEMA_DIR) / "order.schema.json") as f:
        order_schema = json.load(f)
    with open(Path(SCHEMA_DIR) / "order_enriched.schema.json") as f:
        enriched_schema = json.load(f)
    v_order = Draft202012Validator(order_schema)
    v_enriched = Draft202012Validator(enriched_schema)

    consumer = AIOKafkaConsumer(
        RAW_TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id="fraud-detector-v1",
        enable_auto_commit=True,
        auto_offset_reset="earliest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    producer = AIOKafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        linger_ms=5,
        acks="all",
        value_serializer=lambda d: json.dumps(d).encode("utf-8"),
        key_serializer=lambda s: str(s).encode("utf-8"),
    )

    await consumer.start()
    await producer.start()
    try:
        async for msg in consumer:
            order = msg.value
            try:
                v_order.validate(order)
            except Exception as e:
                print(f"[WARN] invalid order skipped: {e}")
                continue

            # Toy risk model: large amounts + COD + suspicious IP pattern
            amount = float(order.get("amount_usd", 0))
            pm = order.get("payment_method", "")
            ip = order.get("ip_address", "") or ""

            score = 1/(1+math.exp(-0.001*(amount-100)))  # logistic scaling around $100
            if pm == "cod":
                score += 0.2
            if ip.startswith("203."):
                score += 0.15
            score = max(0.0, min(1.0, score))

            decision = "approve"
            if score >= RISK_THRESHOLD + 0.15:
                decision = "reject"
            elif score >= RISK_THRESHOLD:
                decision = "review"

            enriched = dict(order)
            enriched.update({"risk_score": round(score, 3), "decision": decision})
            try:
                v_enriched.validate(enriched)
            except Exception as e:
                print(f"[ERROR] enriched fails schema: {e}")
                continue

            await producer.send_and_wait(ENRICHED_TOPIC, key=order["order_id"], value=enriched)
            print(f"[OK] processed order {order['order_id']} -> {decision} ({enriched['risk_score']})")
    finally:
        await consumer.stop()
        await producer.stop()

if __name__ == "__main__":
    asyncio.run(run())
