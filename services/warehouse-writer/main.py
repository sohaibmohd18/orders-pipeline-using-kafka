import os
import json
import asyncio
from aiokafka import AIOKafkaConsumer
import psycopg
from typing import Any, Dict

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9092")
ENRICHED_TOPIC = os.getenv("ENRICHED_TOPIC", "orders.enriched")

PGHOST=os.getenv("PGHOST", "postgres")
PGPORT=os.getenv("PGPORT", "5432")
PGUSER=os.getenv("PGUSER", "demo")
PGPASSWORD=os.getenv("PGPASSWORD", "demo")
PGDATABASE=os.getenv("PGDATABASE", "demo")

DDL = '''
CREATE TABLE IF NOT EXISTS orders_enriched (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    amount_usd NUMERIC NOT NULL,
    items JSONB NOT NULL,
    payment_method TEXT NOT NULL,
    ip_address TEXT,
    ts_iso TEXT NOT NULL,
    risk_score NUMERIC NOT NULL,
    decision TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_orders_enriched_order_id ON orders_enriched(order_id);
'''

async def main() -> None:
    # Prepare DB connection and table
    conn = psycopg.connect(
        host=PGHOST, port=PGPORT, user=PGUSER, password=PGPASSWORD, dbname=PGDATABASE, autocommit=True
    )
    with conn.cursor() as cur:
        cur.execute(DDL)

    consumer = AIOKafkaConsumer(
        ENRICHED_TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id="warehouse-writer-v1",
        enable_auto_commit=True,
        auto_offset_reset="earliest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    await consumer.start()
    try:
        async for msg in consumer:
            e = msg.value
            with conn.cursor() as cur:
                cur.execute(
                    '''
                    INSERT INTO orders_enriched (order_id, customer_id, amount_usd, items, payment_method, ip_address, ts_iso, risk_score, decision)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ''',
                    (
                        e["order_id"],
                        e["customer_id"],
                        e["amount_usd"],
                        json.dumps(e["items"]),
                        e["payment_method"],
                        e.get("ip_address"),
                        e["ts_iso"],
                        e["risk_score"],
                        e["decision"],
                    )
                )
            print(f"[DB] stored order {e['order_id']} ({e['decision']}, {e['risk_score']})")
    finally:
        await consumer.stop()
        conn.close()

if __name__ == "__main__":
    asyncio.run(main())
