import os
import json
import asyncio
from pathlib import Path
from typing import Any, Dict
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from aiokafka import AIOKafkaProducer
from jsonschema import validate, Draft202012Validator
from jsonschema.exceptions import ValidationError

SCHEMA_DIR = os.getenv("SCHEMA_DIR", "/app/schemas")
RAW_TOPIC = os.getenv("RAW_TOPIC", "orders.raw")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9092")

app = FastAPI(title="Order API", version="1.0.0")

class Health(BaseModel):
    status: str

producer: AIOKafkaProducer | None = None
order_schema: Dict[str, Any] = {}

@app.on_event("startup")
async def startup() -> None:
    global producer, order_schema
    with open(Path(SCHEMA_DIR) / "order.schema.json") as f:
        order_schema = json.load(f)
    producer = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP, linger_ms=5, acks="all")
    await producer.start()

@app.on_event("shutdown")
async def shutdown() -> None:
    global producer
    if producer:
        await producer.stop()

@app.get("/health", response_model=Health)
async def health() -> Health:
    return Health(status="ok")

@app.post("/orders")
async def create_order(payload: Dict[str, Any]) -> Dict[str, Any]:
    try:
        Draft202012Validator(order_schema).validate(payload)
    except ValidationError as ex:
        raise HTTPException(status_code=400, detail=f"Invalid order: {ex.message}")
    assert producer is not None
    value = json.dumps(payload).encode("utf-8")
    await producer.send_and_wait(RAW_TOPIC, value=value, key=str(payload["order_id"]).encode("utf-8"))
    return {"status": "accepted", "topic": RAW_TOPIC, "order_id": payload["order_id"]}
