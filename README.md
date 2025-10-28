# Kafka E2E: Orders Pipeline (Redpanda + FastAPI + Python Consumers + Postgres)


**What it shows**
- Event ingestion via an HTTP API (`order-api`) → Kafka (Redpanda)
- Real‑time enrichment (`fraud-detector`) → produces `orders.enriched`
- Warehousing sink (`warehouse-writer`) → Postgres (OLTP-like store for demo)
- Structured contracts with JSON Schema & validation
- Local developer UX: one‑command `docker compose up`
- Observability: Redpanda Console
- Tests (pytest) and CI (GitHub Actions)
- Typed, linted Python (ruff + mypy ready)
- Twelve‑Factor config via `.env`

> Uses **Redpanda** (Kafka API compatible, no ZooKeeper) for a smooth local DX. Swap to Apache Kafka by changing the `docker-compose.yml` `broker` service and the bootstrap URLs.

## Architecture

```
[HTTP client] -> FastAPI /orders
                 | validates JSON schema
                 v
           Kafka topic: orders.raw  ---->  fraud-detector (consumer)
                                              | simple rules
                                              v
                                  Kafka topic: orders.enriched  ----> warehouse-writer (consumer)
                                                                             |
                                                                             v
                                                                         Postgres (table orders_enriched)

Redpanda Console gives a web UI to inspect topics & messages.
```

## Quickstart

1) Prereqs: Docker + Docker Compose, Python 3.10+ (only if running apps outside containers).  
2) Copy this repo, then create your `.env` from `.env.example` (values are fine as defaults).  
3) Start the stack:

```bash
docker compose up -d --build
```

4) Send a test order:

```bash
curl -X POST http://localhost:8080/orders   -H 'Content-Type: application/json'   -d '{
    "order_id": "o-1001",
    "customer_id": "c-42",
    "amount_usd": 129.50,
    "items": [{"sku": "ABC-1", "qty": 2}],
    "payment_method": "card",
    "ip_address": "203.0.113.5",
    "ts_iso": "2025-01-01T12:00:00Z"
  }'
```

5) Explore Redpanda Console at http://localhost:8081 (topics `orders.raw` and `orders.enriched`).  
6) Check Postgres sink (warehouse-writer) results:

```bash
docker compose exec postgres psql -U demo -d demo -c "SELECT order_id, risk_score, decision FROM orders_enriched ORDER BY created_at DESC LIMIT 5;"
```

## Topics

- `orders.raw` – validated events from `order-api`
- `orders.enriched` – output from `fraud-detector` (adds `risk_score` + `decision`)

## Schemas

JSON Schemas in `schemas/` are enforced in `order-api` at ingress and rechecked downstream.

## Testing

```bash
pip install -r requirements-dev.txt
pytest -q
```

## CI

GitHub Actions workflow `.github/workflows/ci.yml` runs lint & tests on PRs.

## Swap Redpanda for Apache Kafka (optional)

- Replace the `broker` service with an Apache Kafka image running KRaft.
- Keep bootstrap servers env var `KAFKA_BOOTSTRAP_SERVERS` consistent across services.

