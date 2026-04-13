# XRP-USD Live Trade Pipeline

Real-time crypto streaming pipeline: Coinbase WebSocket → RabbitMQ → PostgreSQL → dbt → DuckDB (Ducklake) → Metabase

```
Coinbase WS ──► RabbitMQ ──► Consumer ──► bronze.raw_trades (Postgres)
                                               │
                                            dbt run
                                               │
                               ┌───────────────┼───────────────┐
                          silver.stg_trades     │        gold.xrp_1min_metrics
                                               │
                                         lakehouse.py
                                               │
                                     DuckDB (Ducklake)
                                               │
                                           Metabase
```

---

## Prerequisites

- Docker Desktop running
- `uv` installed (`uv --version`)

---

## Setup

### 1. Clone and install dependencies

```bash
uv sync
```

### 2. Configure environment

```bash
cp .env.example .env
```

`.env` values (defaults match `docker-compose.yml`):

```env
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=crypto_db
POSTGRES_USER=crypto_user
POSTGRES_PASSWORD=crypto_pass

RABBITMQ_HOST=localhost
RABBITMQ_PORT=5672
RABBITMQ_USER=guest
RABBITMQ_PASSWORD=guest
QUEUE_NAME=xrp_trades
```

### 3. Start Docker services

```bash
docker compose up -d
```

Confirm healthy:
- RabbitMQ management UI: http://localhost:15672 (guest / guest)
- Metabase: http://localhost:3000

Postgres initializes with `sql/init_bronze.sql` on first start, creating `bronze`, `silver`, and `gold` schemas.

---

## Running the Pipeline

```bash
uv run python main.py
```

This starts the producer and consumer concurrently:
- **Producer** — subscribes to `XRP-USD market_trades` on the Coinbase WebSocket and publishes raw JSON to RabbitMQ
- **Consumer** — drains RabbitMQ and batch-inserts individual trades into `bronze.raw_trades`

Stop with `Ctrl+C`. RabbitMQ queue is durable — messages persist across restarts.

---

## dbt (Day 3)

```bash
cd dbt_project
uv run dbt debug          # confirm Postgres connection
uv run dbt run --full-refresh
uv run dbt test
uv run dbt run            # incremental after initial load
```

Models:
- `silver/stg_trades` — extracts and types all fields from JSONB, deduplicates on `trade_id`
- `gold/xrp_1min_metrics` — 1-minute VWAP, volume, high/low, buy/sell counts

---

## Lakehouse Export (Day 4)

Runs automatically every 60 seconds when `main.py` is running. Upserts Gold data from Postgres into DuckDB Ducklake.

```bash
ls lakehouse/           # crypto.ducklake + crypto.ducklake.files/*.parquet
```

---

## Metabase Dashboard (Day 4)

1. Open http://localhost:3000 and complete setup wizard
2. Connect to PostgreSQL: host `postgres`, port `5432`, database `crypto_db`
3. Build charts against `gold.xrp_1min_metrics`:
   - Line: `window_start` vs `vwap`
   - Bar: `window_start` vs `total_volume`
   - Stacked Bar: `buy_count` vs `sell_count`
4. Set dashboard auto-refresh to 60 seconds

---

## Fault Tolerance

```bash
docker compose stop postgres   # queue depth rises in RabbitMQ UI
docker compose start postgres  # consumer reconnects and drains backlog
```

Both producer and consumer reconnect automatically with a 5-second retry loop.

---

## Project Structure

```
.
├── docker-compose.yml
├── main.py                        # asyncio entrypoint
├── sql/
│   └── init_bronze.sql            # medallion schemas + raw_trades table
├── src/coinbase/
│   ├── producer.py                # Coinbase WS → RabbitMQ
│   ├── consumer.py                # RabbitMQ → bronze.raw_trades
│   └── lakehouse.py               # Gold → DuckDB Ducklake (Day 4)
├── dbt_project/                   # silver + gold models (Day 3)
└── lakehouse/                     # Parquet files on disk (Day 4)
```

---

## Medallion Architecture

| Layer | Location | Content |
|-------|----------|---------|
| Bronze | `postgres/bronze.raw_trades` | Raw JSONB as received from Coinbase |
| Silver | `postgres/silver.stg_trades` | Parsed, typed, deduplicated trades |
| Gold | `postgres/gold.xrp_1min_metrics` | 1-min VWAP, volume, buy/sell counts |
| Lakehouse | `lakehouse/crypto.ducklake` | Parquet snapshots via DuckDB Ducklake |
