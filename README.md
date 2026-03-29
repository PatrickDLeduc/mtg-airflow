# 🃏 MTG Commander Price Alert Pipeline

An Apache Airflow pipeline that tracks daily prices of Magic: The Gathering Commander staples, computes price movement deltas, and sends Telegram alerts when cards breach configurable thresholds.

Built as a weekend project to learn Airflow orchestration concepts — DAGs, XCom, BranchPythonOperator, and multi-service Docker Compose environments.

---

## Architecture

```mermaid
graph LR
    A[Scryfall API] -->|fetch 20 cards| B[fetch_prices]
    B -->|XCom| C[stage_to_postgres]
    C -->|INSERT| D[(PostgreSQL<br/>card_prices)]
    D --> E[compute_deltas]
    E -->|INSERT| F[(PostgreSQL<br/>price_deltas)]
    F --> G{check_thresholds}
    G -->|cards breached| H[send_telegram_alert]
    G -->|all normal| I[skip_notification]
    H --> J[📱 Telegram Bot]
```

### DAG Structure

```
fetch_prices → stage_to_postgres → compute_deltas → check_thresholds ──┐
                                                                        ├→ send_telegram_alert
                                                                        └→ skip_notification
```

| Task | Operator | What it does |
|------|----------|--------------|
| `fetch_prices` | PythonOperator | Hits the Scryfall API for each card in the watchlist, pushes price data via XCom |
| `stage_to_postgres` | PythonOperator | Inserts daily price snapshots into the `card_prices` fact table |
| `compute_deltas` | PythonOperator | Computes 1-day % change and 7-day rolling average deviation per card |
| `check_thresholds` | **BranchPythonOperator** | Evaluates alert rules and dynamically routes to the correct downstream task |
| `send_telegram_alert` | PythonOperator | Formats and sends a Telegram message with price-alerting cards |
| `skip_notification` | EmptyOperator | No-op terminal node for the "no alerts" branch |

---

## Tech Stack

- **Apache Airflow 2.10** — workflow orchestration (LocalExecutor)
- **PostgreSQL 15** — two instances: Airflow metadata + application data
- **Docker Compose** — containerized local environment (5 services)
- **Scryfall API** — MTG card price data (free, rate-limited)
- **Telegram Bot API** — alert delivery
- **Python** — psycopg2, requests

---

## Screenshots

<!-- Replace these with your actual screenshots -->

| Airflow DAG Graph | Telegram Alert |
|---|---|
| ![DAG Graph](screenshots/dag_graph.png) | ![Telegram](screenshots/telegram_alert.png) |

| DAG Grid View | Task Log |
|---|---|
| ![Grid](screenshots/dag_grid.png) | ![Log](screenshots/task_log.png) |

---

## Quick Start

### Prerequisites

- Docker Desktop (WSL2 backend, 4GB+ RAM allocated)
- A Telegram bot token ([create one via BotFather](https://t.me/BotFather))

### 1. Clone and set up

```bash
git clone git@github.com:PatrickDLeduc/mtg-airflow.git
cd mtg-airflow
mkdir -p logs plugins include
```

### 2. Initialize Airflow (one-time)

```bash
docker compose up airflow-init
```

Wait for `Airflow init complete!`, then:

```bash
docker compose up -d
```

### 3. Resolve Scryfall IDs

The watchlist ships with placeholder IDs. Resolve them to real Scryfall UUIDs:

```bash
docker compose exec airflow-scheduler python /opt/airflow/include/resolve_scryfall_ids.py
```

### 4. Configure Telegram

Open [http://localhost:8080](http://localhost:8080) (login: `admin` / `admin`).

Go to **Admin → Variables** and add:

| Key | Value |
|-----|-------|
| `telegram_bot_token` | Your BotFather token |
| `telegram_chat_id` | Your chat ID ([how to find it](https://api.telegram.org/bot<TOKEN>/getUpdates)) |

### 5. Trigger the DAG

In the Airflow UI, find `mtg_price_alert`, unpause it, and click ▶ **Trigger DAG**.

---

## Database Schema

Two Postgres instances run in Docker Compose — one for Airflow internals, one for app data.

**App database** (`mtg-app-db` on port 5434):

| Table | Purpose |
|-------|---------|
| `watchlist` | Cards to track (20 Commander staples, editable) |
| `card_prices` | Daily price snapshots — one row per card per run |
| `price_deltas` | Computed deltas: 1-day % change + 7-day avg deviation |

Connect from your host: `psql -h localhost -p 5434 -U mtg -d mtg_prices`

---

## Alert Logic

The pipeline fires a Telegram alert when any card in the watchlist meets either condition:

- **Daily spike/crash:** 1-day price change exceeds **±10%**
- **Trend deviation:** Current price deviates more than **±20%** from its 7-day rolling average

Both thresholds are configurable in `dags/mtg_price_alert.py`.

---

## Project Structure

```
mtg-airflow/
├── dags/
│   └── mtg_price_alert.py      # The DAG — all 5 tasks defined here
├── include/
│   ├── db.py                    # Shared database connection utilities
│   ├── resolve_scryfall_ids.py  # One-time: resolve placeholder → real Scryfall IDs
│   └── seed_test_prices.py      # Test helper: insert fake prices to trigger alerts
├── init-db/
│   └── 01_create_tables.sql     # App DB schema + watchlist seed data
├── screenshots/                 # Airflow UI + Telegram screenshots
├── .env                         # AIRFLOW_UID (not sensitive)
├── .gitignore
├── docker-compose.yaml          # Full stack: 2x Postgres, webserver, scheduler, triggerer
└── README.md
```

---

## Key Airflow Concepts Demonstrated

- **DAG as code** — the entire pipeline is defined in a single Python file with explicit task dependencies
- **XCom** — inter-task data passing (fetch_prices pushes price data, stage_to_postgres pulls it)
- **BranchPythonOperator** — conditional execution: the DAG dynamically routes to either the alert or skip path based on runtime data
- **Operator types** — PythonOperator for custom logic, EmptyOperator as a no-op terminal node
- **Docker Compose orchestration** — 5 services (2x Postgres, webserver, scheduler, triggerer) with health checks and volume mounts
- **Separation of concerns** — Airflow metadata DB vs. application data DB, shared utilities in `include/`

---

## Stopping / Resetting

```bash
# Stop all containers
docker compose down

# Full reset (deletes all data + volumes)
docker compose down --volumes --remove-orphans
```

---

## Future Enhancements

- Backfill task to pull 30 days of price history from Scryfall bulk data on first run
- Airflow Connection object for the app DB instead of hardcoded credentials
- Streamlit dashboard reading from `card_prices` for price trend visualization
- Additional alert channels (Discord webhook, email)
