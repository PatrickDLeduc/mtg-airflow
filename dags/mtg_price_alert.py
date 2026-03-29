"""
MTG Commander Price Alert Pipeline
===================================
Daily DAG that fetches prices for Commander staples from the Scryfall API,
stores price history in Postgres, computes daily and 7-day deltas, and
sends a Telegram alert when any card breaches a price movement threshold.

DAG structure:
    fetch_prices → stage_to_postgres → compute_deltas → check_thresholds →─┐
                                                                            ├→ send_telegram_alert
                                                                            └→ skip_notification
"""

import sys
import time
import json
import logging
from datetime import datetime, timedelta
from decimal import Decimal

import requests
import psycopg2

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.models import Variable

# ---------------------------------------------------------------------------
# Make the include/ directory importable so we can use our db module
# ---------------------------------------------------------------------------
sys.path.insert(0, "/opt/airflow/include")
from db import get_db_cursor, get_db_connection

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
SCRYFALL_CARD_URL = "https://api.scryfall.com/cards/{scryfall_id}"
SCRYFALL_DELAY = 0.15  # seconds between API calls (respect rate limit)

# Alert thresholds (percentage)
THRESHOLD_1D = 10.0  # alert if 1-day change exceeds ±10%
THRESHOLD_7D = 20.0  # alert if deviation from 7-day avg exceeds ±20%

TELEGRAM_API = "https://api.telegram.org/bot{token}/sendMessage"


# ===========================================================================
# Task 1: Fetch prices from Scryfall API
# ===========================================================================
def fetch_prices(**context):
    """
    Reads the watchlist from Postgres, hits the Scryfall API for each card,
    and pushes the price data to XCom for the next task.
    """
    prices = []

    with get_db_cursor() as cur:
        cur.execute("SELECT scryfall_id, card_name FROM watchlist;")
        watchlist = cur.fetchall()

    logger.info(f"Fetching prices for {len(watchlist)} cards...")

    for scryfall_id, card_name in watchlist:
        url = SCRYFALL_CARD_URL.format(scryfall_id=scryfall_id)
        resp = requests.get(url)

        if resp.status_code == 200:
            data = resp.json()
            price_usd = data.get("prices", {}).get("usd")
            price_usd_foil = data.get("prices", {}).get("usd_foil")

            prices.append({
                "scryfall_id": scryfall_id,
                "card_name": card_name,
                "set_code": data.get("set"),
                "price_usd": float(price_usd) if price_usd else None,
                "price_usd_foil": float(price_usd_foil) if price_usd_foil else None,
            })
            logger.info(f"  ✅ {card_name}: ${price_usd}")
        else:
            logger.warning(f"  ❌ {card_name}: HTTP {resp.status_code}")

        time.sleep(SCRYFALL_DELAY)

    logger.info(f"Fetched {len(prices)} prices successfully.")

    # Push to XCom — the next task will pull this
    context["ti"].xcom_push(key="prices", value=prices)


# ===========================================================================
# Task 2: Stage prices into Postgres
# ===========================================================================
def stage_to_postgres(**context):
    """
    Pulls price data from XCom and inserts it into the card_prices table.
    Each run adds a new snapshot row per card — this builds the price history.
    """
    prices = context["ti"].xcom_pull(task_ids="fetch_prices", key="prices")

    if not prices:
        logger.warning("No prices received from XCom. Skipping insert.")
        return

    insert_sql = """
        INSERT INTO card_prices (scryfall_id, card_name, set_code, price_usd, price_usd_foil, fetched_at)
        VALUES (%s, %s, %s, %s, %s, NOW())
    """

    with get_db_cursor() as cur:
        for p in prices:
            cur.execute(insert_sql, (
                p["scryfall_id"],
                p["card_name"],
                p["set_code"],
                p["price_usd"],
                p["price_usd_foil"],
            ))

    logger.info(f"Inserted {len(prices)} price records into card_prices.")


# ===========================================================================
# Task 3: Compute price deltas
# ===========================================================================
def compute_deltas(**context):
    """
    Computes 1-day % change and 7-day average deviation for each card.
    Writes results to the price_deltas table.

    Logic:
    - latest: most recent price per card (from today's fetch)
    - previous: most recent price BEFORE today (yesterday or earlier)
    - avg_7d: average of all prices in the last 7 days
    """
    delta_sql = """
        WITH latest AS (
            SELECT DISTINCT ON (scryfall_id)
                scryfall_id, card_name, price_usd, fetched_at
            FROM card_prices
            WHERE price_usd IS NOT NULL
            ORDER BY scryfall_id, fetched_at DESC
        ),
        previous AS (
            SELECT DISTINCT ON (scryfall_id)
                scryfall_id, price_usd AS prev_price
            FROM card_prices
            WHERE price_usd IS NOT NULL
              AND fetched_at < (SELECT MIN(fetched_at) FROM latest)
            ORDER BY scryfall_id, fetched_at DESC
        ),
        avg_7d AS (
            SELECT scryfall_id, AVG(price_usd) AS avg_price_7d
            FROM card_prices
            WHERE price_usd IS NOT NULL
              AND fetched_at >= NOW() - INTERVAL '7 days'
            GROUP BY scryfall_id
        )
        INSERT INTO price_deltas
            (scryfall_id, card_name, current_price, prev_price, pct_change_1d, avg_price_7d, pct_change_vs_7d, computed_at)
        SELECT
            l.scryfall_id,
            l.card_name,
            l.price_usd,
            p.prev_price,
            CASE WHEN p.prev_price IS NOT NULL AND p.prev_price > 0
                 THEN ROUND(((l.price_usd - p.prev_price) / p.prev_price) * 100, 4)
                 ELSE NULL
            END,
            ROUND(a.avg_price_7d, 2),
            CASE WHEN a.avg_price_7d IS NOT NULL AND a.avg_price_7d > 0
                 THEN ROUND(((l.price_usd - a.avg_price_7d) / a.avg_price_7d) * 100, 4)
                 ELSE NULL
            END,
            NOW()
        FROM latest l
        LEFT JOIN previous p ON l.scryfall_id = p.scryfall_id
        LEFT JOIN avg_7d a ON l.scryfall_id = a.scryfall_id;
    """

    with get_db_cursor() as cur:
        cur.execute(delta_sql)
        logger.info(f"Computed deltas and inserted into price_deltas.")


# ===========================================================================
# Task 4: Check thresholds (BranchPythonOperator)
# ===========================================================================
def check_thresholds(**context):
    """
    Queries the latest price_deltas for any card that breaches the alert
    thresholds. Returns the task_id of the branch to follow:
      - "send_telegram_alert" if any card qualifies
      - "skip_notification" if all cards are within normal range

    This is the key Airflow concept demo — BranchPythonOperator dynamically
    chooses which downstream task executes.
    """
    threshold_sql = """
        SELECT card_name, current_price, prev_price, pct_change_1d, avg_price_7d, pct_change_vs_7d
        FROM price_deltas
        WHERE computed_at = (SELECT MAX(computed_at) FROM price_deltas)
          AND (
              ABS(COALESCE(pct_change_1d, 0)) > %s
              OR ABS(COALESCE(pct_change_vs_7d, 0)) > %s
          );
    """

    with get_db_cursor() as cur:
        cur.execute(threshold_sql, (THRESHOLD_1D, THRESHOLD_7D))
        alerts = cur.fetchall()

    if alerts:
        # Convert Decimal to float for JSON serialization in XCom
        alert_data = []
        for row in alerts:
            alert_data.append({
                "card_name": row[0],
                "current_price": float(row[1]) if row[1] else None,
                "prev_price": float(row[2]) if row[2] else None,
                "pct_change_1d": float(row[3]) if row[3] else None,
                "avg_price_7d": float(row[4]) if row[4] else None,
                "pct_change_vs_7d": float(row[5]) if row[5] else None,
            })

        context["ti"].xcom_push(key="alert_cards", value=alert_data)
        logger.info(f"🚨 {len(alert_data)} cards breached thresholds!")
        return "send_telegram_alert"
    else:
        logger.info("✅ All prices within normal range. No alerts.")
        return "skip_notification"


# ===========================================================================
# Task 5a: Send Telegram alert
# ===========================================================================
def send_telegram_alert(**context):
    """
    Formats and sends a Telegram message with the price-alerting cards.

    Reads TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID from Airflow Variables
    (set via Admin → Variables in the UI).
    """
    alert_cards = context["ti"].xcom_pull(task_ids="check_thresholds", key="alert_cards")

    if not alert_cards:
        logger.warning("No alert cards found in XCom. Skipping notification.")
        return

    # Build the message
    lines = ["🃏 *MTG Price Alert*", "━" * 18]

    for card in alert_cards:
        name = card["card_name"]
        current = card["current_price"]
        prev = card["prev_price"]
        pct_1d = card["pct_change_1d"]

        if pct_1d is not None and prev is not None:
            emoji = "📈" if pct_1d > 0 else "📉"
            lines.append(
                f"{emoji} *{name}*: ${prev:.2f} → ${current:.2f} ({pct_1d:+.1f}%)"
            )
        else:
            # No previous price — show vs 7-day avg instead
            pct_7d = card["pct_change_vs_7d"]
            avg = card["avg_price_7d"]
            if pct_7d is not None:
                emoji = "📈" if pct_7d > 0 else "📉"
                lines.append(
                    f"{emoji} *{name}*: ${current:.2f} (vs 7d avg ${avg:.2f}, {pct_7d:+.1f}%)"
                )
            else:
                lines.append(f"⚠️ *{name}*: ${current:.2f} (no baseline)")

    lines.append("")
    lines.append(f"_Thresholds: ±{THRESHOLD_1D}% daily, ±{THRESHOLD_7D}% vs 7d avg_")

    message = "\n".join(lines)
    logger.info(f"Sending Telegram alert:\n{message}")

    # Send via Telegram Bot API
    try:
        token = Variable.get("telegram_bot_token")
        chat_id = Variable.get("telegram_chat_id")
    except KeyError:
        logger.error(
            "Telegram credentials not found! "
            "Set 'telegram_bot_token' and 'telegram_chat_id' in Airflow Variables "
            "(Admin → Variables)."
        )
        raise

    resp = requests.post(
        TELEGRAM_API.format(token=token),
        json={
            "chat_id": chat_id,
            "text": message,
            "parse_mode": "Markdown",
        },
    )

    if resp.status_code == 200:
        logger.info("✅ Telegram alert sent successfully!")
    else:
        logger.error(f"❌ Telegram API error: {resp.status_code} — {resp.text}")
        raise Exception(f"Telegram send failed: {resp.status_code}")


# ===========================================================================
# DAG Definition
# ===========================================================================
default_args = {
    "owner": "patrick",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="mtg_price_alert",
    default_args=default_args,
    description="Daily MTG Commander staple price tracker with Telegram alerts",
    # Set to None for manual testing, change to "@daily" when ready
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["mtg", "prices", "alerts"],
) as dag:

    # Task 1
    t_fetch = PythonOperator(
        task_id="fetch_prices",
        python_callable=fetch_prices,
    )

    # Task 2
    t_stage = PythonOperator(
        task_id="stage_to_postgres",
        python_callable=stage_to_postgres,
    )

    # Task 3
    t_deltas = PythonOperator(
        task_id="compute_deltas",
        python_callable=compute_deltas,
    )

    # Task 4 — BranchPythonOperator: the key Airflow concept demo
    t_check = BranchPythonOperator(
        task_id="check_thresholds",
        python_callable=check_thresholds,
    )

    # Task 5a — only runs if thresholds are breached
    t_alert = PythonOperator(
        task_id="send_telegram_alert",
        python_callable=send_telegram_alert,
    )

    # Task 5b — no-op endpoint for the "no alerts" branch
    t_skip = EmptyOperator(
        task_id="skip_notification",
    )

    # Wire the DAG
    t_fetch >> t_stage >> t_deltas >> t_check >> [t_alert, t_skip]
