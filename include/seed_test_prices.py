"""
Test helper: Seeds fake "yesterday" prices that are dramatically different
from current Scryfall prices, so the next DAG run will trigger alerts.

Usage:
    docker compose exec airflow-scheduler python /opt/airflow/include/seed_test_prices.py

This inserts $1.00 prices for 5 cards dated yesterday. When the DAG runs
and fetches real prices ($30-80), the % change will be massive, triggering
the Telegram alert branch.

Delete these test rows afterward:
    docker compose exec mtg-app-db psql -U mtg -d mtg_prices -c "
        DELETE FROM card_prices WHERE price_usd = 1.00;
    "
"""
import sys
sys.path.insert(0, "/opt/airflow/include")
from db import get_db_cursor


def seed():
    sql = """
        INSERT INTO card_prices (scryfall_id, card_name, set_code, price_usd, price_usd_foil, fetched_at)
        SELECT
            w.scryfall_id,
            w.card_name,
            w.set_code,
            1.00,       -- fake low price to guarantee a big delta
            2.00,
            NOW() - INTERVAL '1 day'
        FROM watchlist w
        LIMIT 5;
    """

    with get_db_cursor() as cur:
        cur.execute(sql)

    print("✅ Inserted 5 fake yesterday prices at $1.00.")
    print("   Now trigger the mtg_price_alert DAG — it should fire Telegram alerts.")
    print()
    print("   To clean up afterward:")
    print("   docker compose exec mtg-app-db psql -U mtg -d mtg_prices \\")
    print("     -c \"DELETE FROM card_prices WHERE price_usd = 1.00;\"")


if __name__ == "__main__":
    seed()
