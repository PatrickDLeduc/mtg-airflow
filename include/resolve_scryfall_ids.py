"""
One-time script: resolves real Scryfall IDs for cards in the watchlist.
Run inside the scheduler container:
  docker compose exec airflow-scheduler python /opt/airflow/include/resolve_scryfall_ids.py
"""
import time
import requests
import psycopg2

SCRYFALL_SEARCH = "https://api.scryfall.com/cards/named"
DB_CONN = "host=mtg-app-db dbname=mtg_prices user=mtg password=mtg"

def resolve():
    conn = psycopg2.connect(DB_CONN)
    cur = conn.cursor()
    cur.execute("SELECT scryfall_id, card_name FROM watchlist;")
    rows = cur.fetchall()

    for old_id, name in rows:
        resp = requests.get(SCRYFALL_SEARCH, params={"exact": name})
        if resp.status_code == 200:
            data = resp.json()
            new_id = data["id"]
            cur.execute(
                "UPDATE watchlist SET scryfall_id = %s WHERE scryfall_id = %s;",
                (new_id, old_id),
            )
            print(f"✅ {name} → {new_id}")
        else:
            print(f"❌ {name} — not found ({resp.status_code})")
        time.sleep(0.1)  # Scryfall rate limit: 50-100ms between requests

    conn.commit()
    cur.close()
    conn.close()
    print("Done!")

if __name__ == "__main__":
    resolve()