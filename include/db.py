"""
Shared database utilities for the MTG Price Alert pipeline.
All tasks connect to the same app database (mtg-app-db).
"""
import psycopg2
from contextlib import contextmanager

# Connection params for the app database (card prices).
# Uses the Docker Compose service name as hostname.
DB_CONFIG = {
    "host": "mtg-app-db",
    "dbname": "mtg_prices",
    "user": "mtg",
    "password": "mtg",
    "port": 5432,
}


@contextmanager
def get_db_connection():
    """Context manager for database connections. Auto-commits on success, rolls back on error."""
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


@contextmanager
def get_db_cursor():
    """Context manager that yields a cursor. Commits and closes automatically."""
    with get_db_connection() as conn:
        cur = conn.cursor()
        try:
            yield cur
        finally:
            cur.close()
