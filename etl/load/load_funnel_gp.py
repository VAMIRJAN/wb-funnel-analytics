"""
Load funnel data to PostgreSQL database.
Handles both raw JSON storage and cleaned structured data.
"""

import json
import psycopg2
from psycopg2.extras import execute_values
from typing import List, Dict, Any
import pandas as pd
import logging
from contextlib import contextmanager

logger = logging.getLogger(__name__)


@contextmanager
def _conn():
    """Database connection context manager."""
    conn = None
    try:
        conn = psycopg2.connect(
            host="db",  # Docker service name
            database="wb",
            user="airflow",
            password="airflow123",
            port=5432
        )
        yield conn
    finally:
        if conn:
            conn.close()


def load_funnel_raw(records: List[Dict[str, Any]]) -> int:
    """
    Load raw funnel data to raw.funnel_raw table.
    Stores data as JSONB for audit trail.

    Args:
        records: List of raw funnel records

    Returns:
        Number of records inserted
    """
    if not records:
        logger.warning("No funnel records to load to raw")
        return 0

    logger.info(f"Loading {len(records)} raw funnel records")

    with _conn() as conn, conn.cursor() as cur:
        # Prepare data for insertion
        data_to_insert = []
        for record in records:
            data_to_insert.append((
                json.dumps(record, default=str),  # payload
                pd.Timestamp.now()  # created_at
            ))

        # Insert with ON CONFLICT DO NOTHING for idempotency
        query = """
        INSERT INTO raw.funnel_raw (payload, created_at)
        VALUES %s
        ON CONFLICT (id) DO NOTHING
        """

        execute_values(cur, query, data_to_insert)
        conn.commit()

        logger.info(f"Successfully loaded {len(records)} raw funnel records")
        return len(records)


def load_funnel_cleaned_from_df(df: pd.DataFrame) -> int:
    """
    Load cleaned funnel data to stage.funnel_daily table.
    Uses UPSERT for idempotency.

    Args:
        df: Cleaned funnel DataFrame

    Returns:
        Number of records inserted/updated
    """
    if df.empty:
        logger.warning("No funnel records to load to stage")
        return 0

    logger.info(f"Loading {len(df)} cleaned funnel records")

    with _conn() as conn, conn.cursor() as cur:
        # Prepare data for insertion
        data_to_insert = []
        for _, row in df.iterrows():
            data_to_insert.append((
                row['report_date'],
                row['nm_id'],
                row['views'],
                row['cart_adds'],
                row['orders'],
                row['buyouts']
            ))

        # UPSERT query for idempotency
        query = """
        INSERT INTO stage.funnel_daily (
            report_date, nm_id, views, cart_adds, orders, buyouts
        ) VALUES %s
        ON CONFLICT (report_date, nm_id)
        DO UPDATE SET
            views = EXCLUDED.views,
            cart_adds = EXCLUDED.cart_adds,
            orders = EXCLUDED.orders,
            buyouts = EXCLUDED.buyouts
        """

        execute_values(cur, query, data_to_insert)
        conn.commit()

        logger.info(f"Successfully loaded {len(df)} cleaned funnel records")
        return len(df)
