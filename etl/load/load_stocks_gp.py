"""
Load stocks data to PostgreSQL database.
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


def load_stocks_raw(records: List[Dict[str, Any]]) -> int:
    """
    Load raw stocks data to raw.stocks_raw table.
    Stores data as JSONB for audit trail.

    Args:
        records: List of raw stocks records

    Returns:
        Number of records inserted
    """
    if not records:
        logger.warning("No stocks records to load to raw")
        return 0

    logger.info(f"Loading {len(records)} raw stocks records")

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
        INSERT INTO raw.stocks_raw (payload, created_at)
        VALUES %s
        ON CONFLICT (id) DO NOTHING
        """

        execute_values(cur, query, data_to_insert)
        conn.commit()

        logger.info(f"Successfully loaded {len(records)} raw stocks records")
        return len(records)


def load_stocks_cleaned_from_df(df: pd.DataFrame) -> int:
    """
    Load cleaned stocks data to stage.stocks_cleaned table.
    Uses UPSERT for idempotency.

    Args:
        df: Cleaned stocks DataFrame

    Returns:
        Number of records inserted/updated
    """
    if df.empty:
        logger.warning("No stocks records to load to stage")
        return 0

    logger.info(f"Loading {len(df)} cleaned stocks records")

    with _conn() as conn, conn.cursor() as cur:
        # Prepare data for insertion
        data_to_insert = []
        for _, row in df.iterrows():
            data_to_insert.append((
                row['report_date'],
                row['supplier_article'],
                row['barcode'],
                row['nm_id'],
                row['warehouse_name'],
                row['quantity_full'],
                row['quantity_not_in_orders'],
                row['quantity_in_orders']
            ))

        # UPSERT query for idempotency
        query = """
        INSERT INTO stage.stocks_cleaned (
            report_date, supplier_article, barcode, nm_id, warehouse_name,
            quantity_full, quantity_not_in_orders, quantity_in_orders
        ) VALUES %s
        ON CONFLICT (report_date, nm_id, warehouse_name, supplier_article)
        DO UPDATE SET
            quantity_full = EXCLUDED.quantity_full,
            quantity_not_in_orders = EXCLUDED.quantity_not_in_orders,
            quantity_in_orders = EXCLUDED.quantity_in_orders
        """

        execute_values(cur, query, data_to_insert)
        conn.commit()

        logger.info(f"Successfully loaded {len(df)} cleaned stocks records")
        return len(df)
