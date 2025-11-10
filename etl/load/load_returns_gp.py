"""
Load returns data to PostgreSQL database.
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


def load_returns_raw(records: List[Dict[str, Any]]) -> int:
    """
    Load raw returns data to raw.returns_raw table.
    Stores data as JSONB for audit trail.

    Args:
        records: List of raw returns records

    Returns:
        Number of records inserted
    """
    if not records:
        logger.warning("No returns records to load to raw")
        return 0

    logger.info(f"Loading {len(records)} raw returns records")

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
        INSERT INTO raw.returns_raw (payload, created_at)
        VALUES %s
        ON CONFLICT (id) DO NOTHING
        """

        execute_values(cur, query, data_to_insert)
        conn.commit()

        logger.info(f"Successfully loaded {len(records)} raw returns records")
        return len(records)


def load_returns_cleaned_from_df(df: pd.DataFrame) -> int:
    """
    Load cleaned returns data to stage.returns_cleaned table.
    Uses UPSERT for idempotency.

    Args:
        df: Cleaned returns DataFrame

    Returns:
        Number of records inserted/updated
    """
    if df.empty:
        logger.warning("No returns records to load to stage")
        return 0

    logger.info(f"Loading {len(df)} cleaned returns records")

    with _conn() as conn, conn.cursor() as cur:
        # Prepare data for insertion
        data_to_insert = []
        for _, row in df.iterrows():
            data_to_insert.append((
                row['return_ts'],
                row['supplier_article'],
                row['barcode'],
                row['nm_id'],
                row['warehouse_name'],
                row['quantity'],
                row['total_price'],
                row['sale_price'],
                row['return_reason']
            ))

        # UPSERT query for idempotency
        query = """
        INSERT INTO stage.returns_cleaned (
            return_ts, supplier_article, barcode, nm_id, warehouse_name,
            quantity, total_price, sale_price, return_reason
        ) VALUES %s
        ON CONFLICT (return_ts, nm_id, warehouse_name, supplier_article)
        DO UPDATE SET
            quantity = EXCLUDED.quantity,
            total_price = EXCLUDED.total_price,
            sale_price = EXCLUDED.sale_price,
            return_reason = EXCLUDED.return_reason
        """

        execute_values(cur, query, data_to_insert)
        conn.commit()

        logger.info(f"Successfully loaded {len(df)} cleaned returns records")
        return len(df)
