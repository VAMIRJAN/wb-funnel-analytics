import sys
sys.path.append('/opt/airflow')

from datetime import datetime, timedelta
from typing import List, Dict, Any
from dags.base_etl_dag import BaseETLDAG
from airflow.operators.python import get_current_context
import logging
import pandas as pd

# Import ETL components
from etl.extract.fetch_orders import fetch_orders
from etl.transform.orders_clean import clean_orders
from etl.load.load_orders_gp import load_orders_raw, load_orders_cleaned_from_df, _conn

logger = logging.getLogger(__name__)


class OrdersETLDAG(BaseETLDAG):
    """ETL DAG for Wildberries orders data."""

    def get_entity_name(self) -> str:
        return "orders"

    def extract_data(self, date_from: str) -> List[Dict[str, Any]]:
        """Extract orders data from WB API."""
        return fetch_orders(date_from=date_from)

    def load_raw_data(self, records: List[Dict[str, Any]]) -> int:
        """Load raw orders data to database."""
        return load_orders_raw(records)

    def read_raw_data(self, ctx) -> List[Dict[str, Any]]:
        """Read raw orders data for transformation."""
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT payload FROM raw.orders_raw
                WHERE payload->>'date' >= %s AND payload->>'date' < %s
                """,
                (ctx["data_interval_start"].isoformat(), ctx["data_interval_end"].isoformat())
            )
            return [row[0] for row in cur.fetchall()]

    def transform_data(self, raw_records: List[Dict[str, Any]]) -> pd.DataFrame:
        """Transform raw orders data to cleaned DataFrame."""
        return clean_orders(raw_records)

    def load_cleaned_data(self, ctx):
        """Load cleaned orders data to stage layer."""
        # Implementation is in the extract/transform task
        pass

    def load_to_mart_layer(self, ctx):
        """Load orders data from stage to mart layer."""
        logger.info("Loading from stage.orders_cleaned to mart.fct_orders_daily")
        # TODO: Implement mart loading logic

    def read_cleaned_data_for_qc(self, ctx) -> pd.DataFrame:
        """Read cleaned orders data for quality checks."""
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT order_ts, supplier_article, barcode, nm_id, warehouse_name,
                       quantity, total_price, discount_percent, is_cancel
                FROM stage.orders_cleaned
                WHERE order_ts >= %s AND order_ts < %s
                """,
                (ctx["data_interval_start"], ctx["data_interval_end"])
            )

            columns = [desc[0] for desc in cur.description]
            records = [dict(zip(columns, row)) for row in cur.fetchall()]
            return pd.DataFrame(records)

    def perform_quality_checks(self, df: pd.DataFrame) -> bool:
        """Perform data quality checks on orders data."""
        # 1. Check for duplicates
        duplicates_count = df.duplicated(
            subset=["order_ts", "nm_id", "warehouse_name", "supplier_article"]
        ).sum()
        if duplicates_count > 0:
            logger.warning(f"Found {duplicates_count} duplicates in orders data.")

        # 2. Check for NULL values in critical fields
        critical_fields = ["order_ts", "nm_id", "warehouse_name", "quantity", "total_price"]
        for col in critical_fields:
            if df[col].isnull().any():
                logger.error(f"NULL values found in column {col}")
                return False

        # 3. Check for negative values
        if (df["quantity"] < 0).any():
            logger.error("Negative quantity values found")
            return False

        if (df["total_price"] < 0).any():
            logger.error("Negative total_price values found")
            return False

        # 4. Check discount_percent range
        if not ((df["discount_percent"] >= 0) & (df["discount_percent"] <= 100)).all():
            logger.error("Invalid discount_percent values (must be 0-100)")
            return False

        # 5. Check if DataFrame is empty
        if df.empty:
            logger.error("DataFrame is empty after transformation")
            return False

        return True


# Create DAG instance
dag = OrdersETLDAG("orders").dag
