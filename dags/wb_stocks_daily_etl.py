import sys
sys.path.append('/opt/airflow')

from datetime import datetime, timedelta
from typing import List, Dict, Any
from dags.base_etl_dag import BaseETLDAG
from airflow.operators.python import get_current_context
import logging
import pandas as pd

# Import ETL components
from etl.extract.fetch_stocks import fetch_stocks
from etl.transform.stocks_clean import clean_stocks
from etl.load.load_stocks_gp import load_stocks_raw, load_stocks_cleaned_from_df, _conn

logger = logging.getLogger(__name__)


class StocksETLDAG(BaseETLDAG):
    """ETL DAG for Wildberries stocks data."""

    def get_entity_name(self) -> str:
        return "stocks"

    def extract_data(self, date_from: str) -> List[Dict[str, Any]]:
        """Extract stocks data from WB API."""
        return fetch_stocks(date_from=date_from)

    def load_raw_data(self, records: List[Dict[str, Any]]) -> int:
        """Load raw stocks data to database."""
        return load_stocks_raw(records)

    def read_raw_data(self, ctx) -> List[Dict[str, Any]]:
        """Read raw stocks data for transformation."""
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT payload FROM raw.stocks_raw
                WHERE payload->>'date' >= %s AND payload->>'date' < %s
                """,
                (ctx["data_interval_start"].isoformat(), ctx["data_interval_end"].isoformat())
            )
            return [row[0] for row in cur.fetchall()]

    def transform_data(self, raw_records: List[Dict[str, Any]]) -> pd.DataFrame:
        """Transform raw stocks data to cleaned DataFrame."""
        return clean_stocks(raw_records)

    def load_cleaned_data(self, ctx):
        """Load cleaned stocks data to stage layer."""
        # Implementation is in the extract/transform task
        pass

    def load_to_mart_layer(self, ctx):
        """Load stocks data from stage to mart layer."""
        logger.info("Loading from stage.stocks_cleaned to mart.fct_stock_daily")
        # TODO: Implement mart loading logic

    def read_cleaned_data_for_qc(self, ctx) -> pd.DataFrame:
        """Read cleaned stocks data for quality checks."""
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT report_date, supplier_article, barcode, nm_id, warehouse_name,
                       quantity_full, quantity_not_in_orders, quantity_in_orders
                FROM stage.stocks_cleaned
                WHERE report_date >= %s AND report_date < %s
                """,
                (ctx["data_interval_start"], ctx["data_interval_end"])
            )

            columns = [desc[0] for desc in cur.description]
            records = [dict(zip(columns, row)) for row in cur.fetchall()]
            return pd.DataFrame(records)

    def perform_quality_checks(self, df: pd.DataFrame) -> bool:
        """Perform data quality checks on stocks data."""
        # 1. Check for duplicates
        duplicates_count = df.duplicated(
            subset=["report_date", "nm_id", "warehouse_name", "supplier_article"]
        ).sum()
        if duplicates_count > 0:
            logger.warning(f"Found {duplicates_count} duplicates in stocks data.")

        # 2. Check for NULL values in critical fields
        critical_fields = ["report_date", "nm_id", "warehouse_name", "quantity_full"]
        for col in critical_fields:
            if df[col].isnull().any():
                logger.error(f"NULL values found in column {col}")
                return False

        # 3. Check for negative values in quantity fields
        quantity_fields = ["quantity_full", "quantity_not_in_orders", "quantity_in_orders"]
        for col in quantity_fields:
            if (df[col] < 0).any():
                logger.error(f"Negative {col} values found")
                return False

        # 4. Check if DataFrame is empty
        if df.empty:
            logger.error("DataFrame is empty after transformation")
            return False

        return True


# Create DAG instance
dag = StocksETLDAG("stocks").dag
