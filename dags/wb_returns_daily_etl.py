import sys
sys.path.append('/opt/airflow')

from datetime import datetime, timedelta
from typing import List, Dict, Any
from dags.base_etl_dag import BaseETLDAG
from airflow.operators.python import get_current_context
import logging
import pandas as pd

# Import ETL components
from etl.extract.fetch_returns import fetch_returns
from etl.transform.returns_clean import clean_returns
from etl.load.load_returns_gp import load_returns_raw, load_returns_cleaned_from_df, _conn

logger = logging.getLogger(__name__)


class ReturnsETLDAG(BaseETLDAG):
    """ETL DAG for Wildberries returns data."""

    def get_entity_name(self) -> str:
        return "returns"

    def extract_data(self, date_from: str) -> List[Dict[str, Any]]:
        """Extract returns data from WB API."""
        return fetch_returns(date_from=date_from)

    def load_raw_data(self, records: List[Dict[str, Any]]) -> int:
        """Load raw returns data to database."""
        return load_returns_raw(records)

    def read_raw_data(self, ctx) -> List[Dict[str, Any]]:
        """Read raw returns data for transformation."""
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT payload FROM raw.returns_raw
                WHERE payload->>'date' >= %s AND payload->>'date' < %s
                """,
                (ctx["data_interval_start"].isoformat(), ctx["data_interval_end"].isoformat())
            )
            return [row[0] for row in cur.fetchall()]

    def transform_data(self, raw_records: List[Dict[str, Any]]) -> pd.DataFrame:
        """Transform raw returns data to cleaned DataFrame."""
        return clean_returns(raw_records)

    def load_cleaned_data(self, ctx):
        """Load cleaned returns data to stage layer."""
        # Implementation is in the extract/transform task
        pass

    def load_to_mart_layer(self, ctx):
        """Load returns data from stage to mart layer."""
        logger.info("Loading from stage.returns_cleaned to mart.fct_returns_daily")
        # TODO: Implement mart loading logic

    def read_cleaned_data_for_qc(self, ctx) -> pd.DataFrame:
        """Read cleaned returns data for quality checks."""
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT return_ts, supplier_article, barcode, nm_id, warehouse_name,
                       quantity, total_price, sale_price, return_reason
                FROM stage.returns_cleaned
                WHERE return_ts >= %s AND return_ts < %s
                """,
                (ctx["data_interval_start"], ctx["data_interval_end"])
            )

            columns = [desc[0] for desc in cur.description]
            records = [dict(zip(columns, row)) for row in cur.fetchall()]
            return pd.DataFrame(records)

    def perform_quality_checks(self, df: pd.DataFrame) -> bool:
        """Perform data quality checks on returns data."""
        # 1. Check for duplicates
        duplicates_count = df.duplicated(
            subset=["return_ts", "nm_id", "warehouse_name", "supplier_article"]
        ).sum()
        if duplicates_count > 0:
            logger.warning(f"Found {duplicates_count} duplicates in returns data.")

        # 2. Check for NULL values in critical fields
        critical_fields = ["return_ts", "nm_id", "warehouse_name", "quantity", "total_price"]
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

        if (df["sale_price"] < 0).any():
            logger.error("Negative sale_price values found")
            return False

        # 4. Check if DataFrame is empty
        if df.empty:
            logger.error("DataFrame is empty after transformation")
            return False

        return True


# Create DAG instance
dag = ReturnsETLDAG("returns").dag
