import sys
sys.path.append('/opt/airflow')

from datetime import datetime, timedelta
from typing import List, Dict, Any
from dags.base_etl_dag import BaseETLDAG
from airflow.operators.python import get_current_context
import logging
import pandas as pd

# Import ETL components
from etl.extract.fetch_funnel import fetch_funnel
from etl.transform.funnel_clean import clean_funnel
from etl.load.load_funnel_gp import load_funnel_raw, load_funnel_cleaned_from_df, _conn

logger = logging.getLogger(__name__)


class FunnelETLDAG(BaseETLDAG):
    """ETL DAG for Wildberries funnel data."""

    def get_entity_name(self) -> str:
        return "funnel"

    def extract_data(self, date_from: str) -> List[Dict[str, Any]]:
        """Extract funnel data from WB API."""
        return fetch_funnel(date_from=date_from)

    def load_raw_data(self, records: List[Dict[str, Any]]) -> int:
        """Load raw funnel data to database."""
        return load_funnel_raw(records)

    def read_raw_data(self, ctx) -> List[Dict[str, Any]]:
        """Read raw funnel data for transformation."""
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT payload FROM raw.funnel_raw
                WHERE payload->>'date' >= %s AND payload->>'date' < %s
                """,
                (ctx["data_interval_start"].isoformat(), ctx["data_interval_end"].isoformat())
            )
            return [row[0] for row in cur.fetchall()]

    def transform_data(self, raw_records: List[Dict[str, Any]]) -> pd.DataFrame:
        """Transform raw funnel data to cleaned DataFrame."""
        return clean_funnel(raw_records)

    def load_cleaned_data(self, ctx):
        """Load cleaned funnel data to stage layer."""
        # Implementation is in the extract/transform task
        pass

    def load_to_mart_layer(self, ctx):
        """Load funnel data from stage to mart layer."""
        logger.info("Loading from stage.funnel_daily to mart.fct_funnel_daily")
        # TODO: Implement mart loading logic

    def read_cleaned_data_for_qc(self, ctx) -> pd.DataFrame:
        """Read cleaned funnel data for quality checks."""
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT report_date, nm_id, views, cart_adds, orders, buyouts
                FROM stage.funnel_daily
                WHERE report_date >= %s AND report_date < %s
                """,
                (ctx["data_interval_start"], ctx["data_interval_end"])
            )

            columns = [desc[0] for desc in cur.description]
            records = [dict(zip(columns, row)) for row in cur.fetchall()]
            return pd.DataFrame(records)

    def perform_quality_checks(self, df: pd.DataFrame) -> bool:
        """Perform data quality checks on funnel data."""
        # 1. Check for duplicates
        duplicates_count = df.duplicated(subset=["report_date", "nm_id"]).sum()
        if duplicates_count > 0:
            logger.warning(f"Found {duplicates_count} duplicates in funnel data.")

        # 2. Check for NULL values in critical fields
        critical_fields = ["report_date", "nm_id", "views", "cart_adds", "orders", "buyouts"]
        for col in critical_fields:
            if df[col].isnull().any():
                logger.error(f"NULL values found in column {col}")
                return False

        # 3. Check for negative values in metrics
        metric_fields = ["views", "cart_adds", "orders", "buyouts"]
        for col in metric_fields:
            if (df[col] < 0).any():
                logger.error(f"Negative {col} values found")
                return False

        # 4. Check funnel logic: orders <= cart_adds <= views, buyouts <= orders
        if not (df["cart_adds"] <= df["views"]).all():
            logger.error("Invalid funnel: cart_adds > views")
            return False

        if not (df["orders"] <= df["cart_adds"]).all():
            logger.error("Invalid funnel: orders > cart_adds")
            return False

        if not (df["buyouts"] <= df["orders"]).all():
            logger.error("Invalid funnel: buyouts > orders")
            return False

        # 5. Check if DataFrame is empty
        if df.empty:
            logger.error("DataFrame is empty after transformation")
            return False

        return True


# Create DAG instance
dag = FunnelETLDAG("funnel").dag
