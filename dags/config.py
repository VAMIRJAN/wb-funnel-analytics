"""
Configuration management for ETL DAGs.
Centralized configuration for all DAG parameters, API settings, and database connections.
"""

import os
from typing import Dict, Any
from dataclasses import dataclass, field
from datetime import datetime, timedelta


@dataclass
class DatabaseConfig:
    """Database connection configuration."""
    host: str = field(default_factory=lambda: os.getenv("DB_HOST", "db"))
    port: int = field(default_factory=lambda: int(os.getenv("DB_PORT", "5432")))
    name: str = field(default_factory=lambda: os.getenv("DB_NAME", "wb"))
    user: str = field(default_factory=lambda: os.getenv("DB_USER", "airflow"))
    password: str = field(default_factory=lambda: os.getenv("DB_PASSWORD", "airflow123"))

    @property
    def connection_string(self) -> str:
        """PostgreSQL connection string."""
        return f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.name}"


@dataclass
class APIConfig:
    """Wildberries API configuration."""
    token: str = field(default_factory=lambda: os.getenv("WB_API_TOKEN", ""))
    base_url_old: str = "https://statistics-api.wildberries.ru/api/v1/supplier"
    base_url_new: str = "https://seller-analytics-api.wildberries.ru/api/v2"
    timeout: int = 60
    retry_attempts: int = 5
    backoff_factor: float = 1.5
    rate_limit_delay: float = 1.0  # seconds between requests

    def __post_init__(self):
        if not self.token:
            raise ValueError("WB_API_TOKEN environment variable is required")


@dataclass
class DAGConfig:
    """Base DAG configuration."""
    schedule_interval: str = "0 8 * * *"  # Daily at 08:00 UTC
    start_date: datetime = datetime(2024, 1, 1)
    catchup: bool = False
    retries: int = 2
    retry_delay: timedelta = timedelta(minutes=5)
    owner: str = "wb_team"
    tags: list = field(default_factory=lambda: ["wildberries", "etl", "analytics"])


@dataclass
class EntityConfig:
    """Configuration for specific data entities (sales, stocks, etc.)."""
    name: str
    table_raw: str
    table_stage: str
    table_mart: str = ""
    date_field_raw: str = "date"  # JSON field name in raw data
    date_field_stage: str = "sale_ts"  # Column name in stage table
    batch_size: int = 500
    max_retries: int = 3


class Config:
    """Main configuration class."""

    def __init__(self):
        self.database = DatabaseConfig()
        self.api = APIConfig()
        self.dag = DAGConfig()

        # Entity-specific configurations
        self.entities = {
            "sales": EntityConfig(
                name="sales",
                table_raw="raw.sales_raw",
                table_stage="stage.sales_cleaned",
                table_mart="mart.fct_sales_daily",
                date_field_raw="date",
                date_field_stage="sale_ts"
            ),
            "stocks": EntityConfig(
                name="stocks",
                table_raw="raw.stocks_raw",
                table_stage="stage.stocks_cleaned",
                table_mart="mart.fct_stock_daily",
                date_field_raw="date",
                date_field_stage="report_date"
            ),
            "orders": EntityConfig(
                name="orders",
                table_raw="raw.orders_raw",
                table_stage="stage.orders_cleaned",
                table_mart="mart.fct_orders_daily",
                date_field_raw="date",
                date_field_stage="order_ts"
            ),
            "returns": EntityConfig(
                name="returns",
                table_raw="raw.returns_raw",
                table_stage="stage.returns_cleaned",
                table_mart="mart.fct_returns_daily",
                date_field_raw="date",
                date_field_stage="return_ts"
            ),
            "funnel": EntityConfig(
                name="funnel",
                table_raw="raw.funnel_raw",
                table_stage="stage.funnel_daily",
                table_mart="mart.fct_funnel_daily",
                date_field_raw="dt",
                date_field_stage="report_date"
            )
        }

    def get_entity_config(self, entity_name: str) -> EntityConfig:
        """Get configuration for specific entity."""
        if entity_name not in self.entities:
            raise ValueError(f"Unknown entity: {entity_name}")
        return self.entities[entity_name]

    def get_dag_params(self, **overrides) -> Dict[str, Any]:
        """Get DAG parameters with optional overrides."""
        params = {
            "schedule_interval": self.dag.schedule_interval,
            "start_date": self.dag.start_date,
            "catchup": self.dag.catchup,
            "retries": self.dag.retries,
            "retry_delay": self.dag.retry_delay,
            "owner": self.dag.owner,
            "tags": self.dag.tags.copy()
        }
        params.update(overrides)
        return params


# Global configuration instance
config = Config()


