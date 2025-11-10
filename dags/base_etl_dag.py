"""
Base ETL DAG class for Wildberries analytics pipeline.
Provides common functionality for all ETL DAGs to reduce code duplication.
"""

import sys
sys.path.append('/opt/airflow')

from abc import ABC, abstractmethod
from datetime import datetime, timedelta, timezone
from typing import Dict, Any, Optional, Callable
from airflow import DAG
from airflow.operators.python import PythonOperator, get_current_context
from airflow.utils.task_group import TaskGroup
import logging
import pandas as pd

from .config import config, EntityConfig
from .exceptions import (
    ETLError, APIError, DatabaseError, DataQualityError,
    ExtractionError, TransformationError, LoadingError
)

# Configure logging
logger = logging.getLogger(__name__)


class BaseETLDAG(ABC):
    """
    Base class for ETL DAGs in Wildberries analytics pipeline.

    This class provides common functionality for:
    - Extract, Transform, Load operations
    - Data quality checks
    - Error handling and callbacks
    - Logging and monitoring
    """

    def __init__(
        self,
        entity_name: str,
        dag_id: str = None,
        **dag_kwargs
    ):
        self.entity_name = entity_name
        self.entity_config = config.get_entity_config(entity_name)
        self.dag_id = dag_id or f"wb_{entity_name}_daily_etl"

        # Get DAG parameters from config with overrides
        dag_params = config.get_dag_params(**dag_kwargs)

        # Default args for DAG
        self.default_args = {
            "owner": dag_params["owner"],
            "depends_on_past": False,
            "retries": dag_params["retries"],
            "retry_delay": dag_params["retry_delay"],
            "on_failure_callback": self._on_failure_callback,
        }

        # Create DAG
        self.dag = DAG(
            dag_id=self.dag_id,
            start_date=dag_params["start_date"],
            schedule_interval=dag_params["schedule_interval"],
            catchup=dag_params["catchup"],
            default_args=self.default_args,
            tags=dag_params["tags"],
            on_success_callback=self._on_success_callback,
        )

        # Initialize tasks
        self._create_tasks()

    def _on_failure_callback(self, context):
        """Handle DAG failure with enhanced logging."""
        dag_run = context.get('dag_run')
        task_instance = context.get('task_instance')
        logger.error(f"DAG Failed: {dag_run.dag_id}, Task: {task_instance.task_id}")

        # Get execution details
        execution_date = context.get('execution_date')
        try_count = context.get('task_instance').try_number
        exception = context.get('exception')

        logger.error(f"Execution date: {execution_date}")
        logger.error(f"Try number: {try_count}")
        if exception:
            logger.error(f"Exception: {str(exception)}")

        # TODO: Send alerts (Slack, Telegram, Email)
        # send_alert(f"DAG {dag_run.dag_id} failed at task {task_instance.task_id}")

    def _on_success_callback(self, context):
        """Handle DAG success with logging."""
        dag_run = context.get('dag_run')
        logger.info(f"DAG Succeeded: {dag_run.dag_id}")

        # TODO: Send success notifications
        # send_notification(f"DAG {dag_run.dag_id} completed successfully!")

    def _create_tasks(self):
        """Create ETL task pipeline."""
        with self.dag:
            # Extract task
            extract_task = PythonOperator(
                task_id="extract",
                python_callable=self._extract_callable,
            )

            # Transform task
            transform_task = PythonOperator(
                task_id="transform",
                python_callable=self._transform_callable,
            )

            # Data quality check task
            quality_task = PythonOperator(
                task_id="check_quality",
                python_callable=self._quality_check_callable,
            )

            # Load to stage task
            load_task = PythonOperator(
                task_id="load_stage",
                python_callable=self._load_callable,
            )

            # Load to mart task
            mart_task = PythonOperator(
                task_id="load_mart",
                python_callable=self._mart_load_callable,
            )

            # Set dependencies
            extract_task >> transform_task >> quality_task >> load_task >> mart_task

    def _extract_callable(self):
        """Extract data from API."""
        ctx = get_current_context()
        entity_name = self.get_entity_name()
        logger.info(f"Starting {self.dag_id} extraction...")

        try:
            # Get date range from context
            data_interval_start = ctx["data_interval_start"].replace(tzinfo=timezone.utc)
            date_from = data_interval_start.strftime("%Y-%m-%dT%H:%M:%S")

            # Extract data
            records = self.extract_data(date_from)

            if not records:
                logger.warning(f"No {entity_name} records extracted for period starting {date_from}")
                count = 0
            else:
                logger.info(f"Extracted {len(records)} {entity_name} records since {date_from}")
                # Load raw data
                count = self.load_raw_data(records)
                logger.info(f"Loaded {count} raw {entity_name} records")

            # Push to XCom
            ctx["ti"].xcom_push(key=f"{entity_name}_raw_count", value=count)

        except APIError as e:
            logger.error(f"API error during {entity_name} extraction: {str(e)}")
            raise
        except DatabaseError as e:
            logger.error(f"Database error during {entity_name} extraction: {str(e)}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error during {entity_name} extraction: {str(e)}")
            raise ExtractionError(
                f"Extraction failed for {entity_name}: {str(e)}",
                source="API",
                date_from=date_from
            ) from e

    def _transform_callable(self):
        """Transform raw data."""
        ctx = get_current_context()
        entity_name = self.get_entity_name()
        logger.info(f"Starting {self.dag_id} transformation...")

        try:
            # Get raw count from previous task
            raw_count = ctx["ti"].xcom_pull(key=f"{entity_name}_raw_count", task_ids="extract")

            if raw_count == 0:
                logger.info(f"No raw {entity_name} records to transform. Skipping.")
                df = pd.DataFrame()
                count = 0
            else:
                # Read raw data and transform
                raw_records = self.read_raw_data(ctx)
                logger.info(f"Read {len(raw_records)} raw records for transformation")

                df = self.transform_data(raw_records)
                count = self.load_cleaned_data(df)
                logger.info(f"Transformed and loaded {count} cleaned {entity_name} records")

            # Push to XCom
            ctx["ti"].xcom_push(key=f"{entity_name}_cleaned_count", value=count)

        except DatabaseError as e:
            logger.error(f"Database error during {entity_name} transformation: {str(e)}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error during {entity_name} transformation: {str(e)}")
            raise TransformationError(
                f"Transformation failed for {entity_name}: {str(e)}",
                entity=entity_name,
                raw_records_count=raw_count
            ) from e

    def _quality_check_callable(self):
        """Perform data quality checks."""
        ctx = get_current_context()
        entity_name = self.get_entity_name()
        logger.info(f"Starting {self.dag_id} data quality checks...")

        try:
            cleaned_count = ctx["ti"].xcom_pull(key=f"{entity_name}_cleaned_count", task_ids="transform")

            if cleaned_count == 0:
                logger.info(f"No cleaned {entity_name} records to check. Skipping quality checks.")
                qc_passed = True
            else:
                # Read cleaned data for quality checks
                df = self.read_cleaned_data_for_qc(ctx)
                qc_passed = self.perform_quality_checks(df)

                if qc_passed:
                    logger.info(f"Data quality checks for {entity_name} passed successfully")
                else:
                    logger.error(f"Data quality checks for {entity_name} failed")
                    raise DataQualityError(
                        f"Quality checks failed for {entity_name}",
                        check_name="general_checks",
                        entity=entity_name,
                        failed_records=cleaned_count
                    )

            # Push to XCom
            ctx["ti"].xcom_push(key=f"{entity_name}_qc_passed", value=qc_passed)

        except DataQualityError as e:
            logger.error(f"Data quality error for {entity_name}: {str(e)}")
            raise
        except DatabaseError as e:
            logger.error(f"Database error during {entity_name} quality checks: {str(e)}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error during {entity_name} quality checks: {str(e)}")
            raise DataQualityError(
                f"Quality checks failed for {entity_name}: {str(e)}",
                check_name="unknown",
                entity=entity_name
            ) from e

    def _load_callable(self):
        """Load data to stage layer."""
        ctx = get_current_context()
        entity_name = self.get_entity_name()
        logger.info(f"Starting {self.dag_id} data loading to stage...")

        try:
            cleaned_count = ctx["ti"].xcom_pull(key=f"{entity_name}_cleaned_count", task_ids="transform")

            if cleaned_count == 0:
                logger.info(f"No cleaned {entity_name} records to load. Skipping.")
                return

            # Load to stage
            self.load_cleaned_data(ctx)

            logger.info(f"Successfully loaded {cleaned_count} {entity_name} records to stage")

        except DatabaseError as e:
            logger.error(f"Database error during {entity_name} stage loading: {str(e)}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error during {entity_name} stage loading: {str(e)}")
            raise LoadingError(
                f"Loading to stage failed for {entity_name}: {str(e)}",
                target_table=self.entity_config.table_stage,
                records_count=cleaned_count,
                operation="insert"
            ) from e

    def _mart_load_callable(self):
        """Load data from stage to mart layer."""
        ctx = get_current_context()
        entity_name = self.get_entity_name()
        logger.info(f"Starting {self.dag_id} data loading from stage to mart...")

        try:
            qc_passed = ctx["ti"].xcom_pull(key=f"{entity_name}_qc_passed", task_ids="check_quality")

            if not qc_passed:
                logger.warning("Quality checks failed. Skipping mart loading.")
                return

            # Load to mart
            self.load_to_mart_layer(ctx)

            logger.info(f"Successfully loaded {entity_name} data to mart")

        except DatabaseError as e:
            logger.error(f"Database error during {entity_name} mart loading: {str(e)}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error during {entity_name} mart loading: {str(e)}")
            raise LoadingError(
                f"Loading to mart failed for {entity_name}: {str(e)}",
                target_table=self.entity_config.table_mart,
                operation="insert"
            ) from e

    def get_entity_name(self) -> str:
        """Return the entity name (e.g., 'sales', 'stocks')."""
        return self.entity_name

    @abstractmethod
    def extract_data(self, date_from: str) -> list:
        """Extract data from API."""
        pass

    @abstractmethod
    def load_raw_data(self, records: list) -> int:
        """Load raw data to database."""
        pass

    @abstractmethod
    def read_raw_data(self, ctx) -> list:
        """Read raw data from database for transformation."""
        pass

    @abstractmethod
    def transform_data(self, raw_records: list) -> pd.DataFrame:
        """Transform raw data to cleaned DataFrame."""
        pass

    @abstractmethod
    def load_cleaned_data(self, df: pd.DataFrame) -> int:
        """Load cleaned data to stage layer."""
        pass

    @abstractmethod
    def read_cleaned_data_for_qc(self, ctx) -> pd.DataFrame:
        """Read cleaned data for quality checks."""
        pass

    @abstractmethod
    def perform_quality_checks(self, df: pd.DataFrame) -> bool:
        """Perform data quality checks."""
        pass

    @abstractmethod
    def load_cleaned_data(self, ctx):
        """Load cleaned data to stage layer."""
        pass

    @abstractmethod
    def load_to_mart_layer(self, ctx):
        """Load data from stage to mart layer."""
        pass
