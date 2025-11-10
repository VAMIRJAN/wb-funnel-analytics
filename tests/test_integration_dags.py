"""
Integration tests for ETL DAGs.
Tests the complete ETL pipeline from API to database.
"""

import pytest
import pandas as pd
from unittest.mock import patch, MagicMock
from datetime import datetime, timezone

from dags.base_etl_dag import BaseETLDAG
from dags.exceptions import ExtractionError, TransformationError, DataQualityError
from dags.data_quality import DataQualityChecker


class MockSalesETLDAG(BaseETLDAG):
    """Mock implementation of sales ETL DAG for testing."""

    def get_entity_name(self):
        return "sales"

    def extract_data(self, date_from):
        # Mock successful extraction
        return [
            {
                "date": "2024-01-01T10:00:00",
                "supplierArticle": "ART001",
                "barcode": "BAR001",
                "nmId": 12345,
                "warehouseName": "Warehouse A",
                "quantity": 10,
                "totalPrice": 1000.50,
                "forPay": 950.25
            }
        ]

    def load_raw_data(self, records):
        return len(records)

    def read_raw_data(self, ctx):
        return self.extract_data("2024-01-01T00:00:00")

    def transform_data(self, raw_records):
        # Mock transformation
        df = pd.DataFrame(raw_records)
        df = df.rename(columns={
            "date": "sale_ts",
            "supplierArticle": "supplier_article",
            "barcode": "barcode",
            "nmId": "nm_id",
            "warehouseName": "warehouse_name",
            "quantity": "quantity",
            "totalPrice": "total_price",
            "forPay": "for_pay"
        })
        df["sale_ts"] = pd.to_datetime(df["sale_ts"])
        return df

    def load_cleaned_data(self, ctx):
        pass

    def load_to_mart_layer(self, ctx):
        pass

    def read_cleaned_data_for_qc(self, ctx):
        return self.transform_data(self.read_raw_data(ctx))

    def perform_quality_checks(self, df):
        checker = DataQualityChecker("sales")
        return checker.check_dataframe(df)


class TestETLDAGIntegration:
    """Integration tests for ETL DAG pipeline."""

    @pytest.fixture
    def mock_dag(self):
        """Create mock DAG for testing."""
        with patch('dags.config.config') as mock_config:
            mock_config.get_entity_config.return_value = MagicMock()
            dag = MockSalesETLDAG("sales")
            yield dag

    @pytest.fixture
    def mock_context(self):
        """Create mock Airflow context."""
        ctx = MagicMock()
        ctx.__getitem__ = MagicMock()
        ctx.__setitem__ = MagicMock()
        ctx.get = MagicMock()

        # Mock data interval
        start_time = datetime(2024, 1, 1, tzinfo=timezone.utc)
        end_time = datetime(2024, 1, 2, tzinfo=timezone.utc)

        ctx.__getitem__.side_effect = lambda key: {
            "data_interval_start": start_time,
            "data_interval_end": end_time,
            "ti": MagicMock()
        }.get(key)

        ctx.ti.xcom_push = MagicMock()
        ctx.ti.xcom_pull = MagicMock()

        return ctx

    def test_successful_etl_pipeline(self, mock_dag, mock_context):
        """Test complete successful ETL pipeline."""
        # Mock XCom pull for transformation
        mock_context.ti.xcom_pull.return_value = 1

        # Execute extract
        mock_dag._extract_callable()

        # Verify extract results
        mock_context.ti.xcom_push.assert_called_with(key="sales_raw_count", value=1)

        # Execute transform
        mock_dag._transform_callable()

        # Verify transform results
        assert mock_context.ti.xcom_push.call_count >= 2  # raw_count and cleaned_count

        # Execute quality check
        mock_dag._quality_check_callable()

        # Execute load to stage
        mock_dag._load_callable()

        # Execute load to mart
        mock_dag._mart_load_callable()

    def test_extract_with_empty_data(self, mock_dag, mock_context):
        """Test extract with no data returned."""
        # Mock empty extraction
        mock_dag.extract_data = MagicMock(return_value=[])
        mock_dag.load_raw_data = MagicMock(return_value=0)

        mock_dag._extract_callable()

        mock_context.ti.xcom_push.assert_called_with(key="sales_raw_count", value=0)

    def test_transform_with_no_raw_data(self, mock_dag, mock_context):
        """Test transform when no raw data exists."""
        mock_context.ti.xcom_pull.return_value = 0

        mock_dag._transform_callable()

        # Should still push cleaned_count = 0
        mock_context.ti.xcom_push.assert_called_with(key="sales_cleaned_count", value=0)

    def test_quality_check_with_no_data(self, mock_dag, mock_context):
        """Test quality check when no cleaned data exists."""
        mock_context.ti.xcom_pull.return_value = 0

        mock_dag._quality_check_callable()

        # Should pass QC and push qc_passed = True
        mock_context.ti.xcom_push.assert_called_with(key="sales_qc_passed", value=True)

    def test_extract_api_error_handling(self, mock_dag, mock_context):
        """Test error handling during extraction."""
        from dags.exceptions import APIError

        mock_dag.extract_data = MagicMock(side_effect=APIError("API Error", status_code=500))

        with pytest.raises(ExtractionError):
            mock_dag._extract_callable()

    def test_transform_error_handling(self, mock_dag, mock_context):
        """Test error handling during transformation."""
        mock_context.ti.xcom_pull.return_value = 1
        mock_dag.transform_data = MagicMock(side_effect=ValueError("Transform error"))

        with pytest.raises(TransformationError):
            mock_dag._transform_callable()

    def test_quality_check_failure(self, mock_dag, mock_context):
        """Test quality check failure handling."""
        mock_context.ti.xcom_pull.return_value = 1

        # Mock quality check failure
        mock_dag.perform_quality_checks = MagicMock(return_value=False)

        with pytest.raises(DataQualityError):
            mock_dag._quality_check_callable()

    def test_mart_load_skip_when_qc_fails(self, mock_dag, mock_context):
        """Test that mart loading is skipped when QC fails."""
        mock_context.ti.xcom_pull.return_value = False

        # Should not raise error, just skip loading
        mock_dag._mart_load_callable()

        # Verify load_to_mart_layer was not called
        # (In real implementation, this would be checked)


class TestDataQualityIntegration:
    """Integration tests for data quality checks."""

    def test_sales_data_quality_checks(self):
        """Test comprehensive data quality checks for sales data."""
        # Create test data
        sales_data = pd.DataFrame({
            "sale_ts": pd.to_datetime(["2024-01-01 10:00:00", "2024-01-01 11:00:00"]),
            "supplier_article": ["ART001", "ART002"],
            "barcode": ["BAR001", "BAR002"],
            "nm_id": [12345, 67890],
            "warehouse_name": ["Warehouse A", "Warehouse B"],
            "quantity": [10, -5],  # One negative value to test validation
            "total_price": [1000.50, 500.25],
            "for_pay": [950.25, 475.25]
        })

        checker = DataQualityChecker("sales")
        passed = checker.check_dataframe(sales_data)

        # Should fail due to negative quantity
        assert not passed

        # Check that error was recorded
        error_results = [r for r in checker.results if not r.passed and r.severity == "ERROR"]
        assert len(error_results) > 0

    def test_data_profiling(self):
        """Test data profiling functionality."""
        # Create test data with some missing values
        test_data = pd.DataFrame({
            "col1": [1, 2, None, 4, 5],
            "col2": ["a", "b", "c", "d", "e"],
            "col3": [1.1, 2.2, 3.3, None, 5.5]
        })

        checker = DataQualityChecker("test")
        profile = checker.profile_dataframe(test_data)

        assert profile.row_count == 5
        assert profile.column_count == 3
        assert profile.missing_counts["col1"] == 1
        assert profile.missing_counts["col3"] == 1
        assert "col1" in profile.numeric_stats
        assert "col2" in profile.categorical_stats

    def test_duplicate_detection(self):
        """Test duplicate record detection."""
        # Create data with duplicates
        duplicate_data = pd.DataFrame({
            "key1": [1, 1, 2, 2],
            "key2": ["a", "a", "b", "b"],
            "value": [10, 10, 20, 30]  # Last record differs
        })

        checker = DataQualityChecker("sales")
        # Mock duplicate check keys
        checker._get_duplicate_check_keys = MagicMock(return_value=[["key1", "key2"]])

        passed = checker.check_dataframe(duplicate_data)

        # Should have warning about duplicates
        warning_results = [r for r in checker.results if not r.passed and r.severity == "WARNING"]
        assert len(warning_results) > 0


class TestETLPerformance:
    """Performance tests for ETL operations."""

    def test_large_dataset_handling(self):
        """Test handling of larger datasets."""
        # Create larger test dataset
        n_rows = 1000
        large_data = pd.DataFrame({
            "sale_ts": pd.date_range("2024-01-01", periods=n_rows, freq="1H"),
            "supplier_article": [f"ART{i:04d}" for i in range(n_rows)],
            "barcode": [f"BAR{i:04d}" for i in range(n_rows)],
            "nm_id": range(1000, 1000 + n_rows),
            "warehouse_name": ["Warehouse A"] * n_rows,
            "quantity": [10] * n_rows,
            "total_price": [100.50] * n_rows,
            "for_pay": [95.25] * n_rows
        })

        checker = DataQualityChecker("sales")

        # Should handle large dataset without issues
        passed = checker.check_dataframe(large_data)
        assert passed  # Data should be valid

        # Profile should work
        profile = checker.profile_dataframe(large_data)
        assert profile.row_count == n_rows


