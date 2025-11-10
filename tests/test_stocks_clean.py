"""
Unit tests for stocks_clean.py module.
"""

import pytest
import pandas as pd
from datetime import datetime
from etl.transform.stocks_clean import clean_stocks


class TestStocksClean:
    """Test cases for stocks data cleaning."""

    def test_clean_stocks_valid_data(self):
        """Test cleaning valid stocks data."""
        raw_data = [
            {
                "date": "2024-01-01T10:00:00",
                "supplierArticle": "ART001",
                "barcode": "BAR001",
                "nmId": 12345,
                "warehouseName": "Warehouse A",
                "quantityFull": 100,
                "quantityNotInOrders": 80,
                "quantityInOrders": 20
            },
            {
                "date": "2024-01-01T11:00:00",
                "supplierArticle": "ART002",
                "barcode": "BAR002",
                "nmId": 67890,
                "warehouseName": "Warehouse B",
                "quantityFull": 50,
                "quantityNotInOrders": 30,
                "quantityInOrders": 20
            }
        ]

        result = clean_stocks(raw_data)

        # Check structure
        assert len(result) == 2
        assert list(result.columns) == [
            'report_date', 'supplier_article', 'barcode', 'nm_id',
            'warehouse_name', 'quantity_full', 'quantity_not_in_orders', 'quantity_in_orders'
        ]

        # Check data types
        assert pd.api.types.is_datetime64_any_dtype(result['report_date'])
        assert result['supplier_article'].dtype == 'object'
        assert result['nm_id'].dtype == 'Int64'
        assert result['quantity_full'].dtype == 'Int64'
        assert result['quantity_not_in_orders'].dtype == 'Int64'
        assert result['quantity_in_orders'].dtype == 'Int64'

    def test_clean_stocks_empty_data(self):
        """Test cleaning empty stocks data."""
        result = clean_stocks([])
        assert result.empty
        assert isinstance(result, pd.DataFrame)

    def test_clean_stocks_missing_critical_fields(self):
        """Test handling missing critical fields."""
        raw_data = [
            {
                "date": "2024-01-01T10:00:00",
                "supplierArticle": "ART001",
                # Missing nmId
                "warehouseName": "Warehouse A",
                "quantityFull": 100,
                "quantityNotInOrders": 80,
                "quantityInOrders": 20
            }
        ]

        result = clean_stocks(raw_data)

        # Should remove record with missing critical field
        assert result.empty

    def test_clean_stocks_duplicate_removal(self):
        """Test duplicate record removal."""
        raw_data = [
            {
                "date": "2024-01-01T10:00:00",
                "supplierArticle": "ART001",
                "barcode": "BAR001",
                "nmId": 12345,
                "warehouseName": "Warehouse A",
                "quantityFull": 100,
                "quantityNotInOrders": 80,
                "quantityInOrders": 20
            },
            {
                "date": "2024-01-01T10:00:00",
                "supplierArticle": "ART001",
                "barcode": "BAR001",
                "nmId": 12345,
                "warehouseName": "Warehouse A",
                "quantityFull": 150,  # Different quantity
                "quantityNotInOrders": 120,
                "quantityInOrders": 30
            }
        ]

        result = clean_stocks(raw_data)

        # Should keep only one record
        assert len(result) == 1
        assert result.iloc[0]['quantity_full'] == 100  # First occurrence kept

    def test_clean_stocks_invalid_date(self):
        """Test handling invalid date values."""
        raw_data = [
            {
                "date": "invalid_date",
                "supplierArticle": "ART001",
                "barcode": "BAR001",
                "nmId": 12345,
                "warehouseName": "Warehouse A",
                "quantityFull": 100,
                "quantityNotInOrders": 80,
                "quantityInOrders": 20
            }
        ]

        result = clean_stocks(raw_data)

        # Should remove record with invalid date
        assert result.empty

    def test_clean_stocks_numeric_conversion(self):
        """Test numeric field conversion."""
        raw_data = [
            {
                "date": "2024-01-01T10:00:00",
                "supplierArticle": "ART001",
                "barcode": "BAR001",
                "nmId": "12345",  # String instead of int
                "warehouseName": "Warehouse A",
                "quantityFull": "100",  # String instead of int
                "quantityNotInOrders": 80,
                "quantityInOrders": 20
            }
        ]

        result = clean_stocks(raw_data)

        # Should convert to correct types
        assert result.iloc[0]['nm_id'] == 12345
        assert result.iloc[0]['quantity_full'] == 100
