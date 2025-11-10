"""
Unit tests for sales_clean.py module.
"""

import pytest
import pandas as pd
from datetime import datetime
from etl.transform.sales_clean import clean_sales


class TestSalesClean:
    """Test cases for sales data cleaning."""

    def test_clean_sales_valid_data(self):
        """Test cleaning valid sales data."""
        raw_data = [
            {
                "date": "2024-01-01T10:00:00",
                "supplierArticle": "ART001",
                "barcode": "BAR001",
                "nmId": 12345,
                "warehouseName": "Warehouse A",
                "quantity": 10,
                "totalPrice": 1000.50,
                "forPay": 950.25
            },
            {
                "date": "2024-01-01T11:00:00",
                "supplierArticle": "ART002",
                "barcode": "BAR002",
                "nmId": 67890,
                "warehouseName": "Warehouse B",
                "quantity": 5,
                "totalPrice": 500.25,
                "forPay": 475.25
            }
        ]

        result = clean_sales(raw_data)

        # Check structure
        assert len(result) == 2
        assert list(result.columns) == [
            'sale_ts', 'supplier_article', 'barcode', 'nm_id',
            'warehouse_name', 'quantity', 'total_price', 'for_pay'
        ]

        # Check data types
        assert pd.api.types.is_datetime64_any_dtype(result['sale_ts'])
        assert result['supplier_article'].dtype == 'object'
        assert result['nm_id'].dtype == 'Int64'
        assert result['quantity'].dtype == 'Int64'
        assert pd.api.types.is_numeric_dtype(result['total_price'])

    def test_clean_sales_empty_data(self):
        """Test cleaning empty sales data."""
        result = clean_sales([])
        assert result.empty
        assert isinstance(result, pd.DataFrame)

    def test_clean_sales_missing_critical_fields(self):
        """Test handling missing critical fields."""
        raw_data = [
            {
                "date": "2024-01-01T10:00:00",
                "supplierArticle": "ART001",
                # Missing nmId
                "warehouseName": "Warehouse A",
                "quantity": 10,
                "totalPrice": 1000.50,
                "forPay": 950.25
            }
        ]

        result = clean_sales(raw_data)

        # Should remove record with missing critical field
        assert result.empty

    def test_clean_sales_duplicate_removal(self):
        """Test duplicate record removal."""
        raw_data = [
            {
                "date": "2024-01-01T10:00:00",
                "supplierArticle": "ART001",
                "barcode": "BAR001",
                "nmId": 12345,
                "warehouseName": "Warehouse A",
                "quantity": 10,
                "totalPrice": 1000.50,
                "forPay": 950.25
            },
            {
                "date": "2024-01-01T10:00:00",
                "supplierArticle": "ART001",
                "barcode": "BAR001",
                "nmId": 12345,
                "warehouseName": "Warehouse A",
                "quantity": 15,  # Different quantity
                "totalPrice": 1500.75,
                "forPay": 1425.75
            }
        ]

        result = clean_sales(raw_data)

        # Should keep only one record
        assert len(result) == 1
        assert result.iloc[0]['quantity'] == 10  # First occurrence kept

    def test_clean_sales_invalid_date(self):
        """Test handling invalid date values."""
        raw_data = [
            {
                "date": "invalid_date",
                "supplierArticle": "ART001",
                "barcode": "BAR001",
                "nmId": 12345,
                "warehouseName": "Warehouse A",
                "quantity": 10,
                "totalPrice": 1000.50,
                "forPay": 950.25
            }
        ]

        result = clean_sales(raw_data)

        # Should remove record with invalid date
        assert result.empty

    def test_clean_sales_numeric_conversion(self):
        """Test numeric field conversion."""
        raw_data = [
            {
                "date": "2024-01-01T10:00:00",
                "supplierArticle": "ART001",
                "barcode": "BAR001",
                "nmId": "12345",  # String instead of int
                "warehouseName": "Warehouse A",
                "quantity": "10",  # String instead of int
                "totalPrice": "1000.50",  # String instead of float
                "forPay": 950.25
            }
        ]

        result = clean_sales(raw_data)

        # Should convert to correct types
        assert result.iloc[0]['nm_id'] == 12345
        assert result.iloc[0]['quantity'] == 10
        assert abs(result.iloc[0]['total_price'] - 1000.50) < 0.01
