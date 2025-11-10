"""
Clean and transform sales data from Wildberries API.
Converts raw JSON data to structured DataFrame.
"""

import pandas as pd
from typing import List, Dict, Any
import logging

logger = logging.getLogger(__name__)


def clean_sales(raw_records: List[Dict[str, Any]]) -> pd.DataFrame:
    """
    Clean and transform raw sales data into structured format.

    Args:
        raw_records: List of raw sales records from WB API

    Returns:
        Cleaned pandas DataFrame
    """
    if not raw_records:
        logger.warning("No sales records to clean")
        return pd.DataFrame()

    logger.info(f"Cleaning {len(raw_records)} sales records")

    # Convert to DataFrame
    df = pd.DataFrame(raw_records)

    # Convert date fields
    df['date'] = pd.to_datetime(df['date'], errors='coerce')

    # Rename columns to match database schema
    column_mapping = {
        'date': 'sale_ts',
        'supplierArticle': 'supplier_article',
        'barcode': 'barcode',
        'nmId': 'nm_id',
        'warehouseName': 'warehouse_name',
        'quantity': 'quantity',
        'totalPrice': 'total_price',
        'forPay': 'for_pay'
    }

    df = df.rename(columns=column_mapping)

    # Ensure correct data types
    df['sale_ts'] = pd.to_datetime(df['sale_ts'])
    df['supplier_article'] = df['supplier_article'].astype(str)
    df['barcode'] = df['barcode'].astype(str)
    df['nm_id'] = df['nm_id'].astype('Int64')  # Nullable integer
    df['warehouse_name'] = df['warehouse_name'].astype(str)
    df['quantity'] = df['quantity'].astype('Int64')
    df['total_price'] = pd.to_numeric(df['total_price'], errors='coerce')
    df['for_pay'] = pd.to_numeric(df['for_pay'], errors='coerce')

    # Remove rows with null critical fields
    critical_fields = ['sale_ts', 'nm_id', 'warehouse_name', 'quantity']
    df = df.dropna(subset=critical_fields)

    # Remove duplicates based on key fields
    df = df.drop_duplicates(
        subset=['sale_ts', 'nm_id', 'warehouse_name', 'supplier_article'],
        keep='first'
    )

    logger.info(f"Cleaned sales data: {len(df)} records")
    return df
