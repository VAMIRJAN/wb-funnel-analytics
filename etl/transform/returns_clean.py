"""
Clean and transform returns data from Wildberries API.
Converts raw JSON data to structured DataFrame.
"""

import pandas as pd
from typing import List, Dict, Any
import logging

logger = logging.getLogger(__name__)


def clean_returns(raw_records: List[Dict[str, Any]]) -> pd.DataFrame:
    """
    Clean and transform raw returns data into structured format.

    Args:
        raw_records: List of raw returns records from WB API

    Returns:
        Cleaned pandas DataFrame
    """
    if not raw_records:
        logger.warning("No returns records to clean")
        return pd.DataFrame()

    logger.info(f"Cleaning {len(raw_records)} returns records")

    # Convert to DataFrame
    df = pd.DataFrame(raw_records)

    # Convert date field
    df['date'] = pd.to_datetime(df['date'], errors='coerce')

    # Rename columns to match database schema
    column_mapping = {
        'date': 'return_ts',
        'supplierArticle': 'supplier_article',
        'barcode': 'barcode',
        'nmId': 'nm_id',
        'warehouseName': 'warehouse_name',
        'quantity': 'quantity',
        'totalPrice': 'total_price',
        'salePrice': 'sale_price',
        'returnReason': 'return_reason'
    }

    df = df.rename(columns=column_mapping)

    # Ensure correct data types
    df['return_ts'] = pd.to_datetime(df['return_ts'])
    df['supplier_article'] = df['supplier_article'].astype(str)
    df['barcode'] = df['barcode'].astype(str)
    df['nm_id'] = df['nm_id'].astype('Int64')  # Nullable integer
    df['warehouse_name'] = df['warehouse_name'].astype(str)
    df['quantity'] = df['quantity'].astype('Int64')
    df['total_price'] = pd.to_numeric(df['total_price'], errors='coerce')
    df['sale_price'] = pd.to_numeric(df['sale_price'], errors='coerce')
    df['return_reason'] = df['return_reason'].astype(str)

    # Remove rows with null critical fields
    critical_fields = ['return_ts', 'nm_id', 'warehouse_name', 'quantity']
    df = df.dropna(subset=critical_fields)

    # Remove duplicates based on key fields
    df = df.drop_duplicates(
        subset=['return_ts', 'nm_id', 'warehouse_name', 'supplier_article'],
        keep='first'
    )

    logger.info(f"Cleaned returns data: {len(df)} records")
    return df
