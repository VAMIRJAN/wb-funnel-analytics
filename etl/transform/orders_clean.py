"""
Clean and transform orders data from Wildberries API.
Converts raw JSON data to structured DataFrame.
"""

import pandas as pd
from typing import List, Dict, Any
import logging

logger = logging.getLogger(__name__)


def clean_orders(raw_records: List[Dict[str, Any]]) -> pd.DataFrame:
    """
    Clean and transform raw orders data into structured format.

    Args:
        raw_records: List of raw orders records from WB API

    Returns:
        Cleaned pandas DataFrame
    """
    if not raw_records:
        logger.warning("No orders records to clean")
        return pd.DataFrame()

    logger.info(f"Cleaning {len(raw_records)} orders records")

    # Convert to DataFrame
    df = pd.DataFrame(raw_records)

    # Convert date field
    df['date'] = pd.to_datetime(df['date'], errors='coerce')

    # Rename columns to match database schema
    column_mapping = {
        'date': 'order_ts',
        'supplierArticle': 'supplier_article',
        'barcode': 'barcode',
        'nmId': 'nm_id',
        'warehouseName': 'warehouse_name',
        'quantity': 'quantity',
        'totalPrice': 'total_price',
        'discountPercent': 'discount_percent',
        'isCancel': 'is_cancel'
    }

    df = df.rename(columns=column_mapping)

    # Ensure correct data types
    df['order_ts'] = pd.to_datetime(df['order_ts'])
    df['supplier_article'] = df['supplier_article'].astype(str)
    df['barcode'] = df['barcode'].astype(str)
    df['nm_id'] = df['nm_id'].astype('Int64')  # Nullable integer
    df['warehouse_name'] = df['warehouse_name'].astype(str)
    df['quantity'] = df['quantity'].astype('Int64')
    df['total_price'] = pd.to_numeric(df['total_price'], errors='coerce')
    df['discount_percent'] = pd.to_numeric(df['discount_percent'], errors='coerce').fillna(0)
    df['is_cancel'] = df['is_cancel'].astype(bool)

    # Remove rows with null critical fields
    critical_fields = ['order_ts', 'nm_id', 'warehouse_name', 'quantity']
    df = df.dropna(subset=critical_fields)

    # Remove duplicates based on key fields
    df = df.drop_duplicates(
        subset=['order_ts', 'nm_id', 'warehouse_name', 'supplier_article'],
        keep='first'
    )

    logger.info(f"Cleaned orders data: {len(df)} records")
    return df
