"""
Clean and transform stocks data from Wildberries API.
Converts raw JSON data to structured DataFrame.
"""

import pandas as pd
from typing import List, Dict, Any
import logging

logger = logging.getLogger(__name__)


def clean_stocks(raw_records: List[Dict[str, Any]]) -> pd.DataFrame:
    """
    Clean and transform raw stocks data into structured format.

    Args:
        raw_records: List of raw stocks records from WB API

    Returns:
        Cleaned pandas DataFrame
    """
    if not raw_records:
        logger.warning("No stocks records to clean")
        return pd.DataFrame()

    logger.info(f"Cleaning {len(raw_records)} stocks records")

    # Convert to DataFrame
    df = pd.DataFrame(raw_records)

    # Convert date field
    df['date'] = pd.to_datetime(df['date'], errors='coerce')

    # Rename columns to match database schema
    column_mapping = {
        'date': 'report_date',
        'supplierArticle': 'supplier_article',
        'barcode': 'barcode',
        'nmId': 'nm_id',
        'warehouseName': 'warehouse_name',
        'quantityFull': 'quantity_full',
        'quantityNotInOrders': 'quantity_not_in_orders',
        'quantityInOrders': 'quantity_in_orders'
    }

    df = df.rename(columns=column_mapping)

    # Ensure correct data types
    df['report_date'] = pd.to_datetime(df['report_date'])
    df['supplier_article'] = df['supplier_article'].astype(str)
    df['barcode'] = df['barcode'].astype(str)
    df['nm_id'] = df['nm_id'].astype('Int64')  # Nullable integer
    df['warehouse_name'] = df['warehouse_name'].astype(str)
    df['quantity_full'] = df['quantity_full'].astype('Int64')
    df['quantity_not_in_orders'] = df['quantity_not_in_orders'].astype('Int64')
    df['quantity_in_orders'] = df['quantity_in_orders'].astype('Int64')

    # Remove rows with null critical fields
    critical_fields = ['report_date', 'nm_id', 'warehouse_name', 'quantity_full']
    df = df.dropna(subset=critical_fields)

    # Remove duplicates based on key fields
    df = df.drop_duplicates(
        subset=['report_date', 'nm_id', 'warehouse_name', 'supplier_article'],
        keep='first'
    )

    logger.info(f"Cleaned stocks data: {len(df)} records")
    return df
