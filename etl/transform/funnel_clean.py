"""
Clean and transform funnel data from Wildberries Seller Analytics API.
Converts raw JSON data to structured DataFrame.
"""

import pandas as pd
from typing import List, Dict, Any
import logging

logger = logging.getLogger(__name__)


def clean_funnel(raw_records: List[Dict[str, Any]]) -> pd.DataFrame:
    """
    Clean and transform raw funnel data into structured format.

    Args:
        raw_records: List of raw funnel records from WB API

    Returns:
        Cleaned pandas DataFrame
    """
    if not raw_records:
        logger.warning("No funnel records to clean")
        return pd.DataFrame()

    logger.info(f"Cleaning {len(raw_records)} funnel records")

    # Convert to DataFrame
    df = pd.DataFrame(raw_records)

    # Convert date field
    df['dt'] = pd.to_datetime(df['dt'], errors='coerce')

    # Rename columns to match database schema
    column_mapping = {
        'dt': 'report_date',
        'nmID': 'nm_id',
        'views': 'views',
        'cart': 'cart_adds',
        'orders': 'orders',
        'buyouts': 'buyouts'
    }

    df = df.rename(columns=column_mapping)

    # Ensure correct data types
    df['report_date'] = pd.to_datetime(df['report_date'])
    df['nm_id'] = df['nm_id'].astype('Int64')  # Nullable integer
    df['views'] = df['views'].astype('Int64')
    df['cart_adds'] = df['cart_adds'].astype('Int64')
    df['orders'] = df['orders'].astype('Int64')
    df['buyouts'] = df['buyouts'].astype('Int64')

    # Remove rows with null critical fields
    critical_fields = ['report_date', 'nm_id']
    df = df.dropna(subset=critical_fields)

    # Fill missing metrics with 0
    metric_fields = ['views', 'cart_adds', 'orders', 'buyouts']
    df[metric_fields] = df[metric_fields].fillna(0)

    # Remove duplicates based on key fields
    df = df.drop_duplicates(subset=['report_date', 'nm_id'], keep='first')

    # Validate funnel logic (orders should not exceed cart_adds, etc.)
    invalid_funnel = (
        (df['cart_adds'] > df['views']) |
        (df['orders'] > df['cart_adds']) |
        (df['buyouts'] > df['orders'])
    )

    if invalid_funnel.any():
        logger.warning(f"Found {invalid_funnel.sum()} records with invalid funnel logic")
        # Could either fix or remove - for now we'll keep but log

    logger.info(f"Cleaned funnel data: {len(df)} records")
    return df
