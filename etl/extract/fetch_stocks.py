"""
Extract stocks data from Wildberries API.
Handles daily stock reports.
"""

from typing import List, Dict, Any
from datetime import datetime, timedelta
import logging

from .wb_api_client import get_client

logger = logging.getLogger(__name__)


def fetch_stocks(date_from: str) -> List[Dict[str, Any]]:
    """
    Fetch stocks data from WB API.

    Args:
        date_from: Date in ISO format (YYYY-MM-DDTHH:MM:SS)

    Returns:
        List of stocks records
    """
    client = get_client()

    logger.info(f"Fetching stocks data for {date_from}")

    try:
        stocks_data = client.get_stocks(date_from=date_from)

        logger.info(f"Fetched {len(stocks_data)} stocks records")
        return stocks_data

    except Exception as e:
        logger.error(f"Error fetching stocks data: {e}")
        return []
