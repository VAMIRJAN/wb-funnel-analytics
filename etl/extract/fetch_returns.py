"""
Extract returns data from Wildberries API.
Handles pagination and data collection.
"""

from typing import List, Dict, Any
from datetime import datetime, timedelta
import logging

from .wb_api_client import get_client

logger = logging.getLogger(__name__)


def fetch_returns(date_from: str, max_pages: int = 10) -> List[Dict[str, Any]]:
    """
    Fetch returns data from WB API with pagination support.

    Args:
        date_from: Start date in ISO format (YYYY-MM-DDTHH:MM:SS)
        max_pages: Maximum number of pages to fetch (to prevent infinite loops)

    Returns:
        List of returns records
    """
    client = get_client()
    all_returns = []
    flag = 0
    page_count = 0

    logger.info(f"Starting returns data extraction from {date_from}")

    while page_count < max_pages:
        try:
            # Get page of data
            returns_page = client.get_returns(date_from=date_from, flag=flag)

            if not returns_page:
                logger.info(f"No more returns data after {len(all_returns)} records")
                break

            all_returns.extend(returns_page)
            page_count += 1

            logger.info(f"Fetched page {page_count}: {len(returns_page)} returns records "
                       f"(total: {len(all_returns)})")

            # Check if we need to continue pagination
            if len(returns_page) < 1000:  # Assuming 1000 is page size
                break

            # Update flag for next page (last record date)
            if returns_page:
                flag = returns_page[-1].get("lastChangeDate", returns_page[-1].get("date"))

        except Exception as e:
            logger.error(f"Error fetching returns page {page_count}: {e}")
            break

    logger.info(f"Completed returns extraction: {len(all_returns)} total records")
    return all_returns
