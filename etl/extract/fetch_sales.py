"""
Extract sales data from Wildberries API.
Handles pagination and data collection.
"""

from typing import List, Dict, Any
from datetime import datetime, timedelta
import logging

from .wb_api_client import get_client

logger = logging.getLogger(__name__)


def fetch_sales(date_from: str, max_pages: int = 10) -> List[Dict[str, Any]]:
    """
    Fetch sales data from WB API with pagination support.

    Args:
        date_from: Start date in ISO format (YYYY-MM-DDTHH:MM:SS)
        max_pages: Maximum number of pages to fetch (to prevent infinite loops)

    Returns:
        List of sales records
    """
    client = get_client()
    all_sales = []
    flag = 0
    page_count = 0

    logger.info(f"Starting sales data extraction from {date_from}")

    while page_count < max_pages:
        try:
            # Get page of data
            sales_page = client.get_sales(date_from=date_from, flag=flag)

            if not sales_page:
                logger.info(f"No more sales data after {len(all_sales)} records")
                break

            all_sales.extend(sales_page)
            page_count += 1

            logger.info(f"Fetched page {page_count}: {len(sales_page)} sales records "
                       f"(total: {len(all_sales)})")

            # Check if we need to continue pagination
            if len(sales_page) < 1000:  # Assuming 1000 is page size
                break

            # Update flag for next page (last record date)
            if sales_page:
                flag = sales_page[-1].get("lastChangeDate", sales_page[-1].get("date"))

        except Exception as e:
            logger.error(f"Error fetching sales page {page_count}: {e}")
            break

    logger.info(f"Completed sales extraction: {len(all_sales)} total records")
    return all_sales
