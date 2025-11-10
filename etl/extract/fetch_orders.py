"""
Extract orders data from Wildberries API.
Handles pagination and data collection.
"""

from typing import List, Dict, Any
from datetime import datetime, timedelta
import logging

from .wb_api_client import get_client

logger = logging.getLogger(__name__)


def fetch_orders(date_from: str, max_pages: int = 10) -> List[Dict[str, Any]]:
    """
    Fetch orders data from WB API with pagination support.

    Args:
        date_from: Start date in ISO format (YYYY-MM-DDTHH:MM:SS)
        max_pages: Maximum number of pages to fetch (to prevent infinite loops)

    Returns:
        List of orders records
    """
    client = get_client()
    all_orders = []
    flag = 0
    page_count = 0

    logger.info(f"Starting orders data extraction from {date_from}")

    while page_count < max_pages:
        try:
            # Get page of data
            orders_page = client.get_orders(date_from=date_from, flag=flag)

            if not orders_page:
                logger.info(f"No more orders data after {len(all_orders)} records")
                break

            all_orders.extend(orders_page)
            page_count += 1

            logger.info(f"Fetched page {page_count}: {len(orders_page)} orders records "
                       f"(total: {len(all_orders)})")

            # Check if we need to continue pagination
            if len(orders_page) < 1000:  # Assuming 1000 is page size
                break

            # Update flag for next page (last record date)
            if orders_page:
                flag = orders_page[-1].get("lastChangeDate", orders_page[-1].get("date"))

        except Exception as e:
            logger.error(f"Error fetching orders page {page_count}: {e}")
            break

    logger.info(f"Completed orders extraction: {len(all_orders)} total records")
    return all_orders
