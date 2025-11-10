"""
Extract funnel data from Wildberries Seller Analytics API.
Handles pagination and data collection.
"""

from typing import List, Dict, Any
from datetime import datetime, timedelta
import logging

from .wb_api_client import get_client

logger = logging.getLogger(__name__)


def fetch_funnel(date_from: str, max_pages: int = 10) -> List[Dict[str, Any]]:
    """
    Fetch funnel data from WB Seller Analytics API with pagination support.

    Args:
        date_from: Start date in ISO format (YYYY-MM-DDTHH:MM:SS)
        max_pages: Maximum number of pages to fetch (to prevent infinite loops)

    Returns:
        List of funnel records
    """
    client = get_client()
    all_funnel = []
    flag = 0
    page_count = 0

    # Calculate date_to (next day)
    date_from_dt = datetime.fromisoformat(date_from.replace('Z', '+00:00'))
    date_to_dt = date_from_dt + timedelta(days=1)
    date_to = date_to_dt.isoformat()

    logger.info(f"Starting funnel data extraction from {date_from} to {date_to}")

    while page_count < max_pages:
        try:
            # Get page of data
            funnel_page = client.get_funnel(
                date_from=date_from,
                date_to=date_to,
                flag=flag
            )

            if not funnel_page:
                logger.info(f"No more funnel data after {len(all_funnel)} records")
                break

            all_funnel.extend(funnel_page)
            page_count += 1

            logger.info(f"Fetched page {page_count}: {len(funnel_page)} funnel records "
                       f"(total: {len(all_funnel)})")

            # Check if we need to continue pagination
            if len(funnel_page) < 1000:  # Assuming 1000 is page size
                break

            # Update flag for next page
            if funnel_page:
                flag = funnel_page[-1].get("lastChangeDate", funnel_page[-1].get("date"))

        except Exception as e:
            logger.error(f"Error fetching funnel page {page_count}: {e}")
            break

    logger.info(f"Completed funnel extraction: {len(all_funnel)} total records")
    return all_funnel
