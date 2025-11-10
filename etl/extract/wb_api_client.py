"""
Wildberries API client for data extraction.
Provides unified interface for all WB API endpoints.
"""

import os
import time
import requests
from typing import Dict, List, Any, Optional
from datetime import datetime, timedelta
import logging

logger = logging.getLogger(__name__)


class WBAPIClient:
    """Client for Wildberries API endpoints."""

    def __init__(self, api_token: str = None):
        self.api_token = api_token or os.getenv("WB_API_TOKEN")
        if not self.api_token:
            raise ValueError("WB_API_TOKEN environment variable is required")

        self.base_url = "https://statistics-api.wildberries.ru"
        self.seller_url = "https://seller-analytics-api.wildberries.ru"
        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": self.api_token,
            "Content-Type": "application/json"
        })

        # Rate limiting
        self.last_request_time = 0
        self.min_request_interval = 1.0  # 1 second between requests

    def _rate_limit_wait(self):
        """Ensure minimum time between requests."""
        elapsed = time.time() - self.last_request_time
        if elapsed < self.min_request_interval:
            time.sleep(self.min_request_interval - elapsed)
        self.last_request_time = time.time()

    def _make_request(self, url: str, params: Dict = None) -> Dict:
        """Make HTTP request with error handling and retries."""
        self._rate_limit_wait()

        max_retries = 3
        for attempt in range(max_retries):
            try:
                response = self.session.get(url, params=params, timeout=30)

                if response.status_code == 200:
                    return response.json()
                elif response.status_code == 429:  # Rate limit
                    wait_time = 2 ** attempt  # Exponential backoff
                    logger.warning(f"Rate limit hit, waiting {wait_time}s")
                    time.sleep(wait_time)
                    continue
                else:
                    logger.error(f"API error: {response.status_code} - {response.text}")
                    response.raise_for_status()

            except requests.exceptions.RequestException as e:
                if attempt == max_retries - 1:
                    raise
                logger.warning(f"Request failed (attempt {attempt + 1}/{max_retries}): {e}")
                time.sleep(2 ** attempt)

        raise RuntimeError(f"Failed to get data from {url}")

    def get_sales(self, date_from: str, flag: int = 0) -> List[Dict]:
        """
        Get sales data from WB API.

        Args:
            date_from: Start date in YYYY-MM-DDTHH:MM:SS format
            flag: Pagination flag (0 for first page)

        Returns:
            List of sales records
        """
        url = f"{self.base_url}/api/v1/supplier/sales"
        params = {
            "dateFrom": date_from,
            "flag": flag
        }

        logger.info(f"Fetching sales data from {date_from}")
        response = self._make_request(url, params)

        return response if isinstance(response, list) else []

    def get_stocks(self, date_from: str) -> List[Dict]:
        """
        Get stocks data from WB API.

        Args:
            date_from: Date in YYYY-MM-DDTHH:MM:SS format

        Returns:
            List of stocks records
        """
        url = f"{self.base_url}/api/v1/supplier/stocks"
        params = {"dateFrom": date_from}

        logger.info(f"Fetching stocks data for {date_from}")
        response = self._make_request(url, params)

        return response if isinstance(response, list) else []

    def get_orders(self, date_from: str, flag: int = 0) -> List[Dict]:
        """
        Get orders data from WB API.

        Args:
            date_from: Start date in YYYY-MM-DDTHH:MM:SS format
            flag: Pagination flag (0 for first page)

        Returns:
            List of orders records
        """
        url = f"{self.base_url}/api/v1/supplier/orders"
        params = {
            "dateFrom": date_from,
            "flag": flag
        }

        logger.info(f"Fetching orders data from {date_from}")
        response = self._make_request(url, params)

        return response if isinstance(response, list) else []

    def get_returns(self, date_from: str, flag: int = 0) -> List[Dict]:
        """
        Get returns data from WB API.

        Args:
            date_from: Start date in YYYY-MM-DDTHH:MM:SS format
            flag: Pagination flag (0 for first page)

        Returns:
            List of returns records
        """
        url = f"{self.base_url}/api/v1/supplier/returns"
        params = {
            "dateFrom": date_from,
            "flag": flag
        }

        logger.info(f"Fetching returns data from {date_from}")
        response = self._make_request(url, params)

        return response if isinstance(response, list) else []

    def get_funnel(self, date_from: str, date_to: str, flag: int = 0) -> List[Dict]:
        """
        Get funnel data from WB Seller Analytics API.

        Args:
            date_from: Start date in YYYY-MM-DDTHH:MM:SS format
            date_to: End date in YYYY-MM-DDTHH:MM:SS format
            flag: Pagination flag (0 for first page)

        Returns:
            List of funnel records
        """
        url = f"{self.seller_url}/api/v1/nm-report/detail"
        params = {
            "dateFrom": date_from,
            "dateTo": date_to,
            "flag": flag
        }

        logger.info(f"Fetching funnel data from {date_from} to {date_to}")
        response = self._make_request(url, params)

        return response if isinstance(response, list) else []


# Global client instance
_client = None

def get_client() -> WBAPIClient:
    """Get or create WB API client instance."""
    global _client
    if _client is None:
        _client = WBAPIClient()
    return _client
