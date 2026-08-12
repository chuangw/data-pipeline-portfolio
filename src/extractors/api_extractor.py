"""
api_extractor.py - Pulls order data from the Orders REST API.

Implements:
  - Bearer-token authentication
  - Page-following (`has_more` / `next_page`, matching the sample response
    shape in data/input/orders_sample.json)
  - Retry with exponential backoff on timeouts/5xx via retry_with_backoff
  - A `mock_path` fallback so this is runnable/demoable without a live API --
    common in real pipelines too (local/dev environments hit a fixture
    instead of the real third-party API).
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Dict, List, Optional

import requests

from src.utils.logging_config import get_logger
from src.utils.retry import retry_with_backoff

logger = get_logger(__name__)

RETRYABLE_EXCEPTIONS = (requests.exceptions.Timeout, requests.exceptions.ConnectionError)


class APIExtractor:
    def __init__(self, endpoint: str, api_key: str, mock_path: Optional[Path] = None):
        self.endpoint = endpoint
        self.api_key = api_key
        # If set, read/paginate through a local JSON fixture instead of
        # calling the network -- lets this run in CI / this sandbox / demos.
        self.mock_path = mock_path

    @retry_with_backoff(exceptions=RETRYABLE_EXCEPTIONS, max_attempts=3, base_delay_seconds=2.0)
    def _fetch_page(self, date_from: str, page: int) -> Dict:
        if self.mock_path is not None:
            return self._fetch_mock_page(page)

        response = requests.get(
            self.endpoint,
            headers={"Authorization": f"Bearer {self.api_key}"},
            params={"date_from": date_from, "page": page},
            timeout=10,
        )
        if response.status_code >= 500:
            # Treat 5xx like a transient failure worth retrying.
            response.raise_for_status()
        elif response.status_code == 429:
            raise requests.exceptions.ConnectionError("Rate limited (429)")
        response.raise_for_status()
        return response.json()

    def _fetch_mock_page(self, page: int) -> Dict:
        logger.info("Using mock API fixture at %s (page=%d)", self.mock_path, page)
        with open(self.mock_path) as f:
            data = json.load(f)
        # The single-page fixture has has_more=True to demonstrate the
        # pagination code path; force it False on the "2nd page" so the
        # loop terminates when demoing against the fixture.
        if page > 1:
            data = {**data, "has_more": False}
        return data

    def extract_orders(self, date_from: str, max_pages: int = 50) -> List[Dict]:
        """Follows pagination until has_more is False, returns flat list of orders."""
        all_orders: List[Dict] = []
        page = 1
        while page <= max_pages:
            logger.info("Fetching orders page %d (date_from=%s)", page, date_from)
            payload = self._fetch_page(date_from, page)
            orders = payload.get("orders", [])
            all_orders.extend(orders)
            if not payload.get("has_more"):
                break
            page += 1
        logger.info("Extracted %d orders across %d page(s)", len(all_orders), page)
        return all_orders
