"""
test_api_extractor.py - Tests pagination and retry behavior of APIExtractor
using unittest.mock, so no real network call is made.
"""
from unittest.mock import patch, MagicMock

import requests

from src.extractors.api_extractor import APIExtractor


def _mock_response(payload, status_code=200):
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = payload
    resp.raise_for_status = MagicMock()
    if status_code >= 400:
        resp.raise_for_status.side_effect = requests.exceptions.HTTPError(response=resp)
    return resp


def test_follows_pagination():
    page1 = {"orders": [{"order_id": "ORD-1"}], "has_more": True, "next_page": 2}
    page2 = {"orders": [{"order_id": "ORD-2"}], "has_more": False}

    with patch("requests.get", side_effect=[_mock_response(page1), _mock_response(page2)]):
        extractor = APIExtractor(endpoint="https://api.example.com/orders", api_key="fake-key")
        orders = extractor.extract_orders(date_from="2024-01-01")

    assert [o["order_id"] for o in orders] == ["ORD-1", "ORD-2"]


def test_retries_on_connection_error_then_succeeds():
    good_page = {"orders": [{"order_id": "ORD-1"}], "has_more": False}

    with patch(
        "requests.get",
        side_effect=[requests.exceptions.ConnectionError("boom"), _mock_response(good_page)],
    ):
        with patch("time.sleep"):  # don't actually wait during tests
            extractor = APIExtractor(endpoint="https://api.example.com/orders", api_key="fake-key")
            orders = extractor.extract_orders(date_from="2024-01-01")

    assert len(orders) == 1


def test_uses_mock_fixture_when_mock_path_set(tmp_path):
    import json
    fixture = {"orders": [{"order_id": "ORD-99"}], "has_more": False}
    fixture_path = tmp_path / "orders.json"
    fixture_path.write_text(json.dumps(fixture))

    extractor = APIExtractor(endpoint="unused", api_key="unused", mock_path=fixture_path)
    orders = extractor.extract_orders(date_from="2024-01-01")

    assert orders == [{"order_id": "ORD-99"}]
