"""Live API verification for the Scryfall /sets endpoint (opt-in).

Hits https://api.scryfall.com/sets and verifies status code, response shape
(object == "list", data is a list) and that the first set carries code + name.
Skipped unless --run-live-api is passed.
"""

import httpx
import pytest

BASE_URL = "https://api.scryfall.com/sets"


@pytest.fixture(autouse=True)
def _skip_without_live_api_flag(pytestconfig):
    if not pytestconfig.getoption("--run-live-api"):
        pytest.skip("live API test; enable with --run-live-api")


@pytest.mark.live_api
def test_scryfall_sets_status_and_shape():
    """GET /sets returns HTTP 200 with object == "list" and a data list."""
    resp = httpx.get(BASE_URL, timeout=20.0)
    assert resp.status_code == 200

    payload = resp.json()
    assert payload["object"] == "list"
    assert isinstance(payload["data"], list)
    assert len(payload["data"]) > 0


@pytest.mark.live_api
def test_scryfall_sets_first_entry_has_code_and_name():
    """First set entry carries code and name fields."""
    resp = httpx.get(BASE_URL, timeout=20.0)
    assert resp.status_code == 200

    payload = resp.json()
    assert len(payload["data"]) > 0

    first = payload["data"][0]
    assert isinstance(first, dict)
    assert "code" in first
    assert "name" in first
