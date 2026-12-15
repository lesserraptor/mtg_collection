"""Live API verification for the 17LANDS card_data endpoint (opt-in).

Hits https://www.17lands.com/api/card_data with expansion=FRA and
event_type=PremierDraft and verifies status code, response shape and
calling-convention correctness. Skipped unless --run-live-api is passed.
"""

import httpx
import pytest

BASE_URL = "https://www.17lands.com/api/card_data"
PARAMS = {"expansion": "FRA", "event_type": "PremierDraft"}

# Normalized-equivalent keys the first card entry is expected to carry.
# arena_id -> mtga_id, colors -> color, gihwr -> ever_drawn_win_rate,
# ohwr -> opening_hand_win_rate, gwr -> win_rate, ata -> avg_pick,
# alasa -> avg_seen.
_EXPECTED_CARD_KEYS = (
    "mtga_id",
    "name",
    "color",
    "ever_drawn_win_rate",
    "opening_hand_win_rate",
    "win_rate",
    "avg_pick",
    "avg_seen",
)


@pytest.fixture(autouse=True)
def _skip_without_live_api_flag(pytestconfig):
    if not pytestconfig.getoption("--run-live-api"):
        pytest.skip("live API test; enable with --run-live-api")


@pytest.mark.live_api
def test_seventeenlands_card_data_status_and_shape():
    """GET card_data returns HTTP 200 and a list of card entries."""
    resp = httpx.get(BASE_URL, params=PARAMS, timeout=20.0)
    assert resp.status_code == 200

    payload = resp.json()
    # 17LANDS wraps the card list under a "data" key.
    cards = payload["data"] if isinstance(payload, dict) else payload
    assert isinstance(cards, list)
    assert len(cards) > 0


@pytest.mark.live_api
def test_seventeenlands_card_data_first_entry_keys():
    """First card entry carries the expected rating/metadata keys."""
    resp = httpx.get(BASE_URL, params=PARAMS, timeout=20.0)
    assert resp.status_code == 200

    payload = resp.json()
    cards = payload["data"] if isinstance(payload, dict) else payload
    assert len(cards) > 0

    first = cards[0]
    assert isinstance(first, dict)
    for key in _EXPECTED_CARD_KEYS:
        assert key in first, f"missing key {key!r} in {list(first.keys())}"
