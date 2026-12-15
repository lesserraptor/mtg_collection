import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))       # mtg/ root for src.* imports
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))  # mtg/src for draft.*/web.* imports

# Pre-import src.* packages that test modules need, before any test module
# can trigger src/draft/deck_builder_adapter.py, which replaces
# sys.modules["src"] with a copy from a different project tree.
from src.config import DATA_DIR  # noqa: F401
from src.web.app import app  # noqa: F401
from src.draft.state import DraftState  # noqa: F401
from src.draft.seventeen_lands import get_ratings  # noqa: F401
from src.draft import scryfall_tags  # noqa: F401

import pytest

from draft.seventeenlands_cache import SeventeenLandsCache


@pytest.fixture(autouse=True)
def block_otag_harvest(monkeypatch):
    """Hold back the render path's background otag harvest.

    ``log_scanner.render_pack_html`` starts ``harvest_if_stale`` in a daemon
    thread; unpatched it would fetch from Scryfall and write into
    ``data/scryfall_otags/``. Records the set codes instead so a test can assert
    the call, and leaves per-test patches free to override this one.
    """
    calls: list[str] = []

    def _record(set_code: str) -> None:
        calls.append(set_code)

    for name, module in list(sys.modules.items()):
        if name == "scryfall_tags" or name.endswith(".scryfall_tags"):
            monkeypatch.setattr(module, "harvest_if_stale", _record, raising=False)
    return calls


def pytest_addoption(parser):
    parser.addoption(
        "--run-live-api",
        action="store_true",
        default=False,
        help="run live API integration tests (hits real 17LANDS / Scryfall endpoints)",
    )


def pytest_configure(config):
    config.addinivalue_line(
        "markers", "live_api: live API integration test; run only with --run-live-api"
    )


@pytest.fixture
def tmp_cache_path(tmp_path):
    return tmp_path / "test_cache.db"


@pytest.fixture
def seventeen_lands_cache(tmp_cache_path):
    return SeventeenLandsCache(tmp_cache_path)


@pytest.fixture
def mock_card_dict():
    return {
        "arena_id": 12345,
        "name": "Test Card",
        "colors": "WU",
        "type_line": "Creature — Human Wizard",
        "mana_cost": "{1}{W}{U}",
        "cmc": 3,
        "oracle_text": "Flying",
        "set_code": "FRA",
        "rarity": "uncommon",
        "image_uri_front": "https://example.com/card.png",
    }


@pytest.fixture
def mock_pool(mock_card_dict):
    cards = []
    for i in range(7):
        card = dict(mock_card_dict)
        card["arena_id"] = 1000 + i
        card["name"] = f"Card {i}"
        card["colors"] = "WU" if i % 2 == 0 else "R"
        cards.append(card)
    return cards
