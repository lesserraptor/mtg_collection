"""One set/format is fetched once: simple and advisor mode share the cache.

Every assertion runs against the persisted on-disk cache, so fetch_count must
not move. Cold-cache checks use allow_fetch=False, which can never touch the
network, proving the no-live-call guarantee.
"""

import asyncio
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pytest

from draft import log_scanner
from draft.log_scanner import _advisor_cache_for, _get_advisor, warm_advisor_cache

from src.db.schema import DB_PATH
from src.draft import seventeen_lands
from src.draft.seventeenlands_cache import SeventeenLandsCache, fetch_count

SET_CODE = "FRA"
FORMAT = "PremierDraft"


class _AppState:
    def __init__(self, db_path):
        self.db_path = db_path


class _App:
    def __init__(self, state):
        self.state = state


@pytest.fixture(autouse=True)
def _reset_shared_state():
    log_scanner._advisor_cache = None
    log_scanner._advisor_adapter = None
    log_scanner._advisor_key = None
    seventeen_lands._RATINGS_CACHE.clear()
    seventeen_lands._shared_cache = None
    yield
    log_scanner._advisor_cache = None
    log_scanner._advisor_adapter = None
    log_scanner._advisor_key = None
    seventeen_lands._RATINGS_CACHE.clear()
    seventeen_lands._shared_cache = None


def _seed_cache_db(tmp_path):
    """Copy the real persisted ratings into a temp DB (no network needed)."""
    dst_path = tmp_path / "seeded_cache.db"
    src = sqlite3.connect(str(DB_PATH))
    rows = src.execute("SELECT key, value FROM draft_advisor_cache").fetchall()
    src.close()
    dst = sqlite3.connect(str(dst_path))
    dst.execute(
        "CREATE TABLE IF NOT EXISTS draft_advisor_cache ("
        "key TEXT PRIMARY KEY, value JSON, "
        "updated_at TEXT DEFAULT CURRENT_TIMESTAMP)"
    )
    dst.executemany(
        "INSERT OR REPLACE INTO draft_advisor_cache (key, value) VALUES (?, ?)",
        rows,
    )
    dst.commit()
    dst.close()
    return dst_path


def test_warm_cache_reads_without_fetching(tmp_path):
    # Arrange
    seeded = _seed_cache_db(tmp_path)
    before = fetch_count

    # Act
    cards = SeventeenLandsCache(seeded).fetch_set_ratings(
        SET_CODE, FORMAT, allow_fetch=False
    )

    # Assert
    assert cards
    assert fetch_count == before


def test_cold_cache_with_allow_fetch_false_never_calls_network(tmp_path):
    # Arrange
    cold = tmp_path / "cold.db"
    before = fetch_count

    # Act
    cards = SeventeenLandsCache(cold).fetch_set_ratings(
        SET_CODE, FORMAT, allow_fetch=False
    )

    # Assert
    assert cards == []
    assert fetch_count == before


def test_simple_and_advisor_share_one_advisor_cache(tmp_path):
    # Arrange
    seeded = _seed_cache_db(tmp_path)
    app = _App(_AppState(str(seeded)))
    before = fetch_count

    # Act
    warm_advisor_cache(app, SET_CODE, FORMAT)
    cache = _advisor_cache_for(app)
    advisor = _get_advisor(app, SET_CODE, FORMAT)
    again = _advisor_cache_for(app)

    # Assert
    assert fetch_count == before
    assert again is cache
    assert advisor.cache is cache
    assert advisor._cache_cards, "warm ratings reached the adapter"


def test_advisor_is_reused_for_same_set_and_format(tmp_path):
    # Arrange
    seeded = _seed_cache_db(tmp_path)
    app = _App(_AppState(str(seeded)))

    # Act
    first = _get_advisor(app, SET_CODE, FORMAT)
    second = _get_advisor(app, SET_CODE, FORMAT)

    # Assert
    assert first is second


def test_seventeen_lands_uses_a_single_shared_cache_instance():
    # Arrange
    before = fetch_count

    # Act
    first = seventeen_lands._get_shared_cache()
    second = seventeen_lands._get_shared_cache()
    ratings_a = asyncio.run(seventeen_lands.get_ratings(SET_CODE, FORMAT))
    ratings_b = asyncio.run(seventeen_lands.get_ratings(SET_CODE, FORMAT))

    # Assert
    assert first is second
    assert fetch_count == before, "warm on-disk cache must serve both ratings calls"
    assert ratings_a
    assert ratings_a is ratings_b
