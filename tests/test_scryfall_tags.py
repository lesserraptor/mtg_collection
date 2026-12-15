"""Scryfall otag harvest: cached reads never fetch, harvest paginates and caches.

Every test redirects ``scryfall_tags.CACHE_DIR`` at a tmp dir and stubs the
``_fetch_json`` seam, so nothing here touches the network or ``data/``.
"""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pytest

from draft import scryfall_tags
from draft.advisor_adapter import DraftAdvisorAdapter
from draft.seventeenlands_cache import SeventeenLandsCache

from src.db.schema import DB_PATH, open_db
from src.draft import seventeenlands_cache

SET_CODE = "FRA"
FORMAT = "PremierDraft"


@pytest.fixture(autouse=True)
def _isolate_tags(tmp_path, monkeypatch):
    monkeypatch.setattr(scryfall_tags, "CACHE_DIR", tmp_path / "scryfall_otags")
    scryfall_tags.clear_memo()
    yield
    scryfall_tags.clear_memo()


def _seed(document):
    scryfall_tags.CACHE_DIR.mkdir(parents=True, exist_ok=True)
    path = scryfall_tags.CACHE_DIR / f"{SET_CODE.lower()}_otags.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def _stub_fetch(monkeypatch, responses):
    calls = []

    def fake(url):
        calls.append(url)
        return responses(url, len(calls))

    monkeypatch.setattr(scryfall_tags, "_fetch_json", fake)
    monkeypatch.setattr(scryfall_tags.time, "sleep", lambda *_: None)
    return calls


def _real_fra_card():
    conn = open_db(str(DB_PATH))
    try:
        row = conn.execute(
            "SELECT arena_id, name FROM cards WHERE upper(set_code) = ? "
            "AND arena_id IS NOT NULL LIMIT 1",
            (SET_CODE,),
        ).fetchone()
    finally:
        conn.close()
    return row["arena_id"], row["name"]


def test_load_never_fetches(monkeypatch):
    # Arrange
    _seed(
        {
            "fetched_at": "2026-01-01T00:00:00+00:00",
            "by_arena_id": {"123": ["removal"]},
            "by_name": {"Card A": ["removal"]},
        }
    )
    calls = _stub_fetch(monkeypatch, lambda url, n: (200, {"data": []}))
    before = scryfall_tags.scryfall_fetch_count

    # Act
    tags = scryfall_tags.load_tags(SET_CODE, allow_fetch=False)

    # Assert
    assert tags["Card A"] == ["removal"]
    assert scryfall_tags.scryfall_fetch_count == before
    assert calls == []


def test_missing_cache_and_no_fetch_returns_empty(monkeypatch):
    # Arrange
    calls = _stub_fetch(monkeypatch, lambda url, n: (200, {"data": []}))
    before = scryfall_tags.scryfall_fetch_count

    # Act
    tags = scryfall_tags.load_tags(SET_CODE, allow_fetch=False)
    arena_tags = scryfall_tags.load_arena_tags(SET_CODE, allow_fetch=False)

    # Assert
    assert tags == {}
    assert arena_tags == {}
    assert scryfall_tags.scryfall_fetch_count == before
    assert calls == []


def test_harvest_one_request_per_otag_then_cached(monkeypatch):
    # Arrange
    calls = _stub_fetch(
        monkeypatch,
        lambda url, n: (200, {"data": [{"name": "Card A", "arena_id": 123}]}),
    )
    before = scryfall_tags.scryfall_fetch_count

    # Act
    scryfall_tags.harvest(SET_CODE)
    first = scryfall_tags.scryfall_fetch_count
    scryfall_tags.harvest(SET_CODE)
    second = scryfall_tags.scryfall_fetch_count

    # Assert
    assert len(calls) == len(scryfall_tags.OTAG_QUERIES)
    assert first - before == len(scryfall_tags.OTAG_QUERIES)
    assert second == first
    files = list(scryfall_tags.CACHE_DIR.glob("*.json"))
    assert len(files) == 1


def test_harvest_follows_next_page(monkeypatch):
    # Arrange
    next_page = "https://api.scryfall.test/cards/search?page=2"

    def responses(url, n):
        if n == 1:
            return 200, {
                "data": [{"name": "Page One Card", "arena_id": 1}],
                "next_page": next_page,
            }
        if url == next_page:
            return 200, {
                "data": [{"name": "Page Two Card", "arena_id": 2}],
                "next_page": None,
            }
        return 200, {"data": [], "next_page": None}

    _stub_fetch(monkeypatch, responses)

    # Act
    document = scryfall_tags.harvest(SET_CODE)

    # Assert
    assert set(document["by_name"]) >= {"Page One Card", "Page Two Card"}
    cached = json.loads(
        (scryfall_tags.CACHE_DIR / f"{SET_CODE.lower()}_otags.json").read_text()
    )
    assert "Page One Card" in cached["by_name"]
    assert "Page Two Card" in cached["by_name"]


def test_tags_reach_adapter():
    # Arrange
    arena_id, name = _real_fra_card()
    _seed(
        {
            "fetched_at": "2026-01-01T00:00:00+00:00",
            "by_arena_id": {str(arena_id): ["removal"]},
            "by_name": {name: ["removal"]},
        }
    )
    adapter = DraftAdvisorAdapter(
        SeventeenLandsCache(scryfall_tags.CACHE_DIR / "unused.db"),
        SET_CODE,
        FORMAT,
        {arena_id: {"name": name}},
    )

    # Act
    card = adapter._build_card(arena_id)

    # Assert
    assert "removal" in card["tags"]


def test_adapter_does_not_mutate_cache_tags():
    # Arrange
    arena_id, name = _real_fra_card()
    _seed(
        {
            "fetched_at": "2026-01-01T00:00:00+00:00",
            "by_arena_id": {str(arena_id): ["removal"]},
            "by_name": {name: ["removal"]},
        }
    )
    adapter = DraftAdvisorAdapter(
        SeventeenLandsCache(scryfall_tags.CACHE_DIR / "unused.db"),
        SET_CODE,
        FORMAT,
        {arena_id: {"name": name}},
    )

    # Act
    first = adapter._build_card(arena_id)
    first["tags"].append("bogus")
    second = adapter._build_card(arena_id)
    loaded = scryfall_tags.load_tags(SET_CODE)
    loaded[name].append("bogus")

    # Assert
    assert second["tags"] == ["removal"]
    assert "bogus" not in scryfall_tags.load_tags(SET_CODE)[name]


def test_dead_tag_queries_removed():
    # Assert
    assert not hasattr(seventeenlands_cache, "TAG_QUERIES")
    assert not hasattr(seventeenlands_cache, "SCRYFALL_BASE_URL")


def test_normalise_card_name_collapses_whitespace_around_the_split_marker():
    assert scryfall_tags.normalise_card_name("A//B") == scryfall_tags.normalise_card_name(
        "A // B"
    )
