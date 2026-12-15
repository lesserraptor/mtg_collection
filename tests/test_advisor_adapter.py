"""Tests for DraftAdvisorAdapter against the REAL engine and the persisted cache.

No engine, cache, or renderer is stubbed here: the adapter is driven exactly as
the web app drives it, backed by the on-disk FRA/PremierDraft cache that ships
with the project (scripts/advisor_probe.py proves it loads with zero API calls).
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from draft.advisor_adapter import DraftAdvisorAdapter

from src.db.schema import DB_PATH, open_db
from src.draft.seventeenlands_cache import SeventeenLandsCache, fetch_count

SET_CODE = "FRA"
FORMAT = "PremierDraft"


def _real_db_cards():
    conn = open_db(str(DB_PATH))
    try:
        rows = conn.execute(
            "SELECT arena_id, name, colors, type_line, mana_cost, cmc, "
            "oracle_text, set_code, rarity, image_uri_front "
            "FROM cards WHERE upper(set_code) = ?",
            (SET_CODE,),
        ).fetchall()
        return {row["arena_id"]: {key: row[key] for key in row.keys()} for row in rows}
    finally:
        conn.close()


def _rated_arena_ids():
    cache = SeventeenLandsCache(DB_PATH)
    cards = cache.fetch_set_ratings(SET_CODE, FORMAT, allow_fetch=False)
    return [c["arena_id"] for c in cards if c.get("arena_id") is not None]


def _real_adapter(pack_size=14):
    cards = _real_db_cards()
    rated = set(_rated_arena_ids())
    pack = [arena_id for arena_id in cards if arena_id in rated][:pack_size]
    adapter = DraftAdvisorAdapter(SeventeenLandsCache(DB_PATH), SET_CODE, FORMAT, cards)
    return adapter, pack


def _light_adapter():
    return DraftAdvisorAdapter(SeventeenLandsCache(DB_PATH), SET_CODE, FORMAT, {})


class _FailingCache:
    def fetch_set_ratings(self, *args, **kwargs):
        raise RuntimeError("db down")


def test_evaluate_pack_returns_list_of_dicts():
    # Arrange
    adapter, pack = _real_adapter()
    before = fetch_count

    # Act
    results = adapter.evaluate_pack(pack, pick=1, pack=1)

    # Assert
    assert fetch_count == before, "warm cache must not hit the 17lands API"
    assert results, "real engine must return recommendations for a rated pack"
    assert set(results[0]) == {
        "card_name",
        "score",
        "z_score",
        "wheel_chance",
        "reasoning",
        "is_elite",
        "arena_id",
        "colors",
        "cmc",
        "type_line",
    }


def test_recommendations_sorted_by_score_desc():
    # Arrange
    adapter, pack = _real_adapter()

    # Act
    results = adapter.evaluate_pack(pack, pick=1, pack=1)

    # Assert
    scores = [r["score"] for r in results]
    assert scores == sorted(scores, reverse=True)


def test_elite_flag_present():
    # Arrange
    adapter, pack = _real_adapter()

    # Act
    results = adapter.evaluate_pack(pack, pick=1, pack=1)

    # Assert
    assert all(isinstance(r["is_elite"], bool) for r in results)


def test_evaluate_pack_maps_arena_ids_back_to_pack():
    # Arrange
    adapter, pack = _real_adapter()

    # Act
    results = adapter.evaluate_pack(pack, pick=1, pack=1)

    # Assert
    assert {r["arena_id"] for r in results} <= set(pack)
    assert all(isinstance(r["colors"], list) for r in results)
    assert any(r["colors"] for r in results), "engine path must recover card colors"


def test_evaluate_pack_empty_pack():
    # Arrange
    adapter, _ = _real_adapter()

    # Act
    results = adapter.evaluate_pack([], pick=1, pack=1)

    # Assert
    assert results == []


def test_colors_normalized():
    # Assert
    assert DraftAdvisorAdapter._normalize_colors("WU") == ["W", "U"]
    assert DraftAdvisorAdapter._normalize_colors(["w", "u"]) == ["W", "U"]
    assert DraftAdvisorAdapter._normalize_colors([]) == []
    assert DraftAdvisorAdapter._normalize_colors(None) == []


def test_build_card_merges_cache_data(seventeen_lands_cache, mock_card_dict):
    # Arrange
    cache = seventeen_lands_cache
    cached_card = {
        "arena_id": mock_card_dict["arena_id"],
        "colors": ["W", "U"],
        "deck_colors": {"W": {"gihwr": 60.0}, "U": {"gihwr": 55.0}},
    }
    cache.memory_cache["v2:FRA:PremierDraft"] = [cached_card]
    base_card = {"arena_id": mock_card_dict["arena_id"], "name": "Base Card"}
    arena_id_to_card = {mock_card_dict["arena_id"]: base_card}
    adapter = DraftAdvisorAdapter(cache, "FRA", "PremierDraft", arena_id_to_card)

    # Act
    result = adapter._build_card(mock_card_dict["arena_id"])

    # Assert
    assert result["arena_id"] == mock_card_dict["arena_id"]
    assert result["name"] == "Base Card"
    assert result["colors"] == ["W", "U"]
    assert result["deck_colors"] == {"W": {"gihwr": 60.0}, "U": {"gihwr": 55.0}}


def test_build_card_unknown_arena_id(seventeen_lands_cache):
    # Arrange
    adapter = DraftAdvisorAdapter(
        seventeen_lands_cache, "FRA", "PremierDraft", {}
    )

    # Act
    result = adapter._build_card(99999)

    # Assert
    assert result["arena_id"] == 99999
    assert result["colors"] == []
    assert result["tags"] == []
    assert result["deck_colors"] == {}
    assert result["type_line"] == ""
    assert result["mana_cost"] == ""
    assert result["cmc"] is None
    assert result["oracle_text"] == ""
    assert result["name"] == "Unknown"


def test_init_cache_failure_graceful():
    # Arrange
    failing_cache = _FailingCache()

    # Act
    adapter = DraftAdvisorAdapter(failing_cache, "FRA", "PremierDraft", {})

    # Assert
    assert adapter._cache_cards == {}


def test_set_taken_is_immutable():
    # Arrange
    adapter = _light_adapter()
    original = {
        "arena_id": 12345,
        "name": "Test Card",
        "colors": "WU",
        "type_line": "Creature",
    }
    snapshot = dict(original)

    # Act
    adapter.set_taken([original])

    # Assert
    assert original == snapshot
    assert original["colors"] == "WU"


def test_set_taken_normalizes_colors():
    # Arrange
    adapter = _light_adapter()

    # Act
    adapter.set_taken([{"arena_id": 12345, "name": "Test Card", "colors": "WU"}])

    # Assert
    assert adapter.taken[0]["colors"] == ["W", "U"]


def test_set_taken_is_idempotent():
    # Arrange
    adapter = _light_adapter()
    picks = [
        {"arena_id": 100, "name": "A", "colors": "W"},
        {"arena_id": 101, "name": "B", "colors": "U"},
    ]

    # Act
    adapter.set_taken(picks)
    first = [dict(card) for card in adapter.taken]
    adapter.set_taken(picks)

    # Assert
    assert adapter.taken == first
    assert [card["count"] for card in adapter.taken] == [1, 1]


def test_set_taken_rebuilds_from_scratch():
    # Arrange
    adapter = _light_adapter()

    # Act
    adapter.set_taken([{"arena_id": 100, "name": "A", "colors": "W"}])
    adapter.set_taken([{"arena_id": 200, "name": "C", "colors": "B"}])

    # Assert
    assert [card["arena_id"] for card in adapter.taken] == [200]


def test_set_taken_aggregates_duplicates_with_count():
    # Arrange
    adapter = _light_adapter()
    picks = [
        {"arena_id": 100, "name": "A", "colors": "W"},
        {"arena_id": 100, "name": "A", "colors": "W"},
        {"arena_id": 101, "name": "B", "colors": "U"},
    ]

    # Act
    adapter.set_taken(picks)

    # Assert
    by_id = {card["arena_id"]: card for card in adapter.taken}
    assert len(adapter.taken) == 2
    assert by_id[100]["count"] == 2
    assert by_id[101]["count"] == 1


def test_set_taken_sums_existing_counts():
    # Arrange
    adapter = _light_adapter()

    # Act
    adapter.set_taken([{"arena_id": 100, "name": "A", "count": 2}])
    adapter.set_taken([{"arena_id": 100, "name": "A", "count": 3}])

    # Assert
    assert len(adapter.taken) == 1
    assert adapter.taken[0]["count"] == 3


def test_evaluate_pack_runs_with_populated_taken_pool():
    # Arrange
    adapter, pack = _real_adapter()
    adapter.set_taken([{"arena_id": pack[0], "name": "Taken", "colors": "W"}])

    # Act
    results = adapter.evaluate_pack(pack, pick=2, pack=1)

    # Assert
    assert adapter.taken, "taken pool survived into the evaluation"
    assert {r["arena_id"] for r in results} <= set(pack)
