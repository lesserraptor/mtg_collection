import re
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from draft.deck_builder_adapter import (  # noqa: E402
    suggest_decks,
    _pool_card,
    _fallback_deck,
    _record_from_stats,
)


def test_suggest_decks_returns_list(seventeen_lands_cache, mock_pool):
    # Arrange
    cache = seventeen_lands_cache

    # Act
    results = suggest_decks(mock_pool, cache, event_type="PremierDraft")

    # Assert
    assert isinstance(results, list)


def test_variant_has_required_keys(seventeen_lands_cache, mock_pool):
    # Arrange
    cache = seventeen_lands_cache

    # Act
    results = suggest_decks(mock_pool, cache, event_type="PremierDraft")

    # Assert
    assert len(results) >= 1
    for variant in results:
        assert set(variant) == {
            "label",
            "deck_cards",
            "sideboard_cards",
            "rating",
            "record",
            "colors",
        }


def test_fallback_when_suggest_unavailable(seventeen_lands_cache, mock_pool):
    # Arrange
    cache = seventeen_lands_cache

    # Act
    results = suggest_decks(mock_pool, cache, event_type="PremierDraft")

    # Assert
    assert len(results) >= 1
    assert any("Pool too small" in variant["label"] for variant in results)


def test_colors_normalized_in_pool(seventeen_lands_cache, mock_card_dict):
    # Arrange
    cache = seventeen_lands_cache
    card = dict(mock_card_dict)
    card["colors"] = "WU"

    # Act
    results = suggest_decks([card], cache, event_type="PremierDraft")

    # Assert
    assert len(results) >= 1
    variant = results[0]
    for deck_card in variant["deck_cards"]:
        assert isinstance(deck_card["colors"], list)
    for side_card in variant["sideboard_cards"]:
        assert isinstance(side_card["colors"], list)


def test_deck_sideboard_partition_and_40_limit(seventeen_lands_cache, mock_pool):
    # Arrange
    cache = seventeen_lands_cache

    # Act
    results = suggest_decks(mock_pool, cache, event_type="PremierDraft")

    # Assert
    assert len(results) >= 1
    variant = results[0]
    deck_cards = variant["deck_cards"]
    sideboard_cards = variant["sideboard_cards"]
    assert len(deck_cards) <= 40
    # Partition: every pool card appears exactly once across deck + sideboard
    pool_names = [c["name"] for c in mock_pool]
    combined_names = [c["name"] for c in deck_cards + sideboard_cards]
    for name in pool_names:
        assert combined_names.count(name) == pool_names.count(name)


def test_empty_pool_returns_fallback_without_crashing(seventeen_lands_cache):
    # Arrange
    cache = seventeen_lands_cache

    # Act
    results = suggest_decks([], cache, event_type="PremierDraft")

    # Assert
    assert len(results) >= 1
    assert results[0]["label"] == "Fallback Deck"
    assert results[0]["deck_cards"] == []
    assert results[0]["sideboard_cards"] == []


def test_single_card_pool_handled_gracefully(seventeen_lands_cache, mock_card_dict):
    # Arrange
    cache = seventeen_lands_cache
    card = dict(mock_card_dict)
    card["arena_id"] = 9999
    card["name"] = "Lonely Card"

    # Act
    results = suggest_decks([card], cache, event_type="PremierDraft")

    # Assert
    assert len(results) >= 1
    variant = results[0]
    assert len(variant["deck_cards"]) <= 40
    combined = variant["deck_cards"] + variant["sideboard_cards"]
    assert len(combined) == 1


def test_record_none_when_simulate_deck_unavailable(seventeen_lands_cache, mock_pool):
    # Arrange
    cache = seventeen_lands_cache
    import draft.deck_builder_adapter as dba

    # Act
    with patch.object(dba, "simulate_deck", None):
        results = suggest_decks(mock_pool, cache, event_type="PremierDraft")

    # Assert
    assert len(results) >= 1
    assert results[0]["record"] is None


def test_record_is_wl_string_when_simulation_returns_stats(seventeen_lands_cache, mock_pool):
    # Arrange
    cache = seventeen_lands_cache
    import draft.deck_builder_adapter as dba
    fake_stats = {"cast_t2": 10}

    # Act
    with patch.object(dba, "simulate_deck", return_value=fake_stats):
        results = suggest_decks(mock_pool, cache, event_type="PremierDraft")

    # Assert
    assert len(results) >= 1
    record = results[0]["record"]
    assert record is not None
    assert re.fullmatch(r"\d+-\d+", record)


def test_event_type_passthrough_to_suggest_deck(seventeen_lands_cache, mock_pool):
    # Arrange
    cache = seventeen_lands_cache
    import draft.deck_builder_adapter as dba
    fake_suggest_deck = MagicMock(return_value={})

    # Act
    with patch.object(dba, "suggest_deck", fake_suggest_deck):
        suggest_decks(mock_pool, cache, event_type="TraditionalDraft")

    # Assert
    assert fake_suggest_deck.call_args.kwargs["event_type"] == "TraditionalDraft"


def test_rating_defaults_zero_when_suggest_deck_unavailable(seventeen_lands_cache, mock_pool):
    # Arrange
    cache = seventeen_lands_cache
    import draft.deck_builder_adapter as dba

    # Act
    with patch.object(dba, "suggest_deck", None):
        results = suggest_decks(mock_pool, cache, event_type="PremierDraft")

    # Assert
    assert len(results) >= 1
    assert results[0]["rating"] == 0.0


def test_colors_normalized_as_list_on_every_card(seventeen_lands_cache, mock_pool):
    # Arrange
    cache = seventeen_lands_cache

    # Act
    results = suggest_decks(mock_pool, cache, event_type="PremierDraft")

    # Assert
    assert len(results) >= 1
    variant = results[0]
    for card in variant["deck_cards"] + variant["sideboard_cards"]:
        assert isinstance(card["colors"], list)


def test_each_variant_has_required_keys(seventeen_lands_cache, mock_pool):
    # Arrange
    cache = seventeen_lands_cache

    # Act
    results = suggest_decks(mock_pool, cache, event_type="PremierDraft")

    # Assert
    assert len(results) >= 1
    for variant in results:
        assert set(variant) == {
            "label",
            "deck_cards",
            "sideboard_cards",
            "rating",
            "record",
            "colors",
        }


def test_pool_card_converts_none_colors_to_empty_list():
    # Arrange
    card = {
        "name": "Colorless X",
        "colors": None,
        "type_line": "Artifact",
        "cmc": 2,
    }

    # Act
    result = _pool_card(card)

    # Assert
    assert result["colors"] == []


def test_record_from_stats_empty_returns_none():
    # Arrange / Act / Assert
    assert _record_from_stats({}) is None
    assert _record_from_stats(None) is None


def test_fallback_deck_with_lands_fills_toward_limit():
    # Arrange: 5 spells + 40 basic lands (enough to fill a 40-card deck)
    spells = [
        {
            "name": f"Spell {i}",
            "colors": "W",
            "type_line": "Creature — Human",
            "types": ["Creature", "Human"],
            "cmc": 2,
        }
        for i in range(5)
    ]
    lands = [
        {
            "name": "Plains",
            "colors": "W",
            "type_line": "Basic Land — Plains",
            "types": ["Basic", "Land", "Plains"],
            "cmc": 0,
        }
        for _ in range(40)
    ]
    pool = spells + lands

    # Act
    deck, sideboard, _label = _fallback_deck(pool)

    # Assert: deck capped at 40 and filled with lands; land-filling loops ran
    assert len(deck) == 40
    assert len(deck) <= 40
    # Partition: every pool card is in deck or sideboard exactly once (by name)
    pool_names = [c["name"] for c in pool]
    combined_names = [c["name"] for c in deck + sideboard]
    assert len(combined_names) == len(pool_names)
    for name in pool_names:
        assert combined_names.count(name) == pool_names.count(name)


def test_engine_receives_one_entry_per_drafted_copy(seventeen_lands_cache, monkeypatch):
    # Arrange
    import draft.deck_builder_adapter as dba

    taken = [
        {
            "name": "X",
            "count": 3,
            "colors": ["W"],
            "type_line": "Creature — Human",
            "mana_cost": "{W}",
            "cmc": 1,
        },
        {
            "name": "Y",
            "count": 2,
            "colors": ["W"],
            "type_line": "Creature — Human",
            "mana_cost": "{W}",
            "cmc": 1,
        },
    ]
    fake_suggest_deck = MagicMock(return_value={})
    monkeypatch.setattr(dba, "suggest_deck", fake_suggest_deck)

    # Act
    suggest_decks(taken, seventeen_lands_cache, simulate=False)

    # Assert
    engine_pool = fake_suggest_deck.call_args.args[0]
    xs = [card for card in engine_pool if card["name"] == "X"]
    assert len(xs) == 3, engine_pool
    assert all(card["count"] == 1 for card in xs), xs
    assert len({id(card) for card in xs}) == 3, (
        "each physical copy must be an independent object, not the same row reused"
    )
    assert len(engine_pool) == sum(card["count"] for card in taken)
