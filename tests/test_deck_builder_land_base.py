"""Land-base and colour-text contracts for the deck builder.

The mana-base split is an external module's concern, so the fallback tests stub
``calculate_dynamic_mana_base`` and pin only the deck builder's own contract: a
full pool reaches 17 lands and 40 cards, a pool below the spell threshold stays
partial, and an absent engine is topped up with synthetic basics. Card rows
reach the adapter from sqlite through ``log_scanner._card_dict_from_row``,
which hands ``colors`` over as the raw stored text (``'["R","G"]'``, ``'WU'``,
``''``) rather than a list. Everything here feeds that shape, not hand-built
lists.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import src.draft.deck_builder_adapter as dba
from src.draft.deck_edit_state import BASIC_NAMES
from src.draft.log_scanner import _card_dict_from_row


def _spell(name, colors='["W"]', cmc=2):
    return {
        "name": name,
        "count": 1,
        "colors": colors,
        "type_line": "Creature — Human",
        "mana_cost": "{1}{W}",
        "cmc": cmc,
        "oracle_text": "",
        "deck_colors": {},
        "tags": [],
    }


def _nonbasic_land(name, colors="[]"):
    return {
        "name": name,
        "count": 1,
        "colors": colors,
        "type_line": "Land — Gate",
        "mana_cost": "",
        "cmc": 0,
        "oracle_text": "",
        "deck_colors": {},
        "tags": [],
    }


def _copies(cards):
    return sum(int(card.get("count", 1) or 0) for card in cards)


def _land_copies(cards):
    return _copies([card for card in cards if "Land" in (card.get("types") or [])])


def _basics(cards):
    return [card for card in cards if card.get("name") in BASIC_NAMES.values()]


def _first_variant(pool, monkeypatch):
    monkeypatch.setattr(dba, "suggest_deck", None)
    return dba.suggest_decks(pool, None, simulate=False)[0]


def test_pool_card_parses_json_colour_text_into_a_colour_list():
    # Arrange
    card = _card_dict_from_row(
        (1, "Bloodbraid Elf", '["R","G"]', "Creature — Elf", "{2}{R}{G}", 4, "", "TST", "rare", "")
    )

    # Act
    result = dba._pool_card(card)

    # Assert
    assert result["colors"] == ["R", "G"]


def test_pool_card_parses_empty_json_colour_text_as_no_colours():
    # Arrange
    card = _card_dict_from_row(
        (2, "Ornithopter", "[]", "Artifact Creature — Thopter", "{0}", 0, "", "TST", "uncommon", "")
    )

    # Act
    result = dba._pool_card(card)

    # Assert
    assert result["colors"] == []


def test_pool_card_returns_no_colours_for_a_null_colour_column():
    # Arrange
    card = _card_dict_from_row(
        (3, "Wastes", None, "Basic Land — Wastes", "", 0, "", "TST", "common", "")
    )

    # Act
    result = dba._pool_card(card)

    # Assert
    assert result["colors"] == []


def test_pool_card_parses_letter_string_colours_as_a_multiset():
    # Arrange
    card = _card_dict_from_row(
        (4, "Sky Spirit", "WU", "Creature — Spirit", "{1}{W}{U}", 3, "", "TST", "rare", "")
    )

    # Act
    result = dba._pool_card(card)

    # Assert
    assert set(result["colors"]) == {"W", "U"}
    assert len(result["colors"]) == 2


def _stub_mana_base(monkeypatch, basic_name):
    """Replace the external engine's split with a known basic count."""
    calls = []

    def fake(spells, non_basic_lands, colors, forced_count=None):
        calls.append({"colors": list(colors), "forced_count": forced_count})
        return [
            {
                "name": basic_name,
                "count": forced_count or 0,
                "type_line": f"Basic Land — {basic_name}",
                "types": ["Land", "Basic"],
                "mana_cost": "",
                "cmc": 0,
                "colors": ["W"],
                "oracle_text": "",
                "deck_colors": {},
                "tags": [],
            }
        ]

    monkeypatch.setattr(dba, "calculate_dynamic_mana_base", fake)
    return calls


def test_fallback_mana_base_tops_twelve_lands_up_to_seventeen(monkeypatch):
    # Arrange: a 40-pick pool with only a dozen nonbasic lands
    pool = [_spell(f"Spell {i}") for i in range(28)]
    pool += [_nonbasic_land(f"Gate {i}") for i in range(12)]
    calls = _stub_mana_base(monkeypatch, BASIC_NAMES["W"])

    # Act
    variant = _first_variant(pool, monkeypatch)

    # Assert
    deck = variant["deck_cards"]
    assert _copies(deck) == 40, f"the deck holds {_copies(deck)} cards"
    assert _land_copies(deck) == 17, f"the deck holds {_land_copies(deck)} lands"
    assert calls and calls[0]["forced_count"] == 5, (
        f"a dozen nonbasic lands must ask the mana base for five basics: {calls}"
    )
    basics = _basics(deck)
    names = {card["name"] for card in basics}
    assert names == {BASIC_NAMES["W"]}, f"the top-up basic must be a single basic land, got {names}"
    assert _copies(basics) == 5, f"the top-up must be five basic copies, got {_copies(basics)}"


def test_fallback_mana_base_supplies_seventeen_basics_when_the_pool_has_no_lands(monkeypatch):
    # Arrange: spells only, no land picked at all
    pool = [_spell(f"Spell {i}") for i in range(30)]
    calls = _stub_mana_base(monkeypatch, BASIC_NAMES["W"])

    # Act
    variant = _first_variant(pool, monkeypatch)

    # Assert
    deck = variant["deck_cards"]
    basics = _basics(deck)
    assert _copies(deck) == 40, f"the deck holds {_copies(deck)} cards"
    assert _land_copies(deck) == 17, f"the deck holds {_land_copies(deck)} lands"
    assert calls and calls[0]["forced_count"] == 17, (
        f"a landless pool must ask the mana base for seventeen basics: {calls}"
    )
    assert _land_copies(deck) == _copies(basics), "every land must be a basic land"
    assert len({card["name"] for card in basics}) == 1, "one basic name only"


def test_fallback_mana_base_without_the_engine_supplies_seventeen_basics(monkeypatch):
    # Arrange: spells only, and no dynamic mana base available
    pool = [_spell(f"Spell {i}") for i in range(30)]
    monkeypatch.setattr(dba, "calculate_dynamic_mana_base", None)

    # Act
    variant = _first_variant(pool, monkeypatch)

    # Assert
    deck = variant["deck_cards"]
    basics = _basics(deck)
    assert _copies(deck) == 40, f"the deck holds {_copies(deck)} cards"
    assert _land_copies(deck) == 17, f"the deck holds {_land_copies(deck)} lands"
    assert _copies(basics) == 17, f"the fallback must invent seventeen basics, got {_copies(basics)}"
    assert len({card["name"] for card in basics}) == 1, "one basic name only"


def test_fallback_deck_below_the_spell_threshold_stays_partial_and_names_the_shortfall(monkeypatch):
    # Arrange: 14 spells, one short of the engine's own threshold
    pool = [_spell(f"Spell {i}") for i in range(14)]
    pool += [_nonbasic_land(f"Gate {i}") for i in range(12)]

    # Act
    variant = _first_variant(pool, monkeypatch)

    # Assert
    deck = variant["deck_cards"]
    assert _copies(deck) == 26, f"padding a sub-{dba._MIN_FALLBACK_SPELLS}-spell pool is wrong: {_copies(deck)} cards"
    assert _basics(deck) == [], "a partial fallback must not invent basic lands"
    assert variant["label"] != "Fallback Deck", (
        "the label must name the shortfall, not the bare product name"
    )
    assert any(token in variant["label"] for token in ("26", "14")), (
        f"the label must name why the deck is short (26 cards, 14 spells), got {variant['label']!r}"
    )
