import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import draft.deck_builder_adapter as dba  # noqa: E402
from draft.deck_builder_adapter import (  # noqa: E402
    auto_lands,
    build_variant,
    compute_curve_split,
    compute_deck_stats,
)
from draft.deck_edit_state import DeckVariantState  # noqa: E402


def card(name, count=1, types=("Creature",), cmc=2, colors=("W",), mana_cost="{1}{W}"):
    return {
        "name": name,
        "count": count,
        "types": list(types),
        "cmc": cmc,
        "colors": list(colors),
        "mana_cost": mana_cost,
    }


def basic(name, count, color):
    return {
        "name": name,
        "count": count,
        "types": ["Land", "Basic"],
        "cmc": 0,
        "colors": [color],
    }


def variant():
    return {
        "label": "WU Tempo",
        "deck_cards": [
            card("Bear", count=2),
            card("Bird", count=1, colors=("U",), mana_cost="{U}"),
            basic("Plains", count=7, color="W"),
            basic("Island", count=4, color="U"),
        ],
        "sideboard_cards": [card("Snake", count=1, colors=("G",), mana_cost="{G}")],
        "rating": 57.5,
        "record": "5-2",
        "colors": ["W", "U"],
    }


def test_build_variant_returns_variant_state_carrying_the_variant_metadata():
    # Arrange
    source = variant()

    # Act
    state = build_variant(source, "v0")

    # Assert
    assert isinstance(state, DeckVariantState)
    assert state.id == "v0"
    assert state.label == "WU Tempo"
    assert state.colors == ["W", "U"]
    assert state.score == 57.5
    assert state.record == "5-2"
    assert state.full_stats is None


def test_build_variant_keys_main_and_side_by_name():
    # Arrange
    source = variant()

    # Act
    state = build_variant(source, "v0")

    # Assert
    assert set(state.main) == {"Bear", "Bird", "Plains", "Island"}
    assert state.main["Bear"]["count"] == 2
    assert state.main["Plains"]["count"] == 7
    assert set(state.side) == {"Snake"}
    assert state.side["Snake"]["count"] == 1


def test_build_variant_aggregates_duplicate_names():
    # Arrange
    source = variant()
    source["deck_cards"].append(card("Bear", count=1))

    # Act
    state = build_variant(source, "v0")

    # Assert
    assert state.main["Bear"]["count"] == 3


def test_build_variant_keeps_card_metadata():
    # Arrange
    source = variant()

    # Act
    state = build_variant(source, "v0")

    # Assert
    assert state.main["Bird"]["mana_cost"] == "{U}"
    assert state.main["Bear"]["types"] == ["Creature"]


def test_build_variant_does_not_mutate_the_variant():
    # Arrange
    source = variant()
    original = [dict(c) for c in source["deck_cards"]]

    # Act
    build_variant(source, "v0")

    # Assert
    assert source["deck_cards"] == original


def test_build_variant_tolerates_missing_optional_fields():
    # Arrange
    source = {"label": "Empty", "deck_cards": [], "sideboard_cards": []}

    # Act
    state = build_variant(source, "v3")

    # Assert
    assert state.main == {}
    assert state.side == {}
    assert state.colors == []
    assert state.record is None


def test_auto_lands_returns_none_when_engine_is_unavailable(monkeypatch):
    # Arrange
    monkeypatch.setattr(dba, "calculate_dynamic_mana_base", None)

    # Act
    result = auto_lands([card("Bear")], [], ["W"], 15)

    # Assert
    assert result is None


def test_auto_lands_aggregates_the_flat_engine_list_by_name(monkeypatch):
    # Arrange
    calls = {}

    def fake_engine(spells, non_basic_lands, colors, forced_count=17):
        calls["args"] = (spells, non_basic_lands, colors, forced_count)
        return [
            basic("Plains", 1, "W"),
            basic("Plains", 1, "W"),
            basic("Island", 1, "U"),
        ]

    monkeypatch.setattr(dba, "calculate_dynamic_mana_base", fake_engine)
    spells = [card("Bear")]
    nonbasic = [card("Temple", types=("Land",))]

    # Act
    result = auto_lands(spells, nonbasic, ["W", "U"], 3)

    # Assert
    assert result["Plains"]["count"] == 2
    assert result["Island"]["count"] == 1
    assert calls["args"] == (spells, nonbasic, ["W", "U"], 3)


def test_auto_lands_returns_empty_mapping_when_engine_returns_nothing(monkeypatch):
    # Arrange
    monkeypatch.setattr(
        dba, "calculate_dynamic_mana_base", lambda *a, **k: []
    )

    # Act
    result = auto_lands([card("Bear")], [], ["W"], 0)

    # Assert
    assert result == {}


def test_auto_lands_does_not_raise_when_engine_is_absent(monkeypatch):
    # Arrange
    monkeypatch.setattr(dba, "calculate_dynamic_mana_base", None)

    # Act / Assert
    assert auto_lands([], [], [], 17) is None


def test_compute_deck_stats_returns_the_documented_key_set():
    # Arrange
    main = {"Bear": card("Bear")}

    # Act
    stats = compute_deck_stats(main)

    # Assert
    assert set(stats) == {"total", "creatures", "spells", "lands", "pips", "curve", "avg_cmc"}


def test_compute_deck_stats_counts_composition_by_copies():
    # Arrange
    main = {
        "Bear": card("Bear", count=2),
        "Bolt": card("Bolt", count=1, types=("Instant",), cmc=1, mana_cost="{R}", colors=("R",)),
        "Plains": basic("Plains", 7, "W"),
        "Temple": card("Temple", count=1, types=("Land",)),
    }

    # Act
    stats = compute_deck_stats(main)

    # Assert
    assert stats["total"] == 11
    assert stats["creatures"] == 2
    assert stats["lands"] == 8
    assert stats["spells"] == 3


def test_compute_deck_stats_pips_come_from_mana_cost_symbols_times_count():
    # Arrange
    main = {
        "Bear": card("Bear", count=2, mana_cost="{1}{W}{W}"),
        "Bird": card("Bird", mana_cost="{U}{B}"),
        "Snake": card("Snake", mana_cost="{R}{G}", count=1),
    }

    # Act
    stats = compute_deck_stats(main)

    # Assert
    assert stats["pips"] == {"W": 4, "U": 1, "B": 1, "R": 1, "G": 1}


def test_compute_deck_stats_curve_buckets_zero_to_one_and_caps_at_six():
    # Arrange
    main = {
        "Zero": card("Zero", cmc=0),
        "Two": card("Two", count=3, cmc=2),
        "Six": card("Six", cmc=6),
        "Seven": card("Seven", cmc=7),
    }

    # Act
    stats = compute_deck_stats(main)

    # Assert
    assert stats["curve"] == {1: 1, 2: 3, 3: 0, 4: 0, 5: 0, 6: 2}


def test_compute_deck_stats_average_cmc_excludes_lands():
    # Arrange
    main = {
        "Two": card("Two", cmc=2),
        "Four": card("Four", cmc=4),
        "Plains": basic("Plains", 7, "W"),
    }

    # Act
    stats = compute_deck_stats(main)

    # Assert
    assert stats["avg_cmc"] == pytest.approx(3.0)


def test_compute_deck_stats_tolerates_basics_without_mana_cost_or_tags():
    # Arrange
    main = {"Plains": {"name": "Plains", "count": 7, "types": ["Land", "Basic"], "cmc": 0}}

    # Act
    stats = compute_deck_stats(main)

    # Assert
    assert stats["total"] == 7
    assert stats["lands"] == 7
    assert stats["spells"] == 0
    assert stats["avg_cmc"] is None
    assert stats["pips"] == {"W": 0, "U": 0, "B": 0, "R": 0, "G": 0}


def test_compute_deck_stats_does_not_mutate_main():
    # Arrange
    main = {"Bear": card("Bear", count=2)}
    before = {name: dict(c) for name, c in main.items()}

    # Act
    compute_deck_stats(main)

    # Assert
    assert main == before


def test_compute_curve_split_puts_creatures_in_the_creature_series():
    # Arrange
    main = {"Bear": card("Bear", count=2, cmc=2, mana_cost="{1}{W}")}

    # Act
    split = compute_curve_split(main)

    # Assert
    assert split["creatures"] == {1: 0, 2: 2, 3: 0, 4: 0, 5: 0, 6: 0}
    assert split["non_creatures"] == {1: 0, 2: 0, 3: 0, 4: 0, 5: 0, 6: 0}


def test_compute_curve_split_puts_instants_sorceries_artifacts_in_the_non_creature_series():
    # Arrange
    main = {
        "Bolt": card("Bolt", count=1, types=("Instant",), cmc=1, mana_cost="{R}"),
        "Divination": card("Divination", count=2, types=("Sorcery",), cmc=3, mana_cost="{2}{U}"),
        "Signet": card("Signet", count=1, types=("Artifact",), cmc=4, mana_cost="{3}"),
    }

    # Act
    split = compute_curve_split(main)

    # Assert
    assert split["non_creatures"] == {1: 1, 2: 0, 3: 2, 4: 1, 5: 0, 6: 0}
    assert split["creatures"] == {1: 0, 2: 0, 3: 0, 4: 0, 5: 0, 6: 0}


def test_compute_curve_split_excludes_lands_from_both_series():
    # Arrange
    main = {
        "Plains": basic("Plains", 7, "W"),
        "Temple": card("Temple", count=2, types=("Land",), cmc=0),
    }

    # Act
    split = compute_curve_split(main)

    # Assert
    assert split["creatures"] == {bucket: 0 for bucket in range(1, 7)}
    assert split["non_creatures"] == {bucket: 0 for bucket in range(1, 7)}


def test_curve_split_totals_equal_compute_deck_stats_curve():
    # Arrange
    main = {
        "Zero": card("Zero", cmc=0),
        "Bear": card("Bear", count=2, cmc=2),
        "Bolt": card("Bolt", types=("Instant",), cmc=1, mana_cost="{R}"),
        "Six": card("Six", cmc=6),
        "Seven": card("Seven", types=("Sorcery",), cmc=7),
        "Plains": basic("Plains", 7, "W"),
        "Untyped": {"name": "Untyped", "count": 2, "cmc": 4},
    }

    # Act
    split = compute_curve_split(main)
    stats = compute_deck_stats(main)

    # Assert
    for bucket in range(1, 7):
        assert (
            split["creatures"][bucket] + split["non_creatures"][bucket]
            == stats["curve"][bucket]
        ), f"bucket {bucket} disagrees with compute_deck_stats"


def test_compute_curve_split_does_not_mutate_main():
    # Arrange
    main = {
        "Bear": card("Bear", count=2),
        "Bolt": card("Bolt", types=("Instant",), cmc=1),
    }
    before = {name: dict(card_) for name, card_ in main.items()}

    # Act
    compute_curve_split(main)

    # Assert
    assert main == before
    assert main["Bear"]["types"] == ["Creature"]


def test_pool_card_keeps_every_key_the_engine_and_adapter_read():
    # Arrange
    source = {
        "name": "Bear",
        "count": 2,
        "colors": ["W"],
        "type_line": "Creature — Bear",
        "mana_cost": "{1}{W}",
        "cmc": 2,
        "oracle_text": "",
        "deck_colors": {},
        "tags": ["beater"],
    }
    required = {
        "name",
        "count",
        "colors",
        "type_line",
        "types",
        "mana_cost",
        "cmc",
        "oracle_text",
        "deck_colors",
        "tags",
    }

    # Act
    result = dba._pool_card(source)

    # Assert
    assert set(result) >= required, f"missing keys: {required - set(result)}"
    assert result["types"] == ["Creature", "Bear"]
    assert result["count"] == 2
    assert result["tags"] == ["beater"]



def test_variant_results_defaults_to_no_engine_failure():
    # Arrange / Act
    results = dba.VariantResults([{"label": "WU Tempo"}], [None])

    # Assert
    assert results.engine_failed is False


def test_suggest_decks_flags_an_engine_exception(monkeypatch):
    # Arrange
    def explode(*args, **kwargs):
        raise RuntimeError("engine exploded")

    monkeypatch.setattr(dba, "suggest_deck", explode)

    # Act
    results = dba.suggest_decks([card("Bear")], None)

    # Assert
    assert results.engine_failed is True
    assert len(results) >= 1
