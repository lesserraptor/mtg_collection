"""Extra deck-builder stats blocks: otag buckets, creature types, mana sources.

Contract:
  * otag counts weight each tagged card by its copy count, skip basics, fold
    ``///`` to ``//`` for the name lookup, fall back to the arena id, and report
    "no tag data" as ``([], False)`` instead of raising;
  * creature types come from the front face only, ignore lands and sagas, and
    weight by copies;
  * mana sources count one source per colour a card produces per copy, basics
    first by name, and honour a persisted ``mana_colors`` field;
  * ``_pool_card`` derives and persists ``mana_colors``.
"""

import copy
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import src.draft.deck_builder_adapter as deck_builder_adapter
import src.draft.scryfall_tags as scryfall_tags
from src.draft.deck_builder_adapter import (
    _pool_card,
    compute_creature_types,
    compute_mana_sources,
    compute_otag_counts,
    produced_colors,
)
from src.draft.deck_edit_state import DeckVariantState


def _card(name, count=1, type_line="", oracle_text="", arena_id=None, **extra):
    card = {
        "name": name,
        "count": count,
        "type_line": type_line,
        "oracle_text": oracle_text,
    }
    if arena_id is not None:
        card["arena_id"] = arena_id
    card.update(extra)
    return card


def _main(*cards):
    return {card["name"]: card for card in cards}


def _install_tags(monkeypatch, by_name=None, by_arena=None, calls=None, error=False):
    def fake_load_tags(set_code, allow_fetch=False):
        if calls is not None:
            calls.append(set_code)
        if error:
            raise RuntimeError("tag cache unreadable")
        return by_name or {}

    def fake_load_arena_tags(set_code, allow_fetch=False):
        if error:
            raise RuntimeError("tag cache unreadable")
        return by_arena or {}

    monkeypatch.setattr(scryfall_tags, "load_tags", fake_load_tags)
    monkeypatch.setattr(scryfall_tags, "load_arena_tags", fake_load_arena_tags)


def _zero_mana():
    return {color: 0 for color in "WUBRG" + "C"}


# --- A. otag buckets -------------------------------------------------------


def test_otag_counts_weight_each_tag_by_the_card_copy_count(monkeypatch):
    # Arrange
    _install_tags(
        monkeypatch,
        by_name={"Lightning Bolt": ["removal"], "Shock": ["removal"]},
    )
    main = _main(_card("Lightning Bolt", count=3), _card("Shock", count=1))

    # Act
    rows, available = compute_otag_counts(main, "FRA")

    # Assert
    assert rows == [("removal", 4)]
    assert available is True


def test_otag_counts_fold_the_triple_slash_split_name(monkeypatch):
    # Arrange
    _install_tags(monkeypatch, by_name={"Fire // Ice": ["removal"]})
    main = _main(_card("Fire /// Ice", count=2))

    # Act
    rows, available = compute_otag_counts(main, "FRA")

    # Assert
    assert rows == [("removal", 2)]
    assert available is True


def test_otag_counts_match_a_double_faced_card_by_its_front_face(monkeypatch):
    # Arrange
    _install_tags(
        monkeypatch,
        by_name={"Heartwood Crafter // Soul Tether": ["token_maker"]},
    )
    main = _main(_card("Heartwood Crafter", count=2))

    # Act
    rows, available = compute_otag_counts(main, "FRA")

    # Assert
    assert rows == [("token_maker", 2)]
    assert available is True


def test_otag_counts_do_not_match_a_back_face_name_to_a_split_cache_key(monkeypatch):
    # Arrange
    _install_tags(
        monkeypatch,
        by_name={"Heartwood Crafter // Soul Tether": ["token_maker"]},
    )
    main = _main(_card("Soul Tether", count=1))

    # Act
    rows, available = compute_otag_counts(main, "FRA")

    # Assert
    assert rows == []
    assert available is True


def test_otag_counts_report_no_data_for_an_empty_set_code_without_reading_a_cache(
    monkeypatch,
):
    # Arrange
    calls = []
    _install_tags(monkeypatch, by_name={"A": ["removal"]}, calls=calls)

    # Act
    rows, available = compute_otag_counts(_main(_card("A")), "")

    # Assert
    assert (rows, available) == ([], False)
    assert calls == []


def test_otag_counts_fall_back_to_the_arena_id(monkeypatch):
    # Arrange
    _install_tags(
        monkeypatch,
        by_name={"Tagged Card": ["evasion"]},
        by_arena={4242: ["evasion"]},
    )
    main = _main(_card("Unmatched Name", count=2, arena_id=4242))

    # Act
    rows, available = compute_otag_counts(main, "FRA")

    # Assert
    assert rows == [("evasion", 2)]
    assert available is True


def test_otag_counts_skip_basic_lands_by_name(monkeypatch):
    # Arrange
    _install_tags(monkeypatch, by_name={"Plains": ["lifegain"]})
    main = _main(_card("Plains", count=5))

    # Act
    rows, available = compute_otag_counts(main, "FRA")

    # Assert
    assert rows == []
    assert available is True


def test_otag_counts_report_no_data_when_the_tag_file_is_absent(monkeypatch):
    # Arrange
    _install_tags(monkeypatch, by_name={}, by_arena={})
    main = _main(_card("Lightning Bolt", count=1))

    # Act
    rows, available = compute_otag_counts(main, "ZZZ")

    # Assert
    assert rows == []
    assert available is False


def test_otag_counts_never_raise_when_the_loader_fails(monkeypatch):
    # Arrange
    _install_tags(monkeypatch, error=True)
    main = _main(_card("Lightning Bolt", count=1))

    # Act
    rows, available = compute_otag_counts(main, "FRA")

    # Assert
    assert rows == []
    assert available is False


def test_otag_counts_sort_by_count_desc_then_tag_asc(monkeypatch):
    # Arrange
    _install_tags(
        monkeypatch,
        by_name={"A": ["removal", "evasion"], "B": ["evasion"]},
    )
    main = _main(_card("A", count=1), _card("B", count=1))

    # Act
    rows, _ = compute_otag_counts(main, "FRA")

    # Assert
    assert rows == [("evasion", 2), ("removal", 1)]


def test_otag_counts_break_ties_alphabetically(monkeypatch):
    # Arrange
    _install_tags(monkeypatch, by_name={"A": ["removal", "evasion"]})
    main = _main(_card("A", count=1))

    # Act
    rows, _ = compute_otag_counts(main, "FRA")

    # Assert
    assert rows == [("evasion", 1), ("removal", 1)]


def test_otag_counts_ignore_tags_outside_the_known_buckets(monkeypatch):
    # Arrange
    _install_tags(monkeypatch, by_name={"A": ["mystery-tag"], "B": ["removal"]})
    main = _main(_card("A", count=1), _card("B", count=2))

    # Act
    rows, _ = compute_otag_counts(main, "FRA")

    # Assert
    assert rows == [("removal", 2)]


def test_otag_counts_load_the_passed_set_code(monkeypatch):
    # Arrange
    calls = []
    _install_tags(monkeypatch, by_name={"A": ["removal"]}, calls=calls)

    # Act
    compute_otag_counts(_main(_card("A")), "TRK")

    # Assert
    assert calls == ["TRK"]


# --- B. creature types -----------------------------------------------------


def test_creature_types_count_every_subtype_on_a_multi_subtype_line():
    # Arrange
    main = _main(
        _card("Golem", count=2, type_line="Artifact Creature — Beast Construct")
    )

    # Act
    rows = compute_creature_types(main)

    # Assert
    assert rows == [("Beast", 2), ("Construct", 2)]


def test_creature_types_read_only_the_front_face_of_a_split_card():
    # Arrange
    main = _main(
        _card(
            "Front /// Back",
            count=1,
            type_line="Creature — Human // Creature — Soldier",
        )
    )

    # Act
    rows = compute_creature_types(main)

    # Assert
    assert rows == [("Human", 1)]


def test_creature_types_exclude_lands_and_sagas():
    # Arrange
    main = _main(
        _card("Plains", count=4, type_line="Basic Land — Plains"),
        _card("Saga", count=1, type_line="Enchantment — Saga"),
    )

    # Act
    rows = compute_creature_types(main)

    # Assert
    assert rows == []


def test_creature_types_weight_by_copies_and_sort_by_count_desc_then_name():
    # Arrange
    main = _main(
        _card("Human", count=3, type_line="Creature — Human"),
        _card("Goblin", count=5, type_line="Creature — Goblin"),
        _card("Vampire", count=5, type_line="Creature — Vampire"),
    )

    # Act
    rows = compute_creature_types(main)

    # Assert
    assert rows == [("Goblin", 5), ("Vampire", 5), ("Human", 3)]


def test_creature_types_skip_cards_without_a_type_line():
    # Arrange
    main = _main(_card("Nameless", count=1, type_line=""))

    # Act
    rows = compute_creature_types(main)

    # Assert
    assert rows == []


def test_creature_types_accept_the_ascii_hyphen_subtype_separator():
    # Arrange
    main = _main(_card("Elf", count=1, type_line="Creature - Elf Druid"))

    # Act
    rows = compute_creature_types(main)

    # Assert
    assert rows == [("Druid", 1), ("Elf", 1)]


def test_creature_types_do_not_expand_changeling():
    # Arrange
    main = _main(
        _card(
            "Shapeshifter",
            count=1,
            type_line="Creature — Shapeshifter",
            oracle_text="Changeling (This card is every creature type.)",
        )
    )

    # Act
    rows = compute_creature_types(main)

    # Assert
    assert rows == [("Shapeshifter", 1)]


# --- C. mana sources -------------------------------------------------------


def test_mana_sources_count_ten_forests_as_ten_green_sources():
    # Arrange
    main = _main(_card("Forest", count=10))

    # Act
    sources = compute_mana_sources(main)

    # Assert
    expected = _zero_mana()
    expected["G"] = 10
    assert sources == expected


def test_mana_sources_use_the_basic_name_when_metadata_is_missing():
    # Arrange
    main = _main({"name": "Forest", "count": 10, "type_line": None})

    # Act
    sources = compute_mana_sources(main)

    # Assert
    assert sources["G"] == 10
    assert sources["C"] == 0


def test_mana_sources_map_wastes_to_colourless():
    # Arrange
    main = _main(_card("Wastes", count=3))

    # Act
    sources = compute_mana_sources(main)

    # Assert
    assert sources["C"] == 3
    assert sum(sources[c] for c in "WUBRG") == 0


def test_mana_sources_count_a_dual_land_once_per_produced_colour():
    # Arrange
    main = _main(
        _card(
            "Auntie's Hovel",
            count=4,
            type_line="Land",
            oracle_text="{T}: Add {B} or {R}.",
        )
    )

    # Act
    sources = compute_mana_sources(main)

    # Assert
    assert sources["B"] == 4
    assert sources["R"] == 4
    assert sources["W"] == 0


def test_mana_sources_count_any_colour_text_as_one_of_each_colour():
    # Arrange
    main = _main(
        _card(
            "Birds of Paradise",
            count=1,
            type_line="Creature — Bird",
            oracle_text="{T}: Add one mana of any color.",
        )
    )

    # Act
    sources = compute_mana_sources(main)

    # Assert
    assert {c: sources[c] for c in "WUBRG"} == {c: 1 for c in "WUBRG"}
    assert sources["C"] == 0


def test_mana_sources_ignore_choose_a_color_outside_an_add_clause():
    # Arrange
    main = _main(
        _card(
            "Protection Spell",
            count=1,
            type_line="Instant",
            oracle_text="Choose a color. Creatures you control gain protection from that color.",
        )
    )

    # Act
    sources = compute_mana_sources(main)

    # Assert
    assert sources == _zero_mana()


def test_mana_sources_count_mana_of_that_color_inside_an_add_clause():
    # Arrange
    main = _main(
        _card(
            "Nexus",
            count=1,
            type_line="Instant",
            oracle_text="Add one mana of that color.",
        )
    )

    # Act
    sources = compute_mana_sources(main)

    # Assert
    assert {c: sources[c] for c in "WUBRG"} == {c: 1 for c in "WUBRG"}
    assert sources["C"] == 0

    # Arrange
    main = _main(
        _card(
            "Wastesmith",
            count=2,
            type_line="Artifact",
            oracle_text="{T}: Add {C}.",
        )
    )

    # Act
    sources = compute_mana_sources(main)

    # Assert
    assert sources["C"] == 2
    assert sum(sources[c] for c in "WUBRG") == 0


def test_mana_sources_ignore_a_cost_symbol_outside_a_production_clause():
    # Arrange
    main = _main(
        _card(
            "Cycler",
            count=3,
            type_line="Creature — Human",
            oracle_text="Cycling {W}",
        )
    )

    # Act
    sources = compute_mana_sources(main)

    # Assert
    assert sources["W"] == 0


def test_mana_sources_count_colours_from_a_heartwood_token():
    # Arrange
    main = _main(
        _card(
            "Heartwood Storyteller",
            count=1,
            type_line="Creature — Treefolk",
            oracle_text=(
                "{T}: Create a Heartwood token. (It's a creature with "
                "\"Add {R} or {G}.\")"
            ),
        )
    )

    # Act
    sources = compute_mana_sources(main)

    # Assert
    assert sources["R"] == 1
    assert sources["G"] == 1
    assert sum(sources[c] for c in "WUB") == 0


def test_mana_sources_keep_a_parenthesised_colour_ability():
    # Arrange
    main = _main(
        _card(
            "Shock Land",
            count=1,
            type_line="Land",
            oracle_text=(
                "({T}: Add {B} or {R}.)\nAs this land enters, you may pay "
                "2 life. If you don't, it enters tapped."
            ),
        )
    )

    # Act
    sources = compute_mana_sources(main)

    # Assert
    assert sources["B"] == 1
    assert sources["R"] == 1
    assert sum(sources[c] for c in "WUG") == 0


def test_mana_sources_count_a_treasure_token_as_every_colour():
    # Arrange
    main = _main(
        _card(
            "Treasure Maker",
            count=2,
            type_line="Creature — Pirate",
            oracle_text="When this enters, create a Treasure token.",
        )
    )

    # Act
    sources = compute_mana_sources(main)

    # Assert
    assert {c: sources[c] for c in "WUBRG"} == {c: 2 for c in "WUBRG"}


def test_mana_sources_count_one_source_per_colour_per_copy_when_text_has_both_an_add_and_a_token():
    # Arrange
    main = _main(
        _card(
            "Double Source",
            count=3,
            type_line="Creature — Elf",
            oracle_text="Add one mana of any color. Create a Treasure token.",
        )
    )

    # Act
    sources = compute_mana_sources(main)

    # Assert
    assert {c: sources[c] for c in "WUBRG"} == {c: 3 for c in "WUBRG"}
    assert sources["C"] == 0


def test_mana_sources_ignore_a_treasure_created_for_an_opponent():
    # Arrange
    opponent = _main(
        _card(
            "Vraska, the Cutting Glare",
            count=1,
            type_line="Legendary Planeswalker — Vraska",
            oracle_text="Target opponent loses 2 life. They create a Treasure token.",
        )
    )
    own = _main(
        _card(
            "Treasure Maker",
            count=1,
            type_line="Creature — Pirate",
            oracle_text="When this enters, create a Treasure token.",
        )
    )

    # Act
    opponent_sources = compute_mana_sources(opponent)
    own_sources = compute_mana_sources(own)

    # Assert
    assert opponent_sources == _zero_mana()
    assert {c: own_sources[c] for c in "WUBRG"} == {c: 1 for c in "WUBRG"}


def test_mana_sources_prefer_the_persisted_mana_colors_field():
    # Arrange
    main = _main(
        _card(
            "Stored Card",
            count=1,
            type_line="Creature — Elf",
            oracle_text="{T}: Add {G}.",
            mana_colors=["U"],
        )
    )

    # Act
    sources = compute_mana_sources(main)

    # Assert
    assert sources["U"] == 1
    assert sources["G"] == 0


def test_mana_sources_take_the_name_path_for_a_basic_even_with_oracle_text():
    # Arrange
    main = _main(
        _card("Forest", count=1, type_line="Basic Land — Forest", oracle_text="Add {R}.")
    )

    # Act
    sources = compute_mana_sources(main)

    # Assert
    assert sources["G"] == 1
    assert sources["R"] == 0


def test_mana_sources_never_mutate_the_deck():
    # Arrange
    main = _main(
        _card("Forest", count=4),
        _card("Dual", count=1, type_line="Land", oracle_text="Add {W} or {U}."),
    )
    snapshot = copy.deepcopy(main)

    # Act
    compute_mana_sources(main)

    # Assert
    assert main == snapshot


def test_mana_sources_of_an_empty_deck_are_all_zero():
    # Act
    sources = compute_mana_sources({})

    # Assert
    assert sources == _zero_mana()


def test_mana_sources_skip_a_zero_copy_row():
    # Act
    sources = compute_mana_sources(_main(_card("Forest", count=0)))

    # Assert
    assert sources == _zero_mana()


def test_creature_types_skip_a_creature_without_a_subtype_separator():
    # Act
    rows = compute_creature_types(_main(_card("Blob", count=2, type_line="Creature")))

    # Assert
    assert rows == []


def test_creature_types_skip_a_zero_copy_row():
    # Act
    rows = compute_creature_types(
        _main(_card("Human", count=0, type_line="Creature — Human"))
    )

    # Assert
    assert rows == []


def test_otag_counts_skip_a_card_with_no_tags(monkeypatch):
    # Arrange
    _install_tags(monkeypatch, by_name={"Tagged": ["removal"]})
    main = _main(_card("Untagged", count=3), _card("Tagged", count=2))

    # Act
    rows, available = compute_otag_counts(main, "FRA")

    # Assert
    assert rows == [("removal", 2)]
    assert available is True


def test_otag_counts_skip_a_zero_copy_tagged_row(monkeypatch):
    # Arrange
    _install_tags(monkeypatch, by_name={"Tagged": ["removal"]})

    # Act
    rows, available = compute_otag_counts(_main(_card("Tagged", count=0)), "FRA")

    # Assert
    assert rows == []
    assert available is True


def test_produced_colors_derive_a_basic_from_its_name():
    assert produced_colors({"name": "Island", "count": 1}) == ["U"]


def test_pool_card_persists_derived_mana_colors():
    # Act
    card = _pool_card({"name": "Forest", "count": 1})

    # Assert
    assert card["mana_colors"] == ["G"]


def test_variant_round_trip_keeps_mana_colors():
    # Arrange
    variant = DeckVariantState(
        id="v0",
        label="Green",
        colors=["G"],
        score=None,
        record=None,
        main={"Forest": {"name": "Forest", "count": 10, "mana_colors": ["G"]}},
        side={},
    )

    # Act
    restored = DeckVariantState.from_dict(variant.to_dict())

    # Assert
    assert restored.main["Forest"]["mana_colors"] == ["G"]
