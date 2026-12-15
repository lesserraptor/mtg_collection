import copy
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from draft.deck_edit_state import (  # noqa: E402
    SESSION_STATE_VERSION,
    DeckBuilderSession,
    DeckVariantState,
    adjust_basic_count,
    is_basic,
    land_budget,
    move_one,
    needs_rebuild,
    pool_signature,
    set_basic_count,
)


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


def total(cards):
    return sum(c["count"] for c in cards.values())


def test_move_to_side_splits_a_count_two_card():
    # Arrange
    main = {"Bear": card("Bear", count=2)}
    side = {}

    # Act
    new_main, new_side = move_one(main, side, "Bear", "to-side")

    # Assert
    assert new_main["Bear"]["count"] == 1
    assert new_side["Bear"]["count"] == 1


def test_move_to_side_removes_row_at_count_one():
    # Arrange
    main = {"Bear": card("Bear", count=1)}
    side = {}

    # Act
    new_main, new_side = move_one(main, side, "Bear", "to-side")

    # Assert
    assert "Bear" not in new_main
    assert new_side["Bear"]["count"] == 1


def test_move_to_side_accumulates_on_existing_side_entry():
    # Arrange
    main = {"Bear": card("Bear", count=3)}
    side = {"Bear": card("Bear", count=1)}

    # Act
    new_main, new_side = move_one(main, side, "Bear", "to-side")

    # Assert
    assert new_main["Bear"]["count"] == 2
    assert new_side["Bear"]["count"] == 2


def test_move_to_main_removes_side_row_at_count_one():
    # Arrange
    main = {"Bear": card("Bear", count=1)}
    side = {"Bear": card("Bear", count=1)}

    # Act
    new_main, new_side = move_one(main, side, "Bear", "to-main")

    # Assert
    assert new_main["Bear"]["count"] == 2
    assert "Bear" not in new_side


def test_move_to_main_creates_main_entry_from_side():
    # Arrange
    main = {}
    side = {"Bird": card("Bird", count=1, colors=("U",), mana_cost="{U}")}

    # Act
    new_main, new_side = move_one(main, side, "Bird", "to-main")

    # Assert
    assert new_main["Bird"]["count"] == 1
    assert new_main["Bird"]["mana_cost"] == "{U}"
    assert new_side == {}


def test_move_of_unknown_name_returns_equivalent_content():
    # Arrange
    main = {"Bear": card("Bear", count=2)}
    side = {"Bird": card("Bird", count=1)}

    # Act
    new_main, new_side = move_one(main, side, "Ghost", "to-side")

    # Assert
    assert new_main == main
    assert new_side == side


def test_move_of_zero_count_card_is_a_noop():
    # Arrange
    main = {"Ghost": card("Ghost", count=0)}
    side = {}

    # Act
    new_main, new_side = move_one(main, side, "Ghost", "to-side")

    # Assert
    assert new_main == main
    assert new_side == side


@pytest.mark.parametrize("direction", ["to-side", "to-main"])
@pytest.mark.parametrize("count", [1, 2, 5])
def test_move_preserves_total_count_across_halves(direction, count):
    # Arrange
    other = "side" if direction == "to-side" else "main"
    main = {"Bear": card("Bear", count=count)}
    side = {}
    if other == "main":
        main = {}
        side = {"Bear": card("Bear", count=count)}

    # Act
    new_main, new_side = move_one(main, side, "Bear", direction)

    # Assert
    assert total(new_main) + total(new_side) == count


def test_move_never_mutates_its_inputs():
    # Arrange
    main = {"Bear": card("Bear", count=2)}
    side = {"Bear": card("Bear", count=1)}
    main_before = copy.deepcopy(main)
    side_before = copy.deepcopy(side)
    main_card_before = main["Bear"]
    side_card_before = side["Bear"]

    # Act
    new_main, new_side = move_one(main, side, "Bear", "to-side")

    # Assert
    assert main == main_before
    assert side == side_before
    assert main["Bear"] is main_card_before
    assert side["Bear"] is side_card_before
    assert new_main["Bear"] is not main_card_before


def test_move_rejects_unknown_direction():
    # Arrange
    main = {"Bear": card("Bear", count=1)}

    # Act / Assert
    with pytest.raises(ValueError):
        move_one(main, {}, "Bear", "sideways")


def test_pool_signature_is_sorted_and_formatted():
    # Arrange
    pool = [
        {"arena_id": 200, "count": 2},
        {"arena_id": 100, "count": 1},
    ]

    # Act
    signature = pool_signature(pool)

    # Assert
    assert signature == ("100:1", "200:2")


def test_pool_signature_is_order_independent():
    # Arrange
    pool = [{"arena_id": 1, "count": 2}, {"arena_id": 2, "count": 1}]

    # Act
    forward = pool_signature(pool)
    reversed_signature = pool_signature(list(reversed(pool)))

    # Assert
    assert forward == reversed_signature


def test_pool_signature_of_empty_pool_is_empty_tuple():
    # Arrange / Act / Assert
    assert pool_signature([]) == ()


def test_needs_rebuild_is_false_for_the_same_pool():
    # Arrange
    pool = [{"arena_id": 1, "count": 2}]
    session = DeckBuilderSession(
        pool_signature=pool_signature(pool), variants={}, active_id=None
    )

    # Act / Assert
    assert needs_rebuild(session, pool) is False


def test_needs_rebuild_is_true_when_a_pick_is_added():
    # Arrange
    pool = [{"arena_id": 1, "count": 2}]
    session = DeckBuilderSession(
        pool_signature=pool_signature(pool), variants={}, active_id=None
    )

    # Act / Assert
    assert needs_rebuild(session, pool + [{"arena_id": 9, "count": 1}]) is True


def test_needs_rebuild_is_true_when_a_count_changes():
    # Arrange
    pool = [{"arena_id": 1, "count": 2}]
    session = DeckBuilderSession(
        pool_signature=pool_signature(pool), variants={}, active_id=None
    )

    # Act / Assert
    assert needs_rebuild(session, [{"arena_id": 1, "count": 3}]) is True


def test_needs_rebuild_tolerates_a_stored_context_written_before_the_set_was_known():
    # Arrange
    pool = [{"arena_id": 1, "count": 2}]
    session = DeckBuilderSession(
        pool_signature=pool_signature(pool),
        variants={},
        active_id=None,
        context=("", ""),
    )

    # Act
    rebuild = needs_rebuild(session, pool, ("MKM", "PremierDraft"))

    # Assert
    assert rebuild is False, (
        "a session persisted before the scanner knew the set must survive a restart"
    )


def test_needs_rebuild_ignores_an_incoming_empty_set_code():
    # Arrange
    pool = [{"arena_id": 1, "count": 2}]
    session = DeckBuilderSession(
        pool_signature=pool_signature(pool),
        variants={},
        active_id=None,
        context=("MKM", "PremierDraft"),
    )

    # Act
    rebuild = needs_rebuild(session, pool, ("", ""))

    # Assert
    assert rebuild is False, "an empty incoming set code must not wipe a known good session"


def test_needs_rebuild_is_true_when_the_stored_set_changes():
    # Arrange
    pool = [{"arena_id": 1, "count": 2}]
    session = DeckBuilderSession(
        pool_signature=pool_signature(pool),
        variants={},
        active_id=None,
        context=("MKM", "PremierDraft"),
    )

    # Act
    rebuild = needs_rebuild(session, pool, ("FRA", "PremierDraft"))

    # Assert
    assert rebuild is True, "a different draft set must not inherit the stored session"


def test_is_basic_recognises_only_basic_lands():
    # Arrange
    plains = basic("Plains", 1, "W")
    temple = card("Temple", types=("Land",))
    bear = card("Bear")

    # Act / Assert
    assert is_basic(plains) is True
    assert is_basic(temple) is False
    assert is_basic(bear) is False


def test_land_budget_for_23_spells_and_2_nonbasics_is_15():
    # Arrange
    main = {f"Spell {i}": card(f"Spell {i}") for i in range(23)}
    main["Temple"] = card("Temple", types=("Land",))
    main["Village"] = card("Village", types=("Land",))
    main["Plains"] = basic("Plains", 10, "W")

    # Act
    budget = land_budget(main)

    # Assert
    assert budget == 15


def test_land_budget_counts_multiple_copies():
    # Arrange
    main = {"Bear": card("Bear", count=3)}
    main["Temple"] = card("Temple", types=("Land",), count=2)

    # Act / Assert
    assert land_budget(main) == 35


def test_land_budget_never_goes_negative():
    # Arrange
    main = {f"Spell {i}": card(f"Spell {i}", count=2) for i in range(23)}

    # Act / Assert
    assert land_budget(main) == 0


def test_land_budget_of_empty_deck_is_40():
    # Arrange / Act / Assert
    assert land_budget({}) == 40


def test_set_basic_count_aggregates_under_one_name():
    # Arrange
    main = {"Bear": card("Bear"), "Plains": basic("Plains", 3, "W")}

    # Act
    new_main = set_basic_count(main, "W", 7)

    # Assert
    assert new_main["Plains"]["count"] == 7
    assert [name for name, c in new_main.items() if is_basic(c)] == ["Plains"]
    assert new_main["Bear"]["count"] == 1


def test_set_basic_count_creates_the_basic_when_absent():
    # Arrange
    main = {"Bear": card("Bear")}

    # Act
    new_main = set_basic_count(main, "U", 4)

    # Assert
    assert new_main["Island"]["count"] == 4
    assert new_main["Island"]["types"] == ["Land", "Basic"]
    assert new_main["Island"]["colors"] == ["U"]


def test_set_basic_count_zero_removes_the_basic():
    # Arrange
    main = {"Bear": card("Bear"), "Plains": basic("Plains", 3, "W")}

    # Act
    new_main = set_basic_count(main, "W", 0)

    # Assert
    assert "Plains" not in new_main
    assert "Bear" in new_main


def test_set_basic_count_does_not_mutate_input():
    # Arrange
    main = {"Plains": basic("Plains", 3, "W")}

    # Act
    set_basic_count(main, "W", 9)

    # Assert
    assert main["Plains"]["count"] == 3


def test_set_basic_count_leaves_other_colour_basics_alone():
    # Arrange
    main = {"Plains": basic("Plains", 5, "W"), "Island": basic("Island", 4, "U")}

    # Act
    new_main = set_basic_count(main, "U", 2)

    # Assert
    assert new_main["Plains"]["count"] == 5
    assert new_main["Island"]["count"] == 2


def test_adjust_basic_count_adds_to_the_current_total():
    # Arrange
    main = {"Plains": basic("Plains", 3, "W")}

    # Act
    new_main = adjust_basic_count(main, "W", 2)

    # Assert
    assert new_main["Plains"]["count"] == 5


def test_adjust_basic_count_clamps_at_zero():
    # Arrange
    main = {"Plains": basic("Plains", 3, "W")}

    # Act
    new_main = adjust_basic_count(main, "W", -10)

    # Assert
    assert "Plains" not in new_main


def test_adjust_basic_count_of_absent_colour_creates_it():
    # Arrange
    main = {}

    # Act
    new_main = adjust_basic_count(main, "R", 1)

    # Assert
    assert new_main["Mountain"]["count"] == 1


def test_variant_state_edits_are_isolated_per_variant():
    # Arrange
    first = DeckVariantState(
        id="v0", label="A", colors=["W"], score=1.0, record=None,
        main={"Bear": card("Bear", count=2)}, side={},
    )
    second = DeckVariantState(
        id="v1", label="B", colors=["U"], score=2.0, record=None,
        main={"Bird": card("Bird", count=2)}, side={},
    )

    # Act
    first.main, first.side = move_one(first.main, first.side, "Bear", "to-side")

    # Assert
    assert first.main["Bear"]["count"] == 1
    assert second.main["Bird"]["count"] == 2
    assert second.side == {}


def test_session_defaults_to_no_cache():
    # Arrange / Act
    session = DeckBuilderSession(pool_signature=(), variants={}, active_id=None)

    # Assert
    assert session.cache is None


def test_needs_rebuild_is_true_for_a_session_written_by_an_older_model():
    # Arrange
    pool = [{"arena_id": 1, "count": 2}]
    legacy_payload = {
        "pool_signature": list(pool_signature(pool)),
        "variants": [],
        "active_id": None,
    }
    explicit_v1_payload = {**legacy_payload, "state_version": 1}

    # Act
    legacy = DeckBuilderSession.from_dict(legacy_payload)
    explicit_v1 = DeckBuilderSession.from_dict(explicit_v1_payload)
    current = DeckBuilderSession(
        pool_signature=pool_signature(pool), variants={}, active_id=None
    )
    round_tripped = DeckBuilderSession.from_dict(current.to_dict())

    # Assert
    assert legacy.state_version == 1
    assert explicit_v1.state_version == 1
    assert needs_rebuild(legacy, pool) is True
    assert needs_rebuild(explicit_v1, pool) is True
    assert round_tripped.state_version == SESSION_STATE_VERSION
    assert needs_rebuild(round_tripped, pool) is False
