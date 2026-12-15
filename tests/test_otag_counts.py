"""Per-otag totals block under "Cards taken" on /draft.

Contract:
  * a card's pick count weights every tag bucket it carries, so bucket sums can
    exceed the number of cards taken;
  * basic lands are excluded, non-basic lands keep their tags;
  * tag entries match the pool on a normalised name — ``///`` folds to ``//`` and
    the comparison ignores case;
  * no tag data for the set is a normal state, not an error;
  * the set override wins over the detected set code;
  * the render path harvests a stale tag file for the set it renders, even in
    simple mode, and an empty set code starts no harvest;
  * a set with tag data and an untagged pool says "no tagged cards yet";
  * buckets are ordered by count desc, then tag asc;
  * rendering never depends on tag data: a raising tag loader costs the tag
    block only, never the pack or the taken list.
"""

import re
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from src.db.schema import create_schema, open_db
from src.draft import log_scanner, scryfall_tags
from src.draft.state import DraftPhase, DraftState
from src.web.app import templates


@pytest.fixture(autouse=True)
def _no_live_harvest(monkeypatch):
    """The render path may start a harvest; tests must never reach Scryfall."""
    monkeypatch.setattr(
        scryfall_tags, "harvest_if_stale", lambda set_code: None, raising=False
    )


class _AppState:
    def __init__(self, db):
        self.db = db
        self.templates = templates
        self.draft_metric = "gihwr"
        self.draft_color_filter = set()
        self.draft_set_override = None
        self.draft_format_override = None


class _App:
    def __init__(self, state):
        self.state = state


@pytest.fixture
def db_app(tmp_path):
    conn = open_db(str(tmp_path / "otags.db"))
    create_schema(conn)
    yield _App(_AppState(conn))
    conn.close()


def _install_tags(monkeypatch, tag_maps, calls=None, arena_maps=None):
    def fake_load_tags(set_code, allow_fetch=False):
        if calls is not None:
            calls.append(set_code)
        return tag_maps.get(str(set_code or "").upper(), {})

    def fake_load_arena_tags(set_code, allow_fetch=False):
        return (arena_maps or {}).get(str(set_code or "").upper(), {})

    monkeypatch.setattr(scryfall_tags, "load_tags", fake_load_tags)
    monkeypatch.setattr(scryfall_tags, "load_arena_tags", fake_load_arena_tags)


def _state(set_code="FRA"):
    state = DraftState()
    state.phase = DraftPhase.PACK_OFFERED
    state.set_code = set_code
    state.format = "PremierDraft"
    return state


def _pool_card(name, arena_id, count=1):
    return {
        "arena_id": arena_id,
        "name": name,
        "rarity": "common",
        "colors": "[]",
        "cmc": 2,
        "count": count,
    }


def _otag_block(rendered):
    start = rendered.index("draft-pool-otags")
    end = rendered.find("</section>", start)
    return rendered[start:] if end == -1 else rendered[start:end]


def _assert_tag_count(block, tag, count):
    pattern = re.compile(rf"{tag}\b[^0-9]{{0,80}}?\b{count}\b|\b{count}\b[^0-9]{{0,80}}?{tag}\b")
    assert pattern.search(block), f"{tag} x{count} missing from the otag block: {block}"


def test_otag_counts_weights_each_bucket_by_pick_count(monkeypatch, db_app):
    _install_tags(
        monkeypatch,
        {
            "FRA": {
                "Pick Twice": ["removal"],
                "Two Buckets": ["removal", "evasion"],
                "Plains": ["removal"],
                "Thriving Isle": ["fixing_ramp"],
            }
        },
    )
    state = _state()
    state.taken_pool = [
        _pool_card("Pick Twice", 1, count=2),
        _pool_card("Two Buckets", 2),
        _pool_card("Plains", 3, count=4),
        _pool_card("Thriving Isle", 4),
    ]

    counts, available = log_scanner._otag_counts(state, "FRA")

    assert available is True
    assert counts == [("removal", 3), ("evasion", 1), ("fixing_ramp", 1)]


def test_otag_counts_normalises_double_faced_names_and_case(monkeypatch, db_app):
    _install_tags(
        monkeypatch,
        {"FRA": {"Appeal // Authority": ["removal"], "murder": ["removal"]}},
    )
    state = _state()
    state.taken_pool = [
        _pool_card("Appeal /// Authority", 1),
        _pool_card("MURDER", 2),
    ]

    counts, available = log_scanner._otag_counts(state, "FRA")

    assert available is True
    assert counts == [("removal", 2)]


def test_otag_counts_match_a_double_faced_card_by_its_front_face(monkeypatch, db_app):
    _install_tags(
        monkeypatch,
        {"FRA": {"Heartwood Crafter // Soul Tether": ["token_maker"]}},
    )
    state = _state()
    state.taken_pool = [_pool_card("Heartwood Crafter", 1, count=2)]

    counts, available = log_scanner._otag_counts(state, "FRA")

    assert available is True
    assert counts == [("token_maker", 2)]


def test_otag_counts_reports_unavailable_when_no_tag_file(monkeypatch, db_app):
    _install_tags(monkeypatch, {})
    state = _state()
    state.taken_pool = [_pool_card("Card A", 1)]

    assert log_scanner._otag_counts(state, "FRA") == ([], False)


def test_otag_counts_orders_by_count_desc_then_tag_asc(monkeypatch, db_app):
    _install_tags(
        monkeypatch,
        {
            "FRA": {
                "Evasion One": ["evasion"],
                "Evasion Two": ["evasion"],
                "Evasion Three": ["evasion"],
                "Hate One": ["hate"],
                "Hate Two": ["hate"],
                "Removal One": ["removal"],
            }
        },
    )
    state = _state()
    state.taken_pool = [
        _pool_card("Evasion One", 1),
        _pool_card("Evasion Two", 2),
        _pool_card("Evasion Three", 3),
        _pool_card("Hate One", 4),
        _pool_card("Hate Two", 5),
        _pool_card("Removal One", 6),
    ]

    counts, _ = log_scanner._otag_counts(state, "FRA")

    assert counts == [("evasion", 3), ("hate", 2), ("removal", 1)]


def test_render_uses_set_override_tags_over_state_set_code(monkeypatch, db_app):
    calls = []
    _install_tags(
        monkeypatch,
        {"BASE": {"Card A": ["removal"]}, "OVR": {"Card A": ["evasion"]}},
        calls=calls,
    )
    db_app.state.draft_set_override = "OVR"
    state = _state(set_code="BASE")
    state.taken_pool = [_pool_card("Card A", 1)]

    rendered = log_scanner.render_pack_html(db_app, state, active_set="OVR")

    block = _otag_block(rendered)
    assert "evasion" in block
    assert "removal" not in block
    assert "OVR" in calls


def test_render_shows_otag_block_under_cards_taken(monkeypatch, db_app):
    _install_tags(
        monkeypatch,
        {"FRA": {"Card A": ["removal"], "Card B": ["removal", "evasion"]}},
    )
    state = _state()
    state.taken_pool = [_pool_card("Card A", 1), _pool_card("Card B", 2)]

    rendered = log_scanner.render_pack_html(db_app, state)

    assert "draft-pool-otags" in rendered
    assert "Tags taken" in rendered
    block = _otag_block(rendered)
    _assert_tag_count(block, "removal", 2)
    _assert_tag_count(block, "evasion", 1)
    assert "Card A" in rendered
    assert "Cards taken" in rendered


def test_render_shows_otag_block_on_a_live_pack(monkeypatch, db_app):
    conn = db_app.state.db
    conn.execute(
        "INSERT INTO cards (arena_id, scryfall_id, name, rarity, set_code) "
        "VALUES (?, ?, ?, ?, ?)",
        (101, "s101", "Pack Card", "common", "FRA"),
    )
    conn.commit()
    _install_tags(monkeypatch, {"FRA": {"Card A": ["removal"]}})
    state = _state()
    state.pack_cards = [101]
    state.taken_pool = [_pool_card("Card A", 1)]

    rendered = log_scanner.render_pack_html(db_app, state)

    assert "Pack Card" in rendered
    assert "draft-pool-otags" in rendered
    _assert_tag_count(_otag_block(rendered), "removal", 1)


def test_render_shows_empty_otag_block_when_no_tag_file(monkeypatch, db_app):
    _install_tags(monkeypatch, {})
    state = _state()
    state.taken_pool = [_pool_card("Card A", 1)]

    rendered = log_scanner.render_pack_html(db_app, state)

    assert "draft-pool-otags" in rendered
    assert "Tags taken" in rendered
    assert "Card A" in rendered


def test_render_harvests_tags_for_the_rendered_set_in_simple_mode(monkeypatch, db_app):
    calls = []
    harvested = threading.Event()

    def record_harvest(set_code):
        calls.append(set_code)
        harvested.set()

    monkeypatch.setattr(scryfall_tags, "harvest_if_stale", record_harvest)
    monkeypatch.setattr(scryfall_tags, "_fresh_cache", lambda set_code: {})
    _install_tags(monkeypatch, {})
    db_app.state.draft_advisor_mode = "simple"
    db_app.state.draft_set_override = "OVR"
    state = _state(set_code="BASE")
    state.taken_pool = [_pool_card("Card A", 1)]

    log_scanner.render_pack_html(db_app, state, active_set="OVR")

    assert harvested.wait(timeout=2), (
        "render_pack_html must harvest tags even without the mtg_draft advisor"
    )
    assert calls == ["OVR"], (
        "the harvest must target the rendered set, not the detected set; "
        f"harvest calls: {calls}"
    )


def test_render_skips_the_tag_harvest_without_a_set_code(monkeypatch, db_app):
    calls = []
    harvested = threading.Event()

    def record_harvest(set_code):
        calls.append(set_code)
        harvested.set()

    monkeypatch.setattr(scryfall_tags, "harvest_if_stale", record_harvest)
    monkeypatch.setattr(scryfall_tags, "_fresh_cache", lambda set_code: {})
    _install_tags(monkeypatch, {})
    db_app.state.draft_advisor_mode = "simple"
    state = _state(set_code="")
    state.taken_pool = [_pool_card("Card A", 1)]

    log_scanner.render_pack_html(db_app, state)

    assert not harvested.wait(timeout=0.25), (
        f"an empty set code must not start a harvest; harvest calls: {calls}"
    )


def test_render_says_when_no_taken_card_carries_a_tag(monkeypatch, db_app):
    _install_tags(monkeypatch, {"FRA": {"Card A": ["removal"]}})
    state = _state()
    state.taken_pool = [_pool_card("Untagged Card", 1)]

    rendered = log_scanner.render_pack_html(db_app, state)

    block = _otag_block(rendered)
    assert "no tagged cards yet" in block, (
        f"a set with tag data and an untagged pool must say so: {block}"
    )
    assert "no tag data for" not in block, (
        f"a set with tag data must not claim it is missing: {block}"
    )


def test_load_tags_failure_keeps_the_pack_render(monkeypatch, db_app):
    def boom(set_code, allow_fetch=False):
        raise RuntimeError("tag cache unavailable")

    monkeypatch.setattr(scryfall_tags, "load_tags", boom)
    monkeypatch.setattr(scryfall_tags, "load_arena_tags", lambda *a, **k: {})
    state = _state()
    state.taken_pool = [_pool_card("Card A", 1)]

    rendered = log_scanner.render_pack_html(db_app, state)

    assert "Card A" in rendered
    assert "draft-pool-otags" in rendered
