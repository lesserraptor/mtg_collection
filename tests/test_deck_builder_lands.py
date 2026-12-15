"""Contract for the deck panel's move endpoint and lands editor.

``suggest_decks`` is stubbed, so no route here runs a live suggestion; the panel
still re-scores through the real advisor engine, and the Auto-Lands tests swap
``calculate_dynamic_mana_base`` for a fixed result, ``None`` or a guard that must
not run. The sideboard is one more card category in the same static panel, so a
move is asserted in the response that renders it, never through a second tab.
"""

import html as html_lib
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest
from fastapi.templating import Jinja2Templates
from fastapi.testclient import TestClient

import src.draft.deck_builder_adapter as deck_builder_adapter
import src.web.routes.deck_builder as deck_builder_routes
from db.schema import create_schema, open_db
from src.draft.state import DraftState
from src.web.app import app

TEMPLATES_DIR = Path(__file__).resolve().parents[1] / "src" / "web" / "templates"
HX_HEADERS = {"HX-Request": "true"}


class _DbWrapper:
    """Delegate execute/commit to the underlying sqlite connection."""

    def __init__(self, conn, db_path):
        self.conn = conn
        self.db = str(db_path)

    def execute(self, *args, **kwargs):
        return self.conn.execute(*args, **kwargs)

    def commit(self):
        return self.conn.commit()


@pytest.fixture
def client(tmp_path):
    db_path = tmp_path / "lands.db"
    conn = open_db(str(db_path))
    create_schema(conn)
    app.state.db = _DbWrapper(conn, db_path)
    app.state.templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
    app.state.draft_state = DraftState()
    app.state.draft_state.taken_pool = []
    app.state.deck_builder = None
    client = TestClient(app, raise_server_exceptions=False)
    yield client
    conn.close()


def _pool(arena_id_base, size=6):
    return [
        {
            "arena_id": arena_id_base + i,
            "name": f"Pool Card {arena_id_base + i}",
            "colors": ["W"],
            "type_line": "Creature — Human",
            "types": ["Creature"],
            "mana_cost": "{1}{W}",
            "cmc": 2,
            "oracle_text": "",
            "deck_colors": {},
            "tags": [],
            "count": 1,
        }
        for i in range(size)
    ]


def _card(name, count=1, types=("Creature",), colors=("W",), mana_cost="{W}", cmc=1):
    return {
        "name": name,
        "count": count,
        "types": list(types),
        "colors": list(colors),
        "mana_cost": mana_cost,
        "cmc": cmc,
    }


def _basic(name, color, count):
    return _card(name, count=count, types=("Land", "Basic"), colors=(color,), mana_cost="", cmc=0)


def _variant(label, deck_cards, sideboard_cards, colors=("W",), rating=3.0, record="3-4"):
    return {
        "label": label,
        "deck_cards": deck_cards,
        "sideboard_cards": sideboard_cards,
        "rating": rating,
        "record": record,
        "colors": list(colors),
    }


def _stub_suggest(monkeypatch, variants):
    calls = []

    def fake(taken_cards, cache, event_type="PremierDraft"):
        calls.append(event_type)
        return [dict(v) for v in variants]

    monkeypatch.setattr(deck_builder_routes, "suggest_decks", fake, raising=False)
    monkeypatch.setattr(deck_builder_adapter, "suggest_decks", fake, raising=False)
    return calls


def _forty_variant():
    return _variant(
        "Mono White",
        [
            _card("Savannah Lions", count=2),
            _card("Elite Vanguard", count=22),
            _card("Pacifism", count=1, types=("Enchantment",), mana_cost="{1}{W}", cmc=2),
            _basic("Plains", "W", 15),
        ],
        [_basic("Plains", "W", 2)],
    )


def _budget_variant():
    return _variant(
        "Budget White",
        [
            _card("Elite Vanguard", count=23),
            _card("Evolving Wilds", count=2, types=("Land",), colors=()),
            _basic("Plains", "W", 15),
        ],
        [],
    )


def _island_variant():
    return _variant(
        "Azorius Skies",
        [
            _card("Serra Angel", count=25, mana_cost="{3}{W}{W}", cmc=5),
            _basic("Plains", "W", 13),
            _basic("Island", "U", 2),
        ],
        [],
        colors=("W", "U"),
    )


def _trim_variant():
    return _variant(
        "Overstuffed Lands",
        [
            _card("Elite Vanguard", count=30),
            _card("Evolving Wilds", count=5, types=("Land",), colors=()),
            _card("Terramorphic Expanse", count=5, types=("Land",), colors=()),
            _card("Radiant Fountain", count=5, types=("Land",), colors=()),
        ],
        [],
    )


def _build_session(client):
    response = client.post(
        "/deck-builder/suggest",
        data={"event_type": "PremierDraft"},
        headers=HX_HEADERS,
    )
    return _panel(response)


def _panel(response):
    assert response.status_code == 200, response.text[:2000]
    assert response.headers["content-type"].startswith("text/html"), response.headers["content-type"]
    body = response.text
    assert 'id="deck-panel"' in body, "mutating routes must return the panel partial"
    return body


def _move(client, card, direction, variant="v0"):
    return client.post(
        "/deck-builder/move",
        data={"variant": variant, "card": card, "direction": direction},
        headers=HX_HEADERS,
    )


def _lands(client, **data):
    return client.post(
        "/deck-builder/lands",
        data={"variant": "v0", **data},
        headers=HX_HEADERS,
    )


def _hx_vals(html):
    values = []
    for raw in re.findall(r"hx-vals='([^']*)'", html):
        try:
            values.append(json.loads(html_lib.unescape(raw)))
        except json.JSONDecodeError:
            continue
    return values


def _row_list(html):
    match = re.search(r'<ul class="deck-rows".*?</ul>', html, re.S)
    assert match, "panel must render a deck-rows list"
    return match.group(0)


def _group_blocks(html):
    blocks = []
    parts = re.split(r'(?=<div[^>]*class="[^"]*\bdeck-type-group\b)', html)[1:]
    for part in parts:
        header = re.search(r'class="deck-type-header"[^>]*>(.*?)</div>', part, re.S)
        if not header:
            continue
        label = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", header.group(1))).strip()
        rows = {}
        for chunk in part.split('<li class="deck-row')[1:]:
            name = re.search(r'class="deck-row-name">([^<]*)<', chunk)
            count = re.search(r'class="deck-row-count">(\d+)', chunk)
            if name and count:
                rows[name.group(1)] = int(count.group(1))
        blocks.append((label, rows))
    return blocks


def _is_sideboard(label):
    return label.lower().startswith("sideboard")


def _rows_by_name(html):
    rows = {}
    for label, group_rows in _group_blocks(html):
        if not _is_sideboard(label):
            rows.update(group_rows)
    return rows


def _side_rows(html):
    for label, rows in _group_blocks(html):
        if _is_sideboard(label):
            return rows
    return {}


def _badge_total(html):
    match = re.search(r"deck-size-badge[^>]*>\s*(\d+)\s*/\s*40\b", html)
    assert match, "panel must show an N / 40 size badge"
    return int(match.group(1))


def _save_disabled(html):
    match = re.search(r'<button[^>]*\bid="deck-save"[^>]*>', html, re.S)
    assert match, 'panel must render a save control with id="deck-save"'
    tag = match.group(0)
    return re.search(r"(?:^|\s)disabled(?=[\s>/])", tag) is not None


def test_move_to_side_splits_a_two_count_card(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(1100)
    _stub_suggest(monkeypatch, [_forty_variant()])
    _build_session(client)

    panel = _panel(_move(client, "Savannah Lions", "to-side"))

    assert 'hx-post="/deck-builder/move"' in panel
    assert _rows_by_name(panel)["Savannah Lions"] == 1
    assert _side_rows(panel)["Savannah Lions"] == 1, (
        "the moved copy must appear in the sideboard category of the same response"
    )
    assert _badge_total(panel) == 39
    assert _save_disabled(panel), "save must be disabled once the deck leaves 40"


def test_move_to_side_removes_a_single_copy_row(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(1200)
    _stub_suggest(monkeypatch, [_forty_variant()])
    _build_session(client)

    panel = _panel(_move(client, "Pacifism", "to-side"))

    assert "Pacifism" not in _rows_by_name(panel)
    assert _side_rows(panel)["Pacifism"] == 1


def test_move_back_to_main_restores_forty_and_enables_save(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(1300)
    _stub_suggest(monkeypatch, [_forty_variant()])
    _build_session(client)
    _panel(_move(client, "Savannah Lions", "to-side"))

    panel = _panel(_move(client, "Savannah Lions", "to-main"))

    assert _badge_total(panel) == 40
    assert _rows_by_name(panel)["Savannah Lions"] == 2
    assert not _save_disabled(panel), "save must be usable again at exactly 40"

    over = _panel(_lands(client, action="delta", color="W", by="1"))

    assert _badge_total(over) == 41
    assert not _save_disabled(over), "41 cards clears the minimum, so save stays enabled"
    assert "1 over the 40 minimum" in over


def test_move_unknown_card_is_a_noop(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(1400)
    _stub_suggest(monkeypatch, [_forty_variant()])
    baseline = _build_session(client)

    panel = _panel(_move(client, "Not A Real Card", "to-side"))

    assert _row_list(panel) == _row_list(baseline)


def test_move_to_side_is_allowed_at_exactly_forty(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(1500)
    _stub_suggest(monkeypatch, [_forty_variant()])
    _build_session(client)

    panel = _panel(_move(client, "Savannah Lions", "to-side"))

    assert _badge_total(panel) == 39
    assert _rows_by_name(panel)["Savannah Lions"] == 1


def test_moves_conserve_total_card_copies(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(1600)
    _stub_suggest(monkeypatch, [_forty_variant()])
    baseline = _build_session(client)
    main_before = _rows_by_name(baseline)
    side_before = _side_rows(baseline)

    _panel(_move(client, "Savannah Lions", "to-side"))
    panel = _panel(_move(client, "Savannah Lions", "to-main"))

    main_after = _rows_by_name(panel)
    side_after = _side_rows(panel)
    assert sum(main_after.values()) == sum(main_before.values())
    assert sum(main_after.values()) + sum(side_after.values()) == (
        sum(main_before.values()) + sum(side_before.values())
    )


def test_move_unknown_direction_is_a_noop(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(1700)
    _stub_suggest(monkeypatch, [_forty_variant()])
    baseline = _build_session(client)

    panel = _panel(_move(client, "Savannah Lions", "sideways"))

    assert _row_list(panel) == _row_list(baseline)


def test_identical_moves_are_not_deduped(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(1800)
    _stub_suggest(monkeypatch, [_forty_variant()])
    _build_session(client)

    _panel(_move(client, "Savannah Lions", "to-side"))
    panel = _panel(_move(client, "Savannah Lions", "to-side"))

    assert "Savannah Lions" not in _rows_by_name(panel)
    assert _side_rows(panel)["Savannah Lions"] == 2


def test_lands_auto_replaces_basics_with_the_engine_result(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(1900)
    _stub_suggest(monkeypatch, [_budget_variant()])
    forced_counts = []

    def fake(spells, non_basic_lands, colors, forced_count=None):
        forced_counts.append(forced_count)
        return [
            {"name": "Plains", "cmc": 0, "types": ["Land", "Basic"], "colors": ["W"]}
            for _ in range(15)
        ]

    monkeypatch.setattr(deck_builder_adapter, "calculate_dynamic_mana_base", fake)
    _build_session(client)

    panel = _panel(_lands(client, action="auto"))

    assert forced_counts and all(c == 15 for c in forced_counts), forced_counts
    rows = _rows_by_name(panel)
    assert rows["Plains"] == 15
    assert rows["Evolving Wilds"] == 2
    assert _badge_total(panel) == 40


def test_lands_auto_without_engine_hides_the_button(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(2000)
    _stub_suggest(monkeypatch, [_budget_variant()])
    monkeypatch.setattr(deck_builder_adapter, "calculate_dynamic_mana_base", None)
    _build_session(client)

    panel = _panel(_lands(client, action="auto"))

    assert "Auto-Lands unavailable" in panel
    assert not any(v.get("action") == "auto" for v in _hx_vals(panel))


def test_lands_delta_may_exceed_forty(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(2100)
    _stub_suggest(monkeypatch, [_forty_variant()])

    def forbidden(*args, **kwargs):
        raise AssertionError("editing land counts must not rerun auto-lands")

    monkeypatch.setattr(deck_builder_adapter, "calculate_dynamic_mana_base", forbidden)
    _build_session(client)

    panel = _panel(_lands(client, action="delta", color="W", by="1"))

    assert _rows_by_name(panel)["Plains"] == 16
    assert _badge_total(panel) == 41
    assert not _save_disabled(panel), "41 cards is above the minimum and still savable"
    assert "deck-size-over" not in panel, "going over 40 is no longer an error"
    assert "1 over the 40 minimum" in panel
    assert 'hx-post="/deck-builder/lands"' in panel


def test_lands_set_replaces_the_basic_count(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(2300)
    _stub_suggest(monkeypatch, [_island_variant()])

    def forbidden(*args, **kwargs):
        raise AssertionError("editing land counts must not rerun auto-lands")

    monkeypatch.setattr(deck_builder_adapter, "calculate_dynamic_mana_base", forbidden)
    _build_session(client)

    panel = _panel(_lands(client, action="set", color="U", count="7"))

    assert _rows_by_name(panel)["Island"] == 7
    assert _badge_total(panel) == 45


def test_lands_budget_line_is_numeric(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(2400)
    _stub_suggest(monkeypatch, [_budget_variant()])

    panel = _build_session(client)

    tag = re.search(r'<[^>]*\bid="land-budget"[^>]*>', panel, re.S)
    assert tag, 'panel must render a land budget line with id="land-budget"'
    assert re.search(r'\bdata-budget="15"', tag.group(0)), tag.group(0)


def test_lands_auto_trims_excess_nonbasics_to_the_sideboard(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(2500)
    _stub_suggest(monkeypatch, [_trim_variant()])

    def fake(spells, non_basic_lands, colors, forced_count=None):
        return []

    monkeypatch.setattr(deck_builder_adapter, "calculate_dynamic_mana_base", fake)
    _build_session(client)

    panel = _panel(_lands(client, action="auto"))
    main_rows = _rows_by_name(panel)
    side_rows = _side_rows(panel)

    assert sum(main_rows.values()) == 40
    assert sum(side_rows.values()) == 5
    assert sum(main_rows.values()) + sum(side_rows.values()) == 45
    assert any(
        name in side_rows
        for name in ("Evolving Wilds", "Terramorphic Expanse", "Radiant Fountain")
    ), side_rows


def test_move_below_forty_marks_the_badge_under(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(2280)
    _stub_suggest(monkeypatch, [_forty_variant()])
    _build_session(client)

    panel = _panel(_move(client, "Savannah Lions", "to-side"))

    badge = re.search(r'<span class="deck-size-badge[^"]*">', panel)
    assert badge, panel[:4000]
    assert "deck-size-under" in badge.group(0), badge.group(0)
    assert _badge_total(panel) == 39
    assert _save_disabled(panel), "39 cards is below the minimum and must not save"


def test_land_budget_stays_forty_based_on_an_overfull_deck(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(2550)
    _stub_suggest(
        monkeypatch,
        [
            _variant(
                "Overfull White",
                [_card("Elite Vanguard", count=41), _basic("Plains", "W", 3)],
                [],
            )
        ],
    )
    forced_counts = []

    def fake(spells, non_basic_lands, colors, forced_count=None):
        forced_counts.append(forced_count)
        return []

    monkeypatch.setattr(deck_builder_adapter, "calculate_dynamic_mana_base", fake)
    panel = _build_session(client)

    tag = re.search(r'<[^>]*\bid="land-budget"[^>]*>', panel, re.S)
    assert tag, 'panel must render a land budget line with id="land-budget"'
    assert re.search(r'\bdata-budget="0"', tag.group(0)), tag.group(0)

    after = _panel(_lands(client, action="auto"))

    assert forced_counts and all(count == 0 for count in forced_counts), forced_counts
    assert sum(_rows_by_name(after).values()) <= 44, (
        "auto-lands must not grow a deck that already exceeds the 40-card land budget"
    )
