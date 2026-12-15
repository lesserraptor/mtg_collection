"""Contract for the deck-builder rows: type grouping, metrics and flyover wiring.

The panel is rendered from a stubbed ``suggest_decks`` so no live suggestion runs.
Each test pins one part of the row markup the Decks-tab-style builder must keep:
type groups with totals, the sideboard as another category, GIHWR cells, the card
flyover hooks and its preview target, and the move button.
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
EN_DASH = "\u2013"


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
    db_path = tmp_path / "rows.db"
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


def _card(
    name,
    count=1,
    *,
    arena_id=None,
    type_line=None,
    types=("Creature",),
    colors=("W",),
    mana_cost="{W}",
    cmc=1,
    deck_colors=None,
):
    card = {
        "name": name,
        "count": count,
        "colors": list(colors),
        "mana_cost": mana_cost,
        "cmc": cmc,
        "deck_colors": dict(deck_colors or {}),
    }
    if type_line is not None:
        card["type_line"] = type_line
    if types is not None:
        card["types"] = list(types)
    if arena_id is not None:
        card["arena_id"] = arena_id
    return card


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
    def fake(taken_cards, cache, event_type="PremierDraft"):
        return [dict(v) for v in variants]

    monkeypatch.setattr(deck_builder_routes, "suggest_decks", fake, raising=False)
    monkeypatch.setattr(deck_builder_adapter, "suggest_decks", fake, raising=False)


def _panel(response):
    assert response.status_code == 200, response.text[:2000]
    assert response.headers["content-type"].startswith("text/html"), response.headers["content-type"]
    body = response.text
    assert 'id="deck-panel"' in body, "mutating routes must return the panel partial"
    return body


def _build_session(client):
    return _panel(
        client.post(
            "/deck-builder/suggest",
            data={"event_type": "PremierDraft"},
            headers=HX_HEADERS,
        )
    )


def _move(client, card, direction="to-side", variant="v0"):
    return _panel(
        client.post(
            "/deck-builder/move",
            data={"variant": variant, "card": card, "direction": direction},
            headers=HX_HEADERS,
        )
    )


def _row_markup(html, name):
    for chunk in html.split('<li class="deck-row')[1:]:
        if re.search(rf'deck-row-name">\s*{re.escape(name)}\s*<', chunk):
            return chunk
    raise AssertionError(f"no deck row rendered for {name!r}: {html[:2000]}")


def _text(html):
    stripped = re.sub(r"<[^>]+>", " ", html)
    return re.sub(r"\s+", " ", html_lib.unescape(stripped))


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


def _type_groups(html):
    return [label for label, _ in _group_blocks(html) if not _is_sideboard(label)]


def _main_rows(html):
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


def _group_count(html, label):
    match = re.search(rf"{label}\s*\(\s*(\d+)\s*\)", _text(html), re.I)
    assert match, f"panel must render a {label} category with its count: {_text(html)[:2000]}"
    return int(match.group(1))


def _hx_vals(fragment):
    values = []
    for raw in re.findall(r"hx-vals='([^']*)'", fragment):
        try:
            values.append(json.loads(html_lib.unescape(raw)))
        except json.JSONDecodeError:
            continue
    return values


def test_mainboard_groups_render_one_section_per_used_type_with_totals(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3100)
    _stub_suggest(
        monkeypatch,
        [
            _variant(
                "Typed Deck",
                [
                    _card("Savannah Lions", count=2, type_line="Creature — Cat", types=["Creature"]),
                    _card("Shock", count=1, type_line="Instant", types=["Instant"]),
                    _card(
                        "Pacifism",
                        count=1,
                        type_line="Enchantment — Aura",
                        types=["Enchantment"],
                    ),
                    _card("Plains", count=1, type_line="Basic Land — Plains", types=["Land", "Basic"]),
                ],
                [],
            )
        ],
    )

    panel = _build_session(client)
    text = _text(panel)

    assert len(_type_groups(panel)) == 4, panel
    assert re.search(r"Creatures\s*\(\s*2\s*\)", text), text
    assert re.search(r"Instants\s*\(\s*1\s*\)", text), text
    assert re.search(r"Enchantments\s*\(\s*1\s*\)", text), text
    assert re.search(r"Lands\s*\(\s*1\s*\)", text), text
    assert not re.search(r"Sorceries\s*\(", text), text
    assert not re.search(r"Planeswalkers\s*\(", text), text
    assert not re.search(r"Artifacts\s*\(", text), text


def test_basic_lands_with_only_types_land_in_the_land_group(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3200)
    _stub_suggest(
        monkeypatch,
        [
            _variant(
                "Basic Only",
                [
                    _card("Elite Vanguard", count=2, type_line="Creature — Human", types=["Creature"]),
                    _card(
                        "Plains",
                        count=3,
                        types=["Land", "Basic"],
                        colors=("W",),
                        mana_cost="",
                        cmc=0,
                    ),
                ],
                [],
            )
        ],
    )

    panel = _build_session(client)
    text = _text(panel)

    assert re.search(r"Lands\s*\(\s*3\s*\)", text), text
    assert re.search(r"Creatures\s*\(\s*2\s*\)", text), text
    assert not re.search(r"Other\s*\(", text), text


def test_rows_show_cached_gihwr_and_a_dash_without_metric(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3300)
    _stub_suggest(
        monkeypatch,
        [
            _variant(
                "Metric Deck",
                [
                    _card(
                        "Measured Card",
                        count=1,
                        type_line="Creature — Human",
                        types=["Creature"],
                        deck_colors={"All Decks": {"gihwr": 56.0}},
                    ),
                    _card(
                        "Unmeasured Card",
                        count=1,
                        type_line="Creature — Human",
                        types=["Creature"],
                        deck_colors={},
                    ),
                ],
                [],
            )
        ],
    )

    panel = _build_session(client)

    assert "56.0" in _row_markup(panel, "Measured Card")
    assert EN_DASH in _row_markup(panel, "Unmeasured Card")


def test_known_cards_wire_the_flyover_and_unresolved_names_stay_dead(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3400)
    _stub_suggest(
        monkeypatch,
        [
            _variant(
                "Flyover Deck",
                [
                    _card(
                        "Known Card",
                        count=1,
                        arena_id=98765,
                        type_line="Creature — Human",
                        types=["Creature"],
                    ),
                    _card(
                        "Mystery Card",
                        count=1,
                        type_line="Creature — Human",
                        types=["Creature"],
                    ),
                ],
                [],
            )
        ],
    )

    panel = _build_session(client)

    assert 'id="deck-preview-img"' in panel, "the panel needs a preview image pane"

    known = _row_markup(panel, "Known Card")
    assert 'hx-get="/cards/98765/detail"' in known, known
    assert 'hx-target="#detail-panel-body"' in known, known
    assert "deck-preview-img" in known, known
    assert re.search(r'onmouseover="[^"]*deck-preview-img[^"]*\bsrc\b', known), known

    unresolved = _row_markup(panel, "Mystery Card")
    assert "hx-get=" not in unresolved, unresolved
    assert "deck-preview-img" not in unresolved, unresolved


def test_move_buttons_keep_their_post_vals_and_do_not_trigger_the_row(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3500)
    _stub_suggest(
        monkeypatch,
        [
            _variant(
                "Move Deck",
                [_card("Savannah Lions", count=2, type_line="Creature — Cat", types=["Creature"])],
                [],
            )
        ],
    )

    panel = _build_session(client)
    row = _row_markup(panel, "Savannah Lions")

    buttons = {
        css_class: re.search(rf"<button[^>]*\b{css_class}\b[^>]*>", row, re.S)
        for css_class in ("deck-row-dec", "deck-row-inc")
    }
    assert all(buttons.values()), row
    for tag in (match.group(0) for match in buttons.values()):
        assert 'hx-post="/deck-builder/move"' in tag, tag
        assert 'hx-disabled-elt="this"' in tag, tag

    wrapper = re.search(r'<span class="deck-row-qty"[^>]*>', row, re.S)
    assert wrapper, row
    assert 'onclick="event.stopPropagation()"' in wrapper.group(0), wrapper.group(0)

    move_vals = [v for v in _hx_vals(row) if "card" in v and "direction" in v]
    assert move_vals, row
    vals = {v["direction"]: v for v in move_vals}
    assert vals["to-side"]["card"] == "Savannah Lions", vals
    assert vals["to-main"]["card"] == "Savannah Lions", vals
    for value in vals.values():
        assert value["variant"] == "v0", value
        assert value["event_type"] == "PremierDraft", value


def test_row_classes_and_the_rows_container_survive(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3600)
    _stub_suggest(
        monkeypatch,
        [
            _variant(
                "Class Deck",
                [_card("Savannah Lions", count=2, type_line="Creature — Cat", types=["Creature"])],
                [],
            )
        ],
    )

    panel = _build_session(client)

    assert panel.count('id="deck-rows"') == 1, panel
    assert "deck-row" in panel
    assert "deck-row-count" in panel
    assert "deck-row-name" in panel


def test_sideboard_is_a_card_category_and_a_move_updates_it_in_the_same_response(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3800)
    _stub_suggest(
        monkeypatch,
        [
            _variant(
                "Side Deck",
                [
                    _card("Savannah Lions", count=2, type_line="Creature — Cat", types=["Creature"]),
                    _card("Elite Vanguard", count=38, type_line="Creature — Human", types=["Creature"]),
                ],
                [],
            )
        ],
    )

    baseline = _build_session(client)
    assert _group_count(baseline, "Sideboard") == 0, "the sideboard is a category even when empty"

    moved = _move(client, "Savannah Lions", "to-side")

    assert _main_rows(moved).get("Savannah Lions") == 1, (
        "the main group must drop one copy in the same response"
    )
    assert _side_rows(moved).get("Savannah Lions") == 1, (
        "the sideboard category must gain the moved copy in the same response"
    )
    assert _group_count(moved, "Sideboard") == 1
    assert "deck-tabs" not in moved, "moving a card must not bring back the tab strip"


def test_empty_sideboard_renders_a_zero_count_category(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3700)
    _stub_suggest(
        monkeypatch,
        [
            _variant(
                "No Sideboard",
                [_card("Savannah Lions", count=2, type_line="Creature — Cat", types=["Creature"])],
                [],
            )
        ],
    )

    panel = _build_session(client)

    assert _group_count(panel, "Sideboard") == 0, panel
    assert "Sideboard is empty" not in panel, panel
