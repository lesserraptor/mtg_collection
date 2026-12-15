"""Contract for the deck-builder per-card −/+ controls.

The panel renders one decrement and one increment button per row. Each button
carries the direction that removes a copy from this group or pulls one back from
the other group, so the builder can be driven without a modal. Every test pins
one point of that contract plus the invariant that a name's main+side total
never changes.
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
    db_path = tmp_path / "plusminus.db"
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
    def fake(taken_cards, cache, event_type="PremierDraft", simulate=True):
        return [dict(v) for v in variants]

    monkeypatch.setattr(deck_builder_routes, "suggest_decks", fake, raising=False)
    monkeypatch.setattr(deck_builder_adapter, "suggest_decks", fake, raising=False)


def _panel(response):
    assert response.status_code == 200, response.text[:2000]
    body = response.text
    assert 'id="deck-panel"' in body, body[:2000]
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


def _row_fragment(html, name):
    for chunk in html.split('<li class="deck-row')[1:]:
        chunk = chunk.split("</li>")[0]
        if re.search(rf'deck-row-name">\s*{re.escape(name)}\s*<', chunk):
            return chunk
    raise AssertionError(f"no deck row rendered for {name!r}: {html[:2000]}")


def _button(fragment, css_class):
    match = re.search(rf"<button[^>]*\b{css_class}\b[^>]*>", fragment, re.S)
    return match.group(0) if match else ""


def _qty_wrapper(fragment):
    match = re.search(r'<span class="deck-row-qty"[^>]*>', fragment, re.S)
    return match.group(0) if match else ""


def _hx_vals(fragment):
    values = []
    for raw in re.findall(r"hx-vals='([^']*)'", fragment):
        try:
            values.append(json.loads(html_lib.unescape(raw)))
        except json.JSONDecodeError:
            continue
    return values


def _is_disabled(button_tag):
    return bool(re.search(r"(?<![-\w])disabled(?!=)", button_tag))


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


def _side_row_fragment(html, name):
    for part in re.split(r'(?=<div[^>]*class="[^"]*\bdeck-type-group\b)', html)[1:]:
        header = re.search(r'class="deck-type-header"[^>]*>(.*?)</div>', part, re.S)
        if not header or not _is_sideboard(re.sub(r"<[^>]+>", " ", header.group(1)).strip()):
            continue
        for chunk in part.split('<li class="deck-row')[1:]:
            chunk = chunk.split("</li>")[0]
            if re.search(rf'deck-row-name">\s*{re.escape(name)}\s*<', chunk):
                return chunk
    raise AssertionError(f"no sideboard row rendered for {name!r}: {html[:2000]}")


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


def _name_occurrences(html, name):
    return sum(count for _, rows in _group_blocks(html) for card, count in rows.items() if card == name)


def _single_variant(monkeypatch, deck_cards, sideboard_cards, label="PM Deck"):
    app.state.draft_state.taken_pool = _pool(4100)
    _stub_suggest(monkeypatch, [_variant(label, deck_cards, sideboard_cards)])


def test_main_row_renders_one_decrement_and_one_increment_button(client, monkeypatch):
    _single_variant(
        monkeypatch,
        [_card("Savannah Lions", count=2, type_line="Creature — Cat", types=["Creature"])],
        [],
    )

    panel = _build_session(client)
    row = _row_fragment(panel, "Savannah Lions")

    dec = _button(row, "deck-row-dec")
    inc = _button(row, "deck-row-inc")
    assert dec, row
    assert inc, row
    assert "deck-row-move" not in row, "the single move button is replaced by the −/+ pair"

    for tag, direction in ((dec, "to-side"), (inc, "to-main")):
        assert 'hx-post="/deck-builder/move"' in tag, tag
        assert 'hx-target="#deck-panel"' in tag, tag
        assert 'hx-swap="outerHTML"' in tag, tag
        assert 'hx-disabled-elt="this"' in tag, tag
        vals = [v for v in _hx_vals(tag) if "card" in v and "direction" in v]
        assert vals, tag
        assert vals[0]["direction"] == direction, vals[0]
        assert vals[0]["card"] == "Savannah Lions", vals[0]
        assert vals[0]["variant"] == "v0", vals[0]
        assert vals[0]["event_type"] == "PremierDraft", vals[0]


def test_quantity_is_a_bare_count_inside_the_qty_wrapper(client, monkeypatch):
    _single_variant(
        monkeypatch,
        [_card("Savannah Lions", count=2, type_line="Creature — Cat", types=["Creature"])],
        [],
    )

    row = _row_fragment(_build_session(client), "Savannah Lions")

    assert re.search(r'class="deck-row-count">2<', row), row
    assert "&times;" not in row, row
    wrapper = _qty_wrapper(row)
    assert wrapper, row
    assert 'onclick="event.stopPropagation()"' in wrapper, wrapper
    assert row.index("deck-row-dec") < row.index('class="deck-row-count"') < row.index("deck-row-inc"), row


def test_increment_is_disabled_while_the_other_group_is_empty_then_enabled_after_a_move(
    client, monkeypatch
):
    _single_variant(
        monkeypatch,
        [_card("Savannah Lions", count=2, type_line="Creature — Cat", types=["Creature"])],
        [],
    )

    baseline = _build_session(client)
    main_row = _row_fragment(baseline, "Savannah Lions")
    assert _is_disabled(_button(main_row, "deck-row-inc")), main_row

    moved = _move(client, "Savannah Lions", "to-side")
    assert _side_rows(moved).get("Savannah Lions") == 1, moved

    main_row = _row_fragment(moved, "Savannah Lions")
    assert not _is_disabled(_button(main_row, "deck-row-inc")), main_row
    assert not _is_disabled(_button(main_row, "deck-row-dec")), main_row


def test_sideboard_row_uses_the_mirrored_directions(client, monkeypatch):
    _single_variant(
        monkeypatch,
        [_card("Savannah Lions", count=1, type_line="Creature — Cat", types=["Creature"])],
        [_card("Savannah Lions", count=2, type_line="Creature — Cat", types=["Creature"])],
    )

    panel = _build_session(client)
    row = _side_row_fragment(panel, "Savannah Lions")

    dec_vals = [v for v in _hx_vals(_button(row, "deck-row-dec")) if "direction" in v]
    inc_vals = [v for v in _hx_vals(_button(row, "deck-row-inc")) if "direction" in v]
    assert dec_vals and dec_vals[0]["direction"] == "to-main", row
    assert inc_vals and inc_vals[0]["direction"] == "to-side", row
    assert not _is_disabled(_button(row, "deck-row-inc")), row
    assert re.search(r'class="deck-row-count">2<', row), row


def test_three_decrements_empty_the_main_group_and_the_mirror_restores_it(
    client, monkeypatch
):
    _single_variant(
        monkeypatch,
        [_card("Savannah Lions", count=3, type_line="Creature — Cat", types=["Creature"])],
        [],
    )

    panel = _build_session(client)
    assert _main_rows(panel).get("Savannah Lions") == 3

    for _ in range(3):
        panel = _move(client, "Savannah Lions", "to-side")

    assert _main_rows(panel).get("Savannah Lions") is None, panel
    assert _side_rows(panel).get("Savannah Lions") == 3, panel

    for _ in range(3):
        panel = _move(client, "Savannah Lions", "to-main")

    assert _main_rows(panel).get("Savannah Lions") == 3, panel
    assert _side_rows(panel).get("Savannah Lions") is None, panel


def test_decrementing_a_single_copy_moves_the_name_to_the_sideboard_exactly_once(
    client, monkeypatch
):
    _single_variant(
        monkeypatch,
        [_card("Savannah Lions", count=1, type_line="Creature — Cat", types=["Creature"])],
        [],
    )

    _build_session(client)
    moved = _move(client, "Savannah Lions", "to-side")

    assert _main_rows(moved).get("Savannah Lions") is None, moved
    assert _side_rows(moved).get("Savannah Lions") == 1, moved
    assert _name_occurrences(moved, "Savannah Lions") == 1, moved


def test_decrementing_a_single_sideboard_copy_returns_the_name_to_the_main_group(
    client, monkeypatch
):
    _single_variant(
        monkeypatch,
        [],
        [_card("Savannah Lions", count=1, type_line="Creature — Cat", types=["Creature"])],
    )

    _build_session(client)
    moved = _move(client, "Savannah Lions", "to-main")

    assert _main_rows(moved).get("Savannah Lions") == 1, moved
    assert _side_rows(moved).get("Savannah Lions") is None, moved
    assert _name_occurrences(moved, "Savannah Lions") == 1, moved


def test_main_plus_side_total_per_name_is_constant_across_moves(client, monkeypatch):
    _single_variant(
        monkeypatch,
        [
            _card("Savannah Lions", count=3, type_line="Creature — Cat", types=["Creature"]),
            _card("Shock", count=2, type_line="Instant", types=["Instant"], mana_cost="{R}"),
        ],
        [],
    )

    panel = _build_session(client)
    names = ("Savannah Lions", "Shock")
    expected = {"Savannah Lions": 3, "Shock": 2}

    for name, direction in (
        ("Savannah Lions", "to-side"),
        ("Shock", "to-side"),
        ("Savannah Lions", "to-side"),
        ("Savannah Lions", "to-main"),
        ("Shock", "to-main"),
    ):
        panel = _move(client, name, direction)
        for card_name in names:
            total = _name_occurrences(panel, card_name)
            assert total == expected[card_name], (card_name, total, panel)


def test_mana_cost_renders_mana_pips_instead_of_literal_text(client, monkeypatch):
    _single_variant(
        monkeypatch,
        [
            _card(
                "Savannah Lions",
                count=1,
                type_line="Creature — Cat",
                types=["Creature"],
                mana_cost="{2}{W}",
            )
        ],
        [],
    )

    row = _row_fragment(_build_session(client), "Savannah Lions")

    assert 'class="ms ms-' in row, row
    assert "{2}{W}" not in row, row
    assert "{W}" not in row, row


def test_three_copies_can_be_moved_out_and_back(client, monkeypatch):
    pool = _pool(4200)
    pool[0] = {
        **pool[0],
        "name": "Savannah Lions",
        "count": 3,
        "type_line": "Creature — Cat",
        "types": ["Creature"],
    }
    app.state.draft_state.taken_pool = pool
    monkeypatch.setattr(deck_builder_adapter, "simulate_deck", None, raising=False)

    panel = _build_session(client)
    assert _main_rows(panel).get("Savannah Lions") == 3, panel

    for _ in range(2):
        panel = _move(client, "Savannah Lions", "to-side")
    assert _main_rows(panel).get("Savannah Lions") == 1, panel
    assert _side_rows(panel).get("Savannah Lions") == 2, panel

    for _ in range(2):
        panel = _move(client, "Savannah Lions", "to-main")
    assert _main_rows(panel).get("Savannah Lions") == 3, panel
    assert _side_rows(panel).get("Savannah Lions") is None, panel

    row = _row_fragment(panel, "Savannah Lions")
    assert _is_disabled(_button(row, "deck-row-inc")), row
