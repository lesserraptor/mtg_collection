"""Contract for the deck-panel score/record tier and Save-from-session.

Real sqlite via the ``_DbWrapper`` idiom; ``suggest_decks`` is stubbed, and the
score/record advisor callables are swapped only in the tests that pin that tier.

* A card name the `cards` table cannot resolve is still written to `deck_lines`,
  with the Arena name kept and `arena_id` NULL — same shape as `import_deck`.
  Dropping the line would silently shrink the saved deck below 40.
* Saving a main deck shorter than 40 answers 400 and writes no row. The
  UI disables the button, so an under-40 request is a client error, not a silent
  partial save (303 + no row would hide the mistake from the caller). A deck
  above 40 is legal and saves its full mainboard.
"""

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
ANALYSIS_ROW = re.compile(r"Est\s+3-4\s*\(as of last analysis\)")


class _DbWrapper:
    """Expose the sqlite path as `.db`; SeventeenLandsCache reads it via getattr."""

    def __init__(self, conn, db_path):
        self.conn = conn
        self.db = str(db_path)

    def execute(self, *args, **kwargs):
        return self.conn.execute(*args, **kwargs)

    def commit(self):
        return self.conn.commit()


@pytest.fixture
def client(tmp_path):
    db_path = tmp_path / "save.db"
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


def _variant(label, deck_cards, sideboard_cards=None, colors=("W",), rating=3.0, record="3-4"):
    return {
        "label": label,
        "deck_cards": deck_cards,
        "sideboard_cards": sideboard_cards or [],
        "rating": rating,
        "record": record,
        "colors": list(colors),
    }


def _forty_variant(**overrides):
    cards = [
        _card("Savannah Lions", count=2),
        _card("Elite Vanguard", count=22),
        _card("Pacifism", count=1, types=("Enchantment",), mana_cost="{1}{W}", cmc=2),
        _basic("Plains", "W", 15),
    ]
    return _variant("Mono White", cards, [_basic("Plains", "W", 2)], **overrides)


def _stub_suggest(monkeypatch, variants):
    calls = []

    def fake(taken_cards, cache, event_type="PremierDraft"):
        calls.append(event_type)
        return [dict(v) for v in variants]

    monkeypatch.setattr(deck_builder_routes, "suggest_decks", fake, raising=False)
    monkeypatch.setattr(deck_builder_adapter, "suggest_decks", fake, raising=False)
    return calls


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


def _view(client, variant="v0", tab="main"):
    return _panel(
        client.post(
            "/deck-builder/view",
            data={"variant": variant, "tab": tab},
            headers=HX_HEADERS,
        )
    )


def _move(client, card, direction, variant="v0"):
    return _panel(
        client.post(
            "/deck-builder/move",
            data={"variant": variant, "card": card, "direction": direction},
            headers=HX_HEADERS,
        )
    )


def _lands(client, **data):
    return _panel(
        client.post(
            "/deck-builder/lands",
            data={"variant": "v0", **data},
            headers=HX_HEADERS,
        )
    )


def _save(client, **data):
    return client.post("/deck-builder/save", data=data, follow_redirects=False)


def _deck_count():
    row = app.state.db.execute("SELECT COUNT(*) AS n FROM decks").fetchone()
    return row["n"]


def _only_deck_id():
    rows = app.state.db.execute("SELECT id, is_saved FROM decks ORDER BY id").fetchall()
    assert len(rows) == 1, f"expected exactly one saved deck, found {len(rows)}"
    return rows[0]["id"], rows[0]["is_saved"]


def _section(deck_id, section):
    rows = app.state.db.execute(
        "SELECT card_name, arena_id, quantity FROM deck_lines"
        " WHERE deck_id = ? AND section = ?",
        [deck_id, section],
    ).fetchall()
    return {row["card_name"]: row for row in rows}


def _mainboard(deck_id):
    return _section(deck_id, "mainboard")


def _seed_card(arena_id, name, type_line="Creature — Human"):
    app.state.db.execute(
        "INSERT INTO cards (arena_id, scryfall_id, name, set_code, collector_number,"
        " rarity, type_line, mana_cost, cmc, colors)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [arena_id, f"scryfall-{arena_id}", name, "TST", str(arena_id), "common",
         type_line, "{1}{W}", 2, '["W"]'],
    )
    app.state.db.commit()


def _seed_deck(name="Existing Deck"):
    cursor = app.state.db.execute(
        "INSERT INTO decks (name, format, imported_at, source, is_potential, is_saved)"
        " VALUES (?, ?, ?, ?, ?, ?)",
        [name, None, "2026-01-01T00:00:00", "arena", 0, 1],
    )
    app.state.db.commit()
    return cursor.lastrowid


def test_save_from_session_inserts_a_forty_card_saved_deck(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3000)
    _stub_suggest(monkeypatch, [_forty_variant()])
    _build_session(client)

    response = _save(client, variant="v0")

    assert response.status_code == 303
    assert response.headers["location"] == "/decks?saved=1"
    assert _deck_count() == 1
    deck_id, is_saved = _only_deck_id()
    is_potential = app.state.db.execute(
        "SELECT is_potential FROM decks WHERE id = ?", [deck_id]
    ).fetchone()["is_potential"]
    assert is_saved == 1 and is_potential == 0, (
        "Save must land in the saved-decks list, not the potential list"
    )
    lines = _mainboard(deck_id)
    assert sum(row["quantity"] for row in lines.values()) == 40
    assert set(lines) == {"Savannah Lions", "Elite Vanguard", "Pacifism", "Plains"}
    assert lines["Savannah Lions"]["quantity"] == 2
    assert lines["Elite Vanguard"]["quantity"] == 22
    assert lines["Pacifism"]["quantity"] == 1
    assert lines["Plains"]["quantity"] == 15


def _sideboard_variant():
    cards = [
        _card("Savannah Lions", count=2),
        _card("Elite Vanguard", count=22),
        _card("Pacifism", count=1, types=("Enchantment",), mana_cost="{1}{W}", cmc=2),
        _basic("Plains", "W", 15),
    ]
    return _variant(
        "Mono White",
        cards,
        [
            _card("Disenchant", count=2, types=("Enchantment",), mana_cost="{1}{W}", cmc=2),
            _card("Holy Strength", count=1, types=("Enchantment",), mana_cost="{W}", cmc=1),
        ],
    )


def test_save_from_session_persists_the_sideboard(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3050)
    _stub_suggest(monkeypatch, [_sideboard_variant()])
    _build_session(client)

    response = _save(client, variant="v0")

    assert response.status_code == 303
    deck_id, _ = _only_deck_id()
    side = {name: row["quantity"] for name, row in _section(deck_id, "sideboard").items()}
    assert side == {"Disenchant": 2, "Holy Strength": 1}, (
        f"the sideboard must be persisted with its counts: {side}"
    )
    mainboard = _section(deck_id, "mainboard")
    assert sum(row["quantity"] for row in mainboard.values()) == 40


def test_saved_deck_lands_in_the_saved_tab_not_the_potential_tab(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3060)
    _stub_suggest(monkeypatch, [_sideboard_variant()])
    _build_session(client)

    _save(client, variant="v0")

    potential = client.get("/decks?potential=1")
    saved = client.get("/decks?saved=1")
    assert potential.status_code == 200
    assert saved.status_code == 200
    assert "Mono White" in saved.text, "the saved deck must appear in the Saved tab"
    assert "Mono White" not in potential.text, "the saved deck must not appear in the Potential tab"


def test_deck_detail_renders_the_saved_sideboard_group(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3070)
    _stub_suggest(monkeypatch, [_sideboard_variant()])
    _build_session(client)
    _save(client, variant="v0")
    deck_id, _ = _only_deck_id()

    response = client.get(f"/decks/{deck_id}")

    assert response.status_code == 200
    body = response.text
    assert "Sideboard" in body, "the detail page must render a Sideboard group"
    sideboard_idx = body.index("Sideboard")
    assert sideboard_idx < body.index("Disenchant"), "Disenchant must sit inside the Sideboard group"
    assert sideboard_idx < body.index("Holy Strength"), "Holy Strength must sit inside the Sideboard group"


def test_save_from_session_resolves_arena_ids_and_keeps_unknown_names(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3100)
    _stub_suggest(
        monkeypatch,
        [
            _variant(
                "Mono White",
                [
                    _card("Savannah Lions", count=2),
                    _card("Elite Vanguard", count=22),
                    _card("Pacifism", count=1, types=("Enchantment",), mana_cost="{1}{W}", cmc=2),
                    _card("Ghost Card", count=1),
                    _basic("Plains", "W", 14),
                ],
            )
        ],
    )
    _seed_card(501, "Savannah Lions")
    _seed_card(502, "Elite Vanguard")
    _seed_card(503, "Pacifism", type_line="Enchantment")
    _seed_card(504, "Plains", type_line="Basic Land — Plains")
    _build_session(client)

    response = _save(client, variant="v0")

    assert response.status_code == 303, "an unresolvable card name must not 500 the save"
    deck_id, _ = _only_deck_id()
    lines = _mainboard(deck_id)
    assert sum(row["quantity"] for row in lines.values()) == 40
    assert lines["Savannah Lions"]["arena_id"] == 501
    assert lines["Elite Vanguard"]["arena_id"] == 502
    assert lines["Pacifism"]["arena_id"] == 503
    assert lines["Plains"]["arena_id"] == 504
    assert "Ghost Card" in lines, "a card the cards table does not know must still be saved by name"
    assert lines["Ghost Card"]["arena_id"] is None
    assert lines["Ghost Card"]["quantity"] == 1


def test_save_with_deck_id_still_redirects(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3200)
    _stub_suggest(monkeypatch, [_forty_variant()])
    _build_session(client)
    existing_id = _seed_deck()
    app.state.db.execute(
        "INSERT INTO deck_lines (deck_id, arena_id, card_name, quantity, section)"
        " VALUES (?, ?, ?, ?, ?)",
        [existing_id, None, "Existing Card", 4, "mainboard"],
    )
    app.state.db.commit()

    response = _save(client, deck_id=str(existing_id))

    assert response.status_code == 303
    assert response.headers["location"] == "/decks"
    persisted = {
        row["card_name"]: row["quantity"]
        for row in app.state.db.execute(
            "SELECT dl.card_name, dl.quantity FROM decks d"
            " JOIN deck_lines dl ON dl.deck_id = d.id"
            " WHERE d.name = ? AND d.id != ?",
            ["Existing Deck", existing_id],
        ).fetchall()
    }
    assert persisted == {"Existing Card": 4}, (
        "the save must persist the stored deck's own lines, not the in-memory variant: "
        f"{persisted}"
    )
    assert _deck_count() == 2, "the save must write exactly one deck row"


def test_save_under_forty_is_refused_without_writing(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3300)
    _stub_suggest(monkeypatch, [_forty_variant()])
    _build_session(client)
    _move(client, "Savannah Lions", "to-side")

    response = _save(client, variant="v0")

    assert response.status_code == 400, "a 39-card deck must be refused, not silently saved"
    assert _deck_count() == 0
    detail = response.json().get("detail", "")
    assert "at least 40" in detail, f"the refusal must name the 40-card floor: {detail!r}"


def test_save_over_forty_is_accepted(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3400)
    _stub_suggest(monkeypatch, [_forty_variant()])
    _build_session(client)
    _lands(client, action="delta", color="W", by="1")

    response = _save(client, variant="v0")

    assert response.status_code == 303, "a 41-card deck clears the minimum and must save"
    assert response.headers["location"] == "/decks?saved=1"
    assert _deck_count() == 1
    deck_id, _ = _only_deck_id()
    lines = _mainboard(deck_id)
    assert sum(row["quantity"] for row in lines.values()) == 41
    assert lines["Plains"]["quantity"] == 16


def test_view_and_suggest_render_the_record_row_with_analysis_stamp(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3500)
    _stub_suggest(monkeypatch, [_forty_variant(record=None)])
    monkeypatch.setattr(
        deck_builder_adapter, "calculate_holistic_score", lambda *a, **k: (62.5, "")
    )
    monkeypatch.setattr(deck_builder_adapter, "estimate_record", lambda *a, **k: "3-4")
    monkeypatch.setattr(deck_builder_adapter, "simulate_deck", lambda *a, **k: {"cast_t2": 0.857})

    suggest_panel = _build_session(client)

    assert ANALYSIS_ROW.search(suggest_panel), suggest_panel[:4000]
    assert ANALYSIS_ROW.search(_view(client, tab="stats"))


def test_no_record_row_without_the_engine(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3600)
    _stub_suggest(monkeypatch, [_forty_variant(record=None)])
    monkeypatch.setattr(deck_builder_adapter, "calculate_holistic_score", None)
    monkeypatch.setattr(deck_builder_adapter, "estimate_record", None)
    monkeypatch.setattr(deck_builder_adapter, "simulate_deck", None)

    suggest_panel = _build_session(client)

    assert "as of last analysis" not in suggest_panel
    assert 'class="deck-record"' not in suggest_panel
    assert not re.search(r"Est\s+\d+-\d+", suggest_panel), "never fabricate a record"

    view_panel = _view(client, tab="stats")
    assert "as of last analysis" not in view_panel
    assert 'class="deck-record"' not in view_panel
    assert not re.search(r"Est\s+\d+-\d+", view_panel)


def test_move_recomputes_the_score_from_the_engine(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3700)
    _stub_suggest(monkeypatch, [_forty_variant()])
    monkeypatch.setattr(deck_builder_adapter, "estimate_record", lambda *a, **k: "3-4")
    monkeypatch.setattr(deck_builder_adapter, "simulate_deck", None)
    current_score = {"value": 21.0}
    calls = []

    def fake_score(*args, **kwargs):
        calls.append(current_score["value"])
        return current_score["value"], ""

    monkeypatch.setattr(deck_builder_adapter, "calculate_holistic_score", fake_score)

    before = _build_session(client)
    calls_before_move = len(calls)
    assert not re.search(r"Score\s+84(?:\.0+)?\b", before)

    current_score["value"] = 84.0
    after = _move(client, "Savannah Lions", "to-side")

    assert len(calls) > calls_before_move, "an edit must re-run calculate_holistic_score"
    assert re.search(r"Score\s+84(?:\.0+)?\b", after), after[:4000]


def test_simulation_is_cached_on_suggest_and_view_only(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3800)
    _stub_suggest(monkeypatch, [_forty_variant()])
    monkeypatch.setattr(
        deck_builder_adapter, "calculate_holistic_score", lambda *a, **k: (55.0, "")
    )
    monkeypatch.setattr(deck_builder_adapter, "estimate_record", lambda *a, **k: "3-4")
    sim_calls = []

    def fake_simulate(deck, *args, **kwargs):
        sim_calls.append(deck)
        return {
            "cast_t2": 0.857,
            "cast_t3": 0.0,
            "cast_t4": 0.0,
            "curve_out": 0.0,
            "mulligans": 0.0,
            "screw_t3": 0.0,
            "color_screw_t3": 0.0,
            "flood_t5": 0.0,
        }

    monkeypatch.setattr(deck_builder_adapter, "simulate_deck", fake_simulate)

    _build_session(client)
    session = app.state.deck_builder
    assert sim_calls, "/suggest must run the simulation tier once"
    assert session.variants["v0"].full_stats is not None

    session.variants["v0"].full_stats = None
    sim_calls.clear()
    _view(client)
    assert sim_calls, "/view must populate the simulation cache"
    assert session.variants["v0"].full_stats is not None

    sim_calls.clear()
    _move(client, "Savannah Lions", "to-side")
    assert sim_calls == [], "/move must not run the Monte-Carlo simulation"
    assert session.variants["v0"].full_stats is not None

    sim_calls.clear()
    _lands(client, action="delta", color="W", by="1")
    assert sim_calls == [], "/lands must not run the Monte-Carlo simulation"
    assert session.variants["v0"].full_stats is not None


def test_record_row_survives_forty_one_and_hides_below_forty(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3900)
    _stub_suggest(monkeypatch, [_forty_variant(record=None)])
    monkeypatch.setattr(
        deck_builder_adapter, "calculate_holistic_score", lambda *a, **k: (62.5, "")
    )
    monkeypatch.setattr(deck_builder_adapter, "estimate_record", lambda *a, **k: "3-4")
    monkeypatch.setattr(deck_builder_adapter, "simulate_deck", lambda *a, **k: {"cast_t2": 0.857})
    _build_session(client)

    under_panel = _move(client, "Savannah Lions", "to-side")
    assert not ANALYSIS_ROW.search(under_panel), under_panel[:4000]
    assert 'class="deck-record"' not in under_panel, "a 39-card deck has no record to show"

    _move(client, "Savannah Lions", "to-main")
    over_panel = _lands(client, action="delta", color="W", by="1")

    assert re.search(r"deck-size-badge[^>]*>\s*41\s*/\s*40", over_panel), over_panel[:4000]
    assert ANALYSIS_ROW.search(over_panel), "a 41-card deck is a legal deck and keeps its record"
    assert 'class="deck-record"' in over_panel


def test_save_persists_three_copies_split_across_sections(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(3950)
    _stub_suggest(
        monkeypatch,
        [
            _variant(
                "Split Deck",
                [_card("Savannah Lions", count=1), _card("Elite Vanguard", count=39)],
                [_card("Savannah Lions", count=2)],
            )
        ],
    )
    _build_session(client)

    response = _save(client, variant="v0")

    assert response.status_code == 303
    deck_id, _is_saved = _only_deck_id()
    assert _mainboard(deck_id)["Savannah Lions"]["quantity"] == 1
    assert _section(deck_id, "sideboard")["Savannah Lions"]["quantity"] == 2
