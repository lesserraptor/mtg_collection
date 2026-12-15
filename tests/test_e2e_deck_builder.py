"""E2E deck builder tests against the real FastAPI app (TestClient).

Uses a temp SQLite DB under /tmp/opencode, never data/. No live API calls
(mtg_draft advisor not installed -> graceful fallback path).
"""

import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest
from fastapi.testclient import TestClient

from src.web.app import app
from src.draft.state import DraftState
from db.schema import open_db, create_schema


class _DbWrapper:
    """Wrap a sqlite3.Connection exposing .db (path) plus .execute/.commit.

    sqlite3.Connection itself lacks a .db attribute, which SeventeenLandsCache
    reads via getattr(db, "db", None).
    """

    def __init__(self, conn, db_path):
        self.conn = conn
        self.db = str(db_path)

    def execute(self, *a, **k):
        return self.conn.execute(*a, **k)

    def commit(self):
        return self.conn.commit()


# ---------------------------------------------------------------------------
# Seed data
# ---------------------------------------------------------------------------

# (arena_id, scryfall_id, name, type_line, rarity, set_code, collector_number,
#  mana_cost, cmc, oracle_text, colors)
CARDS_SEED = [
    (1, "s1", "Plains", "Basic Land — Plains", "common", "FRA", "101", "", 0, "", ["W"]),
    (2, "s2", "Island", "Basic Land — Island", "common", "FRA", "102", "", 0, "", ["U"]),
    (3, "s3", "Swamp", "Basic Land — Swamp", "common", "FRA", "103", "", 0, "", ["B"]),
    (4, "s4", "Mountain", "Basic Land — Mountain", "common", "FRA", "104", "", 0, "", ["R"]),
    (5, "s5", "Forest", "Basic Land — Forest", "common", "FRA", "105", "", 0, "", ["G"]),
    (6, "s6", "Serra Angel", "Creature — Angel", "rare", "FRA", "106", "{3}{W}{W}", 5, "Flying, vigilance", ["W"]),
    (7, "s7", "Suntail Hawk", "Creature — Bird", "common", "FRA", "107", "{1}{W}", 2, "Flying", ["W"]),
    (8, "s8", "Divine Strike", "Sorcery", "uncommon", "FRA", "108", "{2}{W}", 3, "Destroy target tapped creature", ["W"]),
    (9, "s9", "Jace, the Mind Sculptor", "Planeswalker — Jace", "mythic", "FRA", "109", "{1}{U}{U}", 4, "Loyalty abilities", ["U"]),
    (10, "s10", "Counterspell", "Instant", "uncommon", "FRA", "110", "{U}{U}", 2, "Counter target spell", ["U"]),
    (11, "s11", "Sea Drake", "Creature — Drake", "common", "FRA", "111", "{4}{U}", 5, "Flying", ["U"]),
    (12, "s12", "Liliana of the Veil", "Planeswalker — Liliana", "mythic", "FRA", "112", "{1}{B}{B}", 3, "Loyalty abilities", ["B"]),
    (13, "s13", "Desecration Demon", "Creature — Demon", "rare", "FRA", "113", "{2}{B}{B}", 4, "Flying", ["B"]),
    (14, "s14", "Dark Ritual", "Instant", "common", "FRA", "114", "{B}", 1, "Add {B}{B}{B}", ["B"]),
    (15, "s15", "Chandra, Torch of Defiance", "Planeswalker — Chandra", "mythic", "FRA", "115", "{2}{R}{R}", 4, "Loyalty abilities", ["R"]),
    (16, "s16", "Lightning Bolt", "Instant", "common", "FRA", "116", "{R}", 1, "Lightning Bolt deals 3 damage", ["R"]),
    (17, "s17", "Goblin Guide", "Creature — Goblin", "rare", "FRA", "117", "{R}", 1, "Haste", ["R"]),
    (18, "s18", "Nissa, Worldwaker", "Planeswalker — Nissa", "mythic", "FRA", "118", "{2}{G}{G}", 4, "Loyalty abilities", ["G"]),
    (19, "s19", "Grizzly Bears", "Creature — Bear", "common", "FRA", "119", "{1}{G}", 2, "", ["G"]),
    (20, "s20", "Giant Growth", "Instant", "common", "FRA", "120", "{G}", 1, "Target creature gets +3/+3", ["G"]),
    (21, "s21", "Karn Liberated", "Planeswalker — Karn", "mythic", "FRA", "121", "{7}", 7, "Loyalty abilities", []),
    (22, "s22", "Sol Ring", "Artifact", "uncommon", "FRA", "122", "{1}", 1, "{T}: Add {C}{C}", []),
    (23, "s23", "Teferi, Hero of Dominaria", "Planeswalker — Teferi", "mythic", "FRA", "123", "{2}{U}{W}", 4, "Loyalty abilities", ["U", "W"]),
    (24, "s24", "Abzan Charm", "Instant", "uncommon", "FRA", "124", "{W}{B}{G}", 3, "Choose one", ["W", "B", "G"]),
]


def _insert_cards(conn):
    conn.executemany(
        "INSERT OR REPLACE INTO cards "
        "(arena_id, scryfall_id, name, type_line, rarity, set_code, collector_number, "
        "mana_cost, cmc, oracle_text, colors, color_identity, booster, is_active) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 1)",
        [
            (
                c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7], c[8], c[9],
                "".join(c[10]), "".join(c[10]),
            )
            for c in CARDS_SEED
        ],
    )
    conn.commit()


def _pool_card_dict(card):
    """Build a taken_pool dict mirroring draft state card dicts."""
    return {
        "arena_id": card[0],
        "name": card[2],
        "colors": list(card[10]),
        "type_line": card[3],
        "mana_cost": card[7],
        "cmc": card[8],
        "oracle_text": card[9],
        "deck_colors": {},
        "tags": [],
        "count": 1,
    }


# ---------------------------------------------------------------------------
# App factory
# ---------------------------------------------------------------------------

def _make_app(tmp_path, taken_pool, deck_id):
    """Wire app.state with a temp DB, draft state, and a seeded deck."""
    db_path = tmp_path / "test.db"
    conn = open_db(str(db_path))
    create_schema(conn)
    _insert_cards(conn)

    # Seed one deck with deck_lines for export/save tests.
    conn.execute(
        "INSERT INTO decks (name, format, imported_at, source, is_potential, is_saved) "
        "VALUES (?, ?, ?, ?, 0, 0)",
        ("E2E Test Deck", "PremierDraft", "2024-01-01T00:00:00", "arena"),
    )
    conn.commit()
    # deck_id was passed in; ensure the inserted deck has that id by forcing it.
    conn.execute("UPDATE decks SET id=? WHERE name='E2E Test Deck'", [deck_id])
    conn.commit()
    for cid, name in [
        (1, "Plains"), (2, "Island"), (6, "Serra Angel"), (7, "Suntail Hawk"),
    ]:
        conn.execute(
            "INSERT INTO deck_lines (deck_id, arena_id, card_name, quantity, section) "
            "VALUES (?, ?, ?, ?, 'mainboard')",
            (deck_id, cid, name, 1),
        )
    conn.commit()

    app.state.db = _DbWrapper(conn, db_path)
    app.state.templates = None  # set per-test to real Jinja2Templates when rendering
    app.state.draft_state = DraftState()
    app.state.draft_state.taken_pool = taken_pool
    app.state.draft_scanning = False
    app.state.draft_advisor_mode = "simple"

    return conn


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

class TestDeckBuilderPage:
    def test_deck_builder_page_renders_the_panel_shell(self, monkeypatch, tmp_path):
        """GET /deck-builder -> 200, panel shell renders; the drafted pool is gone."""
        taken_pool = [_pool_card_dict(c) for c in CARDS_SEED[:6]]
        conn = _make_app(tmp_path, taken_pool, deck_id=100)

        from fastapi.templating import Jinja2Templates
        app.state.templates = Jinja2Templates(directory="src/web/templates")

        client = TestClient(app)
        response = client.get("/deck-builder")
        assert response.status_code == 200
        html = response.text
        assert 'id="deck-panel"' in html
        assert 'hx-trigger="load"' in html
        assert "Drafted Pool" not in html

        conn.close()


class TestSuggestDecks:
    def test_suggest_decks_returns_variants(self, monkeypatch, tmp_path):
        """POST /deck-builder/suggest -> 200, variants with required keys, deck_cards <= 40."""
        taken_pool = [_pool_card_dict(c) for c in CARDS_SEED]
        _make_app(tmp_path, taken_pool, deck_id=100)

        client = TestClient(app)
        response = client.post(
            "/deck-builder/suggest",
            json={"event_type": "PremierDraft"},
        )
        assert response.status_code == 200
        body = response.json()
        assert "variants" in body
        variants = body["variants"]
        assert isinstance(variants, list)
        assert len(variants) >= 1

        required = {"label", "deck_cards", "sideboard_cards", "rating", "record", "colors"}
        for variant in variants:
            assert required.issubset(variant.keys()), variant.keys()
            assert isinstance(variant["deck_cards"], list)
            assert isinstance(variant["sideboard_cards"], list)
            assert isinstance(variant["label"], str)
            assert len(variant["deck_cards"]) <= 40, variant["label"]

    def test_taken_pool_used_for_suggest(self, monkeypatch, tmp_path):
        """Suggest uses app.state.draft_state.taken_pool (seeded pool drives variants)."""
        taken_pool = [_pool_card_dict(c) for c in CARDS_SEED[:8]]
        _make_app(tmp_path, taken_pool, deck_id=100)

        client = TestClient(app)
        response = client.post(
            "/deck-builder/suggest",
            json={"event_type": "PremierDraft"},
        )
        assert response.status_code == 200
        variants = response.json()["variants"]
        # Every variant's cards must come from the seeded taken_pool.
        pool_names = {c["name"] for c in taken_pool}
        for variant in variants:
            for c in variant["deck_cards"] + variant["sideboard_cards"]:
                assert c["name"] in pool_names, (c["name"], pool_names)


class TestExportDeck:
    def test_export_deck_to_arena(self, monkeypatch, tmp_path):
        """GET /deck-builder/export/{deck_id} -> 200, text/plain, contains About/Name/Deck."""
        taken_pool = []
        conn = _make_app(tmp_path, taken_pool, deck_id=100)

        client = TestClient(app)
        response = client.get("/deck-builder/export/100")
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/plain")
        body = response.text
        assert "About" in body
        assert "Name E2E Test Deck" in body
        assert "Deck" in body

        conn.close()

    def test_export_deck_not_found(self, monkeypatch, tmp_path):
        """GET /deck-builder/export/99999 -> 404."""
        taken_pool = []
        _make_app(tmp_path, taken_pool, deck_id=100)

        client = TestClient(app)
        response = client.get("/deck-builder/export/99999")
        assert response.status_code == 404


class TestSaveDeck:
    def test_save_deck(self, monkeypatch, tmp_path):
        """POST /deck-builder/save with existing deck_id -> 303 redirect to /decks."""
        taken_pool = []
        conn = _make_app(tmp_path, taken_pool, deck_id=100)

        client = TestClient(app)
        response = client.post(
            "/deck-builder/save",
            data={"deck_id": "100"},
            follow_redirects=False,
        )
        assert response.status_code == 303
        assert response.headers["location"] == "/decks"

        conn.close()

    def test_save_deck_not_found(self, monkeypatch, tmp_path):
        """POST /deck-builder/save with deck_id=99999 -> 404."""
        taken_pool = []
        _make_app(tmp_path, taken_pool, deck_id=100)

        client = TestClient(app)
        response = client.post(
            "/deck-builder/save",
            data={"deck_id": "99999"},
            follow_redirects=False,
        )
        assert response.status_code == 404
