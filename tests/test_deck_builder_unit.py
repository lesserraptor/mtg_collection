"""Unit tests for the deck builder's page context, adapter fallback and deck export.

DB tests use temp DBs under ``/tmp/opencode``, never the project data/ directory.
"""

import asyncio
import sys
import tempfile
from pathlib import Path

# conftest adds mtg/src (for `draft.*` / `web.*` imports). The route modules
# themselves use `src.*` package imports, so mtg/ (parent of src) must also be
# on sys.path for those to resolve under pytest.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest

# db.schema does `from src.config import DATA_DIR`, so import db modules while
# sys.modules["src"] is still the real mtg/src package. Importing
# web.routes.deck_builder next is fine: it internally binds mtg_draft's src
# (clobbering sys.modules["src"]) only after its own src.db.decks import, and
# draft.* modules resolve via the top-level `draft` package on sys.path.
from db.schema import create_schema, open_db
from db.decks import export_deck_to_arena, get_deck
from web.routes.deck_builder import deck_builder_page
from draft.deck_builder_adapter import suggest_decks
from draft.state import DraftState

REQUIRED_VARIANT_KEYS = {"label", "deck_cards", "sideboard_cards", "rating", "record", "colors"}


# ---------------------------------------------------------------------------
# Fake request / app for calling deck_builder_page without rendering templates
# ---------------------------------------------------------------------------


class _FakeTemplates:
    """Records the context passed to TemplateResponse instead of rendering."""

    def __init__(self):
        self.last_context = None

    def TemplateResponse(self, request, name, context):
        self.last_context = dict(context)
        return object()


class _FakeAppState:
    def __init__(self, templates, draft_state, db):
        self.templates = templates
        self.draft_state = draft_state
        self.db = db


class _FakeApp:
    def __init__(self, state):
        self.state = state


class _FakeRequest:
    def __init__(self, app):
        self.app = app


# ---------------------------------------------------------------------------
# deck_builder_page
# ---------------------------------------------------------------------------


def test_deck_builder_page_context_marks_the_mode():
    """GET /deck-builder exposes the shell context the one static page consumes."""
    state = DraftState()
    state.taken_pool = [
        {"arena_id": 1000, "name": "Card 0", "colors": ["W"], "types": ["Creature"]},
        {"arena_id": 1001, "name": "Card 1", "colors": ["U"], "types": ["Land"]},
    ]

    templates = _FakeTemplates()
    app = _FakeApp(_FakeAppState(templates, state, None))
    req = _FakeRequest(app)

    asyncio.run(deck_builder_page(req))

    ctx = templates.last_context
    assert ctx is not None
    assert ctx["mode"] == "deck_builder"
    assert ctx["event_type"], "the page shell still needs the active event type"


# ---------------------------------------------------------------------------
# suggest_decks
# ---------------------------------------------------------------------------


def test_suggest_decks_returns_variants_with_required_keys(mock_pool, seventeen_lands_cache):
    """suggest_decks returns >=1 variant, each carrying the required keys."""
    variants = suggest_decks(mock_pool, seventeen_lands_cache, event_type="PremierDraft")

    assert isinstance(variants, list)
    assert len(variants) >= 1, "expected at least one deck variant"

    for variant in variants:
        assert REQUIRED_VARIANT_KEYS.issubset(variant.keys()), variant.keys()
        assert isinstance(variant["deck_cards"], list)
        assert isinstance(variant["sideboard_cards"], list)
        assert isinstance(variant["label"], str)


def test_suggest_decks_falls_back_when_the_pool_is_below_the_engine_threshold(
    mock_pool, seventeen_lands_cache
):
    """The engine declines a seven-card pool, so the fallback deck is returned."""
    variants = suggest_decks(mock_pool, seventeen_lands_cache)

    assert isinstance(variants, list)
    assert len(variants) >= 1, "fallback deck must still be produced"
    assert any(
        v["label"] == "Fallback Deck" or "Pool too small" in v["label"]
        for v in variants
    )
    assert all(len(v["deck_cards"]) > 0 for v in variants)


# ---------------------------------------------------------------------------
# get_deck / export_deck_to_arena (temp DB under /tmp/opencode)
# ---------------------------------------------------------------------------


def _make_temp_db():
    """Create a fresh schema'd SQLite DB under /tmp/opencode (never data/)."""
    tmp_dir = Path(tempfile.mkdtemp(dir="/tmp/opencode", prefix="deckbuilder_db_"))
    db_path = tmp_dir / "test.db"
    conn = open_db(str(db_path))
    create_schema(conn)
    return conn


def test_get_deck_and_export_deck_to_arena():
    """get_deck returns the stored deck; export_deck_to_arena renders Arena text."""
    conn = _make_temp_db()
    try:
        conn.execute(
            "INSERT INTO cards (arena_id, scryfall_id, name, type_line, rarity, set_code, collector_number) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (1, "s1", "Test Card", "Creature", "common", "FRA", "100"),
        )
        conn.execute(
            "INSERT INTO decks (name, format, imported_at, source) VALUES (?, ?, ?, ?)",
            ("Test Deck", "PremierDraft", "2024-01-01T00:00:00", "arena"),
        )
        conn.commit()
        deck_row = conn.execute("SELECT id FROM decks WHERE name='Test Deck'").fetchone()
        deck_id = deck_row["id"]

        conn.execute(
            "INSERT INTO deck_lines (deck_id, arena_id, card_name, quantity, section) "
            "VALUES (?, ?, ?, ?, ?)",
            (deck_id, 1, "Test Card", 2, "mainboard"),
        )
        conn.commit()

        # get_deck returns the stored deck row
        deck = get_deck(conn, deck_id)
        assert deck is not None
        assert deck["id"] == deck_id
        assert deck["name"] == "Test Deck"

        # get_deck returns None for a missing id
        assert get_deck(conn, 99999) is None

        # export_deck_to_arena renders well-formed Arena text
        arena_text = export_deck_to_arena(conn, deck_id)
        assert "About" in arena_text
        assert "Name Test Deck" in arena_text
        assert "Deck" in arena_text
        assert "2 Test Card (FRA) 100" in arena_text
    finally:
        conn.close()


def test_export_deck_to_arena_empty_deck():
    """export_deck_to_arena on a deck with no lines still returns the About header."""
    conn = _make_temp_db()
    try:
        conn.execute(
            "INSERT INTO decks (name, format, imported_at, source) VALUES (?, ?, ?, ?)",
            ("Empty Deck", "PremierDraft", "2024-01-01T00:00:00", "arena"),
        )
        conn.commit()
        deck_row = conn.execute("SELECT id FROM decks WHERE name='Empty Deck'").fetchone()
        deck_id = deck_row["id"]

        arena_text = export_deck_to_arena(conn, deck_id)
        assert "About" in arena_text
        assert "Name Empty Deck" in arena_text
    finally:
        conn.close()
