"""The deck-builder deck survives "Stop Listening", and can be cleared on demand.

``POST /draft/scan/stop`` resets the draft state but deliberately keeps the
deck-builder session (in memory and in ``meta``). The ``/deck-builder`` page
must still render the panel after a stop and after a restart, and a dedicated
``POST /deck-builder/clear`` drops only the session while the drafted pool
stays. The suggester is replaced by a two-variant factory so the suite never
runs the simulator.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest
from fastapi.templating import Jinja2Templates
from fastapi.testclient import TestClient

import src.draft.deck_builder_adapter as deck_builder_adapter
from db.schema import create_schema, open_db
from src.draft.state import DraftState
from src.web.app import app
from tests.test_deck_builder_cold_session import (
    HX_HEADERS,
    _DbWrapper,
    _assert_panel,
    _pool,
    _rows_by_name,
    _side_rows_by_name,
)
from tests.test_deck_builder_persistence import (
    WIPE_NOTICE,
    _install_suggest,
    _meta_row,
    _move,
    _panel_label,
    _suggest,
)

TEMPLATES_DIR = Path(__file__).resolve().parents[1] / "src" / "web" / "templates"
NO_POOL_MESSAGE = "No drafted pool yet"
CLEARED_MESSAGE = "Deck cleared."


@pytest.fixture
def app_client(tmp_path, monkeypatch):
    db_path = tmp_path / "stop_listening.db"
    conn = open_db(str(db_path))
    create_schema(conn)
    had_observer = hasattr(app.state, "draft_observer")
    previous_observer = getattr(app.state, "draft_observer", None)
    app.state.db = _DbWrapper(conn, db_path)
    app.state.templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
    app.state.draft_state = DraftState()
    app.state.draft_state.set_code = "MKM"
    app.state.draft_state.format = "PremierDraft"
    app.state.draft_state.taken_pool = []
    app.state.draft_scanning = True
    app.state.draft_observer = None
    app.state.deck_builder = None
    monkeypatch.setattr(
        deck_builder_adapter, "calculate_holistic_score", None, raising=False
    )
    monkeypatch.setattr(deck_builder_adapter, "estimate_record", None, raising=False)
    client = TestClient(app, raise_server_exceptions=False)
    yield client
    app.state.deck_builder = None
    if had_observer:
        app.state.draft_observer = previous_observer
    elif hasattr(app.state, "draft_observer"):
        del app.state.draft_observer
    conn.close()


def _lands_set(client, count=9, color="W", variant="v0"):
    return client.post(
        "/deck-builder/lands",
        data={
            "variant": variant,
            "action": "set",
            "color": color,
            "count": str(count),
        },
        headers=HX_HEADERS,
    )


def _stop_listening(client):
    return client.post("/draft/scan/stop", follow_redirects=False)


def _clear(client):
    return client.post("/deck-builder/clear", headers=HX_HEADERS)


def _raw_meta():
    row = _meta_row()
    return row[0] if row is not None else None


def test_stop_listening_keeps_the_deck_on_the_page(app_client, monkeypatch):
    calls = _install_suggest(monkeypatch)
    app.state.draft_state.taken_pool = _pool(3100)

    _assert_panel(_suggest(app_client))
    _assert_panel(_move(app_client, "Pool Card 3100"))
    edited = _assert_panel(_lands_set(app_client, count=9))
    assert len(calls) == 1, (
        f"warm-up must build the deck exactly once; suggester calls: {len(calls)}"
    )

    rows_before = _rows_by_name(edited)
    side_before = _side_rows_by_name(edited)
    label_before = _panel_label(edited)
    payload_before = _raw_meta()
    assert rows_before.get("Plains") == 9, f"the Plains edit must land; rows: {rows_before}"
    assert side_before.get("Pool Card 3100") == 1, (
        f"the moved card must sit in the sideboard; side: {side_before}"
    )

    stop = _stop_listening(app_client)
    assert stop.status_code == 303, f"stop must redirect; body: {stop.text[:2000]}"
    assert stop.headers["location"] == "/draft"
    assert app.state.draft_state.taken_pool == [], (
        "stop must reset the drafted pool so the page has nothing to gate on"
    )
    assert app.state.deck_builder is not None, (
        "stop must not discard the in-memory deck-builder session"
    )

    page = app_client.get("/deck-builder")
    assert page.status_code == 200
    assert 'id="deck-panel"' in page.text, (
        "the page must still emit the deck panel after a stop; body: "
        f"{page.text[:2000]}"
    )
    assert NO_POOL_MESSAGE not in page.text, (
        "the page must not fall back to 'No drafted pool yet' while a deck session exists"
    )

    refreshed = _assert_panel(_suggest(app_client))
    assert _rows_by_name(refreshed) == rows_before, (
        "the deck must come back byte-for-byte after a stop; rows: "
        f"{_rows_by_name(refreshed)} vs {rows_before}"
    )
    assert _side_rows_by_name(refreshed) == side_before, (
        "the sideboard must survive the stop; side: "
        f"{_side_rows_by_name(refreshed)} vs {side_before}"
    )
    assert _rows_by_name(refreshed).get("Plains") == 9, (
        "the Plains edit must survive the stop"
    )
    assert _panel_label(refreshed) == label_before, (
        "the active variant label must survive the stop"
    )
    assert len(calls) == 1, (
        "reloading after a stop must not rebuild; "
        f"suggester calls: {len(calls)}"
    )
    assert _raw_meta() == payload_before, (
        "reloading after a stop must not rewrite the persisted session"
    )


def test_stop_listening_then_app_restart_keeps_the_deck(app_client, monkeypatch):
    calls = _install_suggest(monkeypatch)
    app.state.draft_state.taken_pool = _pool(3200)

    _assert_panel(_suggest(app_client))
    _assert_panel(_move(app_client, "Pool Card 3200"))
    edited = _assert_panel(_suggest(app_client))
    rows_before = _rows_by_name(edited)
    assert "Pool Card 3200" not in rows_before, (
        f"the move must remove the card from the deck; rows: {rows_before}"
    )
    assert len(calls) == 1

    _stop_listening(app_client)
    del app.state.deck_builder

    page = app_client.get("/deck-builder")
    assert page.status_code == 200
    assert 'id="deck-panel"' in page.text, (
        "a restart must re-render the panel from the persisted session; body: "
        f"{page.text[:2000]}"
    )
    assert NO_POOL_MESSAGE not in page.text, (
        "a restart must not fall back to 'No drafted pool yet'"
    )

    restored = _assert_panel(_suggest(app_client))
    assert _rows_by_name(restored) == rows_before, (
        "the persisted deck must survive a restart; rows: "
        f"{_rows_by_name(restored)} vs {rows_before}"
    )
    assert "Pool Card 3200" not in _rows_by_name(restored), (
        "the persisted /move edit must survive the restart"
    )
    assert len(calls) == 1, (
        "a restart must restore the persisted session, not re-run the suggester; "
        f"suggester calls: {len(calls)}"
    )


def test_clear_deck_deletes_the_session_and_shows_the_empty_panel(
    app_client, monkeypatch
):
    calls = _install_suggest(monkeypatch)
    app.state.draft_state.taken_pool = _pool(3300)

    _assert_panel(_suggest(app_client))
    assert len(calls) == 1
    assert _meta_row() is not None, "the session must be persisted before clearing"

    cleared = _clear(app_client)
    assert cleared.status_code == 200, f"clear must return the panel; body: {cleared.text[:2000]}"
    assert 'id="deck-panel"' in cleared.text, "clear must return the panel partial"
    assert "deck-panel-label" not in cleared.text, (
        "the cleared panel must not show an active deck label"
    )
    assert CLEARED_MESSAGE in cleared.text, (
        f"the cleared panel must explain the state; body: {cleared.text[:2000]}"
    )
    assert app.state.deck_builder is None, (
        "clear must drop the in-memory deck-builder session"
    )
    assert _meta_row() is None, (
        "clear must delete the persisted deck-builder session row"
    )
    assert len(app.state.draft_state.taken_pool) == 6, (
        "clear must not touch the drafted pool"
    )

    rebuilt = _assert_panel(_suggest(app_client))
    assert len(calls) == 2, (
        "a post-clear /suggest must rebuild once; "
        f"suggester calls: {len(calls)}"
    )
    assert len(_rows_by_name(rebuilt)) == 6, (
        "the rebuilt deck must cover the whole pool; rows: "
        f"{_rows_by_name(rebuilt)}"
    )
    assert WIPE_NOTICE not in rebuilt, (
        "a rebuild after an explicit clear must not warn about discarded edits"
    )

    again = _assert_panel(_suggest(app_client))
    assert len(calls) == 2, (
        "a second post-clear /suggest must reuse the session, not rebuild; "
        f"suggester calls: {len(calls)}"
    )
    assert len(_rows_by_name(again)) == 6


def test_clear_deck_with_empty_pool_leaves_the_page_in_the_empty_state(
    app_client, monkeypatch
):
    _install_suggest(monkeypatch)
    app.state.draft_state.taken_pool = _pool(3400)

    _assert_panel(_suggest(app_client))
    _stop_listening(app_client)
    assert app.state.draft_state.taken_pool == []

    cleared = _clear(app_client)
    assert cleared.status_code == 200

    page = app_client.get("/deck-builder")
    assert page.status_code == 200
    assert NO_POOL_MESSAGE in page.text, (
        "an empty pool with no session must show the empty state"
    )
    assert 'hx-post="/deck-builder/suggest"' not in page.text, (
        "an empty pool with no session must not emit the panel load trigger"
    )


def test_clear_deck_is_idempotent(app_client, monkeypatch):
    _install_suggest(monkeypatch)
    app.state.draft_state.taken_pool = _pool(3500)
    _assert_panel(_suggest(app_client))

    first = _clear(app_client)
    second = _clear(app_client)

    assert first.status_code == 200
    assert second.status_code == 200
    assert app.state.deck_builder is None
    assert _meta_row() is None
