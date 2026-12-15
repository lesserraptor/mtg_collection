"""taken_pool sync contract: picks-only, idempotent, aggregated, and reset.

Driven through the production sync_taken_pool / _process_line path with a real
temp SQLite DB. No mocks.
"""

import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pytest

from draft import log_scanner
from draft.log_scanner import _process_line, sync_taken_pool
from draft.state import DraftState
from db.schema import create_schema, open_db

DRAFT_START_LINE = (
    "[UnityCrossThreadLogger]==> Event_Join "
    + json.dumps(
        {
            "request": json.dumps(
                {"Payload": json.dumps({"EventName": "Draft_FRA_20261128"})}
            )
        }
    )
)


class _AppState:
    def __init__(self, db, db_path, advisor_mode="simple"):
        self.db = db
        self.db_path = db_path
        self.draft_advisor_mode = advisor_mode
        self.draft_set_override = None
        self.draft_format_override = None


class _App:
    def __init__(self, state):
        self.state = state


@pytest.fixture(autouse=True)
def _reset_advisor_globals():
    log_scanner._advisor_cache = None
    log_scanner._advisor_adapter = None
    log_scanner._advisor_key = None
    yield
    log_scanner._advisor_cache = None
    log_scanner._advisor_adapter = None
    log_scanner._advisor_key = None


@pytest.fixture
def temp_app():
    tmp_dir = Path(tempfile.mkdtemp(dir="/tmp/opencode", prefix="taken_sync_"))
    db_path = tmp_dir / "test.db"
    conn = open_db(str(db_path))
    create_schema(conn)
    for cid, name in [(2001, "Picked A"), (2002, "Picked B")]:
        conn.execute(
            "INSERT INTO cards (arena_id, scryfall_id, name, type_line, rarity, set_code) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (cid, f"s{cid}", name, "Creature", "common", "FRA"),
        )
    conn.commit()
    state = _AppState(conn, str(db_path))
    app = _App(state)
    yield app, conn
    conn.close()


def _state():
    state = DraftState()
    state.set_code = "FRA"
    state.format = "PremierDraft"
    return state


def test_sync_records_only_new_picks(temp_app):
    # Arrange
    app, _ = temp_app
    state = _state()
    state.taken_cards = [2001]

    # Act
    sync_taken_pool(app, state)

    # Assert
    assert [c["arena_id"] for c in state.taken_pool] == [2001]
    assert state.picks_recorded == 1


def test_sync_is_idempotent(temp_app):
    # Arrange
    app, _ = temp_app
    state = _state()
    state.taken_cards = [2001]

    # Act
    sync_taken_pool(app, state)
    sync_taken_pool(app, state)

    # Assert
    assert len(state.taken_pool) == 1
    assert state.taken_pool[0]["count"] == 1


def test_sync_aggregates_duplicates_with_count(temp_app):
    # Arrange
    app, _ = temp_app
    state = _state()
    state.taken_cards = [2001, 2001, 2002]

    # Act
    sync_taken_pool(app, state)

    # Assert
    by_id = {c["arena_id"]: c for c in state.taken_pool}
    assert len(state.taken_pool) == 2
    assert by_id[2001]["count"] == 2
    assert by_id[2002]["count"] == 1


def test_sync_only_appends_picks_after_previous_sync(temp_app):
    # Arrange
    app, _ = temp_app
    state = _state()
    state.taken_cards = [2001]
    sync_taken_pool(app, state)

    # Act
    state.taken_cards = [2001, 2002]
    sync_taken_pool(app, state)

    # Assert
    assert [c["arena_id"] for c in state.taken_pool] == [2001, 2002]
    assert state.picks_recorded == 2


def test_sync_skips_unknown_arena_id_but_advances_pointer(temp_app):
    # Arrange
    app, _ = temp_app
    state = _state()
    state.taken_cards = [9999]

    # Act
    sync_taken_pool(app, state)

    # Assert
    assert state.taken_pool == []
    assert state.picks_recorded == 1


def test_draft_started_resets_taken_pool_and_pointer(temp_app):
    # Arrange
    app, _ = temp_app
    state = _state()
    state.taken_cards = [2001, 2002]
    state.taken_pool = [{"arena_id": 2001, "count": 1}]
    state.picks_recorded = 1

    # Act
    changed = _process_line(DRAFT_START_LINE, state, app)

    # Assert
    assert changed is True
    assert state.phase.name == "DRAFT_STARTED"
    assert state.set_code == "FRA"
    assert state.taken_cards == []
    assert state.taken_pool == []
    assert state.picks_recorded == 0
