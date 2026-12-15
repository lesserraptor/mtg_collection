"""taken_pool contract: it holds ONLY realised picks, with no duplicates.

The old suite asserted that every card in the offered pack landed in
taken_pool. That was the bug: the advisor and the deck builder were told that
cards the user had merely been offered were already drafted. These tests pin the
corrected contract driven through compute_advisor_recs/sync_taken_pool.
"""

import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pytest

from draft import log_scanner
from draft.log_scanner import compute_advisor_recs
from draft.state import DraftState
from db.schema import create_schema, open_db


class _FakeAppState:
    def __init__(self, db, advisor_mode):
        self.db = db
        self.db_path = db.execute("PRAGMA database_list").fetchone()[2]
        self.draft_advisor_mode = advisor_mode
        self.draft_set_override = None
        self.draft_format_override = None


class _FakeApp:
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


def _make_app_with_cards(advisor_mode="simple"):
    tmp_dir = Path(tempfile.mkdtemp(dir="/tmp/opencode", prefix="takenpool_db_"))
    db_path = tmp_dir / "test.db"
    conn = open_db(str(db_path))
    create_schema(conn)
    for cid, name in [(1001, "Card A"), (1002, "Card B"), (1003, "Card C")]:
        conn.execute(
            "INSERT INTO cards (arena_id, scryfall_id, name, type_line, rarity, set_code) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (cid, f"s{cid}", name, "Creature", "common", "FRA"),
        )
    conn.commit()
    return _FakeApp(_FakeAppState(conn, advisor_mode)), conn


def _collect(app, state, pack, pick):
    return compute_advisor_recs(app, state, pack, pick, 1, "FRA", "PremierDraft")


def test_simple_mode_records_only_realised_picks():
    # Arrange
    app, conn = _make_app_with_cards("simple")
    try:
        state = DraftState()
        state.set_code = "FRA"
        state.format = "PremierDraft"
        state.pack_cards = [1001, 1002]
        state.taken_cards = [1001]

        # Act
        _collect(app, state, [1001, 1002], 1)

        # Assert
        assert [c["arena_id"] for c in state.taken_pool] == [1001]
        assert state.picks_recorded == 1
        assert state.taken_pool[0]["name"] == "Card A"
    finally:
        conn.close()


def test_mtg_draft_mode_records_only_realised_picks():
    # Arrange
    app, conn = _make_app_with_cards("mtg_draft")
    try:
        state = DraftState()
        state.set_code = "FRA"
        state.format = "PremierDraft"
        state.pack_cards = [1001, 1002]
        state.taken_cards = [1002]

        # Act
        _collect(app, state, [1001, 1002], 1)

        # Assert
        assert [c["arena_id"] for c in state.taken_pool] == [1002]
        assert log_scanner._advisor_adapter.taken[0]["arena_id"] == 1002
    finally:
        conn.close()


def test_pack_cards_never_enter_taken_pool():
    # Arrange
    app, conn = _make_app_with_cards("simple")
    try:
        state = DraftState()
        state.set_code = "FRA"
        state.format = "PremierDraft"
        state.pack_cards = [1001, 1002, 1003]
        state.taken_cards = []

        # Act
        _collect(app, state, [1001, 1002, 1003], 1)

        # Assert
        assert state.taken_pool == []
        assert state.picks_recorded == 0
    finally:
        conn.close()


def test_repeat_sync_is_idempotent():
    # Arrange
    app, conn = _make_app_with_cards("simple")
    try:
        state = DraftState()
        state.set_code = "FRA"
        state.format = "PremierDraft"
        state.taken_cards = [1001]

        # Act
        _collect(app, state, [1001], 1)
        _collect(app, state, [1002], 2)

        # Assert
        assert [c["arena_id"] for c in state.taken_pool] == [1001]
        assert state.taken_pool[0]["count"] == 1
    finally:
        conn.close()


def test_accumulates_across_distinct_picks():
    # Arrange
    app, conn = _make_app_with_cards("simple")
    try:
        state = DraftState()
        state.set_code = "FRA"
        state.format = "PremierDraft"

        # Act
        state.taken_cards = [1001]
        _collect(app, state, [1001], 1)
        state.taken_cards = [1001, 1002]
        _collect(app, state, [1002], 2)

        # Assert
        assert [c["arena_id"] for c in state.taken_pool] == [1001, 1002]
        assert state.picks_recorded == 2
    finally:
        conn.close()


def test_duplicate_picks_aggregate_into_one_entry():
    # Arrange
    app, conn = _make_app_with_cards("simple")
    try:
        state = DraftState()
        state.set_code = "FRA"
        state.format = "PremierDraft"
        state.taken_cards = [1001, 1001]

        # Act
        _collect(app, state, [1001], 1)

        # Assert
        assert len(state.taken_pool) == 1
        assert state.taken_pool[0]["arena_id"] == 1001
        assert state.taken_pool[0]["count"] == 2
    finally:
        conn.close()
