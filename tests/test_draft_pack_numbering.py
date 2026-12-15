"""Lock the pack/pick numbering contract end to end.

Real log lines go through the production `_process_line`; real `DraftState`
values go through the production Jinja environment and `render_pack_html`.
Nothing here stubs the parser or the renderer.

Contract:
  * `Draft.Notify` `SelfPack`/`SelfPick` are 1-based on the wire and are stored
    zero-based (minus one, floored at zero).
  * `CardsInPack` Shape A `PackNumber`/`PickNumber` are already zero-based and
    must not be normalized twice.
  * The template renders stored values plus one.
  * `compute_advisor_recs` hands the engine 1-based values back.
"""

import html as html_lib
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from src.db.schema import DB_PATH, open_db
from src.draft import log_scanner
from src.draft.log_scanner import (
    PACK_NOTIFY_PREFIX,
    compute_advisor_recs,
    render_pack_html,
)
from src.draft.state import DraftPhase, DraftState
from src.web.app import templates


class _AppState:
    pass


class _App:
    def __init__(self, state):
        self.state = state


def _render_app(db):
    app_state = _AppState()
    app_state.db = db
    app_state.templates = templates
    app_state.draft_metric = "gihwr"
    app_state.draft_color_filter = set()
    app_state.draft_set_override = None
    app_state.draft_format_override = None
    return _App(app_state)


def _draft_state(pack_num=0, pick_num=0, pack_cards=None):
    state = DraftState()
    state.phase = DraftPhase.PACK_OFFERED
    state.set_code = "FRA"
    state.format = "PremierDraft"
    state.pack_num = pack_num
    state.pick_num = pick_num
    state.pack_cards = list(pack_cards or [])
    return state


def _notify_line(**payload):
    return PACK_NOTIFY_PREFIX + json.dumps(payload)


def _render_labels(state):
    conn = open_db(str(DB_PATH))
    try:
        output = render_pack_html(_render_app(conn), state)
    finally:
        conn.close()
    return html_lib.unescape(output)


def test_draft_notify_first_pick_parses_zero_based():
    state = _draft_state()

    log_scanner._process_line(
        _notify_line(draftId="1", SelfPack=1, SelfPick=1, PackCards="1,2,3"),
        state,
    )

    assert (state.pack_num, state.pick_num) == (0, 0)


def test_draft_notify_late_pick_parses_zero_based():
    state = _draft_state()

    log_scanner._process_line(
        _notify_line(draftId="1", SelfPack=3, SelfPick=14, PackCards="1,2,3"),
        state,
    )

    assert (state.pack_num, state.pick_num) == (2, 13)


def test_draft_notify_missing_position_keys_preserves_previous_values():
    state = _draft_state(pack_num=1, pick_num=5)

    log_scanner._process_line(
        _notify_line(draftId="1", PackCards="7,8"),
        state,
    )

    assert (state.pack_num, state.pick_num) == (1, 5)


@pytest.mark.parametrize(
    ("pack_num", "pick_num", "expected_label"),
    [
        (0, 0, "Pack 1 \u00b7 Pick 1"),
        (1, 0, "Pack 2 \u00b7 Pick 1"),
        (2, 13, "Pack 3 \u00b7 Pick 14"),
    ],
)
def test_render_pack_html_adds_one_to_stored_values(pack_num, pick_num, expected_label):
    rendered = _render_labels(_draft_state(pack_num=pack_num, pick_num=pick_num))

    assert expected_label in rendered


def test_shape_a_zero_based_positions_are_not_double_normalized():
    state = _draft_state()
    line = json.dumps(
        {"PackNumber": 0, "PickNumber": 0, "CardsInPack": [1, 2, 3]}
    )

    log_scanner._process_line(line, state)

    assert (state.pack_num, state.pick_num) == (0, 0)
    rendered = _render_labels(state)
    assert "Pack 1 \u00b7 Pick 1" in rendered


def test_render_matches_the_one_based_log_round_trip():
    state = _draft_state()

    log_scanner._process_line(
        _notify_line(draftId="1", SelfPack=3, SelfPick=14, PackCards="1,2,3"),
        state,
    )
    rendered = _render_labels(state)

    assert "Pack 3 \u00b7 Pick 14" in rendered
    assert "Pack 4" not in rendered


class _NoRowsCursor:
    def fetchone(self):
        return None


class _NoRowsDb:
    def execute(self, sql, params=()):
        return _NoRowsCursor()


class _CapturingAdapter:
    def __init__(self):
        self.arena_id_to_card = {}
        self.taken = None
        self.calls = []

    def set_taken(self, taken):
        self.taken = taken

    def evaluate_pack(self, arena_ids, pick, pack):
        self.calls.append((list(arena_ids), pick, pack))
        return []


def test_advisor_receives_one_based_pack_and_pick(monkeypatch):
    adapter = _CapturingAdapter()
    monkeypatch.setattr(log_scanner, "_get_advisor", lambda app, s, f: adapter)

    app_state = _AppState()
    app_state.db = _NoRowsDb()
    app_state.draft_advisor_mode = "mtg_draft"
    app = _App(app_state)
    state = _draft_state(pack_num=1, pick_num=0, pack_cards=[100, 101])

    compute_advisor_recs(
        app,
        state,
        list(state.pack_cards),
        state.pick_num,
        state.pack_num,
        state.set_code,
        state.format,
    )

    assert len(adapter.calls) == 1
    _, engine_pick, engine_pack = adapter.calls[0]
    assert engine_pack == 2
    assert engine_pick == 1
