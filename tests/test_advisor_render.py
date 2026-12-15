"""Render the real draft pack template with real advisor recommendations.

Everything here goes through the production Jinja environment
(src.web.app.templates) and the production template; no renderer is stubbed.
The only controlled input is the advisor rec payload, which is exactly the
shape DraftAdvisorAdapter.evaluate_pack returns.
"""

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from draft.advisor_adapter import DraftAdvisorAdapter

from src.db.schema import DB_PATH, open_db
from src.draft.log_scanner import render_pack_html
from src.draft.seventeenlands_cache import SeventeenLandsCache, fetch_count
from src.draft.state import DraftPhase, DraftState
from src.web.app import templates

SET_CODE = "FRA"
FORMAT = "PremierDraft"
CSS_PATH = (
    Path(__file__).resolve().parents[1] / "src" / "web" / "static" / "app.css"
)


class _AppState:
    pass


class _App:
    def __init__(self, state):
        self.state = state


def _real_pack(size=10):
    conn = open_db(str(DB_PATH))
    try:
        rows = conn.execute(
            "SELECT arena_id, name, colors, type_line, mana_cost, cmc, "
            "oracle_text, set_code, rarity, image_uri_front "
            "FROM cards WHERE upper(set_code) = ?",
            (SET_CODE,),
        ).fetchall()
        cards = {row["arena_id"]: {k: row[k] for k in row.keys()} for row in rows}
    finally:
        conn.close()
    cache = SeventeenLandsCache(DB_PATH)
    rated = {
        card["arena_id"]
        for card in cache.fetch_set_ratings(SET_CODE, FORMAT, allow_fetch=False)
        if card.get("arena_id") is not None
    }
    pack = [arena_id for arena_id in cards if arena_id in rated][:size]
    adapter = DraftAdvisorAdapter(cache, SET_CODE, FORMAT, cards)
    return pack, adapter


def _render_app(pack_ids):
    conn = open_db(str(DB_PATH))
    state = _AppState()
    state.db = conn
    state.templates = templates
    state.draft_metric = "gihwr"
    state.draft_color_filter = set()
    state.draft_set_override = None
    state.draft_format_override = None
    state.pack_cards = list(pack_ids)
    return _App(state), conn


def _draft_state(pack_ids):
    state = DraftState()
    state.phase = DraftPhase.PACK_OFFERED
    state.set_code = SET_CODE
    state.format = FORMAT
    state.pack_cards = list(pack_ids)
    state.pick_num = 1
    state.pack_num = 1
    return state


def _css_rule(selector):
    css = CSS_PATH.read_text(encoding="utf-8")
    match = re.search(re.escape(selector) + r"\s*\{([^}]*)\}", css)
    assert match is not None, f"missing CSS rule for {selector}"
    return match.group(1)


def test_real_render_has_one_chip_per_card():
    # Arrange
    pack, adapter = _real_pack()
    recs = {r["arena_id"]: r for r in adapter.evaluate_pack(pack, 1, 1)}
    app, conn = _render_app(pack)
    before = fetch_count
    try:
        state = _draft_state(pack)

        # Act
        html = render_pack_html(
            app, state, advisor_recs=recs, advisor_mode=True
        )
    finally:
        conn.close()

    # Assert
    assert fetch_count == before
    assert recs, "need real recommendations to render"
    assert html.count('class="advisor-chip') == len(pack)


def test_advisor_mode_header_uses_advisor_score():
    # Arrange
    pack, adapter = _real_pack()
    recs = {r["arena_id"]: r for r in adapter.evaluate_pack(pack, 1, 1)}
    app, conn = _render_app(pack)
    try:
        state = _draft_state(pack)

        # Act
        html = render_pack_html(
            app, state, advisor_recs=recs, advisor_mode=True
        )
    finally:
        conn.close()

    # Assert
    assert "Advisor score" in html
    assert "GIHWR" not in html


def test_simple_mode_header_uses_17lands_metric():
    # Arrange
    pack, _ = _real_pack()
    app, conn = _render_app(pack)
    try:
        state = _draft_state(pack)

        # Act
        html = render_pack_html(app, state, advisor_recs=None, advisor_mode=False)
    finally:
        conn.close()

    # Assert
    assert "GIHWR" in html
    assert "Advisor score" not in html
    assert "advisor-chip" not in html


def test_reasons_are_joined_with_separator_not_python_repr():
    # Arrange
    pack, _ = _real_pack()
    card_id = pack[0]
    recs = {
        card_id: {
            "card_name": "Test Card",
            "score": 8.4,
            "z_score": 1.2,
            "wheel_chance": 0.0,
            "reasoning": ["Off-Color", "Premium removal"],
            "is_elite": False,
            "arena_id": card_id,
            "colors": ["W"],
            "cmc": 2,
            "type_line": "Creature",
        }
    }
    app, conn = _render_app(pack)
    try:
        state = _draft_state(pack)

        # Act
        html = render_pack_html(
            app, state, advisor_recs=recs, advisor_mode=True
        )
    finally:
        conn.close()

    # Assert
    assert "Off-Color · Premium removal" in html
    assert "['" not in html
    assert "']" not in html


def test_elite_rec_renders_elite_badge():
    # Arrange
    pack, _ = _real_pack()
    card_id = pack[0]
    recs = {
        card_id: {
            "card_name": "Bomb",
            "score": 9.1,
            "z_score": 3.0,
            "wheel_chance": 0.0,
            "reasoning": ["Premium removal"],
            "is_elite": True,
            "arena_id": card_id,
            "colors": ["W"],
            "cmc": 2,
            "type_line": "Creature",
        }
    }
    app, conn = _render_app(pack)
    try:
        state = _draft_state(pack)

        # Act
        html = render_pack_html(
            app, state, advisor_recs=recs, advisor_mode=True
        )
    finally:
        conn.close()

    # Assert
    assert 'class="advisor-badge">ELITE' in html
    assert "advisor-chip elite" in html


def test_chip_is_absolutely_positioned_inside_card_wrapper():
    # Assert
    chip_rule = _css_rule(".advisor-chip")
    wrap_rule = _css_rule(".card-img-wrap")
    assert "position: absolute" in chip_rule
    assert "position: relative" in wrap_rule
