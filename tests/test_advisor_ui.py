"""Lock the advisor UI surfaces of the draft pack partial.

Every render goes through the production Jinja environment and the production
`render_pack_html`; nothing is stubbed. Covered here and nowhere else:

  * the detected-lane label in the pack header
  * the wheel-chance chip inside an advisor chip
  * the hover override that expands a truncated advisor reason
  * the cards-taken pool panel, its duplicate counts and its win-rate column
"""

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from src.db.schema import DB_PATH, open_db
from src.draft.log_scanner import AdvisorRecommendations, render_pack_html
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


def _real_arena_ids(size):
    conn = open_db(str(DB_PATH))
    try:
        rows = conn.execute(
            "SELECT arena_id FROM cards WHERE upper(set_code) = ? "
            "ORDER BY arena_id LIMIT ?",
            (SET_CODE, size),
        ).fetchall()
    finally:
        conn.close()
    ids = [row["arena_id"] for row in rows]
    assert len(ids) == size, f"need {size} {SET_CODE} cards in the card DB"
    return ids


def _rec(card_id, score=6.5, wheel=0.0, reasoning=("Solid playable",), elite=False):
    return {
        "arena_id": card_id,
        "card_name": f"Card {card_id}",
        "score": score,
        "z_score": 0.0,
        "wheel_chance": wheel,
        "reasoning": list(reasoning),
        "is_elite": elite,
        "colors": ["W"],
        "cmc": 2,
        "type_line": "Creature",
    }


def _pool_card(arena_id, name, cmc=2, rarity="common", colors=("W",), count=1):
    return {
        "arena_id": arena_id,
        "name": name,
        "cmc": cmc,
        "rarity": rarity,
        "colors": list(colors),
        "count": count,
    }


def _app(conn):
    app_state = _AppState()
    app_state.db = conn
    app_state.templates = templates
    app_state.draft_metric = "gihwr"
    app_state.draft_color_filter = set()
    app_state.draft_set_override = None
    app_state.draft_format_override = None
    return _App(app_state)


def _state(pack, pool):
    state = DraftState()
    state.phase = DraftPhase.PACK_OFFERED
    state.set_code = SET_CODE
    state.format = FORMAT
    state.pack_num = 0
    state.pick_num = 0
    state.pack_cards = list(pack or [])
    state.taken_pool = list(pool or [])
    return state


def _render(pack=None, recs=None, advisor_mode=False, lane=None, ratings=None, pool=None):
    conn = open_db(str(DB_PATH))
    try:
        return render_pack_html(
            _app(conn),
            _state(pack, pool),
            active_ratings=ratings,
            advisor_recs=recs,
            advisor_mode=advisor_mode,
            advisor_lane=lane,
        )
    finally:
        conn.close()


def _css_rule(selector):
    css = CSS_PATH.read_text(encoding="utf-8")
    match = re.search(re.escape(selector) + r"\s*\{([^}]*)\}", css)
    assert match is not None, f"missing CSS rule for {selector}"
    return match.group(1)


def test_lane_span_renders_when_lane_present():
    # Arrange
    pack = _real_arena_ids(1)
    recs = AdvisorRecommendations({card_id: _rec(card_id) for card_id in pack}, lane="WU")

    # Act
    rendered = _render(pack=pack, recs=recs, advisor_mode=True)

    # Assert
    assert '<span class="draft-lane">Lane WU</span>' in rendered


def test_lane_span_absent_for_all_decks():
    # Arrange
    pack = _real_arena_ids(1)
    recs = AdvisorRecommendations(
        {card_id: _rec(card_id) for card_id in pack}, lane="All Decks"
    )

    # Act
    rendered = _render(pack=pack, recs=recs, advisor_mode=True)

    # Assert
    assert "draft-lane" not in rendered


def test_lane_span_absent_in_simple_mode():
    # Arrange
    pack = _real_arena_ids(1)

    # Act
    rendered = _render(pack=pack, recs=None, advisor_mode=False)

    # Assert
    assert "draft-lane" not in rendered


def test_wheel_chip_renders_when_positive():
    # Arrange
    pack = _real_arena_ids(1)
    recs = {pack[0]: _rec(pack[0], wheel=42.0)}

    # Act
    rendered = _render(pack=pack, recs=recs, advisor_mode=True)

    # Assert
    assert '<span class="advisor-wheel" title="Wheel chance: 42%' in rendered
    assert "&#x21BB; 42%" in rendered


def test_wheel_chip_absent_when_rounds_to_zero():
    # Arrange
    pack = _real_arena_ids(1)

    # Act
    rendered_zero = _render(
        pack=pack, recs={pack[0]: _rec(pack[0], wheel=0.0)}, advisor_mode=True
    )
    rendered_sub_half = _render(
        pack=pack, recs={pack[0]: _rec(pack[0], wheel=0.4)}, advisor_mode=True
    )

    # Assert
    assert "advisor-wheel" not in rendered_zero
    assert "advisor-wheel" not in rendered_sub_half


def test_wheel_chip_renders_when_rounds_to_one():
    # Arrange
    pack = _real_arena_ids(1)
    recs = {pack[0]: _rec(pack[0], wheel=0.6)}

    # Act
    rendered = _render(pack=pack, recs=recs, advisor_mode=True)

    # Assert
    assert '<span class="advisor-wheel" title="Wheel chance: 1%' in rendered
    assert "&#x21BB; 1%" in rendered


def test_wheel_chip_is_not_a_second_advisor_chip():
    # Arrange
    pack = _real_arena_ids(3)
    recs = {card_id: _rec(card_id, wheel=42.0) for card_id in pack}

    # Act
    rendered = _render(pack=pack, recs=recs, advisor_mode=True)

    # Assert
    assert "advisor-wheel" in rendered
    assert rendered.count('class="advisor-chip') == len(pack)


def test_reason_expands_on_hover_css():
    # Arrange
    base_rule = _css_rule(".advisor-reason")

    # Act
    hover_rule = _css_rule(".card-tile:hover .advisor-reason")

    # Assert
    assert "white-space: normal" in hover_rule
    assert "text-overflow: clip" in hover_rule
    assert "text-overflow: ellipsis" in base_rule


def test_hover_expansion_is_not_height_clamped():
    # Arrange
    hover_rule = _css_rule(".card-tile:hover .advisor-reason")

    # Act
    numeric_clamp = re.search(r"max-height\s*:\s*(?!none\b)[0-9]", hover_rule)
    explicit_none = re.search(r"max-height\s*:\s*none", hover_rule)

    # Assert
    assert numeric_clamp is None, f"hover reason is height-clamped: {hover_rule!r}"
    assert explicit_none is not None


def test_hover_lets_reason_escape_art_wrapper_and_siblings():
    # Arrange
    tile_hover = _css_rule(".card-tile:hover")
    wrapper_hover = _css_rule(".card-tile:hover .card-img-wrap")

    # Act
    tile_unclipped = re.search(r"overflow\s*:\s*visible", tile_hover) is not None
    wrapper_unclipped = re.search(r"overflow\s*:\s*visible", wrapper_hover) is not None
    z_index = re.search(r"z-index\s*:\s*(\d+)", tile_hover)

    # Assert
    assert wrapper_unclipped
    assert tile_unclipped
    assert z_index is not None
    assert int(z_index.group(1)) > 0


def test_unclipping_on_hover_keeps_art_corners_rounded():
    # Arrange
    img_rule = _css_rule(".card-img-wrap img")

    # Act
    radius = re.search(r"border-radius\s*:\s*(\d+)px", img_rule)

    # Assert
    assert radius is not None
    assert int(radius.group(1)) >= 6


def test_advisor_chip_keeps_pointer_events_none():
    # Arrange
    chip_rule = _css_rule(".advisor-chip")

    # Act
    pointer_events = "pointer-events: none" in chip_rule

    # Assert
    assert pointer_events


def test_pool_panel_renders_one_row_per_taken_card():
    # Arrange
    pack = _real_arena_ids(1)
    pool = [
        _pool_card(101, "Alpha", cmc=1),
        _pool_card(102, "Beta", cmc=2, colors=("U",)),
        _pool_card(103, "Gamma", cmc=3, rarity="uncommon", colors=("B",)),
    ]

    # Act
    rendered = _render(pack=pack, pool=pool)

    # Assert
    assert rendered.count('class="draft-pool-row"') == 3
    assert '<span class="draft-pool-count">3</span>' in rendered


def test_pool_panel_absent_when_pool_empty():
    # Arrange
    pack = _real_arena_ids(1)

    # Act
    rendered = _render(pack=pack, pool=[])

    # Assert
    assert "draft-pool" not in rendered


def test_pool_row_shows_count_for_duplicates():
    # Arrange
    pack = _real_arena_ids(1)
    pool = [_pool_card(201, "Twice Taken", count=2)]

    # Act
    rendered = _render(pack=pack, pool=pool)

    # Assert
    assert rendered.count('class="draft-pool-row"') == 1
    assert "&times;2" in rendered


def test_pool_panel_hides_win_rate_in_advisor_mode():
    # Arrange
    pack = _real_arena_ids(1)
    pool = [_pool_card(301, "Rated Card")]
    ratings = {301: {"ever_drawn_win_rate": 0.55}}

    # Act
    advisor_rendered = _render(
        pack=pack, recs=None, advisor_mode=True, ratings=ratings, pool=pool
    )
    simple_rendered = _render(
        pack=pack, recs=None, advisor_mode=False, ratings=ratings, pool=pool
    )

    # Assert
    assert 'class="pool-wr"' not in advisor_rendered
    assert "GIHWR" not in advisor_rendered
    assert 'class="pool-wr"' in simple_rendered
    assert "55.0%" in simple_rendered
