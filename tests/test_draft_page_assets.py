"""Draft page asset delivery and pool rendering contracts.

A long-lived /draft tab only receives new pool markup over SSE; it never
re-fetches the page. The stylesheet link therefore has to carry a version so a
tab opened before a CSS change picks the new sheet up. The pool footer also
lives inside #pack-grid, so /draft must scroll. Multi-colour pool entries must
render one span per colour letter, because the CSS only defines single-letter
``.pool-*`` classes.
"""

import re
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from fastapi.testclient import TestClient

from src.db.schema import create_schema, open_db
from src.web.app import app, templates


def _temp_client():
    conn = open_db(str(Path(tempfile.mkdtemp(dir="/tmp/opencode", prefix="draft_assets_")) / "test.db"))
    create_schema(conn)
    app.state.db = conn
    app.state.templates = templates
    return TestClient(app), conn


def test_draft_page_links_versioned_app_css():
    # Arrange
    client, conn = _temp_client()
    try:
        # Act
        response = client.get("/draft")
    finally:
        conn.close()

    # Assert
    assert response.status_code == 200
    assert re.search(r'/static/app\.css\?v=[^"&\s]+', response.text)


def test_draft_page_links_versioned_mana_css():
    # Arrange
    client, conn = _temp_client()
    try:
        # Act
        response = client.get("/draft")
    finally:
        conn.close()

    # Assert
    assert response.status_code == 200
    assert re.search(r'/static/mana\.css\?v=[^"&\s]+', response.text)


def _render_pack(pool_rows):
    template = templates.env.get_template("partials/draft_pack.html")
    return template.render(
        phase="PACK_ACTIVE",
        pack_num=0,
        pick_num=0,
        set_code="FRA",
        format="PremierDraft",
        advisor_lane="All Decks",
        advisor_mode="simple",
        metric_label="GIHWR",
        ratings_available=True,
        cards=[],
        metric_values={},
        top_picks=[],
        taken_set=set(),
        metric_pct=True,
        late_cards=set(),
        top_deltas={},
        advisor_recs={},
        pool_rows=pool_rows,
        otag_available=True,
        otag_counts=[],
    )


def _pool_row(**overrides):
    row = {
        "arena_id": 4321,
        "name": "Azorius Signet",
        "cmc": 2,
        "rarity": "common",
        "colors": "WU",
        "count": 1,
        "wr": None,
    }
    row.update(overrides)
    return row


def test_multi_colour_pool_row_renders_one_span_per_colour():
    # Arrange
    rows = [_pool_row(colors="WU")]

    # Act
    html = _render_pack(rows)

    # Assert
    assert '<section class="draft-pool">' in html
    assert '<span class="pool-W">W</span>' in html
    assert '<span class="pool-U">U</span>' in html
    assert 'class="pool-colors pool-WU"' not in html


def test_colourless_pool_row_renders_colourless_class():
    # Arrange
    rows = [_pool_row(colors="C")]

    # Act
    html = _render_pack(rows)

    # Assert
    assert '<span class="pool-C">C</span>' in html


def test_served_css_contains_draft_scroll_rule():
    # Arrange
    client, conn = _temp_client()
    try:
        # Act
        response = client.get("/static/app.css")
    finally:
        conn.close()

    # Assert
    assert response.status_code == 200
    assert ".main:has(.draft-nav)" in response.text
