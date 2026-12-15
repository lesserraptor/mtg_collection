"""Regression tests for the Deck Builder nav link on the /draft page.

Offline and deterministic by construction: GET /draft renders purely from
app.state, so it never reaches suggest_decks, the draft scanner, or the network.
"""

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest
from fastapi.templating import Jinja2Templates
from fastapi.testclient import TestClient

from db.schema import create_schema, open_db
from src.draft.state import DraftState
from src.web.app import app

TEMPLATES_DIR = Path(__file__).resolve().parents[1] / "src" / "web" / "templates"


@pytest.fixture
def client(tmp_path):
    db_path = tmp_path / "nav.db"
    conn = open_db(str(db_path))
    create_schema(conn)
    app.state.db = conn
    app.state.templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
    app.state.draft_state = DraftState()
    app.state.draft_scanning = False
    client = TestClient(app, raise_server_exceptions=False)
    yield client
    conn.close()


def test_draft_page_links_to_deck_builder(client):
    response = client.get("/draft")

    assert response.status_code == 200
    link = re.search(r'<a\b[^>]*href="/deck-builder"[^>]*>(.*?)</a>', response.text, re.S)
    assert link is not None, "the /draft page must link to /deck-builder"
    assert "deck builder" in link.group(1).lower(), "the link needs visible text, not just an icon"


def test_draft_page_still_renders_pack_area(client):
    response = client.get("/draft")

    assert response.status_code == 200
    html = response.text
    assert 'id="pack-grid"' in html, "adding the nav must not drop the drafted-pack grid"
    assert re.search(r"waiting for draft to start", html, re.I), (
        "the idle state of the pack area must survive the nav addition"
    )
