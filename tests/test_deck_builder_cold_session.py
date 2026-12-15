"""Simulation is a /suggest and /view concern, never a /move or /lands concern.

`_ensure_session` rebuilds a cold or stale session by calling `suggest_decks`,
which runs the Monte-Carlo simulator once per proposed deck. Move and land edits
only mutate an existing panel, so they must never pay for that simulation. The
adapter's ``simulate_deck`` and ``suggest_deck`` are stubbed, ``score_deck``'s
scorer and the record estimator are disabled, and the fixture leaves
``app.state.deck_builder = None``, so every assertion reads a call count instead
of wall-clock timing.
"""

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest
from fastapi.templating import Jinja2Templates
from fastapi.testclient import TestClient

import src.draft.deck_builder_adapter as deck_builder_adapter
from db.schema import create_schema, open_db
from src.draft.deck_edit_state import needs_rebuild
from src.draft.state import DraftState
from src.web.app import app

TEMPLATES_DIR = Path(__file__).resolve().parents[1] / "src" / "web" / "templates"
HX_HEADERS = {"HX-Request": "true"}
PANEL_MARKER = 'id="deck-panel"'


class _DbWrapper:
    """Expose the sqlite path as `.db`; SeventeenLandsCache reads it via getattr."""

    def __init__(self, conn, db_path):
        self.conn = conn
        self.db = str(db_path)

    def execute(self, *args, **kwargs):
        return self.conn.execute(*args, **kwargs)

    def commit(self):
        return self.conn.commit()


@pytest.fixture
def client(tmp_path):
    db_path = tmp_path / "cold_session.db"
    conn = open_db(str(db_path))
    create_schema(conn)
    app.state.db = _DbWrapper(conn, db_path)
    app.state.templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
    app.state.draft_state = DraftState()
    app.state.draft_state.taken_pool = []
    app.state.deck_builder = None
    client = TestClient(app, raise_server_exceptions=False)
    yield client
    app.state.deck_builder = None
    conn.close()


def _pool_card(arena_id, count=1):
    return {
        "arena_id": arena_id,
        "name": f"Pool Card {arena_id}",
        "colors": ["W"],
        "type_line": "Creature — Human",
        "types": ["Creature"],
        "mana_cost": "{1}{W}",
        "cmc": 2,
        "oracle_text": "",
        "deck_colors": {},
        "tags": [],
        "count": count,
    }


def _pool(arena_id_base, size=6):
    return [_pool_card(arena_id_base + i) for i in range(size)]


def _counting_simulation(monkeypatch):
    """Count simulator calls; the engine stays offline and returns no variants."""
    calls = []

    def fake_simulate(deck_cards, iterations=500, seed=0):
        calls.append(len(deck_cards))
        return {"cast_t2": 80.0, "mulligans": 5.0}

    monkeypatch.setattr(deck_builder_adapter, "simulate_deck", fake_simulate, raising=False)
    monkeypatch.setattr(deck_builder_adapter, "suggest_deck", lambda *a, **k: {}, raising=False)
    monkeypatch.setattr(deck_builder_adapter, "calculate_holistic_score", None, raising=False)
    monkeypatch.setattr(deck_builder_adapter, "estimate_record", None, raising=False)
    return calls


def _assert_panel(response):
    assert response.status_code == 200, response.text[:2000]
    assert PANEL_MARKER in response.text, "mutating routes must return the panel partial"
    return response.text


def _group_blocks(html):
    blocks = []
    parts = re.split(r'(?=<div[^>]*class="[^"]*\bdeck-type-group\b)', html)[1:]
    for part in parts:
        header = re.search(r'class="deck-type-header"[^>]*>(.*?)</div>', part, re.S)
        if not header:
            continue
        label = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", header.group(1))).strip()
        rows = {}
        for chunk in part.split('<li class="deck-row')[1:]:
            name = re.search(r'class="deck-row-name">([^<]*)<', chunk)
            count = re.search(r'class="deck-row-count">(\d+)', chunk)
            if name and count:
                rows[name.group(1)] = int(count.group(1))
        blocks.append((label, rows))
    return blocks


def _is_sideboard(label):
    return label.lower().startswith("sideboard")


def _rows_by_name(html):
    rows = {}
    for label, group_rows in _group_blocks(html):
        if not _is_sideboard(label):
            rows.update(group_rows)
    return rows


def _side_rows_by_name(html):
    for label, group_rows in _group_blocks(html):
        if _is_sideboard(label):
            return group_rows
    return {}


def _land_counts(html):
    counts = {}
    for chunk in html.split('class="lands-stepper land-color-')[1:]:
        value = re.search(r'class="land-count"[^>]*value="(\d+)"', chunk)
        if value:
            counts[chunk[0]] = int(value.group(1))
    return counts


def _move(client, card, direction="to-side"):
    return client.post(
        "/deck-builder/move",
        data={"variant": "v0", "card": card, "direction": direction},
        headers=HX_HEADERS,
    )


def _lands(client, **data):
    return client.post(
        "/deck-builder/lands",
        data={"variant": "v0", **data},
        headers=HX_HEADERS,
    )


def _suggest(client, event_type="PremierDraft"):
    return client.post(
        "/deck-builder/suggest",
        data={"event_type": event_type},
        headers=HX_HEADERS,
    )


def test_cold_move_does_not_run_the_simulation(client, monkeypatch):
    calls = _counting_simulation(monkeypatch)
    app.state.draft_state.taken_pool = _pool(1100)

    panel = _assert_panel(_move(client, "Pool Card 1100"))

    rows = _rows_by_name(panel)
    assert "Pool Card 1100" not in rows, (
        f"a cold /move must actually move the card out of the main deck; rows: {rows}"
    )
    assert len(rows) == 5, f"the other five pool cards must stay in main; rows: {rows}"

    assert calls == [], f"a cold /move must not simulate; simulator calls: {calls}"


def test_cold_lands_does_not_run_the_simulation(client, monkeypatch):
    calls = _counting_simulation(monkeypatch)
    app.state.draft_state.taken_pool = _pool(1200)

    panel = _assert_panel(_lands(client, action="delta", color="W", by="1"))

    counts = _land_counts(panel)
    assert counts["W"] == 1, f"a cold /lands must increment the requested colour; counts: {counts}"
    assert counts["U"] == 0, f"a W land edit must not touch another colour; counts: {counts}"
    rows = _rows_by_name(panel)
    assert rows.get("Plains") == 1, f"the added Plains must reach the deck; rows: {rows}"

    assert calls == [], f"a cold /lands must not simulate; simulator calls: {calls}"


def test_move_after_pool_change_does_not_run_the_simulation(client, monkeypatch):
    calls = _counting_simulation(monkeypatch)
    pool = _pool(1300)
    app.state.draft_state.taken_pool = pool
    _assert_panel(_suggest(client))
    simulated_while_warm = len(calls)
    assert simulated_while_warm > 0, "the /suggest contract must simulate at least once"

    app.state.draft_state.taken_pool = pool + [_pool_card(1399, count=2)]
    session = app.state.deck_builder
    assert needs_rebuild(session, app.state.draft_state.taken_pool), (
        "the pool mutation must make the cached session stale"
    )

    panel = _assert_panel(_move(client, "Pool Card 1300"))

    rows = _rows_by_name(panel)
    assert "Pool Card 1300" not in rows, (
        f"the stale-session /move must still move the card; rows: {rows}"
    )
    assert len(rows) == 6, f"the rebuilt deck keeps its other six rows; rows: {rows}"

    assert len(calls) == simulated_while_warm, (
        "a stale-session /move must not simulate; simulator calls after warm-up: "
        f"{len(calls) - simulated_while_warm}"
    )


@pytest.mark.parametrize("event_type", ["PremierDraft", "TraditionalDraft"])
def test_suggest_and_view_are_the_only_simulating_routes(client, monkeypatch, event_type):
    calls = _counting_simulation(monkeypatch)
    app.state.draft_state.taken_pool = _pool(1400)

    suggest_panel = _assert_panel(_suggest(client, event_type=event_type))
    after_suggest = len(calls)
    assert after_suggest > 0, "a cold /suggest must simulate the proposed decks"
    assert len(_rows_by_name(suggest_panel)) == 6, (
        "a cold /suggest must render every pool card in the panel"
    )

    view_panel = _assert_panel(
        client.post(
            "/deck-builder/view",
            data={"variant": "v0", "tab": "side", "event_type": event_type},
            headers=HX_HEADERS,
        )
    )
    assert "deck-tabs" not in view_panel, (
        "a legacy tab=side request must not bring the removed tab strip back"
    )
    assert _side_rows_by_name(view_panel) == {}, (
        "the sideboard category must render its empty state in the same static panel"
    )
    assert _rows_by_name(view_panel) == _rows_by_name(suggest_panel), (
        "a legacy tab=side request must render the same static panel as /suggest"
    )

    assert len(calls) == after_suggest, (
        f"a warm /view must reuse the cached stats; extra simulator calls: "
        f"{len(calls) - after_suggest}"
    )
