"""E2E tests for draft flow with advisor mode ON — TestClient-based, no live API calls."""

import asyncio
import sys
from pathlib import Path
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pytest
from fastapi.testclient import TestClient

from src.web.app import app
from src.draft.state import DraftState, DraftPhase
from src.web.routes import draft as draft_routes
from src.draft.log_scanner import (
    compute_advisor_recs,
    render_pack_html,
    start_draft_scanner,
)

MOCK_CARDS = [
    {"arena_id": 100, "name": "Card A", "colors": "W", "type_line": "Creature",
     "mana_cost": "{1}{W}", "cmc": 2, "oracle_text": "", "set_code": "FRA",
     "rarity": "common", "image_uri_front": "https://example.com/a.png"},
    {"arena_id": 101, "name": "Card B", "colors": "U", "type_line": "Creature",
     "mana_cost": "{1}{U}", "cmc": 2, "oracle_text": "", "set_code": "FRA",
     "rarity": "uncommon", "image_uri_front": "https://example.com/b.png"},
    {"arena_id": 102, "name": "Card C", "colors": "B", "type_line": "Creature",
     "mana_cost": "{1}{B}", "cmc": 2, "oracle_text": "", "set_code": "FRA",
     "rarity": "rare", "image_uri_front": "https://example.com/c.png"},
]


def _insert_cards(conn):
    conn.executemany(
        "INSERT OR REPLACE INTO cards "
        "(arena_id, scryfall_id, name, type_line, rarity, set_code, collector_number, "
        "mana_cost, cmc, oracle_text, colors, image_uri_front, is_rebalanced, booster, is_active) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 1, 1)",
        [
            (c["arena_id"], f"s{c['arena_id']}", c["name"], c["type_line"], c["rarity"],
             c["set_code"], str(c["arena_id"]), c["mana_cost"], c["cmc"], c["oracle_text"],
             c["colors"], c["image_uri_front"])
            for c in MOCK_CARDS
        ],
    )
    conn.commit()


def _make_app(tmp_path):
    """Build a TestClient app with a temp DB and draft state wired up."""
    from db.schema import open_db, create_schema

    db_path = tmp_path / "test.db"
    conn = open_db(str(db_path))
    create_schema(conn)
    _insert_cards(conn)

    app.state.db = conn
    app.state.templates = None  # Jinja2Templates configured via log_scanner.render_pack_html
    app.state.draft_state = DraftState()
    app.state.draft_scanning = False
    app.state.draft_color_filter = set()
    app.state.draft_event_queue = asyncio.Queue()
    app.state.draft_sidebar_queue = asyncio.Queue()
    app.state.draft_metric = "gihwr"
    app.state.draft_metric_order = ["gihwr", "ohwr", "iwd", "gwr", "ata", "alsa"]
    app.state.mock_draft_enabled = False
    app.state.draft_user_group = "all"
    app.state.draft_advisor_mode = "simple"
    app.state.draft_format_override = None
    app.state.draft_set_override = None

    return conn


def _patch_start_scanner(monkeypatch):
    monkeypatch.setattr(draft_routes, "start_draft_scanner", AsyncMock())


class TestAdvisorModeToggle:
    """Advisor mode GET default + POST toggle + invalid input falls back to simple."""

    @staticmethod
    def _temp_db(conn):
        conn.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT)")
        conn.commit()
        return conn

    def _persisted_mode(self, conn):
        row = conn.execute(
            "SELECT value FROM meta WHERE key='draft_advisor_mode'"
        ).fetchone()
        return row[0] if row else None

    def test_get_defaults_simple(self, monkeypatch, tmp_path):
        _make_app(tmp_path)
        client = TestClient(app)
        with client:
            app.state.draft_advisor_mode = "simple"
            response = client.get("/draft/advisor/mode")
        assert response.status_code == 200
        assert response.json() == {"mode": "simple"}

    def test_post_advisor_persists_canonical_mode(self, monkeypatch, tmp_path):
        conn = _make_app(tmp_path)
        conn = self._temp_db(conn)
        client = TestClient(app)
        with client:
            app.state.db = conn
            response = client.post("/draft/advisor/mode", data={"mode": "advisor"})
            persisted = self._persisted_mode(conn)
        assert response.status_code == 200
        assert response.json() == {"mode": "mtg_draft"}
        assert app.state.draft_advisor_mode == "mtg_draft"
        assert persisted == "mtg_draft"

    def test_post_invalid_defaults_simple(self, monkeypatch, tmp_path):
        conn = _make_app(tmp_path)
        conn = self._temp_db(conn)
        client = TestClient(app)
        with client:
            app.state.db = conn
            response = client.post("/draft/advisor/mode", data={"mode": "bogus"})
            persisted = self._persisted_mode(conn)
        assert response.status_code == 200
        assert response.json() == {"mode": "simple"}
        assert app.state.draft_advisor_mode == "simple"
        assert persisted == "simple"

    def test_post_hx_returns_sidebar_with_active_advisor_button(self, monkeypatch, tmp_path):
        conn = _make_app(tmp_path)
        conn = self._temp_db(conn)
        client = TestClient(app)
        with client:
            app.state.db = conn
            response = client.post(
                "/draft/advisor/mode",
                data={"mode": "advisor"},
                headers={"HX-Request": "true"},
            )
            persisted = self._persisted_mode(conn)
        assert response.status_code == 200
        html = response.text
        assert "Advisor: advisor" in html
        assert "aria-pressed=\"true\"" in html
        assert persisted == "mtg_draft"

    def test_post_hx_returns_sidebar_with_active_simple_button(self, monkeypatch, tmp_path):
        conn = _make_app(tmp_path)
        conn = self._temp_db(conn)
        client = TestClient(app)
        with client:
            app.state.db = conn
            response = client.post(
                "/draft/advisor/mode",
                data={"mode": "simple"},
                headers={"HX-Request": "true"},
            )
            persisted = self._persisted_mode(conn)
        assert response.status_code == 200
        html = response.text
        assert "Advisor: simple" in html
        assert persisted == "simple"


class TestMockScanStart:
    """Start scanning redirects with scanning=True; stop sets scanning=False."""

    def test_start_redirects_and_scanning_true(self, monkeypatch, tmp_path):
        _make_app(tmp_path)
        monkeypatch.setattr(app.state, "mock_draft_enabled", True)
        log_path = tmp_path / "Player.log"
        log_path.write_text("")
        monkeypatch.setattr(draft_routes, "MOCK_LOG_PATH", log_path)
        _patch_start_scanner(monkeypatch)
        client = TestClient(app)
        with client:
            response = client.post("/draft/scan/start", follow_redirects=False)
        assert response.status_code == 303
        assert app.state.draft_scanning is True

    def test_stop_scanning_false(self, monkeypatch, tmp_path):
        _make_app(tmp_path)
        monkeypatch.setattr(app.state, "draft_scanning", True)
        client = TestClient(app)
        with client:
            response = client.post("/draft/scan/stop", follow_redirects=False)
        assert response.status_code == 303
        assert app.state.draft_scanning is False


class TestAdvisorRecsByMode:
    """Advisor recs drive the rendered pack: chips + scores only in advisor mode."""

    @staticmethod
    def _wire_real(app):
        from src.web.app import templates
        from src.db.schema import DB_PATH, open_db
        from src.draft.seventeenlands_cache import SeventeenLandsCache

        conn = open_db(str(DB_PATH))
        app.state.db = conn
        app.state.db_path = str(DB_PATH)
        app.state.templates = templates
        app.state.draft_metric = "gihwr"
        app.state.draft_color_filter = set()
        app.state.draft_set_override = None
        app.state.draft_format_override = None

        cache = SeventeenLandsCache(DB_PATH)
        rated = {
            card["arena_id"]
            for card in cache.fetch_set_ratings(
                "FRA", "PremierDraft", allow_fetch=False
            )
            if card.get("arena_id") is not None
        }
        rows = conn.execute(
            "SELECT arena_id FROM cards WHERE upper(set_code)='FRA'"
        ).fetchall()
        return conn, [row["arena_id"] for row in rows if row["arena_id"] in rated][:10]

    def _state(self, pack_ids):
        state = DraftState()
        state.phase = DraftPhase.PACK_OFFERED
        state.set_code = "FRA"
        state.format = "PremierDraft"
        state.pack_cards = list(pack_ids)
        state.pick_num = 1
        state.pack_num = 1
        return state

    def test_simple_mode_render_has_metric_header_and_no_chips(self, monkeypatch, tmp_path):
        from src.draft import log_scanner

        monkeypatch.setattr(log_scanner, "_advisor_cache", None)
        monkeypatch.setattr(log_scanner, "_advisor_adapter", None)
        monkeypatch.setattr(log_scanner, "_advisor_key", None)

        conn, pack = self._wire_real(app)
        try:
            app.state.draft_advisor_mode = "simple"
            state = self._state(pack)
            recs = compute_advisor_recs(
                app, state, pack, 1, 1, "FRA", "PremierDraft"
            )
            html = render_pack_html(app, state, advisor_recs=recs, advisor_mode=False)
        finally:
            conn.close()

        assert recs == {}
        assert "advisor-chip" not in html
        assert "Advisor score" not in html
        assert "GIHWR" in html

    def test_advisor_mode_render_has_one_chip_per_card(self, monkeypatch, tmp_path):
        from src.draft import log_scanner

        monkeypatch.setattr(log_scanner, "_advisor_cache", None)
        monkeypatch.setattr(log_scanner, "_advisor_adapter", None)
        monkeypatch.setattr(log_scanner, "_advisor_key", None)

        conn, pack = self._wire_real(app)
        try:
            app.state.draft_advisor_mode = "mtg_draft"
            state = self._state(pack)
            recs = compute_advisor_recs(
                app, state, pack, 1, 1, "FRA", "PremierDraft"
            )
            html = render_pack_html(app, state, advisor_recs=recs, advisor_mode=True)
        finally:
            conn.close()

        assert recs, "advisor mode must produce real recommendations"
        assert html.count('class="advisor-chip') == len(pack)
        assert "Advisor score" in html
        assert "GIHWR" not in html
        assert "advisor-score" in html


class TestRerenderPushesToQueue:
    """_rerender_pack puts a pack_update event on the SSE queue."""

    def test_rerender_puts_event_on_queue(self, monkeypatch, tmp_path):
        _make_app(tmp_path)
        state = DraftState()
        state.set_code = "FRA"
        state.format = "PremierDraft"
        state.pack_cards = [100, 101]
        state.pick_num = 1
        state.pack_num = 1
        app.state.draft_state = state
        app.state.draft_event_queue = asyncio.Queue()
        app.state.draft_format_override = None
        app.state.draft_set_override = None

        # Avoid live 17Lands API calls and advisor engine calls.
        monkeypatch.setattr(
            draft_routes, "get_ratings", AsyncMock(return_value={})
        )
        monkeypatch.setattr(
            draft_routes, "compute_advisor_recs", lambda *a, **k: {}
        )
        # render_pack_html needs templates; bypass by patching it to return a string.
        monkeypatch.setattr(
            draft_routes, "render_pack_html", lambda *a, **k: "<div>pack</div>"
        )

        asyncio.run(draft_routes._rerender_pack(_FakeRequest(app)))
        event = app.state.draft_event_queue.get_nowait()
        assert event == "<div>pack</div>"


class _FakeRequest:
    def __init__(self, app):
        self.app = app


class TestSSEStreamDeliversEvent:
    """The /draft/stream SSE yields a pack_update event when one is queued."""

    def test_stream_yields_pack_update(self, monkeypatch, tmp_path):
        _make_app(tmp_path)
        app.state.draft_event_queue = asyncio.Queue()
        app.state.draft_event_queue.put_nowait("<div>pack_update</div>")
        app.state.draft_sidebar_queue = asyncio.Queue()

        class _FakeRequest:
            class _State:
                pass

            def __init__(self, app):
                self.app = app

            async def is_disconnected(self):
                return False

        request = _FakeRequest(app)

        events = []

        async def _collect():
            async for event in draft_routes.draft_stream(request):
                events.append(event)
                if len(events) >= 1:
                    break

        asyncio.run(_collect())

        assert len(events) == 1
        assert events[0].event == "pack_update"


class TestSidebarIncludesAdvisorMode:
    """The sidebar partial reflects the active advisor mode."""

    def test_sidebar_html_contains_advisor_mode(self, monkeypatch, tmp_path):
        _make_app(tmp_path)
        client = TestClient(app)
        with client:
            app.state.draft_advisor_mode = "mtg_draft"
            response = client.get("/draft/sidebar")
        assert response.status_code == 200
        html = response.text
        assert "Advisor mode" in html
        assert "Advisor: advisor" in html

    def test_sidebar_reports_simple_mode(self, monkeypatch, tmp_path):
        _make_app(tmp_path)
        client = TestClient(app)
        with client:
            app.state.draft_advisor_mode = "simple"
            response = client.get("/draft/sidebar")
        assert response.status_code == 200
        assert "Advisor: simple" in response.text


class TestTakenPoolAccumulation:
    """taken_pool holds ONLY realised picks; repeated calls are idempotent."""

    def test_taken_pool_records_realised_pick_only(self, monkeypatch, tmp_path):
        _make_app(tmp_path)
        state = DraftState()
        state.set_code = "FRA"
        state.format = "PremierDraft"
        state.pack_cards = [100, 101]
        state.taken_cards = [100]

        compute_advisor_recs(app, state, [100, 101], 1, 1, "FRA", "PremierDraft")

        assert [card["arena_id"] for card in state.taken_pool] == [100]
        assert state.picks_recorded == 1

    def test_repeat_call_is_idempotent(self, monkeypatch, tmp_path):
        _make_app(tmp_path)
        state = DraftState()
        state.set_code = "FRA"
        state.format = "PremierDraft"
        state.pack_cards = [100, 101]
        state.taken_cards = [100]

        compute_advisor_recs(app, state, [100, 101], 1, 1, "FRA", "PremierDraft")
        compute_advisor_recs(app, state, [100, 101], 2, 1, "FRA", "PremierDraft")

        assert len(state.taken_pool) == 1
        assert state.taken_pool[0]["count"] == 1

    def test_duplicate_picks_aggregate_with_count(self, monkeypatch, tmp_path):
        _make_app(tmp_path)
        state = DraftState()
        state.set_code = "FRA"
        state.format = "PremierDraft"
        state.pack_cards = [100]
        state.taken_cards = [100, 100]

        compute_advisor_recs(app, state, [100], 1, 1, "FRA", "PremierDraft")

        assert len(state.taken_pool) == 1
        assert state.taken_pool[0]["arena_id"] == 100
        assert state.taken_pool[0]["count"] == 2
