"""Deck-builder session survives a page reload and a server restart.

The session is persisted to the ``meta`` table under ``deck_builder_session``.
A reload reuses the in-process session; a restart (``app.state.deck_builder``
gone, DB intact) restores it without re-running the suggester. A changed pool,
a new draft set, or a corrupt row rebuilds instead, and a rebuilt session says
so in the panel. The suggester is replaced by a two-variant factory so the
suite never runs the simulator.
"""

import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest
from fastapi.templating import Jinja2Templates
from fastapi.testclient import TestClient

import src.draft.deck_builder_adapter as deck_builder_adapter
import src.web.routes.deck_builder as deck_builder_routes
from db.schema import create_schema, open_db
from src.draft.deck_edit_state import SESSION_STATE_VERSION, pool_signature
from src.draft.state import DraftState
from src.web.app import app
from tests.test_deck_builder_cold_session import (
    HX_HEADERS,
    _DbWrapper,
    _assert_panel,
    _pool,
    _pool_card,
    _rows_by_name,
    _side_rows_by_name,
)

TEMPLATES_DIR = Path(__file__).resolve().parents[1] / "src" / "web" / "templates"
META_KEY = "deck_builder_session"
WIPE_NOTICE = "Pool changed — suggestions rebuilt; your edits were reset."


@pytest.fixture
def app_client(tmp_path, monkeypatch):
    db_path = tmp_path / "persistence.db"
    conn = open_db(str(db_path))
    create_schema(conn)
    app.state.db = _DbWrapper(conn, db_path)
    app.state.templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
    app.state.draft_state = DraftState()
    app.state.draft_state.set_code = "MKM"
    app.state.draft_state.format = "PremierDraft"
    app.state.draft_state.taken_pool = []
    app.state.deck_builder = None
    monkeypatch.setattr(
        deck_builder_adapter, "calculate_holistic_score", None, raising=False
    )
    monkeypatch.setattr(deck_builder_adapter, "estimate_record", None, raising=False)
    client = TestClient(app, raise_server_exceptions=False)
    yield client
    app.state.deck_builder = None
    conn.close()


def _results(taken_cards, labels):
    cards = [dict(card) for card in taken_cards]
    results = []
    for index, label in enumerate(labels):
        main = cards if index == 0 else cards[:-1]
        results.append(
            {
                "label": label,
                "deck_cards": [dict(card) for card in main],
                "sideboard_cards": [dict(card) for card in cards[len(main) :]],
                "rating": 0.5,
                "record": None,
                "colors": ["W"],
            }
        )
    return results


def _install_suggest(monkeypatch, labels=("Deck Alpha", "Deck Beta")):
    calls = []

    def fake_suggest(taken_cards, cache, event_type="PremierDraft", simulate=True):
        calls.append([card.get("arena_id") for card in taken_cards])
        return _results(taken_cards, labels)

    monkeypatch.setattr(deck_builder_routes, "suggest_decks", fake_suggest)
    return calls


def _suggest(client, event_type="PremierDraft"):
    return client.post(
        "/deck-builder/suggest", data={"event_type": event_type}, headers=HX_HEADERS
    )


def _view(client, variant, tab, event_type="PremierDraft"):
    return client.post(
        "/deck-builder/view",
        data={"variant": variant, "tab": tab, "event_type": event_type},
        headers=HX_HEADERS,
    )


def _move(client, card, variant="v0", direction="to-side"):
    return client.post(
        "/deck-builder/move",
        data={"variant": variant, "card": card, "direction": direction},
        headers=HX_HEADERS,
    )


def _active_variant_label(html):
    match = re.search(r'class="variant-card active"[^>]*>([^<]+)</button>', html)
    assert match, "the panel must mark exactly one active variant"
    return match.group(1).strip()


def _panel_label(html):
    match = re.search(r'class="deck-panel-label">([^<]*)<', html)
    assert match, "the panel must name its active variant"
    return match.group(1).strip()


def _meta_row():
    return app.state.db.execute(
        "SELECT value FROM meta WHERE key = ?", (META_KEY,)
    ).fetchone()


def _read_payload():
    row = _meta_row()
    assert row is not None, f"the session must be persisted to meta[{META_KEY!r}]"
    try:
        return json.loads(row[0])
    except (TypeError, ValueError) as exc:
        raise AssertionError(
            f"meta[{META_KEY!r}] must hold JSON the restore path can read; got {row[0]!r}"
        ) from exc


def _write_payload(payload):
    app.state.db.execute(
        "UPDATE meta SET value = ? WHERE key = ?", (json.dumps(payload), META_KEY)
    )
    app.state.db.commit()


def _session_node(payload):
    candidates = [payload]
    if isinstance(payload, dict):
        candidates.extend(value for value in payload.values() if isinstance(value, dict))
    for candidate in candidates:
        if isinstance(candidate, dict) and (
            "active_id" in candidate or "activeId" in candidate
        ):
            return candidate
    raise AssertionError(f"persisted session payload has no active variant: {payload!r}")


def test_fresh_suggest_keeps_view_choice_and_move_edit(app_client, monkeypatch):
    calls = _install_suggest(monkeypatch)
    app.state.draft_state.taken_pool = _pool(1500)

    first = _assert_panel(_suggest(app_client))
    assert _active_variant_label(first) == "Deck Alpha", (
        "a cold /suggest must activate the first suggested variant"
    )

    viewed = _assert_panel(_view(app_client, "v1", "side"))
    assert _active_variant_label(viewed) == "Deck Beta", (
        "the /view request must activate the requested non-first variant"
    )
    assert "deck-tabs" not in viewed, "the legacy side tab must not restore a tab strip"

    moved = _assert_panel(_move(app_client, "Pool Card 1500", variant="v1"))
    assert _side_rows_by_name(moved).get("Pool Card 1500") == 1, (
        "the /move request must put the card in the visible sideboard category"
    )
    assert "Pool Card 1500" not in _rows_by_name(moved), (
        "the moved card must leave the main groups in the same response"
    )

    reloaded = _assert_panel(_suggest(app_client))

    assert _active_variant_label(reloaded) == "Deck Beta", (
        "a fresh /suggest must keep the variant chosen before the reload; "
        f"active variant was {_active_variant_label(reloaded)!r}"
    )
    assert _side_rows_by_name(reloaded).get("Pool Card 1500") == 1, (
        "a fresh /suggest must keep the /move edit in the sideboard category; rows: "
        f"{_side_rows_by_name(reloaded)}"
    )
    assert len(calls) == 1, (
        "an unchanged pool must not rebuild on the reload; "
        f"suggester calls: {len(calls)}"
    )


def test_restart_restores_edited_session_without_rebuilding(app_client, monkeypatch):
    calls = _install_suggest(monkeypatch)
    pool = _pool(1600)
    app.state.draft_state.taken_pool = pool

    _assert_panel(_suggest(app_client))
    edited = _assert_panel(_move(app_client, "Pool Card 1600"))
    assert "Pool Card 1600" not in _rows_by_name(edited), (
        f"the /move must remove the card from the main deck; rows: {_rows_by_name(edited)}"
    )
    calls_after_build = len(calls)
    _read_payload()

    del app.state.deck_builder
    restored = _assert_panel(_suggest(app_client))

    assert len(calls) == calls_after_build, (
        "a restart must restore the persisted session, not re-run the suggester; "
        f"suggester calls after restart: {len(calls) - calls_after_build}"
    )
    rows = _rows_by_name(restored)
    assert "Pool Card 1600" not in rows, (
        f"the persisted /move edit must survive the restart; rows: {rows}"
    )
    assert len(rows) == 5, f"the restored main deck keeps its other five rows; rows: {rows}"
    session = app.state.deck_builder
    assert session is not None, "the restart must rehydrate app.state.deck_builder"
    assert session.pool_signature == pool_signature(pool), (
        "the restored session must be bound to the persisted pool"
    )


def test_changed_pool_rebuilds_and_shows_wipe_notice(app_client, monkeypatch):
    calls = _install_suggest(monkeypatch)
    pool = _pool(1700)
    app.state.draft_state.taken_pool = pool

    _assert_panel(_suggest(app_client))
    _assert_panel(_move(app_client, "Pool Card 1700"))
    assert len(calls) == 1

    changed_pool = pool + [_pool_card(1799)]
    app.state.draft_state.taken_pool = changed_pool
    panel = _assert_panel(_suggest(app_client))

    assert len(calls) == 2, "a changed pool must rebuild the session once"
    assert WIPE_NOTICE in panel, (
        "a rebuilt panel must warn that the edits were reset; "
        f"notices rendered: {re.findall(r'<p[^>]*>([^<]*)', panel)}"
    )
    rows = _rows_by_name(panel)
    assert "Pool Card 1700" in rows, (
        f"the rebuilt deck must contain the previously edited card again; rows: {rows}"
    )
    assert len(rows) == 7, f"the rebuilt deck must cover the whole new pool; rows: {rows}"
    assert app.state.deck_builder.pool_signature == pool_signature(changed_pool)


def test_new_draft_with_same_pool_multiset_rebuilds(app_client, monkeypatch):
    calls = _install_suggest(monkeypatch)
    pool = _pool(1800)
    app.state.draft_state.taken_pool = pool
    app.state.draft_state.set_code = "MKM"

    _assert_panel(_suggest(app_client))
    _assert_panel(_move(app_client, "Pool Card 1800"))
    assert len(calls) == 1

    app.state.draft_state.set_code = "FRA"
    panel = _assert_panel(_suggest(app_client))

    assert len(calls) == 2, (
        "a new draft set must not inherit the previous session even with an "
        f"identical pool; suggester calls: {len(calls)}"
    )
    rows = _rows_by_name(panel)
    assert "Pool Card 1800" in rows, (
        f"the rebuilt deck must contain the previously edited card again; rows: {rows}"
    )
    assert len(rows) == 6, f"the rebuilt deck must cover the same pool; rows: {rows}"


def test_corrupt_meta_row_rebuilds_without_error(app_client, monkeypatch):
    calls = _install_suggest(monkeypatch)
    app.state.draft_state.taken_pool = _pool(1900)

    _assert_panel(_suggest(app_client))
    assert _meta_row() is not None, f"the session must be persisted to meta[{META_KEY!r}]"
    app.state.db.execute(
        "UPDATE meta SET value = ? WHERE key = ?", ("{not valid json", META_KEY)
    )
    app.state.db.commit()

    del app.state.deck_builder
    panel = _assert_panel(_suggest(app_client))

    assert len(calls) == 2, (
        "a corrupt row must rebuild rather than restore; "
        f"suggester calls: {len(calls)}"
    )
    rows = _rows_by_name(panel)
    assert len(rows) == 6, (
        f"the rebuilt deck must cover the whole pool; rows: {rows}"
    )
    session = app.state.deck_builder
    assert session is not None
    assert session.active_id in session.variants
    assert _session_node(_read_payload()) is not None, (
        "the rebuild must overwrite the corrupt row with a payload the restore can read"
    )


def _save(client, variant):
    return client.post(
        "/deck-builder/save", data={"variant": variant}, follow_redirects=False
    )


def _rich_pool(arena_id_base, size):
    """Pool cards with the payload a real Scryfall row carries (image URL included)."""
    pool = []
    for i in range(size):
        arena_id = arena_id_base + i
        card = _pool_card(arena_id)
        card.update(
            {
                "type_line": "Creature — Human Wizard",
                "mana_cost": "{1}{W}{W}",
                "oracle_text": (
                    "When this creature enters, draw a card, then discard a card."
                ),
                "tags": ["card_advantage", "evasion"],
                "deck_colors": {
                    "All Decks": {"gihwr": 0.5612, "alsa": 3.25, "ohwr": 0.5546}
                },
                "gihwr": 0.5612,
                "image_uri_front": (
                    f"https://cards.scryfall.io/normal/front/{i % 16:x}/"
                    f"{(i * 7) % 16:x}/synthetic-{arena_id}-front.jpg?1699045084"
                ),
            }
        )
        pool.append(card)
    return pool


def test_save_after_restart_restores_the_session_and_writes_the_deck(app_client, monkeypatch):
    calls = _install_suggest(monkeypatch)
    app.state.draft_state.taken_pool = _pool(2100, size=42)
    _assert_panel(_suggest(app_client))
    assert len(calls) == 1

    del app.state.deck_builder
    response = _save(app_client, "v0")

    assert response.status_code == 303, (
        "saving a restored session must redirect, not 400 on a missing in-process "
        f"session; body: {response.text[:2000]}"
    )
    assert response.headers["location"] == "/decks?saved=1"
    row = app.state.db.execute("SELECT id FROM decks").fetchone()
    assert row is not None, "the save must write a deck row after the restart"
    assert len(calls) == 1, (
        "the save must restore the persisted session, not rebuild it; "
        f"suggester calls: {len(calls)}"
    )


def test_empty_pool_suggest_keeps_the_edited_session_and_its_meta_row(app_client, monkeypatch):
    calls = _install_suggest(monkeypatch)
    app.state.draft_state.taken_pool = _pool(2200)
    _assert_panel(_suggest(app_client))
    edited = _assert_panel(_move(app_client, "Pool Card 2200"))
    assert "Pool Card 2200" not in _rows_by_name(edited), (
        f"the /move must remove the card from the main deck; rows: {_rows_by_name(edited)}"
    )
    payload_before = _read_payload()

    app.state.draft_state.taken_pool = []
    panel = _assert_panel(_suggest(app_client))

    assert len(calls) == 1, (
        "an empty taken_pool must not rebuild a good session; "
        f"suggester calls: {len(calls)}"
    )
    rows = _rows_by_name(panel)
    assert "Pool Card 2200" not in rows, (
        f"the empty-pool request must keep the /move edit; rows: {rows}"
    )
    assert len(rows) == 5, f"the whole edited deck must survive; rows: {rows}"
    assert _read_payload() == payload_before, (
        "an empty-pool request must not overwrite the persisted session"
    )


def test_non_dict_persisted_card_rows_rebuild_instead_of_crashing(app_client, monkeypatch):
    calls = _install_suggest(monkeypatch)
    app.state.draft_state.taken_pool = _pool(2300)
    _assert_panel(_suggest(app_client))
    payload = _read_payload()
    payload["variants"][0]["main"] = {"Plains": "oops"}
    _write_payload(payload)

    del app.state.deck_builder
    panel = _assert_panel(_suggest(app_client))

    assert len(calls) == 2, (
        "a payload whose card rows are not dicts must rebuild, not be restored; "
        f"suggester calls: {len(calls)}"
    )
    assert len(_rows_by_name(panel)) == 6, (
        f"the rebuilt deck must cover the whole pool; rows: {_rows_by_name(panel)}"
    )


def test_persisted_payload_drops_image_urls_and_stays_small(app_client, monkeypatch):
    _install_suggest(monkeypatch, labels=("Deck A", "Deck B", "Deck C"))
    app.state.draft_state.taken_pool = _rich_pool(2400, 45)

    _assert_panel(_suggest(app_client))

    session = app.state.deck_builder
    assert session is not None
    assert len(session.variants) == 3, "the scenario must persist three variants"
    assert sum(len(variant.main) for variant in session.variants.values()) >= 130, (
        "the scenario must persist three near-45-card variants"
    )
    raw = _meta_row()[0]
    assert "image_uri_front" not in raw, (
        "the persisted session must drop the image URL; it costs kilobytes per save"
    )
    size = len(raw.encode("utf-8"))
    assert size < 40 * 1024, (
        f"a three-variant 45-card session must stay well under 40 KB, got {size} bytes"
    )
    assert _session_node(_read_payload()) is not None, (
        "the slim payload must still restore to a session"
    )


def test_restore_repairs_missing_variant_and_unknown_tab(app_client, monkeypatch):
    calls = _install_suggest(monkeypatch)
    app.state.draft_state.taken_pool = _pool(2000)

    _assert_panel(_suggest(app_client))
    payload = _read_payload()
    node = _session_node(payload)
    active_key = "active_id" if "active_id" in node else "activeId"
    node[active_key] = "v-does-not-exist"
    node["tab"] = "bogus-tab"
    _write_payload(payload)

    del app.state.deck_builder
    panel = _assert_panel(_suggest(app_client))

    assert len(calls) == 1, (
        "repairing a stored payload must not rebuild the session; "
        f"suggester calls: {len(calls)}"
    )
    session = app.state.deck_builder
    assert session is not None
    assert session.active_id in session.variants, (
        f"a vanished stored variant must fall back to a real one; active_id: {session.active_id!r}"
    )
    assert "deck-tabs" not in panel, (
        "an unknown stored tab must not resurrect the removed tab strip"
    )
    assert 'id="deck-rows"' in panel, "the repaired panel must still render the static deck view"
    assert _active_variant_label(panel) == _panel_label(panel), (
        "the active variant button and the panel header must agree after the repair"
    )


def test_legacy_v1_session_migrates_once_without_repeating_the_wipe(app_client, monkeypatch):
    """A v1 payload rebuilds once, stores the current version, and a restart shows no wipe notice."""
    calls = _install_suggest(monkeypatch)
    pool = _pool(2500)
    app.state.draft_state.taken_pool = pool

    _assert_panel(_suggest(app_client))
    assert len(calls) == 1

    payload = _read_payload()
    session_node = _session_node(payload)
    session_node["state_version"] = 1
    session_node["pool_signature"] = list(pool_signature(pool))
    session_node["variants"][0]["label"] = "Legacy Edit"
    _write_payload(payload)

    app.state.deck_builder = None
    migrated = _assert_panel(_view(app_client, "v0", "main"))

    assert WIPE_NOTICE in migrated, (
        "a v1 session must tell the user its edits were reset; "
        f"notices rendered: {re.findall(r'<p[^>]*>([^<]*)', migrated)}"
    )
    assert len(calls) == 2, (
        "a v1 session must rebuild exactly once; "
        f"suggester calls: {len(calls)}"
    )
    assert _active_variant_label(migrated) != "Legacy Edit", (
        "the stale v1 variant must not survive the rebuild"
    )
    assert _read_payload()["state_version"] == SESSION_STATE_VERSION, (
        "the rebuild must persist the current state version"
    )

    app.state.deck_builder = None
    restored = _assert_panel(_view(app_client, "v0", "main"))

    assert WIPE_NOTICE not in restored, (
        "a migrated v2 session must not warn again after a restart; "
        f"notices rendered: {re.findall(r'<p[^>]*>([^<]*)', restored)}"
    )
    assert len(calls) == 2, (
        "a migrated session must restore without rebuilding after a restart; "
        f"suggester calls: {len(calls)}"
    )
    assert app.state.deck_builder.state_version == SESSION_STATE_VERSION
