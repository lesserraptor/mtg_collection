"""Lane exposure + per-archetype win-rate bridge, driven through the real engine.

Every test runs against a temp SQLite cache seeded with raw 17Lands payloads and
a monkeypatched httpx client, so nothing here touches the network or mtg/data.
"""

import json
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pytest

from draft import log_scanner, seventeenlands_cache
from draft.advisor_adapter import DraftAdvisorAdapter
from draft.log_scanner import AdvisorRecommendations, compute_advisor_recs, warm_advisor_cache
from src.draft.state import DraftState
from src.draft.seventeenlands_cache import MtgDraftMetrics, SeventeenLandsCache

SET_CODE = "FRA"
FORMAT = "PremierDraft"
LANE = "WU"
ARCHETYPE_KEY = f"archetype:v1:{SET_CODE}:{FORMAT}:{LANE}"

REC_KEYS = {
    "card_name",
    "score",
    "z_score",
    "wheel_chance",
    "reasoning",
    "is_elite",
    "arena_id",
    "colors",
    "cmc",
    "type_line",
}

PACK_IDS = (1001, 1002, 1003)
PACK_WRS = {1001: 0.52, 1002: 0.55, 1003: 0.50}
POOL_IDS = tuple(range(2001, 2016))


@pytest.fixture(autouse=True)
def _reset_advisor_singletons():
    log_scanner._advisor_cache = None
    log_scanner._advisor_adapter = None
    log_scanner._advisor_key = None
    yield
    log_scanner._advisor_cache = None
    log_scanner._advisor_adapter = None
    log_scanner._advisor_key = None


class _Response:
    def __init__(self, payload):
        self._payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self._payload


def _fake_http(monkeypatch, payload):
    calls = []

    class _Client:
        def __init__(self, timeout=None):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def get(self, url, params=None):
            calls.append((url, dict(params or {})))
            return _Response(payload)

    monkeypatch.setattr(seventeenlands_cache.httpx, "Client", _Client)
    return calls


def _raw(arena_id, name, colors, gihwr=0.54, samples=1000):
    return {
        "name": name,
        "mtga_id": arena_id,
        "colors": list(colors),
        "types": ["Creature"],
        "ever_drawn_win_rate": gihwr,
        "opening_hand_win_rate": gihwr,
        "drawn_improvement_win_rate": 0.0,
        "win_rate": gihwr,
        "avg_pick": 5.0,
        "avg_seen": 5.0,
        "ever_drawn_game_count": samples,
    }


def _pool_cards():
    cards = []
    for offset, arena_id in enumerate(POOL_IDS):
        colors = ["W"] if offset < 9 else ["U"]
        name = f"Pool {arena_id}"
        cards.append(_raw(arena_id, name, colors))
    return cards


def _pack_cards():
    names = {1001: "Alpha", 1002: "Beta", 1003: "Gamma"}
    return [
        _raw(arena_id, names[arena_id], ["W"], gihwr=PACK_WRS[arena_id])
        for arena_id in PACK_IDS
    ]


def _seed_cache(path, archetype=None):
    rows = _pack_cards() + _pool_cards()
    conn = sqlite3.connect(str(path))
    conn.execute(
        "CREATE TABLE IF NOT EXISTS draft_advisor_cache ("
        "key TEXT PRIMARY KEY, value JSON, "
        "updated_at TEXT DEFAULT CURRENT_TIMESTAMP)"
    )
    conn.execute(
        "INSERT OR REPLACE INTO draft_advisor_cache (key, value) VALUES (?, ?)",
        (f"v2:{SET_CODE}:{FORMAT}", json.dumps(rows)),
    )
    if archetype is not None:
        conn.execute(
            "INSERT OR REPLACE INTO draft_advisor_cache (key, value) VALUES (?, ?)",
            (ARCHETYPE_KEY, json.dumps(archetype)),
        )
    conn.commit()
    conn.close()


def _archetype_payload(gihwr=65.0, samples=100):
    stats = {
        "gihwr": gihwr,
        "ohwr": gihwr,
        "iwd": 5.0,
        "gwr": gihwr,
        "ata": 3.0,
        "alsa": 3.0,
        "samples": samples,
    }
    return {name: dict(stats) for name in ("Alpha", "Beta", "Gamma")}


def _cards_db(tmp_path):
    db = sqlite3.connect(str(tmp_path / "cards.db"))
    db.execute(
        "CREATE TABLE cards (arena_id INTEGER PRIMARY KEY, name TEXT, colors TEXT, "
        "type_line TEXT, mana_cost TEXT, cmc REAL, oracle_text TEXT, set_code TEXT, "
        "rarity TEXT, image_uri_front TEXT)"
    )
    rows = [
        (card["mtga_id"], card["name"], "".join(card["colors"]), "Creature", "", 3.0, "", SET_CODE, "common", "")
        for card in _pack_cards() + _pool_cards()
    ]
    db.executemany("INSERT INTO cards VALUES (?,?,?,?,?,?,?,?,?,?)", rows)
    db.commit()
    return db


class _State:
    def __init__(self, db_path, db):
        self.db_path = db_path
        self.db = db
        self.draft_advisor_mode = "mtg_draft"


class _App:
    def __init__(self, state):
        self.state = state


def _app(tmp_path):
    return _App(_State(str(tmp_path / "cache.db"), _cards_db(tmp_path)))


def _pool_entries_for_lane():
    names = {card["mtga_id"]: card for card in _pool_cards()}
    return [
        {
            "arena_id": arena_id,
            "name": names[arena_id]["name"],
            "colors": "".join(names[arena_id]["colors"]),
            "count": 1,
        }
        for arena_id in POOL_IDS
    ]


def _draft_state(pool_ids):
    state = DraftState()
    state.set_code = SET_CODE
    state.format = FORMAT
    state.pack_cards = list(PACK_IDS)
    state.taken_cards = []
    state.picks_recorded = 0
    by_id = {card["arena_id"]: card for card in _pool_entries_for_lane()}
    state.taken_pool = [by_id[arena_id] for arena_id in pool_ids]
    return state


def test_evaluate_pack_exposes_lane(tmp_path):
    # Arrange
    _seed_cache(tmp_path / "cache.db")
    app = _app(tmp_path)
    state = _draft_state(POOL_IDS)

    # Act
    recs = compute_advisor_recs(app, state, list(PACK_IDS), 0, 0, SET_CODE, FORMAT)

    # Assert
    assert recs, "advisor mode must produce recommendations"
    assert recs.lane == LANE
    assert set(recs.lane_colors[:2]) == {"W", "U"}

    empty_state = _draft_state(())
    empty_recs = compute_advisor_recs(app, empty_state, list(PACK_IDS), 0, 0, SET_CODE, FORMAT)

    assert empty_recs.lane == "All Decks"
    assert empty_recs.lane_colors == []


def test_lane_is_a_per_render_scalar_not_a_card_key(tmp_path):
    # Arrange
    _seed_cache(tmp_path / "cache.db")
    app = _app(tmp_path)
    state = _draft_state(POOL_IDS)

    # Act
    recs = compute_advisor_recs(app, state, list(PACK_IDS), 0, 0, SET_CODE, FORMAT)

    # Assert
    assert isinstance(recs, dict)
    assert set(recs) == set(PACK_IDS)
    assert all(set(rec) == REC_KEYS for rec in recs.values())
    assert AdvisorRecommendations() == {}
    assert len(AdvisorRecommendations()) == 0


def test_archetype_request_uses_colors_param_shape(tmp_path, monkeypatch):
    # Arrange
    payload = [_raw(4321, "Alpha", ["W"], gihwr=0.65, samples=120)]
    calls = _fake_http(monkeypatch, payload)
    cache = SeventeenLandsCache(tmp_path / "cache.db")

    # Act
    ratings = cache.fetch_archetype_ratings(SET_CODE, FORMAT, LANE)

    # Assert
    assert len(calls) == 1
    url, params = calls[0]
    assert url.endswith("/api/card_data")
    assert params["colors"] == "WU"
    assert "color" not in params
    assert params["expansion"] == SET_CODE
    assert params["event_type"] == FORMAT
    assert ratings["Alpha"]["gihwr"] == 65.0
    assert ratings["Alpha"]["samples"] == 120


def test_archetype_cache_key_is_isolated_from_v2(tmp_path, monkeypatch):
    # Arrange
    db_path = tmp_path / "cache.db"
    _seed_cache(db_path)
    cache = SeventeenLandsCache(db_path)
    snapshot = _v2_rows(db_path)
    cards_before = cache.cached_cards()
    metrics_before = MtgDraftMetrics(SeventeenLandsCache(db_path)).get_metrics("All Decks", "gihwr")

    # Act
    _fake_http(monkeypatch, [_raw(4321, "Alpha", ["W"], gihwr=0.99, samples=900)])
    cache.fetch_archetype_ratings(SET_CODE, FORMAT, LANE)

    # Assert
    assert _v2_rows(db_path) == snapshot
    assert cache.cached_cards() == cards_before
    assert _keys(db_path) == {f"v2:{SET_CODE}:{FORMAT}", ARCHETYPE_KEY}
    metrics_after = MtgDraftMetrics(SeventeenLandsCache(db_path)).get_metrics("All Decks", "gihwr")
    assert metrics_after == metrics_before


def test_archetype_rows_do_not_change_global_metrics(tmp_path, monkeypatch):
    # Arrange
    db_path = tmp_path / "cache.db"
    _seed_cache(db_path)
    before = MtgDraftMetrics(SeventeenLandsCache(db_path)).get_metrics("All Decks", "gihwr")

    # Act
    _fake_http(monkeypatch, [_raw(1001, "Alpha", ["W"], gihwr=0.99, samples=900)])
    SeventeenLandsCache(db_path).fetch_archetype_ratings(SET_CODE, FORMAT, LANE)

    # Assert
    after = MtgDraftMetrics(SeventeenLandsCache(db_path)).get_metrics("All Decks", "gihwr")
    assert after == before


def test_better_worse_reason_fires(tmp_path):
    # Arrange
    _seed_cache(tmp_path / "cache.db", archetype=_archetype_payload(gihwr=65.0, samples=100))
    app = _app(tmp_path)
    state = _draft_state(POOL_IDS)

    # Act
    recs = compute_advisor_recs(app, state, list(PACK_IDS), 0, 0, SET_CODE, FORMAT)

    # Assert
    reasons = [reason for rec in recs.values() for reason in rec["reasoning"]]
    assert any("Better in" in reason or "Worse in" in reason for reason in reasons)


def test_better_worse_reason_needs_ten_samples(tmp_path):
    # Arrange
    _seed_cache(tmp_path / "cache.db", archetype=_archetype_payload(gihwr=65.0, samples=5))
    app = _app(tmp_path)
    state = _draft_state(POOL_IDS)

    # Act
    recs = compute_advisor_recs(app, state, list(PACK_IDS), 0, 0, SET_CODE, FORMAT)

    # Assert
    reasons = [reason for rec in recs.values() for reason in rec["reasoning"]]
    assert not any("Better in" in reason or "Worse in" in reason for reason in reasons)


def test_build_card_does_not_mutate_cache(tmp_path):
    # Arrange
    cache = SeventeenLandsCache(tmp_path / "cache.db")
    cached_card = {
        "arena_id": 12345,
        "name": "Test Card",
        "colors": ["W", "U"],
        "deck_colors": {"All Decks": {"gihwr": 54.0, "samples": 500}},
    }
    cache.memory_cache[f"v2:{SET_CODE}:{FORMAT}"] = [cached_card]
    adapter = DraftAdvisorAdapter(
        cache, SET_CODE, FORMAT, {12345: {"arena_id": 12345, "name": "Test Card"}}
    )
    adapter._archetype_pair = LANE
    adapter._archetype_payload = {"Test Card": {"gihwr": 61.0, "samples": 300}}

    # Act
    first = adapter._build_card(12345)
    second = adapter._build_card(12345)

    # Assert
    assert first["deck_colors"][LANE]["gihwr"] == 61.0
    assert first["deck_colors"]["All Decks"]["gihwr"] == 54.0
    assert second["deck_colors"] == first["deck_colors"]
    assert LANE not in cached_card["deck_colors"]
    assert LANE not in cache.memory_cache[f"v2:{SET_CODE}:{FORMAT}"][0]["deck_colors"]


def test_warm_cache_does_not_fetch_pair_when_lane_is_all_decks(tmp_path, monkeypatch):
    # Arrange
    _seed_cache(tmp_path / "cache.db")
    app = _app(tmp_path)
    calls = []
    monkeypatch.setattr(
        SeventeenLandsCache,
        "fetch_archetype_ratings",
        lambda self, set_code, fmt, pair, allow_fetch=True: calls.append((set_code, fmt, pair)) or {},
    )

    # Act
    warm_advisor_cache(app, SET_CODE, FORMAT)

    # Assert
    assert calls == []


def test_warm_cache_fetches_the_lane_pair(tmp_path, monkeypatch):
    # Arrange
    _seed_cache(tmp_path / "cache.db")
    app = _app(tmp_path)
    calls = []
    monkeypatch.setattr(
        SeventeenLandsCache,
        "fetch_archetype_ratings",
        lambda self, set_code, fmt, pair, allow_fetch=True: calls.append((set_code, fmt, pair)) or {},
    )

    # Act
    warm_advisor_cache(app, SET_CODE, FORMAT, _pool_entries_for_lane())

    # Assert
    assert calls == [(SET_CODE, FORMAT, LANE)]


def _keys(db_path):
    conn = sqlite3.connect(str(db_path))
    try:
        return {row[0] for row in conn.execute("SELECT key FROM draft_advisor_cache")}
    finally:
        conn.close()


def _v2_rows(db_path):
    conn = sqlite3.connect(str(db_path))
    try:
        return conn.execute(
            "SELECT key, value FROM draft_advisor_cache WHERE key LIKE 'v2:%' ORDER BY key"
        ).fetchall()
    finally:
        conn.close()
