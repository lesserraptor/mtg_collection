"""Contract tests that pin deck-builder behaviour against the real 17Lands engine and a throwaway sqlite DB."""

import json
import re
import sqlite3
import subprocess
import sys
import textwrap
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest
from fastapi.templating import Jinja2Templates
from fastapi.testclient import TestClient

import src.db.decks as decks_db
import src.draft.deck_builder_adapter as dba
import src.web.routes.deck_builder as deck_builder_routes
from db.schema import create_schema, open_db
from src.draft.state import DraftState
from src.web.app import app

MTG_ROOT = Path(__file__).resolve().parents[1]
TEMPLATES_DIR = MTG_ROOT / "src" / "web" / "templates"
HX_HEADERS = {"HX-Request": "true"}


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    conn = open_db(str(tmp_path / "engine_path.db"))
    create_schema(conn)
    app.state.db = conn
    app.state.db_path = str(tmp_path / "engine_path.db")
    app.state.templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
    app.state.draft_state = DraftState()
    app.state.draft_state.taken_pool = []
    app.state.deck_builder = None
    client = TestClient(app, raise_server_exceptions=False)
    yield client
    conn.close()


def _raw_card(name, win_rate, color="W", cmc=2, type_line="Creature — Human"):
    return {
        "name": name,
        "ever_drawn_win_rate": win_rate,
        "opening_hand_win_rate": win_rate,
        "drawn_improvement_win_rate": 0.0,
        "win_rate": win_rate,
        "avg_pick": 3.0,
        "avg_seen": 4.0,
        "ever_drawn_game_count": 5000,
        "colors": color,
        "types": ["Land"] if "Land" in type_line else ["Creature"],
        "type_line": type_line,
        "mana_cost": "" if cmc == 0 else f"{{1}}{{{color}}}",
        "cmc": cmc,
        "set": "TST",
        "rarity": "common",
    }


def _seed_cache(tmp_path, raw_cards, filename="cache.db"):
    from src.draft.seventeenlands_cache import SeventeenLandsCache

    db_path = tmp_path / filename
    cache = SeventeenLandsCache(db_path)
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "INSERT OR REPLACE INTO draft_advisor_cache (key, value) VALUES (?, ?)",
        (SeventeenLandsCache.cache_key("TST", "PremierDraft"), json.dumps(raw_cards)),
    )
    conn.commit()
    conn.close()
    return cache


def _input_card(name, color="W", cmc=2, type_line="Creature — Human"):
    return {
        "name": name,
        "count": 1,
        "colors": [color],
        "type_line": type_line,
        "types": ["Land"] if "Land" in type_line else ["Creature"],
        "mana_cost": "" if cmc == 0 else f"{{1}}{{{color}}}",
        "cmc": cmc,
        "oracle_text": "",
        "deck_colors": {},
        "tags": [],
    }


def _json_input_card(name, color="W", cmc=2, type_line="Creature — Human"):
    card = _input_card(name, color, cmc, type_line)
    card["colors"] = json.dumps([color])
    return card


def _pool(arena_id_base, size=6):
    return [
        {
            "arena_id": arena_id_base + i,
            "name": f"Pool Card {arena_id_base + i}",
            "colors": ["W"],
            "type_line": "Creature — Human",
            "types": ["Creature"],
            "mana_cost": "{1}{W}",
            "cmc": 2,
            "oracle_text": "",
            "deck_colors": {},
            "tags": [],
            "count": 1,
        }
        for i in range(size)
    ]


def _card(name, count=1, types=("Creature",), colors=("W",), mana_cost="{W}", cmc=1):
    return {
        "name": name,
        "count": count,
        "types": list(types),
        "colors": list(colors),
        "mana_cost": mana_cost,
        "cmc": cmc,
    }


def _basic(name, color, count):
    return _card(
        name, count=count, types=("Land", "Basic"), colors=(color,), mana_cost="", cmc=0
    )


def _variant(label, deck_cards, sideboard_cards, colors=("W",), rating=3.0, record="3-4"):
    return {
        "label": label,
        "deck_cards": deck_cards,
        "sideboard_cards": sideboard_cards,
        "rating": rating,
        "record": record,
        "colors": list(colors),
    }


def _forty_variant(label="Mono White"):
    return _variant(
        label,
        [
            _card("Savannah Lions", count=2),
            _card("Elite Vanguard", count=22),
            _card("Pacifism", count=1, types=("Enchantment",), mana_cost="{1}{W}", cmc=2),
            _basic("Plains", "W", 15),
        ],
        [_basic("Plains", "W", 2)],
    )


def _stub_suggest(monkeypatch, variants):
    def fake(taken_cards, cache, event_type="PremierDraft"):
        return [dict(v) for v in variants]

    monkeypatch.setattr(deck_builder_routes, "suggest_decks", fake, raising=False)
    monkeypatch.setattr(dba, "suggest_decks", fake, raising=False)


def _build_session(client):
    response = client.post(
        "/deck-builder/suggest",
        data={"event_type": "PremierDraft"},
        headers=HX_HEADERS,
    )
    assert response.status_code == 200, response.text[:2000]
    assert 'id="deck-panel"' in response.text
    return response.text


def _post(client, path, **data):
    return client.post(path, data={"variant": "v0", **data}, headers=HX_HEADERS)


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


def _side_rows(html):
    for label, rows in _group_blocks(html):
        if _is_sideboard(label):
            return rows
    return {}


def test_engine_imports_succeed_in_production_import_order():
    """Importing the web app first must not poison the advisor engine import.

    The engine's ``from src.sealed_logic import ...`` fails when ``src`` is
    already bound to this project's package, and the adapter swallows it.
    """
    script = textwrap.dedent(
        """
        import sys
        sys.path.insert(0, ".")
        sys.path.insert(0, "src")
        import src.web.app
        from src.draft import deck_builder_adapter as dba
        assert dba.suggest_deck is not None, "suggest_deck is None: engine import swallowed"
        assert dba.calculate_holistic_score is not None, "calculate_holistic_score is None"
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=str(MTG_ROOT),
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


def test_suggest_returns_real_variants_not_the_fallback(tmp_path):
    """A seeded 42-card pool through the real engine yields >1 real 40-card deck."""
    raw_cards, pool = [], []
    for i in range(20):
        raw_cards.append(_raw_card(f"W Creature {i}", 0.56, "W"))
        pool.append(_input_card(f"W Creature {i}", "W"))
    for i in range(15):
        raw_cards.append(_raw_card(f"U Creature {i}", 0.57, "U"))
        pool.append(_input_card(f"U Creature {i}", "U"))
    for i in range(7):
        raw_cards.append(
            _raw_card(f"Plains {i}", 0.50, "W", cmc=0, type_line="Basic Land — Plains")
        )
        pool.append(_input_card(f"Plains {i}", "W", cmc=0, type_line="Basic Land — Plains"))
    cache = _seed_cache(tmp_path, raw_cards, "engine.db")

    results = dba.suggest_decks(pool, cache)

    assert len(results) > 1, f"expected several real variants, got {[r['label'] for r in results]}"
    for variant in results:
        assert variant["label"] != "Fallback Deck", "the engine fell back instead of suggesting"
        total = sum(int(c.get("count", 1) or 0) for c in variant["deck_cards"])
        assert total == 40, f"{variant['label']} has {total} cards"


def test_suggest_handles_pool_cards_with_json_text_colours(tmp_path):
    """Raw ``cards.colors`` JSON text must not crash the engine into the fallback."""
    raw_cards, pool = [], []
    for i in range(20):
        raw_cards.append(_raw_card(f"W Creature {i}", 0.56, "W"))
        pool.append(_json_input_card(f"W Creature {i}", "W"))
    for i in range(15):
        raw_cards.append(_raw_card(f"U Creature {i}", 0.57, "U"))
        pool.append(_json_input_card(f"U Creature {i}", "U"))
    for i in range(7):
        raw_cards.append(
            _raw_card(f"Plains {i}", 0.50, "W", cmc=0, type_line="Basic Land — Plains")
        )
        pool.append(_json_input_card(f"Plains {i}", "W", cmc=0, type_line="Basic Land — Plains"))
    cache = _seed_cache(tmp_path, raw_cards, "json_colours.db")

    results = dba.suggest_decks(pool, cache)

    assert len(results) > 1, "JSON-text colours must reach the engine, not the fallback"
    for variant in results:
        assert variant["label"] != "Fallback Deck"
        total = sum(int(c.get("count", 1) or 0) for c in variant["deck_cards"])
        assert total == 40, f"{variant['label']} has {total} cards"



def test_suggest_returns_real_variants_for_sqlite_json_colour_text(tmp_path):
    """The same 42-pick pool, but with ``colors`` as the text sqlite stores.

    ``log_scanner._card_dict_from_row`` emits ``'["W"]'``, never ``["W"]``.
    ``test_suggest_returns_real_variants_not_the_fallback`` (:222 above) feeds lists,
    which a per-character parse still tolerates, so it hides the bug entirely.
    """
    raw_cards, pool = [], []
    for i in range(20):
        raw_cards.append(_raw_card(f"W Creature {i}", 0.56, "W"))
        pool.append({**_input_card(f"W Creature {i}", "W"), "colors": json.dumps(["W"])})
    for i in range(15):
        raw_cards.append(_raw_card(f"U Creature {i}", 0.57, "U"))
        pool.append({**_input_card(f"U Creature {i}", "U"), "colors": json.dumps(["U"])})
    for i in range(7):
        raw_cards.append(
            _raw_card(f"Plains {i}", 0.50, "W", cmc=0, type_line="Basic Land — Plains")
        )
        pool.append(
            {
                **_input_card(f"Plains {i}", "W", cmc=0, type_line="Basic Land — Plains"),
                "colors": json.dumps(["W"]),
            }
        )
    cache = _seed_cache(tmp_path, raw_cards, "engine_json_colours.db")
    assert all(isinstance(card["colors"], str) for card in pool), "the pool must be DB-shaped"

    results = dba.suggest_decks(pool, cache)

    assert len(results) > 1, (
        f"expected several real variants, got {[r['label'] for r in results]}"
    )
    for variant in results:
        assert variant["label"] != "Fallback Deck", (
            "database colour text crashed the engine and fell back instead of suggesting"
        )
        total = sum(int(c.get("count", 1) or 0) for c in variant["deck_cards"])
        assert total == 40, f"{variant['label']} has {total} cards"
        for card in variant["deck_cards"]:
            assert set(card.get("colors") or []) <= set("WUBRG"), (
                f"{card['name']} reached the engine with a colour that is one character "
                f"of the stored text: {card.get('colors')!r}"
            )


def test_drafted_multiplicity_survives_the_engine(tmp_path):
    """A card drafted 3× must reach the engine as 3 physical copies.

    ``stack_cards`` counts list elements, not their ``count`` field, so a stacked
    pool collapses every name to one copy and drops the surplus. The per-name
    equality below skips basic-land rows: a drafted card literally named ``Plains``
    would otherwise collide with the basics the engine adds.
    """
    raw_cards = [_raw_card("W Bomb", 0.72, "W")]
    pool = [{**_input_card("W Bomb"), "count": 3}]
    for i in range(19):
        raw_cards.append(_raw_card(f"W Creature {i}", 0.55, "W"))
        pool.append(_input_card(f"W Creature {i}", "W"))
    for i in range(15):
        raw_cards.append(_raw_card(f"U Creature {i}", 0.57, "U"))
        pool.append(_input_card(f"U Creature {i}", "U"))
    for i in range(7):
        raw_cards.append(
            _raw_card(f"Plains {i}", 0.50, "W", cmc=0, type_line="Basic Land — Plains")
        )
        pool.append(_input_card(f"Plains {i}", "W", cmc=0, type_line="Basic Land — Plains"))
    cache = _seed_cache(tmp_path, raw_cards, "multiplicity.db")

    drafted = {}
    for card in pool:
        drafted[card["name"]] = drafted.get(card["name"], 0) + card["count"]

    results = dba.suggest_decks(pool, cache, simulate=False)

    assert len(results) >= 1
    assert any(
        sum(c["count"] for c in variant["deck_cards"] if c["name"] == "W Bomb") == 3
        for variant in results
    ), "no variant kept all three drafted copies in the mainboard"
    drafted_basic_names = {
        card["name"] for card in pool if "Basic" in (card.get("type_line") or "")
    }
    for variant in results:
        deck_total = sum(c["count"] for c in variant["deck_cards"])
        assert deck_total == 40, f"{variant['label']} has {deck_total} cards"
        totals = {}
        for card in variant["deck_cards"] + variant["sideboard_cards"]:
            totals[card["name"]] = totals.get(card["name"], 0) + card["count"]
        assert totals.get("W Bomb", 0) == 3, (variant["label"], totals.get("W Bomb"))
        for name, count in drafted.items():
            if name in drafted_basic_names:
                continue
            assert totals.get(name, 0) == count, (
                variant["label"], name, totals.get(name), count
            )


def test_lands_cache_uses_the_app_db_path(tmp_path, monkeypatch):
    """The route's cache helper reads ``app.state.db_path``, never a CWD literal."""
    cwd = tmp_path / "cwd"
    cwd.mkdir()
    monkeypatch.chdir(cwd)
    conn = sqlite3.connect(str(tmp_path / "app.db"))
    fake_app = SimpleNamespace(
        state=SimpleNamespace(db=conn, db_path=str(tmp_path / "app.db"))
    )

    cache = deck_builder_routes._make_cache(fake_app)

    assert cache.db_path == str(tmp_path / "app.db")
    assert not (cwd / "mtga_collection.db").exists(), "the cache must not touch the CWD"
    conn.close()


def test_set_with_blank_count_is_a_noop(client, monkeypatch):
    """A blank count field must leave every basic count untouched, not zero it."""
    app.state.draft_state.taken_pool = _pool(4100)
    _stub_suggest(monkeypatch, [_forty_variant()])
    _build_session(client)

    set_w = _post(client, "/deck-builder/lands", action="set", color="W", count="7")
    assert set_w.status_code == 200
    assert _rows_by_name(set_w.text).get("Plains") == 7, "count=7 must set exactly seven Plains"

    set_u = _post(client, "/deck-builder/lands", action="set", color="U", count="2")
    assert set_u.status_code == 200
    rows = _rows_by_name(set_u.text)
    assert rows.get("Plains") == 7
    assert rows.get("Island") == 2

    response = _post(client, "/deck-builder/lands", action="set", color="W", count="")

    assert response.status_code == 200
    rows = _rows_by_name(response.text)
    assert rows.get("Plains") == 7, "a blank count must not zero the colour it targets"
    assert rows.get("Island") == 2, "a blank W count must not touch another colour"


def test_move_keeps_the_static_panel_and_both_groups(client, monkeypatch):
    """Moving a card must render one static panel, never a side-tab view."""
    app.state.draft_state.taken_pool = _pool(4200)
    _stub_suggest(monkeypatch, [_forty_variant()])
    _build_session(client)
    _post(client, "/deck-builder/view", tab="side")

    response = _post(client, "/deck-builder/move", card="Plains", direction="to-main")

    assert response.status_code == 200
    assert "deck-tabs" not in response.text, "a legacy side-tab request must not render a tab strip"
    assert _rows_by_name(response.text)["Plains"] == 16
    assert _side_rows(response.text).get("Plains") == 1


def _suggest_score(cache, prefix):
    pool = [_input_card(f"{prefix} Spell {i}", "W") for i in range(30)]
    pool += [_input_card(f"Plains {i}", "W", cmc=0, type_line="Basic Land — Plains") for i in range(12)]
    results = dba.suggest_decks(pool, cache)
    variant = dba.build_variant(results[0], "v0")
    return dba.score_deck(variant.main, variant.colors, cache)


def test_score_responds_to_card_quality(tmp_path):
    """Same deck shape, different card ``gihwr`` in the cache → different scores.

    The pipeline must hydrate ``deck_colors`` onto pool cards so the scorer sees
    each card's real win rate instead of a constant.
    """
    raw_cards = [_raw_card(f"Low Spell {i}", 0.45, "W") for i in range(30)]
    raw_cards += [_raw_card(f"High Spell {i}", 0.60, "W") for i in range(30)]
    raw_cards += [
        _raw_card(f"Plains {i}", 0.50, "W", cmc=0, type_line="Basic Land — Plains")
        for i in range(12)
    ]
    cache = _seed_cache(tmp_path, raw_cards, "score.db")

    low = _suggest_score(cache, "Low")
    high = _suggest_score(cache, "High")

    assert low is not None and high is not None, (
        "score_deck returned None: the scorer is unimportable or the score call failed"
    )
    assert high > low, f"card quality must move the score (low={low}, high={high})"


def test_create_deck_from_cards_rolls_back_on_failure(tmp_path, monkeypatch):
    """A failure mid-insert must leave no deck and no deck_lines behind."""
    conn = open_db(str(tmp_path / "rollback.db"))
    create_schema(conn)
    real_resolve = decks_db.resolve_card_name
    calls = {"n": 0}

    def flaky_resolve(db, name, *args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("resolve failed on the second card")
        return real_resolve(db, name, *args, **kwargs)

    monkeypatch.setattr(decks_db, "resolve_card_name", flaky_resolve)

    with pytest.raises(RuntimeError):
        decks_db.create_deck_from_cards(
            conn, {"Card One": 20, "Card Two": 20}, "Broken Deck"
        )

    assert conn.execute("SELECT COUNT(*) FROM decks").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM deck_lines").fetchone()[0] == 0
    conn.close()


ENGINE_FAILED_HINT = "Suggestion engine failed — showing the fallback deck."


def test_panel_shows_the_engine_failed_hint_when_the_engine_raises(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(4400)

    def boom(*args, **kwargs):
        raise RuntimeError("engine exploded")

    monkeypatch.setattr(dba, "suggest_deck", boom, raising=False)
    monkeypatch.setattr(dba, "simulate_deck", None, raising=False)
    monkeypatch.setattr(dba, "calculate_holistic_score", None, raising=False)
    monkeypatch.setattr(dba, "estimate_record", None, raising=False)

    panel = _build_session(client)

    assert ENGINE_FAILED_HINT in panel, (
        "a raising engine must tell the user the shown deck is the fallback; "
        f"panel: {panel[:4000]}"
    )


def test_panel_omits_the_engine_failed_hint_on_a_clean_suggest(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(4500)
    _stub_suggest(monkeypatch, [_forty_variant()])

    panel = _build_session(client)

    assert ENGINE_FAILED_HINT not in panel, (
        f"a clean suggestion must not claim an engine failure; panel: {panel[:4000]}"
    )


def test_save_uses_the_returned_deck_id(client, monkeypatch):
    """A saved deck keeps a sane name, not the engine label with decorations.

    Pinned rule: the stored name is non-empty and carries none of the engine
    label's emoji markers or ``[Est: ...]`` / ``(Power: ...)`` decorations.
    """
    app.state.draft_state.taken_pool = _pool(4300)
    _stub_suggest(
        monkeypatch, [_forty_variant("WU 🛡️ Safe Core [Est: 4.1 wins] (Power: 84)")]
    )
    _build_session(client)

    response = client.post(
        "/deck-builder/save", data={"variant": "v0"}, follow_redirects=False
    )

    assert response.status_code == 303
    assert response.headers["location"] == "/decks?saved=1"
    row = app.state.db.execute("SELECT id, name FROM decks").fetchone()
    assert row is not None, "a 40-card variant must be saved"
    name = row["name"]
    assert name and name.strip(), "the saved deck needs a non-empty name"
    assert "🛡️" not in name, f"emoji markers leaked into the deck name: {name!r}"
    assert "[Est:" not in name, f"engine estimate decoration leaked into the name: {name!r}"
    assert "(Power:" not in name, f"engine power decoration leaked into the name: {name!r}"
