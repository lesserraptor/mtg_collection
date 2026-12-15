#!/usr/bin/env python3
"""Headless smoke test for the deck-builder panel.

Creates a throwaway SQLite database, seeds a 42-card pool (23 spells, 2 nonbasic
lands, 17 basics), and drives the real HTMX panel routes through TestClient:
suggest, one copy to the sideboard, back, then Auto-Lands. Only ``suggest_decks``
is stubbed so the run is deterministic and needs neither MTGA nor the network;
Auto-Lands runs the real mana-base engine.

Usage:
    python scripts/deck_builder_smoke.py [--keep] [--verbose]
"""

import argparse
import json
import os
import re
import shutil
import sys
import tempfile
from pathlib import Path

_MTG_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_MTG_ROOT))

os.chdir(_MTG_ROOT)

from fastapi.templating import Jinja2Templates  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from src.web.app import app  # noqa: E402
import src.draft.deck_builder_adapter as deck_builder_adapter  # noqa: E402
import src.web.routes.deck_builder as deck_builder_routes  # noqa: E402
from src.db.schema import create_schema, open_db  # noqa: E402
from src.draft.state import DraftState  # noqa: E402

_TMP_ROOT = Path("/tmp/opencode")
_TEMPLATES_DIR = _MTG_ROOT / "src" / "web" / "templates"
_HX = {"HX-Request": "true"}
_BADGE_RE = re.compile(r"deck-size-badge[^>]*>\s*(\d+)\s*/\s*40")
_SAVE_RE = re.compile(r'id="deck-save"[^>]*\bdisabled')
_LAND_RE = re.compile(r'value="(\d+)"\s+aria-label="([WUBRG]) basic lands"')
_DOUBLE_CARD = "Savannah Lions"
_LAND_SLOTS = 15

_SPELLS = (
    ("Elite Vanguard", "{W}", 1),
    ("Mardu Woe-Reaper", "{W}", 1),
    ("Soldier of the Pantheon", "{W}", 1),
    ("Venerable Knight", "{W}", 1),
    ("Fencing Ace", "{1}{W}", 2),
    ("Ajani's Pridemate", "{1}{W}", 2),
    ("Skyhunter Skirmisher", "{1}{W}", 2),
    ("Cavalry Pegasus", "{1}{W}", 2),
    ("Kinsbaile Skirmisher", "{1}{W}", 2),
    ("Sungrace Pegasus", "{1}{W}", 2),
    ("Attended Knight", "{2}{W}", 3),
    ("Roc Charger", "{2}{W}", 3),
    ("Griffin Sentinel", "{2}{W}", 3),
    ("Serra Angel", "{3}{W}{W}", 5),
    ("Baneslayer Angel", "{3}{W}{W}", 5),
    ("Keeper of Keys", "{3}{U}{U}", 5),
    ("Air Elemental", "{3}{U}{U}", 5),
    ("Cloudfin Raptor", "{U}", 1),
    ("Welkin Tern", "{1}{U}", 2),
    ("Stormfront Pegasus", "{1}{W}", 2),
    ("Silvercoat Lion", "{1}{W}", 2),
)


class SmokeError(Exception):
    pass


def _require(condition, message):
    if not condition:
        raise SmokeError(message)


def _card(name, count=1, types=("Creature",), colors=("W",), mana_cost="{W}", cmc=1):
    if "Land" in types:
        type_line = "Basic Land — Plains" if "Basic" in types else "Land"
    elif "Creature" in types:
        type_line = "Creature — Human"
    else:
        type_line = " ".join(types)
    return {
        "arena_id": 0,
        "name": name,
        "count": count,
        "types": list(types),
        "colors": list(colors),
        "mana_cost": mana_cost,
        "cmc": cmc,
        "type_line": type_line,
        "oracle_text": "",
        "deck_colors": {},
        "tags": [],
    }


def _pool():
    cards = [_card(_DOUBLE_CARD, count=2)]
    cards += [_card(name, mana_cost=cost, cmc=cmc) for name, cost, cmc in _SPELLS]
    cards.append(_card("Radiant Fountain", types=("Land",), colors=(), mana_cost="", cmc=0))
    cards.append(_card("Zhalfirin Void", types=("Land",), colors=(), mana_cost="", cmc=0))
    cards.append(_card("Plains", count=15, types=("Land", "Basic"), colors=("W",), mana_cost="", cmc=0))
    cards.append(_card("Island", count=2, types=("Land", "Basic"), colors=("U",), mana_cost="", cmc=0))
    return [{**card, "arena_id": 900000 + index} for index, card in enumerate(cards)]


def _seed_db(conn, pool):
    for card in pool:
        conn.execute(
            "INSERT INTO cards (arena_id, scryfall_id, name, mana_cost, cmc, type_line,"
            " oracle_text, rarity, set_code, collector_number, colors, color_identity,"
            " keywords, layout) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                card["arena_id"],
                f"smoke-{card['arena_id']}",
                card["name"],
                card["mana_cost"],
                card["cmc"],
                card["type_line"],
                card["oracle_text"],
                "common",
                "SMK",
                str(card["arena_id"]),
                json.dumps(card["colors"]),
                json.dumps(card["colors"]),
                "[]",
                "normal",
            ),
        )
    conn.commit()


def _stub_engine():
    spell_cards = [_card(_DOUBLE_CARD, count=2)]
    spell_cards += [_card(name, mana_cost=cost, cmc=cmc) for name, cost, cmc in _SPELLS]
    main = spell_cards + [
        _card("Radiant Fountain", types=("Land",), colors=(), mana_cost="", cmc=0),
        _card("Zhalfirin Void", types=("Land",), colors=(), mana_cost="", cmc=0),
        _card("Plains", count=_LAND_SLOTS, types=("Land", "Basic"), colors=("W",), mana_cost="", cmc=0),
    ]
    side = [_card("Island", count=2, types=("Land", "Basic"), colors=("U",), mana_cost="", cmc=0)]
    variant = {
        "label": "Smoke Deck",
        "deck_cards": main,
        "sideboard_cards": side,
        "rating": 3.2,
        "record": "4-3",
        "colors": ["W", "U"],
    }

    def fake_suggest(taken_cards, cache, event_type="PremierDraft"):
        return [dict(variant)]

    deck_builder_routes.suggest_decks = fake_suggest
    deck_builder_adapter.suggest_decks = fake_suggest


def _badge(html):
    match = _BADGE_RE.search(html)
    _require(match is not None, "panel HTML has no deck-size badge")
    return int(match.group(1))


def _basic_counts(html):
    counts = dict.fromkeys("WUBRG", 0)
    for value, color in _LAND_RE.findall(html):
        counts[color] = int(value)
    return counts


def _step(args, message):
    if args.verbose:
        print(f"  {message}")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--keep", action="store_true", help="keep the temporary database")
    parser.add_argument("--verbose", action="store_true", help="print each panel step")
    args = parser.parse_args(argv)

    _TMP_ROOT.mkdir(parents=True, exist_ok=True)
    workdir = Path(tempfile.mkdtemp(prefix="deck_builder_smoke-", dir=_TMP_ROOT))
    db_path = workdir / "smoke.db"
    conn = open_db(str(db_path))
    create_schema(conn)

    pool = _pool()
    _seed_db(conn, pool)

    class _DbWrapper:
        def __init__(self, connection, path):
            self.conn = connection
            self.db = str(path)

        def execute(self, *call_args, **call_kwargs):
            return self.conn.execute(*call_args, **call_kwargs)

        def commit(self):
            return self.conn.commit()

    app.state.db = _DbWrapper(conn, db_path)
    app.state.db_path = str(db_path)
    app.state.templates = Jinja2Templates(directory=str(_TEMPLATES_DIR))
    app.state.draft_state = DraftState()
    app.state.draft_state.taken_pool = pool
    app.state.deck_builder = None
    _stub_engine()

    client = TestClient(app, raise_server_exceptions=False)

    try:
        response = client.post(
            "/deck-builder/suggest",
            data={"event_type": "PremierDraft"},
            headers=_HX,
        )
        _require(response.status_code == 200, f"suggest returned {response.status_code}")
        html = response.text
        _require('id="deck-panel"' in html, "suggest response has no #deck-panel root")
        _require(_badge(html) == 40, f"seeded main deck should be 40/40, got {_badge(html)}/40")
        _step(args, "suggest -> #deck-panel, 40 / 40")

        response = client.post(
            "/deck-builder/move",
            data={"variant": "v0", "card": _DOUBLE_CARD, "direction": "to-side"},
            headers=_HX,
        )
        _require(response.status_code == 200, f"move to-side returned {response.status_code}")
        html = response.text
        _require(
            _badge(html) == 39,
            f"one copy of a count-2 card must leave 39/40, got {_badge(html)}/40",
        )
        _require(
            _SAVE_RE.search(html) is not None,
            "save must be disabled below 40 cards",
        )
        _step(args, f"move {_DOUBLE_CARD} to side -> 39 / 40, save disabled")

        response = client.post(
            "/deck-builder/move",
            data={"variant": "v0", "card": _DOUBLE_CARD, "direction": "to-main"},
            headers=_HX,
        )
        _require(response.status_code == 200, f"move to-main returned {response.status_code}")
        html = response.text
        _require(
            _badge(html) == 40,
            f"moving the copy back must restore 40/40, got {_badge(html)}/40",
        )
        _require(
            _SAVE_RE.search(html) is None,
            "save must be enabled at exactly 40 cards",
        )
        before_lands = _basic_counts(html)
        _step(args, f"move back -> 40 / 40, save enabled, basics {before_lands}")

        landed_html = html
        _require(
            deck_builder_routes.has_auto_lands(),
            "Auto-Lands engine is not importable; the panel offer must be live",
        )
        response = client.post(
            "/deck-builder/lands",
            data={"variant": "v0", "action": "auto"},
            headers=_HX,
        )
        _require(response.status_code == 200, f"lands auto returned {response.status_code}")
        landed_html = response.text
        _require(
            _badge(landed_html) == 40,
            f"Auto-Lands must keep 40/40, got {_badge(landed_html)}/40",
        )
        after_lands = _basic_counts(landed_html)
        _require(
            sum(after_lands.values()) == _LAND_SLOTS,
            f"Auto-Lands must fill {_LAND_SLOTS} basic slots, got {sum(after_lands.values())}",
        )
        _require(
            after_lands != before_lands,
            f"Auto-Lands left the lopsided basic split untouched: {after_lands}",
        )
        _step(args, f"auto-lands -> 40 / 40, basics {before_lands} -> {after_lands}")

        print(f"pool: {sum(card['count'] for card in pool)} cards")
        print(f"variants: {len(app.state.deck_builder.variants)}")
        print(f"panel bytes: {len(landed_html.encode('utf-8'))}")
        print(f"PASS: deck-builder panel — suggest, move 39/40, restore 40/40, auto-lands")
        return 0
    except SmokeError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1
    finally:
        app.state.deck_builder = None
        conn.close()
        if args.keep:
            print(f"kept temp db: {db_path}")
        else:
            shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
