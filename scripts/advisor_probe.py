#!/usr/bin/env python3
"""Headless probe for the MTG Draft advisor.

Loads one set/format of 17Lands card data through the same cache and adapter the
web app uses, runs the real mtg_draft engine on a pack of real cards, and prints
each recommendation. Exits non-zero when the output is not differentiated enough
to prove the per-card statistics reached the engine.

Usage:
    python scripts/advisor_probe.py --set FRA --format PremierDraft
"""

import argparse
import json
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.db.schema import DB_PATH, open_db  # noqa: E402
from src.draft.advisor_adapter import DraftAdvisorAdapter  # noqa: E402
from src.draft.seventeenlands_cache import SeventeenLandsCache  # noqa: E402

_CARD_COLUMNS = (
    "arena_id",
    "name",
    "colors",
    "type_line",
    "mana_cost",
    "cmc",
    "oracle_text",
    "set_code",
    "rarity",
    "image_uri_front",
)


def _load_db_cards(conn, set_code):
    rows = conn.execute(
        "SELECT " + ", ".join(_CARD_COLUMNS) + " FROM cards "
        "WHERE LOWER(set_code) = LOWER(?)",
        (set_code,),
    ).fetchall()
    return {
        row["arena_id"]: {column: row[column] for column in _CARD_COLUMNS}
        for row in rows
    }


def _select_pack(cached_by_arena, db_cards, pack_size, seed):
    candidates = []
    for arena_id, card in cached_by_arena.items():
        if arena_id not in db_cards:
            continue
        stats = card.get("deck_colors", {}).get("All Decks", {})
        if float(stats.get("gihwr") or 0.0) > 0.0:
            candidates.append(arena_id)
    if not candidates:
        return []

    candidates.sort(
        key=lambda arena_id: cached_by_arena[arena_id]["deck_colors"]["All Decks"][
            "gihwr"
        ],
        reverse=True,
    )
    size = max(1, min(pack_size, len(candidates)))
    if size == 1:
        return candidates[:1]

    rest = candidates[1:]
    picked = random.Random(seed).sample(rest, size - 1)
    return [candidates[0], *picked]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--set", required=True, help="set code, e.g. FRA")
    parser.add_argument("--format", default="PremierDraft")
    parser.add_argument("--pack-size", type=int, default=14)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--pick", type=int, default=1)
    parser.add_argument("--record", default=None, help="write the raw payload JSON")
    args = parser.parse_args(argv)

    cache = SeventeenLandsCache(DB_PATH)
    cached_cards = cache.fetch_set_ratings(args.set, args.format)
    if not cached_cards:
        print(f"no 17Lands cards for {args.set} {args.format}", file=sys.stderr)
        return 1

    if args.record:
        raw = cache.read_raw(args.set, args.format)
        if raw is None:
            print("no raw payload available to record", file=sys.stderr)
        else:
            Path(args.record).write_text(json.dumps(raw, indent=2), encoding="utf-8")

    cached_by_arena = {
        card["arena_id"]: card
        for card in cached_cards
        if card.get("arena_id") is not None
    }

    conn = open_db(str(DB_PATH))
    try:
        db_cards = _load_db_cards(conn, args.set)
    finally:
        conn.close()

    pack_ids = _select_pack(cached_by_arena, db_cards, args.pack_size, args.seed)
    if not pack_ids:
        print(f"no matching cards in the cards table for {args.set}", file=sys.stderr)
        return 1

    adapter = DraftAdvisorAdapter(cache, args.set, args.format, db_cards)
    recommendations = adapter.evaluate_pack(pack_ids, pick=args.pick, pack=1)

    print(
        f"{'arena_id':>9}  {'name':<30} {'score':>6} {'z':>6} "
        f"{'elite':>5} {'wheel':>6}  reasons"
    )
    for rec in recommendations:
        reasons = "; ".join(rec["reasoning"]) or "-"
        print(
            f"{str(rec.get('arena_id')):>9}  {rec['card_name'][:30]:<30} "
            f"{rec['score']:>6.1f} {rec.get('z_score', 0.0):>6.2f} "
            f"{str(rec['is_elite']):>5} {rec.get('wheel_chance', 0.0):>6.1f}  "
            f"{reasons}"
        )

    scores = {round(rec["score"], 1) for rec in recommendations}
    if len(scores) < 3:
        print("FAIL: fewer than 3 distinct scores", file=sys.stderr)
        return 1
    if not any(rec["reasoning"] for rec in recommendations):
        print("FAIL: every reasoning list is empty", file=sys.stderr)
        return 1
    if any(rec.get("arena_id") is None for rec in recommendations):
        print("FAIL: a recommendation is missing its arena_id", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
