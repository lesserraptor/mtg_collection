#!/usr/bin/env python3
"""Smoke test for the per-card advisor recommendation path.

Builds draft state from a log file or a synthetic pack, runs the production
compute_advisor_recs, renders the real draft_pack template, and fails when the
recommendations or the rendered advisor chips are degenerate.

Usage:
    python scripts/advisor_smoke.py --set FRA --format PremierDraft
    python scripts/advisor_smoke.py --pack-from-log /path/to/Player.log
"""

import argparse
import os
import sys
from pathlib import Path

_MTG_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_MTG_ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

os.chdir(_MTG_ROOT)

from advisor_probe import _load_db_cards, _select_pack  # noqa: E402
from src.db.schema import DB_PATH, open_db  # noqa: E402
from src.draft.log_scanner import (  # noqa: E402
    _process_line,
    compute_advisor_recs,
    render_pack_html,
    warm_advisor_cache,
)
from src.draft.seventeenlands_cache import fetch_count  # noqa: E402
from src.draft.state import DraftPhase, DraftState  # noqa: E402
from src.web.app import templates  # noqa: E402


class _FakeState:
    def __init__(self, db):
        self.db = db
        self.db_path = str(DB_PATH)
        self.templates = templates
        self.draft_advisor_mode = "mtg_draft"
        self.draft_metric = "gihwr"
        self.draft_color_filter = set()
        self.draft_set_override = None
        self.draft_format_override = None
        self.draft_user_group = "all"


class _FakeApp:
    def __init__(self, state):
        self.state = state


def _build_app():
    return _FakeApp(_FakeState(open_db(str(DB_PATH))))


def _pack_from_log(app, state, log_path):
    for line in Path(log_path).read_text(encoding="utf-8", errors="replace").splitlines():
        _process_line(line, state, app)


def _pack_from_db(app, set_code, fmt):
    from src.draft.seventeenlands_cache import SeventeenLandsCache

    cached = SeventeenLandsCache(DB_PATH).fetch_set_ratings(set_code, fmt)
    cached_by_arena = {
        card["arena_id"]: card for card in cached if card.get("arena_id") is not None
    }
    db_cards = _load_db_cards(app.state.db, set_code)
    return _select_pack(cached_by_arena, db_cards, 14, 42)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--set", default=None, help="set code, e.g. FRA")
    parser.add_argument("--format", default=None, help="17lands event type")
    parser.add_argument("--pack-from-log", default=None, help="MTGA Player.log to replay")
    args = parser.parse_args(argv)

    app = _build_app()
    state = DraftState()
    try:
        if args.pack_from_log:
            _pack_from_log(app, state, args.pack_from_log)
            set_code = (args.set or state.set_code or "").upper()
            fmt = args.format or state.format or "PremierDraft"
            if not state.pack_cards:
                print("FAIL: no pack found in the log", file=sys.stderr)
                return 1
            state.set_code = set_code
            state.format = fmt
        else:
            if not args.set:
                print("FAIL: --set is required without --pack-from-log", file=sys.stderr)
                return 1
            set_code = args.set.upper()
            fmt = args.format or "PremierDraft"
            state.set_code = set_code
            state.format = fmt
            state.phase = DraftPhase.PACK_OFFERED
            state.pack_cards = _pack_from_db(app, set_code, fmt)
            if not state.pack_cards:
                print(f"FAIL: no cards for {set_code} {fmt}", file=sys.stderr)
                return 1

        warm_advisor_cache(app, set_code, fmt)
        recs = compute_advisor_recs(
            app, state, state.pack_cards, state.pick_num, state.pack_num, set_code, fmt
        )
        html = render_pack_html(
            app,
            state,
            active_fmt=fmt,
            active_set=set_code,
            advisor_recs=recs,
            advisor_mode=True,
        )
        scores = sorted({round(rec["score"], 1) for rec in recs.values()})
        chips = html.count('class="advisor-chip')

        print(f"pack cards: {len(state.pack_cards)}")
        print(f"recommendations: {len(recs)}")
        print(f"distinct scores: {len(scores)} {scores}")
        print(f"advisor chips: {chips}")
        print(f"api fetches: {fetch_count}")

        if len(scores) < 2:
            print("FAIL: fewer than 2 distinct advisor scores", file=sys.stderr)
            return 1
        if chips == 0:
            print("FAIL: rendered HTML has no advisor chips", file=sys.stderr)
            return 1
        return 0
    finally:
        app.state.db.close()


if __name__ == "__main__":
    sys.exit(main())
